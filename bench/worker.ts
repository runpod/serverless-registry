// Local-only harness. Uses a disposable local R2 bucket, never a registry binding.
import { layerObject, readBlob } from "../src/registry/blob-read";

export default {
  async fetch(req: Request, env: { FIXTURE: R2Bucket }, ctx: ExecutionContext) {
    const bucket = env.FIXTURE;
    const key = "layer";
    const path = new URL(req.url).pathname;
    // Multipart fixtures avoid sending multi-GiB requests to the local dev server.
    if (path === "/init") return Response.json((await bucket.createMultipartUpload(key)).uploadId);
    if (path === "/part" || path === "/complete") {
      const upload = bucket.resumeMultipartUpload(key, req.headers.get("Upload-Id")!);
      if (path === "/part") {
        return Response.json(await upload.uploadPart(Number(req.headers.get("Part")), req.body!));
      }
      await upload.complete(await req.json());
      return new Response(null, { status: 204 });
    }
    if (req.method === "PUT") {
      await bucket.put(key, req.body);
      return new Response(null, { status: 204 });
    }
    const digest = req.headers.get("Docker-Content-Digest")!;
    if (path === "/direct" && !req.headers.has("Range")) {
      const obj = await bucket.get(key);
      return new Response(obj!.body, { headers: { "X-Blob-Cache": "BYPASS" } });
    }
    const obj = await layerObject(bucket, key);
    const segmented = path === "/segmented";
    return readBlob(bucket, obj!, digest, req, path === "/cache" || segmented ? ctx : undefined, segmented);
  },
};
