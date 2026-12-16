import { describe, expect, test, vi } from "vitest";
import { createExecutionContext, env, waitOnExecutionContext } from "cloudflare:test";
import worker, { Env } from "../index";
import { readBlob, sliceStream } from "../src/registry/blob-read";
import { getSHA256 } from "../src/user";

const bucket = (env as Env).REGISTRY;
const content = "0123456789".repeat(10);
const digest = await getSHA256(content);
const key = `test/blobs/${digest}`;

async function read(range?: string, method = "GET") {
  const ctx = createExecutionContext();
  const headers = new Headers();
  headers.set("Authorization", `Basic ${btoa("hello:world")}`);
  if (range) headers.set("Range", range);
  const req = new Request(`https://registry.com/v2/${key}`, { headers, method });
  const res = await worker.fetch(req, env as Env, ctx);
  const data = await res.text();
  await waitOnExecutionContext(ctx);
  return { status: res.status, headers: res.headers, data };
}

describe("blob downloads", () => {
  test.each([
    ["bytes=0-0", 0, 0],
    ["bytes=64-127", 64, 99],
    ["bytes=11-", 11, 99],
    ["bytes=-5", 95, 99],
    ["bytes=-999", 0, 99],
  ] as const)("serves %s", async (range, start, end) => {
    await bucket.put(key, content);
    const res = await read(range);
    expect(res.status).toBe(206);
    expect(res.data).toBe(content.slice(start, end + 1));
    expect(res.headers.get("Content-Range")).toBe(`bytes ${start}-${end}/100`);
    expect(res.headers.get("Content-Length")).toBe(String(end - start + 1));
    expect(res.headers.get("Docker-Content-Digest")).toBe(digest);
  });

  test("reads a SOCI span with one ranged GET and no HEAD", async () => {
    await bucket.put(key, content);
    const get = vi.fn((key: string, options?: R2GetOptions) => bucket.get(key, options));
    const head = vi.fn();
    const res = await readBlob({ get, head } as unknown as R2Bucket, key, digest, "bytes=21-25");
    expect(await res?.text()).toBe("12345");
    expect(get).toHaveBeenCalledTimes(1);
    expect(head).not.toHaveBeenCalled();
  });

  test("resolves pointers when R2 rejects the range on the pointer itself", async () => {
    const id = crypto.randomUUID();
    await bucket.put(id, content);
    await bucket.put(key, id);
    const get = vi.fn((key: string, options?: R2GetOptions) => bucket.get(key, options));
    get.mockRejectedValueOnce(new Error("get: The requested range is not satisfiable (10039)"));
    const res = await readBlob({ get, head: bucket.head.bind(bucket) } as unknown as R2Bucket, key, digest, "bytes=75-78");
    expect(await res?.text()).toBe("5678");
    expect(res?.headers.get("Content-Range")).toBe("bytes 75-78/100");
  });

  test("clips a full upstream stream across read boundaries", async () => {
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        for (const part of ["01", "234", "56789"]) controller.enqueue(new TextEncoder().encode(part));
        controller.close();
      },
    });
    expect(await new Response(sliceStream(stream, 3, 4)).text()).toBe("3456");
  });

  test("rejects unsatisfiable spans and ignores multipart ranges", async () => {
    await bucket.put(key, content);
    for (const range of ["bytes=100-", "bytes=-0", "bytes=5-2"]) {
      const res = await read(range);
      expect(res.status).toBe(416);
      expect(res.headers.get("Content-Range")).toBe("bytes */100");
    }
    expect(await read("bytes=1-2,5-6")).toMatchObject({ status: 200, data: content });
  });

  test.each([true, false])("resolves pointers for HEAD and ranges (metadata: %s)", async metadata => {
    const id = crypto.randomUUID();
    await bucket.put(id, content);
    await bucket.put(key, metadata ? "" : id, {
      customMetadata: metadata ? { "X-Serverless-Registry-Reference": id } : {},
    });
    const head = await read(undefined, "HEAD");
    expect(head.headers.get("Content-Length")).toBe("100");
    expect(head.headers.get("Accept-Ranges")).toBe("bytes");
    expect(await read("bytes=75-78")).toMatchObject({ status: 206, data: "5678" });
  });
});
