import { describe, expect, test, vi } from "vitest";
import { createExecutionContext, env, waitOnExecutionContext } from "cloudflare:test";
import worker, { Env } from "../index";
import { AwsR2S3Client, CompleteMultipartResult, ListedPart, R2S3Client, R2S3Error } from "../src/registry/r2-s3";
import { SharedBlobStore } from "../src/registry/shared-blob-store";
import { EMPTY_SHA256_DIGEST, sharedBlobKey, sharedUploadSessionKey } from "../src/registry/references";
import { RegistryTokens } from "../src/token";
import { getSHA256 } from "../src/user";
import jwt from "@tsndr/cloudflare-worker-jwt";
import { encode } from "@cfworker/base64url";

type FakeUpload = {
  key: string;
  customMetadata?: Record<string, string>;
  contentType?: string;
  parts: Map<number, { data: Uint8Array; etag: string }>;
  aborted: boolean;
  completed: boolean;
};

class MiniflareR2S3Fake implements R2S3Client {
  uploads = new Map<string, FakeUpload>();
  abortedIds: string[] = [];

  constructor(private bucket: R2Bucket) {}

  async createMultipartUpload(
    key: string,
    options?: { customMetadata?: Record<string, string>; contentType?: string },
  ): Promise<{ uploadId: string }> {
    const uploadId = `mpu-${crypto.randomUUID()}`;
    this.uploads.set(uploadId, {
      key,
      customMetadata: options?.customMetadata,
      contentType: options?.contentType,
      parts: new Map(),
      aborted: false,
      completed: false,
    });
    return { uploadId };
  }

  async presignUploadPart(key: string, uploadId: string, partNumber: number): Promise<string> {
    return `https://r2-fake.local/${encodeURIComponent(key)}?uploadId=${encodeURIComponent(uploadId)}&partNumber=${partNumber}`;
  }

  uploadPart(uploadId: string, partNumber: number, data: Uint8Array): string {
    const upload = this.uploads.get(uploadId);
    if (!upload || upload.aborted || upload.completed) {
      throw new Error(`Upload ${uploadId} is not active`);
    }
    const etag = `"etag-${uploadId}-${partNumber}"`;
    upload.parts.set(partNumber, { data, etag });
    return etag;
  }

  async listParts(key: string, uploadId: string): Promise<ListedPart[]> {
    const upload = this.uploads.get(uploadId);
    if (!upload || upload.key !== key || upload.aborted) {
      throw new Error("NoSuchUpload");
    }
    return [...upload.parts.entries()].map(([partNumber, part]) => ({
      partNumber,
      etag: part.etag,
      size: part.data.byteLength,
    }));
  }

  async completeMultipartUploadIfAbsent(
    key: string,
    uploadId: string,
    parts: { partNumber: number; etag: string }[],
  ): Promise<CompleteMultipartResult> {
    const upload = this.uploads.get(uploadId);
    if (!upload || upload.key !== key || upload.aborted) {
      throw new Error("NoSuchUpload");
    }

    const buffers: Uint8Array[] = [];
    let total = 0;
    for (const reqPart of parts) {
      const stored = upload.parts.get(reqPart.partNumber);
      if (!stored || stored.etag !== reqPart.etag) {
        throw new Error(`InvalidPart ${reqPart.partNumber}`);
      }
      buffers.push(stored.data);
      total += stored.data.byteLength;
    }

    const combined = new Uint8Array(total);
    let offset = 0;
    for (const buf of buffers) {
      combined.set(buf, offset);
      offset += buf.byteLength;
    }

    const putResult = await this.bucket.put(key, combined, {
      onlyIf: { etagDoesNotMatch: "*" },
      customMetadata: upload.customMetadata,
      httpMetadata: upload.contentType ? { contentType: upload.contentType } : undefined,
    });

    if (putResult === null) {
      return {
        status: "precondition_failed",
        code: "PreconditionFailed",
        message: "At least one of the pre-conditions you specified did not hold",
      };
    }

    upload.completed = true;
    return { status: "completed", etag: putResult.etag };
  }

  async abortMultipartUpload(_key: string, uploadId: string): Promise<void> {
    const upload = this.uploads.get(uploadId);
    if (upload) upload.aborted = true;
    this.abortedIds.push(uploadId);
  }
}

const basicAuthHeader = `Basic ${btoa("hello:world")}`;

async function callWorker(
  path: string,
  init: RequestInit & { envOverrides?: Partial<Env> } = {},
): Promise<Response> {
  const { envOverrides, ...requestInit } = init;
  const headers = new Headers(requestInit.headers);
  if (!headers.has("Authorization")) {
    headers.set("Authorization", basicAuthHeader);
  }
  const ctx = createExecutionContext();
  const res = await worker.fetch(
    new Request(`https://registry.com${path}`, { ...requestInit, headers }),
    { ...(env as Env), ...envOverrides },
    ctx,
  );
  await waitOnExecutionContext(ctx);
  return res;
}

describe("shared blobs", () => {
  test("legacy finalize and cancel do not look up shared sessions", async () => {
    const loadSession = vi.spyOn(SharedBlobStore.prototype, "loadSession");
    try {
      for (const method of ["PUT", "DELETE"]) {
        const repo = `legacy-reads-${crypto.randomUUID()}`;
        const begin = await callWorker(`/v2/${repo}/blobs/uploads/`, { method: "POST" });
        expect(begin.status).toBe(202);
        const location = begin.headers.get("Location")!;
        const content = "legacy finalize bytes";
        const digest = await getSHA256(content);
        const result = await callWorker(method === "PUT" ? `${location}&digest=${digest}` : location, {
          method,
          ...(method === "PUT" ? { body: content, headers: { "Content-Length": String(content.length) } } : {}),
        });
        expect(result.status).toBe(method === "PUT" ? 201 : 204);
      }
      expect(loadSession).not.toHaveBeenCalled();
    } finally {
      loadSession.mockRestore();
    }
  });

  test("shared writes are disabled by default and reject shared-v1 explicitly", async () => {
    const body = "hello-disabled";
    const digest = await getSHA256(body);
    const res = await callWorker("/v2/repo-disabled/blobs/uploads/direct", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ storage: "shared-v1", digest, size: body.length }),
    });
    expect(res.status).toBe(501);
  });

  test("two repositories with identical digest share one _blobs object, hit skips transfer, and HEAD/GET/Range work", async () => {
    const bucket = (env as Env).REGISTRY;
    const s3 = new MiniflareR2S3Fake(bucket);
    const envOverrides: Partial<Env> = { SHARED_BLOBS_ENABLED: "true", R2_S3_CLIENT: s3 };

    const content = `shared-layer-${crypto.randomUUID()}-` + "abcdefghij".repeat(20);
    const bytes = new TextEncoder().encode(content);
    const digest = await getSHA256(content);

    // Repo A: miss -> multipart plan
    const beginA = await callWorker("/v2/repo-a/blobs/uploads/direct", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ storage: "shared-v1", digest, size: bytes.byteLength }),
      envOverrides,
    });
    expect(beginA.status).toBe(200);
    const beginAJson = (await beginA.json()) as {
      kind: string;
      upload_id: string;
      location: string;
      parts: { partNumber: number; uploadUrl: string; size: number }[];
    };
    expect(beginAJson.kind).toBe("multipart");
    expect(beginAJson.parts).toHaveLength(1);
    expect(beginAJson.parts[0].size).toBe(bytes.byteLength);

    // Session stored under _uploads/<id>
    const sessionObj = await bucket.head(sharedUploadSessionKey(beginAJson.upload_id));
    expect(sessionObj).not.toBeNull();

    // Upload part via fake S3
    const uploadUrl = new URL(beginAJson.parts[0].uploadUrl);
    const mpuId = uploadUrl.searchParams.get("uploadId")!;
    s3.uploadPart(mpuId, 1, bytes);

    // Finalize Repo A
    const finishA = await callWorker(`${beginAJson.location}&digest=${encodeURIComponent(digest)}`, {
      method: "PUT",
      envOverrides,
    });
    expect(finishA.status).toBe(201);
    expect(finishA.headers.get("Docker-Content-Digest")).toBe(digest);
    expect(finishA.headers.get("Location")).toBe(`/v2/repo-a/blobs/${digest}`);

    // Shared object exists with cas-v1 metadata; repo-a link is 0 bytes with cas-v1 metadata
    const sharedObj = await bucket.head(sharedBlobKey(digest));
    expect(sharedObj?.size).toBe(bytes.byteLength);
    expect(sharedObj?.customMetadata?.["registry-format"]).toBe("cas-v1");
    expect(sharedObj?.customMetadata?.["registry-digest"]).toBe(digest);

    const linkA = await bucket.head(`repo-a/blobs/${digest}`);
    expect(linkA?.size).toBe(0);
    expect(linkA?.customMetadata?.["registry-format"]).toBe("cas-v1");
    expect(linkA?.customMetadata?.["registry-size"]).toBe(String(bytes.byteLength));

    // Repo B: hit -> no upload session or parts
    const beginB = await callWorker("/v2/repo-b/blobs/uploads/direct", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ storage: "shared-v1", digest, size: bytes.byteLength }),
      envOverrides,
    });
    expect(beginB.status).toBe(200);
    expect(await beginB.json()).toEqual({
      kind: "exists",
      digest,
      location: `/v2/repo-b/blobs/${digest}`,
    });

    // Repo C does NOT have access just because shared blob exists
    const headC = await callWorker(`/v2/repo-c/blobs/${digest}`, { method: "HEAD", envOverrides });
    expect(headC.status).toBe(404);

    // HEAD, full GET, and Range GET all resolve cas-v1 links transparently
    for (const repo of ["repo-a", "repo-b"]) {
      const headRes = await callWorker(`/v2/${repo}/blobs/${digest}`, { method: "HEAD", envOverrides });
      expect(headRes.status).toBe(200);
      expect(headRes.headers.get("Content-Length")).toBe(String(bytes.byteLength));
      expect(headRes.headers.get("Docker-Content-Digest")).toBe(digest);

      const getRes = await callWorker(`/v2/${repo}/blobs/${digest}`, { method: "GET", envOverrides });
      expect(getRes.status).toBe(200);
      expect(getRes.headers.get("Content-Length")).toBe(String(bytes.byteLength));
      expect(await getRes.text()).toBe(content);

      const rangeRes = await callWorker(`/v2/${repo}/blobs/${digest}`, {
        method: "GET",
        headers: { Range: "bytes=10-29" },
        envOverrides,
      });
      expect(rangeRes.status).toBe(206);
      expect(rangeRes.headers.get("Content-Range")).toBe(`bytes 10-29/${bytes.byteLength}`);
      expect(await rangeRes.text()).toBe(content.slice(10, 30));
    }

    // Finalization retry within session lifetime is idempotent
    const retryFinishA = await callWorker(`${beginAJson.location}&digest=${encodeURIComponent(digest)}`, {
      method: "PUT",
      envOverrides,
    });
    expect(retryFinishA.status).toBe(201);
  });

  test("handles empty-content blob without multipart upload", async () => {
    const bucket = (env as Env).REGISTRY;
    const envOverrides: Partial<Env> = { SHARED_BLOBS_ENABLED: "true" };

    // Wrong digest for 0 bytes is rejected
    const bad = await callWorker("/v2/repo-empty/blobs/uploads/direct", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        storage: "shared-v1",
        digest: "sha256:" + "0".repeat(64),
        size: 0,
      }),
      envOverrides,
    });
    expect(bad.status).toBe(400);

    const ok = await callWorker("/v2/repo-empty/blobs/uploads/direct", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        storage: "shared-v1",
        digest: EMPTY_SHA256_DIGEST,
        size: 0,
      }),
      envOverrides,
    });
    expect(ok.status).toBe(200);
    expect(await ok.json()).toEqual({
      kind: "exists",
      digest: EMPTY_SHA256_DIGEST,
      location: `/v2/repo-empty/blobs/${EMPTY_SHA256_DIGEST}`,
    });

    const head = await callWorker(`/v2/repo-empty/blobs/${EMPTY_SHA256_DIGEST}`, { method: "HEAD", envOverrides });
    expect(head.status).toBe(200);
    expect(head.headers.get("Content-Length")).toBe("0");
    expect((await bucket.head(sharedBlobKey(EMPTY_SHA256_DIGEST)))?.size).toBe(0);
  });

  test("rejects missing parts or wrong part size before publication", async () => {
    const bucket = (env as Env).REGISTRY;
    const s3 = new MiniflareR2S3Fake(bucket);
    const envOverrides: Partial<Env> = { SHARED_BLOBS_ENABLED: "true", R2_S3_CLIENT: s3 };

    const content = `bad-parts-${crypto.randomUUID()}`;
    const bytes = new TextEncoder().encode(content);
    const digest = await getSHA256(content);

    const begin = await callWorker("/v2/repo-parts/blobs/uploads/direct", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ storage: "shared-v1", digest, size: bytes.byteLength }),
      envOverrides,
    });
    const beginJson = (await begin.json()) as { location: string; parts: { uploadUrl: string }[] };

    // Missing parts
    const missingRes = await callWorker(`${beginJson.location}&digest=${encodeURIComponent(digest)}`, {
      method: "PUT",
      envOverrides,
    });
    expect(missingRes.status).toBe(400);
    expect(await bucket.head(sharedBlobKey(digest))).toBeNull();

    // Wrong part size
    const mpuId = new URL(beginJson.parts[0].uploadUrl).searchParams.get("uploadId")!;
    s3.uploadPart(mpuId, 1, bytes.subarray(0, bytes.byteLength - 1));
    const wrongSizeRes = await callWorker(`${beginJson.location}&digest=${encodeURIComponent(digest)}`, {
      method: "PUT",
      envOverrides,
    });
    expect(wrongSizeRes.status).toBe(400);
    expect(await bucket.head(sharedBlobKey(digest))).toBeNull();
  });

  test("concurrent conditional completions produce one winner and both repos get links", async () => {
    const bucket = (env as Env).REGISTRY;
    const s3 = new MiniflareR2S3Fake(bucket);
    const envOverrides: Partial<Env> = { SHARED_BLOBS_ENABLED: "true", R2_S3_CLIENT: s3 };

    const content = `race-layer-${crypto.randomUUID()}`;
    const bytes = new TextEncoder().encode(content);
    const digest = await getSHA256(content);

    // Both repos observe a miss
    const [b1, b2] = await Promise.all([
      callWorker("/v2/race-a/blobs/uploads/direct", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ storage: "shared-v1", digest, size: bytes.byteLength }),
        envOverrides,
      }),
      callWorker("/v2/race-b/blobs/uploads/direct", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ storage: "shared-v1", digest, size: bytes.byteLength }),
        envOverrides,
      }),
    ]);

    const j1 = (await b1.json()) as { location: string; parts: { uploadUrl: string }[] };
    const j2 = (await b2.json()) as { location: string; parts: { uploadUrl: string }[] };
    const mpu1 = new URL(j1.parts[0].uploadUrl).searchParams.get("uploadId")!;
    const mpu2 = new URL(j2.parts[0].uploadUrl).searchParams.get("uploadId")!;

    s3.uploadPart(mpu1, 1, bytes);
    s3.uploadPart(mpu2, 1, bytes);

    const [f1, f2] = await Promise.all([
      callWorker(`${j1.location}&digest=${encodeURIComponent(digest)}`, { method: "PUT", envOverrides }),
      callWorker(`${j2.location}&digest=${encodeURIComponent(digest)}`, { method: "PUT", envOverrides }),
    ]);

    expect(f1.status).toBe(201);
    expect(f2.status).toBe(201);
    expect(s3.abortedIds.length).toBe(1);

    const getA = await callWorker(`/v2/race-a/blobs/${digest}`, { envOverrides });
    const getB = await callWorker(`/v2/race-b/blobs/${digest}`, { envOverrides });
    expect(await getA.text()).toBe(content);
    expect(await getB.text()).toBe(content);
  });

  test("cancelling a shared upload aborts only that multipart upload and never removes published data", async () => {
    const bucket = (env as Env).REGISTRY;
    const s3 = new MiniflareR2S3Fake(bucket);
    const envOverrides: Partial<Env> = { SHARED_BLOBS_ENABLED: "true", R2_S3_CLIENT: s3 };

    const content = `cancel-layer-${crypto.randomUUID()}`;
    const bytes = new TextEncoder().encode(content);
    const digest = await getSHA256(content);

    const begin = await callWorker("/v2/cancel-repo/blobs/uploads/direct", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ storage: "shared-v1", digest, size: bytes.byteLength }),
      envOverrides,
    });
    const { upload_id, parts } = (await begin.json()) as { upload_id: string; parts: { uploadUrl: string }[] };
    const mpuId = new URL(parts[0].uploadUrl).searchParams.get("uploadId")!;

    const cancelRes = await callWorker(`/v2/cancel-repo/blobs/uploads/${upload_id}`, {
      method: "DELETE",
      envOverrides,
    });
    expect(cancelRes.status).toBe(204);
    expect(s3.abortedIds).toContain(mpuId);
    expect(await bucket.head(sharedUploadSessionKey(upload_id))).toBeNull();
  });

  test("pull-only JWT cannot use shared-v1 (401), while push JWT succeeds and can cancel uploads", async () => {
    const req = new Request("https://registry.com/v2/my-repo/blobs/uploads/abc-123", { method: "DELETE" });
    const pushOnlyCancel = RegistryTokens.verifyPayload(req, {
      username: "builder",
      capabilities: ["push"],
      imageName: "my-repo",
      exp: Math.floor(Date.now() / 1000) + 300,
      aud: "https://registry.com",
    });
    expect(pushOnlyCancel.verified).toBe(true);

    // Generate an RS256 keypair and mint two real JWTs: pull-only vs push
    const keyPair = (await crypto.subtle.generateKey(
      {
        name: "RSASSA-PKCS1-v1_5",
        modulusLength: 2048,
        publicExponent: new Uint8Array([1, 0, 1]),
        hash: "SHA-256",
      },
      true,
      ["sign", "verify"],
    )) as CryptoKeyPair;

    const privDer = new Uint8Array(await crypto.subtle.exportKey("pkcs8", keyPair.privateKey));
    const pubDer = new Uint8Array(await crypto.subtle.exportKey("spki", keyPair.publicKey));
    const toPem = (label: string, der: Uint8Array) =>
      `-----BEGIN ${label}-----\n${btoa(String.fromCharCode(...der)).match(/.{1,64}/g)!.join("\n")}\n-----END ${label}-----`;
    const privatePem = toPem("PRIVATE KEY", privDer);
    const publicPemB64Url = encode(toPem("PUBLIC KEY", pubDer));

    const exp = Math.floor(Date.now() / 1000) + 300;
    const pullOnlyJwt = await jwt.sign(
      { username: "v0", capabilities: ["pull"], imageName: "my-repo", exp, aud: "https://registry.com" },
      privatePem,
      { algorithm: "RS256" },
    );
    const builderJwt = await jwt.sign(
      {
        username: "v0",
        capabilities: ["pull", "push"],
        imageName: "my-repo",
        exp,
        aud: "https://registry.com",
      },
      privatePem,
      { algorithm: "RS256" },
    );

    const jwtEnv: Partial<Env> = {
      SHARED_BLOBS_ENABLED: "true",
      JWT_REGISTRY_TOKENS_PUBLIC_KEY: publicPemB64Url,
    };

    const denied = await callWorker("/v2/my-repo/blobs/uploads/direct", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Basic ${btoa(`v0:${pullOnlyJwt}`)}`,
      },
      body: JSON.stringify({ storage: "shared-v1", digest: EMPTY_SHA256_DIGEST, size: 0 }),
      envOverrides: jwtEnv,
    });
    expect(denied.status).toBe(401);

    const allowed = await callWorker("/v2/my-repo/blobs/uploads/direct", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Basic ${btoa(`v0:${builderJwt}`)}`,
      },
      body: JSON.stringify({ storage: "shared-v1", digest: EMPTY_SHA256_DIGEST, size: 0 }),
      envOverrides: jwtEnv,
    });
    expect(allowed.status).toBe(200);
  });

  test("excludes _blobs and _uploads from /_catalog and /_maintenance/repositories and rejects _-prefixed repo routes", async () => {
    const bucket = (env as Env).REGISTRY;
    const digest = await getSHA256(`internal-check-${crypto.randomUUID()}`);
    await bucket.put(sharedBlobKey(digest), "data", {
      customMetadata: { "registry-format": "cas-v1", "registry-digest": digest },
    });
    await bucket.put(sharedUploadSessionKey("sess-1"), "{}");
    await bucket.put("real-repo/manifests/latest", "{}");

    const maint = await callWorker("/v2/_maintenance/repositories");
    expect(maint.status).toBe(200);
    const maintJson = (await maint.json()) as { repositories: string[] };
    expect(maintJson.repositories).toContain("real-repo");
    expect(maintJson.repositories.some((r) => r.startsWith("_"))).toBe(false);

    const catalog = await callWorker("/v2/_catalog");
    expect(catalog.status).toBe(200);
    const catalogJson = (await catalog.json()) as { repositories: string[] };
    expect(catalogJson.repositories.some((r) => r.startsWith("_"))).toBe(false);

    const directInternal = await callWorker("/v2/_blobs/blobs/uploads/direct", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ digest, size: 4 }),
    });
    expect(directInternal.status).toBe(400);
  });

  test("accepts a matching link when R2 rejects an overlapping link PUT", async () => {
    const bucket = (env as Env).REGISTRY;
    const digest = await getSHA256(`link-race-${crypto.randomUUID()}`);
    const content = "valid layer";
    await bucket.put(sharedBlobKey(digest), content, {
      customMetadata: { "registry-format": "cas-v1", "registry-digest": digest },
    });
    const put = vi.fn(async (key: string, value: Uint8Array, options: R2PutOptions) => {
      await bucket.put(key, value, options);
      throw new Error("put: Reduce your concurrent request rate for the same object. (10058)");
    });
    const store = new SharedBlobStore({
      head: bucket.head.bind(bucket), put,
    } as unknown as R2Bucket, null);
    expect(await store.begin("link-race", { digest, size: content.length })).toEqual({
      kind: "exists", digest, location: `/v2/link-race/blobs/${digest}`,
    });
    // The retry sees the existing link and doesn't PUT it again.
    await store.begin("link-race", { digest, size: content.length });
    expect(put).toHaveBeenCalledOnce();
  });

  test.each(["list", "complete"])("rechecks committed bytes when a competing finish consumes the upload during %s", async (stage) => {
    const bucket = (env as Env).REGISTRY;
    const s3 = new MiniflareR2S3Fake(bucket);
    const store = new SharedBlobStore(bucket, s3);
    const content = `same-session-${stage}-${crypto.randomUUID()}`;
    const digest = await getSHA256(content);
    const begin = await store.begin("race-retry", { digest, size: content.length });
    if ("response" in begin || begin.kind !== "multipart") throw new Error("expected multipart");
    const loaded = await store.loadSession(begin.upload_id);
    if (!loaded) throw new Error("missing session");
    s3.uploadPart(loaded.session.multipartUploadId, 1, new TextEncoder().encode(content));
    const publishThenThrow = async () => {
      await bucket.put(sharedBlobKey(digest), content, {
        customMetadata: { "registry-format": "cas-v1", "registry-digest": digest },
      });
      throw new R2S3Error("NoSuchUpload", 404, "another finalization consumed the upload");
    };
    if (stage === "list") vi.spyOn(s3, "listParts").mockImplementationOnce(publishThenThrow);
    else vi.spyOn(s3, "completeMultipartUploadIfAbsent").mockImplementationOnce(publishThenThrow);
    const hash = new URL(begin.location, "https://registry.com").searchParams.get("_stateHash");
    const result = await store.finish("race-retry", loaded, hash, digest);
    expect(result).toEqual({ digest, location: `/v2/race-retry/blobs/${digest}` });
    expect(await bucket.head(`race-retry/blobs/${digest}`)).not.toBeNull();
  });

  test("cancel winning during ListParts returns 409 without publishing a link; a later finish returns 404", async () => {
    const bucket = (env as Env).REGISTRY;
    const s3 = new MiniflareR2S3Fake(bucket);
    const store = new SharedBlobStore(bucket, s3);
    const digest = await getSHA256(`cancel-race-${crypto.randomUUID()}`);
    const begin = await store.begin("cancel-race", { digest, size: 100 });
    if ("response" in begin || begin.kind !== "multipart") throw new Error("expected multipart");
    const loaded = await store.loadSession(begin.upload_id);
    if (!loaded) throw new Error("missing session");
    vi.spyOn(s3, "listParts").mockImplementationOnce(async () => {
      await store.cancel("cancel-race", begin.upload_id, loaded);
      throw new R2S3Error("NoSuchUpload", 404, "canceled");
    });
    const hash = new URL(begin.location, "https://registry.com").searchParams.get("_stateHash");
    const result = await store.finish("cancel-race", loaded, hash, digest);
    expect("response" in result && result.response.status).toBe(409);
    expect(await bucket.head(`cancel-race/blobs/${digest}`)).toBeNull();
    const retry = await callWorker(`${begin.location}&digest=${digest}`, {
      method: "PUT", envOverrides: { SHARED_BLOBS_ENABLED: "true", R2_S3_CLIENT: s3 },
    });
    expect(retry.status).toBe(404);
  });

  test("calls the default fetch without binding it to the S3 adapter", async () => {
    const fetchMock = vi.fn(function (this: unknown) {
      expect(this).toBeUndefined();
      return Promise.resolve(new Response(
        "<ListPartsResult><IsTruncated>false</IsTruncated></ListPartsResult>",
      ));
    });
    vi.stubGlobal("fetch", fetchMock);
    try {
      const client = new AwsR2S3Client({
        accessKeyId: "test-key",
        secretAccessKey: "test-secret",
        bucketName: "test-bucket",
        accountId: "test-account",
      });
      expect(await client.listParts("test-key", "test-upload")).toEqual([]);
      expect(fetchMock).toHaveBeenCalledOnce();
    } finally {
      vi.unstubAllGlobals();
    }
  });

  test("AwsR2S3Client handles paginated ListParts and HTTP 200 Error XML on CompleteMultipartUpload", async () => {
    let listCall = 0;
    const fakeFetch: typeof fetch = async (input) => {
      const req = input instanceof Request ? input : new Request(input);
      const url = new URL(req.url);

      if (req.method === "GET" && url.searchParams.has("uploadId")) {
        listCall++;
        if (listCall === 1) {
          return new Response(
            `<ListPartsResult>
              <IsTruncated>true</IsTruncated>
              <NextPartNumberMarker>1</NextPartNumberMarker>
              <Part><PartNumber>1</PartNumber><ETag>&quot;e1&quot;</ETag><Size>5242880</Size></Part>
            </ListPartsResult>`,
            { status: 200 },
          );
        }
        return new Response(
          `<ListPartsResult>
            <IsTruncated>false</IsTruncated>
            <Part><PartNumber>2</PartNumber><ETag>&quot;e2&quot;</ETag><Size>123</Size></Part>
          </ListPartsResult>`,
          { status: 200 },
        );
      }

      if (req.method === "POST" && url.searchParams.has("uploadId")) {
        expect(req.headers.get("If-None-Match")).toBe("*");
        // S3 can return HTTP 200 with an Error XML body
        return new Response(
          `<Error><Code>PreconditionFailed</Code><Message>Already exists</Message></Error>`,
          { status: 200 },
        );
      }

      return new Response(null, { status: 404 });
    };

    const client = new AwsR2S3Client(
      {
        accessKeyId: "test-key",
        secretAccessKey: "test-secret",
        bucketName: "test-bucket",
        accountId: "test-account",
      },
      fakeFetch,
    );

    const parts = await client.listParts("_blobs/sha256/ab/abcdef", "up-1");
    expect(parts).toEqual([
      { partNumber: 1, etag: '"e1"', size: 5242880 },
      { partNumber: 2, etag: '"e2"', size: 123 },
    ]);

    const result = await client.completeMultipartUploadIfAbsent("_blobs/sha256/ab/abcdef", "up-1", parts);
    expect(result).toEqual({
      status: "precondition_failed",
      code: "PreconditionFailed",
      message: "Already exists",
    });
  });
});
