import { describe, expect, test, vi } from "vitest";
import { createExecutionContext, env, waitOnExecutionContext } from "cloudflare:test";
import worker, { Env } from "../index";
import { sliceStream } from "../src/registry/blob-read";
import { getSHA256 } from "../src/user";

const bucket = (env as Env).REGISTRY;
const content = "0123456789".repeat(10);
const digest = await getSHA256(content);
const key = `test/blobs/${digest}`;

async function read(range?: string, cache = false, method = "GET", auth = true) {
  const ctx = createExecutionContext();
  const headers = new Headers();
  if (auth) headers.set("Authorization", `Basic ${btoa("hello:world")}`);
  if (range) headers.set("Range", range);
  const req = new Request(`https://registry.com/v2/${key}`, { headers, method });
  const res = await worker.fetch(req, { ...(env as Env), BLOB_CACHE: String(cache) }, ctx);
  const data = await res.text();
  await waitOnExecutionContext(ctx);
  return { status: res.status, headers: res.headers, data, cache: res.headers.get("X-Blob-Cache") };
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
    const head = await read(undefined, false, "HEAD");
    expect(head.headers.get("Content-Length")).toBe("100");
    expect(head.headers.get("Accept-Ranges")).toBe("bytes");
    expect(await read("bytes=75-78")).toMatchObject({ status: 206, data: "5678" });
  });

  test("requires auth and a live repository binding even on a warm hit", async () => {
    await bucket.put(key, content);
    expect(await read(undefined, true)).toMatchObject({ data: content, cache: "MISS" });
    expect(await read(undefined, true)).toMatchObject({ data: content, cache: "HIT" });
    expect((await read(undefined, true, "GET", false)).status).toBe(401);
    await bucket.delete(key);
    expect((await read(undefined, true)).status).toBe(404);
  });

  test("streams a full layer from cached segments, including the short final segment", async () => {
    const boundary = 32 * 1024 * 1024;
    const bytes = new Uint8Array(boundary + 3);
    bytes.set([1, 2, 3, 4], boundary - 1);
    await bucket.put(key, bytes);
    const get = vi.spyOn(bucket, "get");
    try {
      for (const pass of ["cold", "warm"]) {
        const ctx = createExecutionContext();
        const req = new Request(`https://registry.com/v2/${key}`, {
          headers: { Authorization: `Basic ${btoa("hello:world")}` },
        });
        const res = await worker.fetch(req, { ...(env as Env), BLOB_CACHE: "segmented" }, ctx);
        expect(res.status).toBe(200);
        expect(res.headers.get("X-Blob-Cache")).toBe("SEGMENTED");
        expect(res.headers.get("Content-Length")).toBe(String(bytes.length));
        const body = new Uint8Array(await res.arrayBuffer());
        expect(body.length).toBe(bytes.length);
        expect(body.slice(-4)).toEqual(bytes.slice(-4));
        await waitOnExecutionContext(ctx);
        expect(get).toHaveBeenCalledTimes(pass === "cold" ? 2 : 0);
        get.mockClear();
      }
    } finally {
      get.mockRestore();
    }
  });

  test("fetches only the exact interval and reuses equivalent but not overlapping ranges", async () => {
    const boundary = 4 * 1024 * 1024;
    await bucket.put(key, "a".repeat(boundary) + "bcdef");
    const get = vi.spyOn(bucket, "get");
    try {
      const range = `bytes=${boundary - 2}-${boundary + 1}`;
      expect(await read(range, true)).toMatchObject({ data: "aabc", cache: "MISS", status: 206 });
      expect(get).toHaveBeenCalledWith(key, expect.objectContaining({ range: { offset: boundary - 2, length: 4 } }));
      expect(await read(range, true)).toMatchObject({ data: "aabc", cache: "HIT", status: 206 });
      expect(await read(`bytes=${boundary - 1}-`, true)).toMatchObject({ data: "abcdef", cache: "MISS" });
      const suffix = await read("bytes=-6", true);
      expect(suffix).toMatchObject({ data: "abcdef", cache: "HIT", status: 206 });
      expect(suffix.headers.get("Content-Range")).toBe(`bytes ${boundary - 1}-${boundary + 4}/${boundary + 5}`);
      expect(get).toHaveBeenCalledTimes(2);
    } finally {
      get.mockRestore();
    }
  });
});
