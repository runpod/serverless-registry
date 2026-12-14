import { getRegistryReference } from "./references";

const MAX_RANGE = 4 * 1024 * 1024;
const MAX_EAGER = 32 * 1024 * 1024;
const MAX_SEGMENTS = 128;

type Span = { start: number; end: number };

export const SINGLE_RANGE = /^bytes=(?=\d|-\d)(\d*)-(\d*)$/i;

// Ignore unsupported range units and multipart requests, but reject unsatisfiable byte ranges.
export function parseRange(value: string | null, size: number): Span | 416 | undefined {
  const match = SINGLE_RANGE.exec(value ?? "");
  if (!match) return;
  const start = match[1] ? Number(match[1]) : Math.max(0, size - Number(match[2]));
  const end = match[1] && match[2] ? Math.min(Number(match[2]), size - 1) : size - 1;
  return start > end ? 416 : { start, end };
}

// Only used when an upstream returns a full response despite a Range request.
export function sliceStream(input: ReadableStream<Uint8Array>, skip: number, length: number) {
  const output = new FixedLengthStream(length);
  const reader = input.getReader();
  const writer = output.writable.getWriter();
  async function pump() {
    try {
      while (length > 0) {
        const { value, done } = await reader.read();
        if (done) throw new Error("Truncated upstream layer");
        if (skip >= value.byteLength) {
          skip -= value.byteLength;
          continue;
        }
        const part = value.subarray(skip, skip + length);
        skip = 0;
        length -= part.byteLength;
        await writer.write(part);
      }
      await writer.close();
    } catch (error) {
      await writer.abort(error);
    } finally {
      await reader.cancel();
    }
  }
  void pump().catch(error => console.warn("Upstream range stream failed", error));
  return output.readable;
}

export async function layerObject(bucket: R2Bucket, key: string) {
  const obj = await bucket.head(key);
  if (!obj) return null;
  const reference = await getRegistryReference(bucket, obj);
  return reference ? (await bucket.head(reference)) ?? obj : obj;
}

export async function readBlob(
  bucket: R2Bucket, obj: R2Object, digest: string, request: Request, ctx?: ExecutionContext,
  segmented = false,
) {
  const { size } = obj;
  const range = parseRange(request.headers.get("Range"), size);
  const headers = new Headers({ "Accept-Ranges": "bytes", "Docker-Content-Digest": digest });
  if (range === 416) {
    headers.set("Content-Range", `bytes */${size}`);
    return new Response(null, { status: 416, headers });
  }
  const length = range ? range.end - range.start + 1 : size;
  headers.set("Content-Length", String(length));
  if (range) headers.set("Content-Range", `bytes ${range.start}-${range.end}/${size}`);

  const start = range?.start ?? 0;
  const status = range ? 206 : 200;
  async function load(start: number, length: number) {
    const result = await bucket.get(obj.key, {
      onlyIf: { etagMatches: obj.etag },
      range: length === size ? undefined : { offset: start, length },
    });
    if (!result || !("body" in result)) throw new Error("Blob changed during read");
    return result.body;
  }

  const maxFull = segmented ? MAX_EAGER * MAX_SEGMENTS : MAX_EAGER;
  if (!ctx || !size || length > (range ? MAX_RANGE : maxFull)) {
    headers.set("X-Blob-Cache", "BYPASS");
    return new Response(await load(start, length), { headers, status });
  }

  // Key by resolved interval, not the raw Range header. Never expand lazy reads.
  const cache = caches.default;
  async function part(offset: number, bytes: number) {
    const key = new Request(new URL(`/__blob/v2/${obj.version}/${digest}/${offset}/${bytes}`, request.url));
    const cached = await cache.match(key).catch(() => undefined);
    if (cached?.body && cached.status === 200) {
      return { body: cached.body, hit: true, fill: Promise.resolve() };
    }
    const [body, copy] = (await load(offset, bytes)).tee();
    const entry = new Response(copy, {
      headers: { "Content-Length": String(bytes), "Cache-Control": "public, max-age=86400" },
    });
    const fill = cache.put(key, entry).catch(err => console.warn("Blob cache write failed", err));
    return { body, hit: false, fill };
  }

  if (length <= MAX_EAGER) {
    const result = await part(start, length);
    ctx.waitUntil(result.fill);
    headers.set("X-Blob-Cache", result.hit ? "HIT" : "MISS");
    return new Response(result.body, { headers, status });
  }

  // Only full downloads reach here. Finish both branches before opening another
  // segment so a slow cache or a slow client can't queue a whole layer in memory.
  const output = new FixedLengthStream(size);
  async function streamLayer() {
    let hits = 0;
    try {
      for (let offset = 0; offset < size; offset += MAX_EAGER) {
        const result = await part(offset, Math.min(MAX_EAGER, size - offset));
        if (result.hit) hits++;
        await Promise.all([result.body.pipeTo(output.writable, { preventClose: true }), result.fill]);
      }
      await output.writable.close();
      console.log("Blob segments", { hits, total: Math.ceil(size / MAX_EAGER) });
    } catch (error) {
      await output.writable.abort(error);
      throw error;
    }
  }
  ctx.waitUntil(streamLayer());
  // The final hit count isn't known when headers are sent.
  headers.set("X-Blob-Cache", "SEGMENTED");
  return new Response(output.readable, { headers });
}
