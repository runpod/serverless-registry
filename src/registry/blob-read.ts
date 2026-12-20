import { getCasV1TargetKey, getRegistryReference, isCasV1Object } from "./references";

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
  return resolveLayer(bucket, obj);
}

async function resolveLayer(bucket: R2Bucket, obj: R2Object): Promise<R2Object | null> {
  if (isCasV1Object(obj)) {
    const casKey = getCasV1TargetKey(obj);
    if (!casKey) return null;
    const target = await bucket.head(casKey);
    return target && isCasV1Object(target) ? target : null;
  }
  const reference = await getRegistryReference(bucket, obj);
  return reference ? (await bucket.head(reference)) ?? obj : obj;
}

export async function readBlob(bucket: R2Bucket, key: string, digest: string, requested: string) {
  let result: R2ObjectBody | null = null;
  try {
    result = await bucket.get(key, { range: new Headers({ Range: requested }) });
    if (!result) return null;
  } catch (error) {
    // R2 can reject the offset against a tiny UUID pointer, not the actual layer.
    if (!(error instanceof Error && error.message.includes("(10039)"))) throw error;
  }
  const obj = result ? await resolveLayer(bucket, result) : await layerObject(bucket, key);
  if (!obj) {
    await result?.body.cancel();
    return null;
  }
  const { size } = obj;
  const range = parseRange(requested, size);
  const headers = new Headers({ "Accept-Ranges": "bytes", "Docker-Content-Digest": digest });
  if (!range || range === 416) {
    await result?.body.cancel();
    headers.set("Content-Range", `bytes */${size}`);
    return new Response(null, { status: 416, headers });
  }
  const length = range.end - range.start + 1;
  headers.set("Content-Length", String(length));
  headers.set("Content-Range", `bytes ${range.start}-${range.end}/${size}`);

  // Only reuse the stream if R2 returned exactly the requested layer bytes.
  const actual = result?.range;
  const matches = actual && "offset" in actual && actual.offset === range.start && actual.length === length;
  if (result && obj === result && (matches || (!actual && length === size))) {
    return new Response(result.body, { headers, status: 206 });
  }
  await result?.body.cancel();
  const target = await bucket.get(obj.key, {
    onlyIf: { etagMatches: obj.etag },
    range: length === size ? undefined : { offset: range.start, length },
  });
  if (!target || !("body" in target)) throw new Error("Blob changed during read");
  return new Response(target.body, { headers, status: 206 });
}
