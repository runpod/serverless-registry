import { AwsClient } from "aws4fetch";

export type R2S3Config = {
  accessKeyId: string;
  secretAccessKey: string;
  bucketName: string;
  accountId: string;
  endpoint?: string;
};

export class R2S3Error extends Error {
  constructor(public readonly code: string, public readonly status: number, message: string) {
    super(message);
    this.name = "R2S3Error";
  }
}

export type ListedPart = {
  partNumber: number;
  etag: string;
  size: number;
};

export type CompleteMultipartResult =
  | { status: "completed"; etag: string }
  | { status: "precondition_failed"; code: string; message: string }
  | { status: "conflict"; code: string; message: string };

export interface R2S3Client {
  createMultipartUpload(
    key: string,
    options?: { customMetadata?: Record<string, string>; contentType?: string },
  ): Promise<{ uploadId: string }>;

  presignUploadPart(
    key: string,
    uploadId: string,
    partNumber: number,
    expiresInSeconds: number,
  ): Promise<string>;

  listParts(key: string, uploadId: string): Promise<ListedPart[]>;

  completeMultipartUploadIfAbsent(
    key: string,
    uploadId: string,
    parts: { partNumber: number; etag: string }[],
  ): Promise<CompleteMultipartResult>;

  abortMultipartUpload(key: string, uploadId: string): Promise<void>;
}

export function r2S3ConfigFromEnv(env: {
  R2_SIGNING_ACCESS_KEY_ID?: string;
  R2_SIGNING_SECRET_ACCESS_KEY?: string;
  R2_PRESIGN_BUCKET_NAME?: string;
  R2_PRESIGN_ACCOUNT_ID?: string;
  R2_PRESIGN_ENDPOINT?: string;
}): R2S3Config | null {
  if (
    !env.R2_SIGNING_ACCESS_KEY_ID ||
    !env.R2_SIGNING_SECRET_ACCESS_KEY ||
    !env.R2_PRESIGN_BUCKET_NAME ||
    !env.R2_PRESIGN_ACCOUNT_ID
  ) {
    return null;
  }
  return {
    accessKeyId: env.R2_SIGNING_ACCESS_KEY_ID,
    secretAccessKey: env.R2_SIGNING_SECRET_ACCESS_KEY,
    bucketName: env.R2_PRESIGN_BUCKET_NAME,
    accountId: env.R2_PRESIGN_ACCOUNT_ID,
    endpoint: env.R2_PRESIGN_ENDPOINT,
  };
}

function encodeS3Key(key: string): string {
  return key
    .split("/")
    .map((segment) => encodeURIComponent(segment))
    .join("/");
}

function unescapeXml(value: string): string {
  return value
    .replace(/&quot;/g, '"')
    .replace(/&apos;/g, "'")
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&amp;/g, "&");
}

function escapeXml(value: string): string {
  return value
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&apos;");
}

function extractXmlTag(xml: string, tag: string): string | undefined {
  const match = new RegExp(`<${tag}(?:\\s[^>]*)?>([\\s\\S]*?)</${tag}>`).exec(xml);
  return match ? unescapeXml(match[1].trim()) : undefined;
}

function parseS3Error(xml: string): { code: string; message: string } | null {
  if (!/<Error(?:\s[^>]*)?>/.test(xml)) return null;
  return {
    code: extractXmlTag(xml, "Code") ?? "UnknownError",
    message: extractXmlTag(xml, "Message") ?? "",
  };
}

export class AwsR2S3Client implements R2S3Client {
  private client: AwsClient;
  private baseUrl: string;

  constructor(
    config: R2S3Config,
    private fetchFn: typeof fetch = (...args) => fetch(...args),
  ) {
    this.client = new AwsClient({
      accessKeyId: config.accessKeyId,
      secretAccessKey: config.secretAccessKey,
      service: "s3",
      region: "auto",
    });
    this.baseUrl = config.endpoint ?? `https://${config.bucketName}.${config.accountId}.r2.cloudflarestorage.com`;
  }

  private objectUrl(key: string, query?: Record<string, string>): URL {
    const url = new URL(this.baseUrl);
    const basePath = url.pathname.replace(/\/+$/, "");
    url.pathname = `${basePath}/${encodeS3Key(key)}`;
    if (query) {
      for (const [k, v] of Object.entries(query)) {
        url.searchParams.set(k, v);
      }
    }
    return url;
  }

  async createMultipartUpload(
    key: string,
    options?: { customMetadata?: Record<string, string>; contentType?: string },
  ): Promise<{ uploadId: string }> {
    const url = this.objectUrl(key);
    url.searchParams.set("uploads", "");
    const headers = new Headers();
    headers.set("Content-Type", options?.contentType ?? "application/octet-stream");
    for (const [k, v] of Object.entries(options?.customMetadata ?? {})) {
      headers.set(`x-amz-meta-${k.toLowerCase()}`, v);
    }

    const signed = await this.client.sign(new Request(url, { method: "POST", headers }));
    const response = await this.fetchFn(signed);
    const body = await response.text();
    const s3Error = parseS3Error(body);
    if (!response.ok || s3Error) {
      throw new Error(
        `R2 CreateMultipartUpload failed (${response.status}): ${s3Error ? `${s3Error.code}: ${s3Error.message}` : body}`,
      );
    }

    const uploadId = extractXmlTag(body, "UploadId");
    if (!uploadId) {
      throw new Error("R2 CreateMultipartUpload response missing UploadId");
    }
    return { uploadId };
  }

  async presignUploadPart(
    key: string,
    uploadId: string,
    partNumber: number,
    expiresInSeconds: number,
  ): Promise<string> {
    const url = this.objectUrl(key, {
      partNumber: String(partNumber),
      uploadId,
      "X-Amz-Expires": String(expiresInSeconds),
    });
    const signed = await this.client.sign(new Request(url, { method: "PUT" }), {
      aws: { signQuery: true },
    });
    return signed.url;
  }

  async listParts(key: string, uploadId: string): Promise<ListedPart[]> {
    const parts: ListedPart[] = [];
    let partNumberMarker: string | undefined;

    for (let page = 0; page < 100; page++) {
      const query: Record<string, string> = {
        uploadId,
        "max-parts": "1000",
      };
      if (partNumberMarker !== undefined) {
        query["part-number-marker"] = partNumberMarker;
      }

      const url = this.objectUrl(key, query);
      const signed = await this.client.sign(new Request(url, { method: "GET" }));
      const response = await this.fetchFn(signed);
      const body = await response.text();
      const s3Error = parseS3Error(body);
      if (!response.ok || s3Error) {
        throw new R2S3Error(
          s3Error?.code ?? `HTTP_${response.status}`,
          response.status,
          `R2 ListParts failed (${response.status}): ${s3Error ? `${s3Error.code}: ${s3Error.message}` : body}`,
        );
      }

      const partPattern = /<Part>([\s\S]*?)<\/Part>/g;
      let match: RegExpExecArray | null;
      while ((match = partPattern.exec(body)) !== null) {
        const block = match[1];
        const partNumberStr = extractXmlTag(block, "PartNumber");
        const etag = extractXmlTag(block, "ETag");
        const sizeStr = extractXmlTag(block, "Size");
        if (!partNumberStr || !etag || !sizeStr) {
          throw new Error("R2 ListParts returned incomplete Part entry");
        }
        const partNumber = Number(partNumberStr);
        const size = Number(sizeStr);
        if (!Number.isSafeInteger(partNumber) || !Number.isSafeInteger(size)) {
          throw new Error("R2 ListParts returned non-integer PartNumber or Size");
        }
        parts.push({ partNumber, etag, size });
      }

      const isTruncated = extractXmlTag(body, "IsTruncated") === "true";
      if (!isTruncated) break;

      const nextMarker = extractXmlTag(body, "NextPartNumberMarker");
      if (!nextMarker || nextMarker === partNumberMarker) {
        throw new Error("R2 ListParts truncated without advancing NextPartNumberMarker");
      }
      partNumberMarker = nextMarker;
    }

    return parts;
  }

  async completeMultipartUploadIfAbsent(
    key: string,
    uploadId: string,
    parts: { partNumber: number; etag: string }[],
  ): Promise<CompleteMultipartResult> {
    const url = this.objectUrl(key, { uploadId });
    const partsXml = parts
      .map((part) => `<Part><PartNumber>${part.partNumber}</PartNumber><ETag>${escapeXml(part.etag)}</ETag></Part>`)
      .join("");
    const xml = `<CompleteMultipartUpload xmlns="http://s3.amazonaws.com/doc/2006-03-01/">${partsXml}</CompleteMultipartUpload>`;

    const signed = await this.client.sign(
      new Request(url, {
        method: "POST",
        headers: {
          "Content-Type": "application/xml",
          "If-None-Match": "*",
        },
        body: xml,
      }),
    );
    const response = await this.fetchFn(signed);
    const body = await response.text();
    const s3Error = parseS3Error(body);

    if (s3Error || !response.ok) {
      const code = s3Error?.code ?? `HTTP_${response.status}`;
      const message = s3Error?.message ?? body;
      if (code === "PreconditionFailed" || response.status === 412) {
        return { status: "precondition_failed", code, message };
      }
      if (code === "ConditionalRequestConflict" || response.status === 409) {
        return { status: "conflict", code, message };
      }
      throw new R2S3Error(code, response.status, `R2 CompleteMultipartUpload failed (${response.status}): ${code}: ${message}`);
    }

    const etag = extractXmlTag(body, "ETag");
    if (!etag) {
      throw new Error(`R2 CompleteMultipartUpload returned unexpected body without ETag: ${body}`);
    }
    return { status: "completed", etag };
  }

  async abortMultipartUpload(key: string, uploadId: string): Promise<void> {
    const url = this.objectUrl(key, { uploadId });
    const signed = await this.client.sign(new Request(url, { method: "DELETE" }));
    const response = await this.fetchFn(signed);
    if (response.ok || response.status === 404) return;
    const body = await response.text();
    const s3Error = parseS3Error(body);
    if (s3Error?.code === "NoSuchUpload") return;
    throw new Error(
      `R2 AbortMultipartUpload failed (${response.status}): ${s3Error ? `${s3Error.code}: ${s3Error.message}` : body}`,
    );
  }
}
