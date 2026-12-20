import { getSHA256 } from "../user";
import { jsonHeaders } from "../utils";
import { R2S3Client, R2S3Error } from "./r2-s3";
import {
  EMPTY_SHA256_DIGEST,
  getCustomMetadataValue,
  isCasV1Object,
  isValidSha256Digest,
  SHARED_BLOB_FORMAT,
  sharedBlobKey,
  sharedUploadSessionKey,
} from "./references";
import { DirectUploadPart, FinishedUploadObject, RegistryError } from "./registry";

const SHARED_MIN_PART_SIZE = 5 * 1024 * 1024; // 5 MiB
const SHARED_DEFAULT_PART_SIZE = 512 * 1024 * 1024; // 512 MiB
const SHARED_MAX_PART_SIZE = 5 * 1024 * 1024 * 1024; // 5 GiB
const SHARED_MAX_PARTS = 10000;
// R2 max object size (~4.995 TiB)
const SHARED_MAX_OBJECT_SIZE = 5_492_060_913_664;
export const SHARED_SESSION_TTL_SECONDS = 24 * 60 * 60;

export type SharedUploadSession = {
  kind: "shared-multipart-v1";
  repository: string;
  digest: string;
  size: number;
  objectKey: string;
  multipartUploadId: string;
  partSize: number;
  totalParts: number;
  expiresAt: number;
};

export type SharedDirectUploadBeginResponse =
  | {
      kind: "exists";
      digest: string;
      location: string;
    }
  | {
      kind: "multipart";
      upload_id: string;
      location: string;
      expires_in: number;
      parts: DirectUploadPart[];
    };

type PartPlan = {
  partNumber: number;
  start: number;
  end: number;
  size: number;
};

function errorResponse(status: number, message: string): RegistryError {
  return {
    response: new Response(JSON.stringify({ message }), {
      status,
      headers: jsonHeaders(),
    }),
  };
}

export function planSharedMultipartParts(totalSize: number): { partSize: number; parts: PartPlan[] } {
  let targetSize = Math.min(SHARED_DEFAULT_PART_SIZE, SHARED_MAX_PART_SIZE);
  if (Math.ceil(totalSize / targetSize) > SHARED_MAX_PARTS) {
    targetSize = Math.ceil(totalSize / SHARED_MAX_PARTS);
  }
  targetSize = Math.max(targetSize, SHARED_MIN_PART_SIZE);
  targetSize = Math.min(targetSize, SHARED_MAX_PART_SIZE);

  const parts: PartPlan[] = [];
  let offset = 0;
  let partNumber = 1;
  while (offset < totalSize) {
    const next = Math.min(offset + targetSize, totalSize);
    parts.push({
      partNumber,
      start: offset,
      end: next - 1,
      size: next - offset,
    });
    offset = next;
    partNumber++;
  }

  return { partSize: targetSize, parts };
}

function validateSharedObject(object: R2Object, expectedDigest: string, expectedSize: number): "valid" | "conflict" {
  if (!isCasV1Object(object)) return "conflict";
  if (getCustomMetadataValue(object, "registry-digest") !== expectedDigest) return "conflict";
  if (object.size !== expectedSize) return "conflict";
  return "valid";
}

function isSharedUploadSession(value: unknown): value is SharedUploadSession {
  if (typeof value !== "object" || value === null) return false;
  const candidate = value as Record<string, unknown>;
  return (
    candidate.kind === "shared-multipart-v1" &&
    typeof candidate.repository === "string" &&
    typeof candidate.digest === "string" &&
    typeof candidate.size === "number" &&
    typeof candidate.objectKey === "string" &&
    typeof candidate.multipartUploadId === "string" &&
    typeof candidate.partSize === "number" &&
    typeof candidate.totalParts === "number" &&
    typeof candidate.expiresAt === "number"
  );
}

export class SharedBlobStore {
  constructor(
    private bucket: R2Bucket,
    private s3: R2S3Client | null,
  ) {}

  private async putRepositoryReference(namespace: string, digest: string, size: number): Promise<void> {
    const key = `${namespace}/blobs/${digest}`;
    const matches = (object: R2Object | null) => Boolean(
      object && object.size === 0 && isCasV1Object(object) &&
      getCustomMetadataValue(object, "registry-size") === String(size),
    );
    if (matches(await this.bucket.head(key))) return;
    try {
      await this.bucket.put(key, new Uint8Array(0), {
        customMetadata: {
          "registry-format": SHARED_BLOB_FORMAT,
          "registry-size": String(size),
        },
      });
    } catch (error) {
      // Overlapping finalizations can publish the same link. R2 may reject one
      // concurrent PUT (10058); a matching committed link satisfies this write.
      if (!matches(await this.bucket.head(key))) throw error;
    }
  }

  private async bestEffortAbort(objectKey: string, uploadId: string): Promise<void> {
    if (!this.s3) return;
    try {
      await this.s3.abortMultipartUpload(objectKey, uploadId);
    } catch (err) {
      console.warn("shared blob abort failed (best-effort)", objectKey, uploadId, err);
    }
  }

  async loadSession(uploadId: string): Promise<{ session: SharedUploadSession; raw: string } | null> {
    const obj = await this.bucket.get(sharedUploadSessionKey(uploadId));
    if (!obj) return null;
    const raw = await obj.text();
    let parsed: unknown;
    try {
      parsed = JSON.parse(raw);
    } catch {
      return null;
    }
    if (!isSharedUploadSession(parsed)) return null;
    return { session: parsed, raw };
  }

  async begin(
    namespace: string,
    opts: { digest: string; size: number },
  ): Promise<SharedDirectUploadBeginResponse | RegistryError> {
    const { digest, size } = opts;
    if (!isValidSha256Digest(digest)) {
      return errorResponse(400, "invalid sha256 digest");
    }
    if (!Number.isSafeInteger(size) || size < 0 || size > SHARED_MAX_OBJECT_SIZE) {
      return errorResponse(400, "invalid blob size");
    }

    const objectKey = sharedBlobKey(digest);

    if (size === 0) {
      if (digest !== EMPTY_SHA256_DIGEST) {
        return errorResponse(400, "zero-byte blob digest does not match empty sha256");
      }

      let existing = await this.bucket.head(objectKey);
      if (!existing) {
        const created = await this.bucket.put(objectKey, new Uint8Array(0), {
          onlyIf: { etagDoesNotMatch: "*" },
          customMetadata: {
            "registry-format": SHARED_BLOB_FORMAT,
            "registry-digest": digest,
          },
        });
        existing = created ?? (await this.bucket.head(objectKey));
      }
      if (!existing || validateSharedObject(existing, digest, 0) !== "valid") {
        return errorResponse(409, "conflicting object exists at shared digest key");
      }

      await this.putRepositoryReference(namespace, digest, 0);
      return {
        kind: "exists",
        digest,
        location: `/v2/${namespace}/blobs/${digest}`,
      };
    }

    const existing = await this.bucket.head(objectKey);
    if (existing) {
      if (validateSharedObject(existing, digest, size) !== "valid") {
        return errorResponse(409, "conflicting object exists at shared digest key");
      }
      await this.putRepositoryReference(namespace, digest, size);
      return {
        kind: "exists",
        digest,
        location: `/v2/${namespace}/blobs/${digest}`,
      };
    }

    if (!this.s3) {
      return errorResponse(501, "shared direct uploads require R2 S3 signing credentials");
    }

    const plan = planSharedMultipartParts(size);
    if (plan.parts.length === 0 || plan.parts.length > SHARED_MAX_PARTS) {
      return errorResponse(400, "blob exceeds maximum multipart part count");
    }

    const { uploadId: multipartUploadId } = await this.s3.createMultipartUpload(objectKey, {
      contentType: "application/octet-stream",
      customMetadata: {
        "registry-format": SHARED_BLOB_FORMAT,
        "registry-digest": digest,
      },
    });

    const sessionId = crypto.randomUUID();
    const session: SharedUploadSession = {
      kind: "shared-multipart-v1",
      repository: namespace,
      digest,
      size,
      objectKey,
      multipartUploadId,
      partSize: plan.partSize,
      totalParts: plan.parts.length,
      expiresAt: Date.now() + SHARED_SESSION_TTL_SECONDS * 1000,
    };

    try {
      const sessionJson = JSON.stringify(session);
      const stateHash = await getSHA256(sessionJson, "");
      await this.bucket.put(sharedUploadSessionKey(sessionId), sessionJson, {
        httpMetadata: { contentType: "application/json" },
      });

      const presignedParts: DirectUploadPart[] = [];
      for (const part of plan.parts) {
        const uploadUrl = await this.s3.presignUploadPart(
          objectKey,
          multipartUploadId,
          part.partNumber,
          SHARED_SESSION_TTL_SECONDS,
        );
        presignedParts.push({
          partNumber: part.partNumber,
          start: part.start,
          end: part.end,
          size: part.size,
          uploadUrl,
        });
      }

      return {
        kind: "multipart",
        upload_id: sessionId,
        location: `/v2/${namespace}/blobs/uploads/${sessionId}?_stateHash=${stateHash}`,
        expires_in: SHARED_SESSION_TTL_SECONDS,
        parts: presignedParts,
      };
    } catch (err) {
      await this.bestEffortAbort(objectKey, multipartUploadId);
      throw err;
    }
  }

  async finish(
    namespace: string,
    loaded: { session: SharedUploadSession; raw: string },
    stateHash: string | null,
    expectedDigest: string,
  ): Promise<FinishedUploadObject | RegistryError> {
    const { session, raw } = loaded;
    if (session.repository !== namespace) {
      return errorResponse(404, "upload session not found");
    }

    const actualHash = await getSHA256(raw, "");
    if (!stateHash || actualHash !== stateHash) {
      return errorResponse(400, "invalid upload state hash");
    }

    if (!isValidSha256Digest(expectedDigest) || session.digest !== expectedDigest) {
      return errorResponse(400, "upload digest mismatch");
    }

    if (Date.now() >= session.expiresAt) {
      return errorResponse(410, "upload session expired");
    }

    const existing = await this.bucket.head(session.objectKey);
    if (existing) {
      if (validateSharedObject(existing, session.digest, session.size) !== "valid") {
        return errorResponse(409, "conflicting object exists at shared digest key");
      }
      await this.putRepositoryReference(namespace, session.digest, session.size);
      await this.bestEffortAbort(session.objectKey, session.multipartUploadId);
      return {
        digest: session.digest,
        location: `/v2/${namespace}/blobs/${session.digest}`,
      };
    }

    if (!this.s3) {
      return errorResponse(501, "shared direct uploads require R2 S3 signing credentials");
    }

    let completion;
    try {
      const uploadedParts = await this.s3.listParts(session.objectKey, session.multipartUploadId);
      const validationError = this.validateUploadedParts(session, uploadedParts);
      if (validationError) {
        return errorResponse(400, validationError);
      }

      const sortedParts = [...uploadedParts].sort((a, b) => a.partNumber - b.partNumber);
      completion = await this.s3.completeMultipartUploadIfAbsent(
        session.objectKey,
        session.multipartUploadId,
        sortedParts.map((part) => ({ partNumber: part.partNumber, etag: part.etag })),
      );
    } catch (error) {
      // Another finalization can consume this upload ID between our HEAD,
      // ListParts, and completion. Cancellation can abort it in the same gaps.
      // Only committed, validated bytes justify publishing a repository link.
      let winner = await this.bucket.head(session.objectKey);
      // R2 can reject the second completion while the first is still in flight,
      // before that completion makes its object visible. Give it a bounded
      // opportunity to commit before reporting a retryable conflict.
      for (const delay of [100, 300, 600, 1000]) {
        if (winner) break;
        await new Promise((resolve) => setTimeout(resolve, delay));
        winner = await this.bucket.head(session.objectKey);
      }
      if (winner) {
        if (validateSharedObject(winner, session.digest, session.size) !== "valid") {
          return errorResponse(409, "conflicting object exists at shared digest key");
        }
        await this.putRepositoryReference(namespace, session.digest, session.size);
        await this.bestEffortAbort(session.objectKey, session.multipartUploadId);
        return { digest: session.digest, location: `/v2/${namespace}/blobs/${session.digest}` };
      }
      if (error instanceof R2S3Error && error.code === "NoSuchUpload") {
        return errorResponse(409, "multipart upload was canceled or expired; start a new upload");
      }
      throw error;
    }

    const committed = await this.bucket.head(session.objectKey);
    if (completion.status !== "completed") {
      if (!committed) {
        return errorResponse(409, "shared blob publication conflicted; retry finalization");
      }
      if (validateSharedObject(committed, session.digest, session.size) !== "valid") {
        return errorResponse(409, "conflicting object exists at shared digest key");
      }
      await this.putRepositoryReference(namespace, session.digest, session.size);
      await this.bestEffortAbort(session.objectKey, session.multipartUploadId);
      return {
        digest: session.digest,
        location: `/v2/${namespace}/blobs/${session.digest}`,
      };
    }

    if (!committed || validateSharedObject(committed, session.digest, session.size) !== "valid") {
      return errorResponse(409, "completed shared object failed metadata or size validation");
    }

    await this.putRepositoryReference(namespace, session.digest, session.size);
    return {
      digest: session.digest,
      location: `/v2/${namespace}/blobs/${session.digest}`,
    };
  }

  private validateUploadedParts(
    session: SharedUploadSession,
    parts: { partNumber: number; etag: string; size: number }[],
  ): string | null {
    if (parts.length !== session.totalParts) {
      return `expected ${session.totalParts} uploaded parts, found ${parts.length}`;
    }

    const byNumber = new Map<number, { partNumber: number; etag: string; size: number }>();
    for (const part of parts) {
      if (byNumber.has(part.partNumber)) {
        return `duplicate part number ${part.partNumber}`;
      }
      byNumber.set(part.partNumber, part);
    }

    let totalBytes = 0;
    for (let partNumber = 1; partNumber <= session.totalParts; partNumber++) {
      const part = byNumber.get(partNumber);
      if (!part) {
        return `missing part ${partNumber}`;
      }
      const expectedSize =
        partNumber < session.totalParts
          ? session.partSize
          : session.size - session.partSize * (session.totalParts - 1);
      if (part.size !== expectedSize) {
        return `part ${partNumber} size ${part.size} does not match expected ${expectedSize}`;
      }
      totalBytes += part.size;
    }

    if (totalBytes !== session.size) {
      return `total uploaded bytes ${totalBytes} does not match expected ${session.size}`;
    }

    return null;
  }

  async cancel(
    namespace: string,
    uploadId: string,
    loaded: { session: SharedUploadSession; raw: string },
  ): Promise<true | RegistryError> {
    if (loaded.session.repository !== namespace) {
      return errorResponse(404, "upload session not found");
    }
    await this.bestEffortAbort(loaded.session.objectKey, loaded.session.multipartUploadId);
    await this.bucket.delete(sharedUploadSessionKey(uploadId));
    return true;
  }
}
