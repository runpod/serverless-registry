const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export const SMALL_BLOB_POINTER_MAX_BYTES = 64;
export const SHA256_DIGEST_PATTERN = /^sha256:[a-f0-9]{64}$/;
export const EMPTY_SHA256_DIGEST = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
export const SHARED_BLOB_FORMAT = "cas-v1";
export const SHARED_BLOBS_PREFIX = "_blobs";
export const SHARED_UPLOADS_PREFIX = "_uploads";

export function isInternalNamespace(namespace: string): boolean {
  return namespace.startsWith("_");
}

export function isValidSha256Digest(digest: string): boolean {
  return SHA256_DIGEST_PATTERN.test(digest);
}

export function sharedBlobKey(digest: string): string {
  if (!isValidSha256Digest(digest)) {
    throw new Error(`Invalid sha256 digest: ${digest}`);
  }
  const hex = digest.slice("sha256:".length);
  return `${SHARED_BLOBS_PREFIX}/sha256/${hex.slice(0, 2)}/${hex}`;
}

export function sharedUploadSessionKey(uploadId: string): string {
  return `${SHARED_UPLOADS_PREFIX}/${uploadId}`;
}

export function getCustomMetadataValue(
  object: { customMetadata?: Record<string, string> },
  name: string,
): string | undefined {
  const metadata = object.customMetadata;
  if (!metadata) return undefined;
  const target = name.toLowerCase();
  for (const [key, value] of Object.entries(metadata)) {
    if (key.toLowerCase() === target) return value;
  }
  return undefined;
}

export function isCasV1Object(object: { customMetadata?: Record<string, string> }): boolean {
  return getCustomMetadataValue(object, "registry-format") === SHARED_BLOB_FORMAT;
}

export function getCasV1TargetKey(
  object: { key: string; customMetadata?: Record<string, string> },
  digest?: string,
): string | undefined {
  if (!isCasV1Object(object)) return undefined;
  const resolvedDigest = digest && isValidSha256Digest(digest) ? digest : object.key.split("/").pop();
  if (!resolvedDigest || !isValidSha256Digest(resolvedDigest)) return undefined;
  return sharedBlobKey(resolvedDigest);
}

export function parseRegistryReference(value?: string): string | undefined {
  const reference = value?.trim();
  return reference && UUID_PATTERN.test(reference) ? reference : undefined;
}

export function getRegistryReferenceFromMetadata(object: {
  customMetadata?: Record<string, string>;
}): string | undefined {
  const metadata = object.customMetadata;
  if (!metadata) return undefined;

  for (const [key, value] of Object.entries(metadata)) {
    if (key.toLowerCase() !== "x-serverless-registry-reference") continue;
    return parseRegistryReference(value);
  }

  return undefined;
}

export async function getRegistryReference(
  registry: R2Bucket,
  object: R2Object,
): Promise<string | undefined> {
  if (isCasV1Object(object)) return undefined;
  const metadataReference = getRegistryReferenceFromMetadata(object);
  if (metadataReference) return metadataReference;
  if (object.size > SMALL_BLOB_POINTER_MAX_BYTES) return undefined;

  const body = await registry.get(object.key);
  if (!body) return undefined;
  return parseRegistryReference(new TextDecoder().decode(await body.arrayBuffer()));
}
