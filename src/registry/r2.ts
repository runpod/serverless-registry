import { Env } from "../..";
import { AwsClient } from "aws4fetch";
import jwt from "@tsndr/cloudflare-worker-jwt";
import {
  MINIMUM_CHUNK,
  MAXIMUM_CHUNK_UPLOAD_SIZE,
  MAXIMUM_CHUNK,
  getChunkBlob,
  getHelperR2Path,
  limit,
  split,
} from "../chunk";
import { InternalError, ManifestError, RangeError, ServerError } from "../errors";
import { SHA256_PREFIX_LEN, getSHA256, hexToDigest } from "../user";
import { jsonHeaders, readableToBlob, readerToBlob, wrap } from "../utils";
import { BlobUnknownError, ManifestUnknownError } from "../v2-errors";
import {
  CheckLayerResponse,
  CheckManifestResponse,
  DeleteManifestTagResponse,
  DirectUploadPart,
  DirectUploadInfo,
  FinishedUploadObject,
  GetLayerResponse,
  GetManifestResponse,
  ListRepositoriesResponse,
  ManifestTagClaimResponse,
  PutManifestResponse,
  Registry,
  RegistryError,
  UploadId,
  UploadObject,
  wrapError,
} from "./registry";
import { DEFAULT_GC_MINIMUM_OBJECT_AGE_MS, GarbageCollectionMode, GarbageCollector } from "./garbage-collector";
import { ManifestSchema, manifestSchema } from "../manifest";
import {
  getCasV1TargetKey,
  getRegistryReferenceFromMetadata,
  isCasV1Object,
  isInternalNamespace,
  parseRegistryReference,
  SMALL_BLOB_POINTER_MAX_BYTES,
} from "./references";
import { hasCapability } from "../auth";
import { AwsR2S3Client, r2S3ConfigFromEnv } from "./r2-s3";
import { SharedBlobStore, SharedDirectUploadBeginResponse } from "./shared-blob-store";

const DIRECT_SINGLE_PUT_LIMIT = 5 * 1024 * 1024 * 1024; // 5GiB
const DIRECT_MIN_PART_SIZE = 5 * 1024 * 1024; // 5MiB
const DIRECT_DEFAULT_PART_SIZE = 512 * 1024 * 1024; // 512MiB
const DIRECT_PARTS_HEADER = "x-registry-direct-parts";
const DIRECT_OBJECT_POLL_ATTEMPTS = 6;
const DIRECT_OBJECT_INITIAL_DELAY_MS = 200;
export const DELETION_CLAIM_MAX_AGE_MS = 15 * 60 * 1000;

export function deletionClaimIsActive(claim: R2Object, now = Date.now()): boolean {
  const configured = Number(claim.customMetadata?.expiresAt);
  const expiresAt = Number.isFinite(configured) ? configured : claim.uploaded.getTime() + DELETION_CLAIM_MAX_AGE_MS;
  return expiresAt > now;
}

async function resolveUuidPointerIfNeeded(
  env: Env,
  digest: string,
  obj: R2ObjectBody,
): Promise<{ stream: ReadableStream; size: number; digest: string }> {
  const metadataReference = getRegistryReferenceFromMetadata(obj);
  if (metadataReference) {
    const target = await env.REGISTRY.get(metadataReference);
    if (target) {
      try {
        await obj.body?.cancel();
      } catch {
        // body cancellation is best-effort
      }
      return { stream: target.body!, size: target.size, digest };
    }
  }

  if (obj.size > SMALL_BLOB_POINTER_MAX_BYTES) {
    return { stream: obj.body!, size: obj.size, digest };
  }

  const buf = await obj.arrayBuffer();
  const reference = parseRegistryReference(new TextDecoder().decode(buf));
  if (!reference) {
    return { stream: new Blob([buf]).stream(), size: buf.byteLength, digest };
  }

  const target = await env.REGISTRY.get(reference);
  if (!target) {
    return { stream: new Blob([buf]).stream(), size: buf.byteLength, digest };
  }

  return { stream: target.body!, size: target.size, digest };
}

export type Chunk =
  | {
      // Chunk that is less than 5GiB and respects the Chunk chain.
      // If you want to append to the chunk list see the following rules:
      // - If same size as last chunk, it's a normal multi-part-chunk.
      // - If not same size as last chunk, it's a multi-part-chunk-no-same-size.
      // - If less than 10MB, it's a small-chunk.
      type: "multi-part-chunk";
      uploadId: string;
      size: number;
    }
  | {
      // Chunk that is less than 5GiB, however it's the last chunk uploaded
      // but it's above 10MB. If you want to append from this, you have to also upload to a different object
      // so you can recover this chunk
      type: "multi-part-chunk-no-same-size";
      uploadId: string;
      r2Path: string;
      size: number;
    }
  | {
      // Small chunk that is less than 10MB
      type: "small-chunk";
      size: number;
      r2Path: string;
      uploadId: string;
    };

export type State = {
  parts: R2UploadedPart[];
  chunks: Chunk[];
  uploadId: string;
  registryUploadId: string;
  byteRange: number;
  name: string;
  direct?: {
    objectKey: string;
    expectedDigest: string;
    size?: number;
    multipart?: {
      uploadId: string;
      partSize: number;
      totalParts: number;
    };
  };
};

export function getRegistryUploadsPath(state: { registryUploadId: string; name: string }): string {
  return `${state.name}/uploads/${state.registryUploadId}`;
}

export async function getJWT(env: Env, state: { registryUploadId: string; name: string }): Promise<string | null> {
  const stateObject = await env.REGISTRY.get(getRegistryUploadsPath(state));
  if (stateObject === null) return null;
  try {
    const metadata = await stateObject.json<{ jwt?: string }>();
    if (!metadata) return null;
    if (!metadata.jwt || typeof metadata.jwt !== "string") {
      return null;
    }
    return metadata.jwt;
  } catch (e) {
    console.error("Error parsing metadata", e);
    return null;
  }
}

export async function encodeState(state: State, env: Env): Promise<{ jwt: string; hash: string }> {
  const jwtSignature = await jwt.sign(
    { ...state, exp: Math.floor(Date.now() / 1000) + 60 * 60 * 2 },
    // TODO: Remove JWT encoding and use something faster like just plain bas64
    "secret-doesnt-matter-anymore-we-are-using-jwt-for-encoding-state",
    {
      algorithm: "HS256",
    },
  );

  await env.REGISTRY.put(getRegistryUploadsPath(state), JSON.stringify({ jwt: jwtSignature }));
  return { jwt: jwtSignature, hash: await getSHA256(jwtSignature, "") };
}

export async function getUploadState(
  name: string,
  uploadId: string,
  env: Env,
  verifyHash: string | undefined,
): Promise<{ state: State; stateStr: string; hash: string } | RangeError | null> {
  const stateStr = await getJWT(env, { registryUploadId: uploadId, name: name });
  if (stateStr === null) {
    return null;
  }

  const stateStrHash = await getSHA256(stateStr, "");
  // We are skipping state jwt verifying as it doesn't make sense anymore, we are already verifying it's the latest by looking into R2 and comparing the hash.
  const stateObject = jwt.decode<State>(stateStr).payload;
  if (!stateObject) {
    console.error("Payload property is not in the JWT");
    throw new InternalError();
  }

  if (verifyHash !== undefined && stateStrHash !== verifyHash) {
    return new RangeError(stateStrHash, stateObject);
  }

  return { state: stateObject, stateStr: stateStr, hash: stateStrHash };
}

type PresignOptions = {
  method?: string;
  query?: Record<string, string>;
};

async function presignDirectUploadWithAwsClient(
  env: Env,
  key: string,
  expirationSeconds: number,
  options?: PresignOptions,
): Promise<string | null> {
  const accessKeyId = env.R2_SIGNING_ACCESS_KEY_ID;
  const secretAccessKey = env.R2_SIGNING_SECRET_ACCESS_KEY;
  const bucketName = env.R2_PRESIGN_BUCKET_NAME;
  const accountId = env.R2_PRESIGN_ACCOUNT_ID;
  if (!accessKeyId || !secretAccessKey || !bucketName || !accountId) {
    console.warn(
      "direct upload fallback requested but signing configuration is incomplete (need R2_SIGNING_ACCESS_KEY_ID, R2_SIGNING_SECRET_ACCESS_KEY, R2_PRESIGN_BUCKET_NAME, R2_PRESIGN_ACCOUNT_ID)",
    );
    return null;
  }

  const client = new AwsClient({
    accessKeyId,
    secretAccessKey,
    service: "s3",
    region: "auto",
  });

  const baseUrl = env.R2_PRESIGN_ENDPOINT ?? `https://${bucketName}.${accountId}.r2.cloudflarestorage.com`;
  const url = new URL(baseUrl);
  url.pathname = `/${key}`;
  url.searchParams.set("X-Amz-Expires", `${expirationSeconds}`);
  for (const [k, v] of Object.entries(options?.query ?? {})) {
    url.searchParams.set(k, v);
  }

  const signed = await client.sign(
    new Request(url, {
      method: options?.method ?? "PUT",
    }),
    {
      aws: {
        signQuery: true,
      },
    },
  );

  return signed.url;
}

type DirectPartPlan = {
  partNumber: number;
  start: number;
  end: number;
  size: number;
};

function planDirectMultipartParts(totalSize: number): DirectPartPlan[] {
  let targetSize = Math.min(DIRECT_DEFAULT_PART_SIZE, DIRECT_SINGLE_PUT_LIMIT);
  if (totalSize / targetSize > 10000) {
    targetSize = Math.ceil(totalSize / 10000);
  }
  targetSize = Math.max(targetSize, DIRECT_MIN_PART_SIZE);
  targetSize = Math.min(targetSize, DIRECT_SINGLE_PUT_LIMIT);

  const parts: DirectPartPlan[] = [];
  let offset = 0;
  let partNumber = 1;
  while (offset < totalSize) {
    const next = Math.min(offset + targetSize, totalSize);
    const size = next - offset;
    parts.push({
      partNumber,
      start: offset,
      end: next - 1,
      size,
    });
    offset = next;
    partNumber++;
  }

  return parts;
}

type DirectCompletedPart = {
  partNumber: number;
  etag: string;
};

function parseDirectPartsHeader(value: string | null): DirectCompletedPart[] | null {
  if (!value) return null;
  try {
    const decoded = JSON.parse(atob(value)) as unknown;
    if (!Array.isArray(decoded)) {
      return null;
    }
    const parts: DirectCompletedPart[] = [];
    for (const entry of decoded) {
      if (
        typeof entry === "object" &&
        entry !== null &&
        typeof entry.partNumber === "number" &&
        typeof entry.etag === "string"
      ) {
        parts.push({
          partNumber: entry.partNumber,
          etag: entry.etag,
        });
      }
    }
    return parts.length ? parts : null;
  } catch (err) {
    console.warn("failed to parse direct parts header", err);
    return null;
  }
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function waitForObjectHead(env: Env, key: string): Promise<R2Object | null> {
  let delay = DIRECT_OBJECT_INITIAL_DELAY_MS;
  for (let attempt = 0; attempt < DIRECT_OBJECT_POLL_ATTEMPTS; attempt++) {
    const obj = await env.REGISTRY.head(key);
    if (obj) {
      return obj;
    }
    await sleep(delay);
    delay = Math.min(delay * 2, DIRECT_OBJECT_INITIAL_DELAY_MS * 16);
  }
  return null;
}

export class R2Registry implements Registry {
  private gc: GarbageCollector;
  private sharedBlobs: SharedBlobStore;

  constructor(private env: Env) {
    const configuredMinimumAge = Number(this.env.GC_MINIMUM_OBJECT_AGE_MS);
    const minimumObjectAgeMs =
      Number.isFinite(configuredMinimumAge) && configuredMinimumAge >= 0
        ? configuredMinimumAge
        : DEFAULT_GC_MINIMUM_OBJECT_AGE_MS;
    this.gc = new GarbageCollector(this.env.REGISTRY, minimumObjectAgeMs);
    const s3Config = r2S3ConfigFromEnv(this.env);
    const s3Client = this.env.R2_S3_CLIENT ?? (s3Config ? new AwsR2S3Client(s3Config) : null);
    this.sharedBlobs = new SharedBlobStore(this.env.REGISTRY, s3Client);
  }

  private deletionClaimKey(name: string, reference: string): string {
    return `${name}/deletion-claims/${reference}`;
  }

  private async getDeletionClaim(name: string, reference: string): Promise<R2Object | null> {
    const claim = await this.env.REGISTRY.head(this.deletionClaimKey(name, reference));
    if (!claim || !deletionClaimIsActive(claim)) return null;
    return claim;
  }

  async manifestExists(name: string, reference: string): Promise<RegistryError | CheckManifestResponse> {
    if (!reference.startsWith("sha256:") && (await this.getDeletionClaim(name, reference))) {
      return { response: new Response("manifest tag is pending deletion", { status: 423 }) };
    }
    const [res, err] = await wrap(this.env.REGISTRY.head(`${name}/manifests/${reference}`));
    if (err) {
      return wrapError("manifestExists", err);
    }

    if (!res) {
      return {
        exists: false,
      };
    }

    if (res.checksums.sha256 === null) {
      return { response: new ServerError("invalid checksum from R2 backend") };
    }

    const checkManifestResponse = {
      exists: true,
      digest: hexToDigest(res.checksums.sha256!),
      contentType: res.httpMetadata!.contentType!,
      size: res.size,
    };

    return checkManifestResponse;
  }

  async listRepositories(limit?: number, last?: string): Promise<RegistryError | ListRepositoriesResponse> {
    // The idea in listRepositories is list all entries in the R2 bucket and map them to repositories.
    // We do this by taking advantage of the name format in the R2 bucket:
    // name format is:
    //   <path>/<'blobs' | 'manifests'>/<name>
    // This means we slice the last two items in the key and add them to our hash map.
    // At the end, we start skipping entries until we find another unique key, then we return that entry as startAfter.

    const options = {
      limit: limit ?? 1000,
      startAfter: last ?? undefined,
    };
    const repositories: Record<string, {}> = {};
    let totalRecords = 0;
    let lastSeen: string | undefined;
    const objectExistsInPath = (entry?: string) => {
      if (entry === undefined) return false;
      const parts = entry.split("/");
      const repository = parts.slice(0, parts.length - 2).join("/");
      return repository in repositories;
    };

    const repositoriesOrder: string[] = [];
    const addObjectPath = (object: R2Object) => {
      if (isInternalNamespace(object.key)) {
        lastSeen = object.key;
        return;
      }
      if (totalRecords >= options.limit && !objectExistsInPath(object.key)) {
        return;
      }

      // update lastSeen for cursoring purposes
      lastSeen = object.key;
      // don't add if seen before
      if (totalRecords >= options.limit) return;
      // skip either 'manifests' or 'blobs'
      // name format is:
      // <path>/<'blobs' | 'manifests'>/<name>
      const parts = object.key.split("/");
      const repository = parts.slice(0, parts.length - 2).join("/");
      if (!repository || isInternalNamespace(repository)) return;
      if (parts[parts.length - 2] === "blobs") return;

      if (repository in repositories) return;
      totalRecords++;
      repositories[repository] = {};
      repositoriesOrder.push(repository);
    };

    const r2Objects = await this.env.REGISTRY.list({
      limit: 50,
      startAfter: options.startAfter,
    });
    r2Objects.objects.forEach((path) => addObjectPath(path));
    let cursor = r2Objects.truncated ? r2Objects.cursor : undefined;
    while (cursor !== undefined && totalRecords < options.limit) {
      const next = await this.env.REGISTRY.list({
        limit: 50,
        cursor,
      });
      next.objects.forEach((path) => addObjectPath(path));
      if (next.truncated) {
        cursor = next.cursor;
      } else {
        cursor = undefined;
      }
    }

    while (cursor !== undefined && typeof lastSeen === "string" && objectExistsInPath(lastSeen)) {
      const nextList: R2Objects = await this.env.REGISTRY.list({
        limit: 50,
        cursor,
      });

      let found = false;
      // Search for the next object in the list
      for (const object of nextList.objects) {
        if (!objectExistsInPath(lastSeen)) {
          found = true;
          break;
        }

        lastSeen = object.key;
      }

      if (found) break;

      if (nextList.truncated) {
        // jump to the next list and try to find a
        // repository that hasn't been returned in this response
        cursor = nextList.cursor;
      } else {
        // we arrived to the end of the list, no more cursor
        cursor = undefined;
      }
    }

    return {
      repositories: repositoriesOrder,
      cursor: lastSeen,
    };
  }

  async verifyManifest(name: string, manifest: ManifestSchema) {
    if (manifest.schemaVersion === 2 && "manifests" in manifest) {
      for (const manifestElement of manifest.manifests) {
        const key = manifestElement.digest;
        const res = await this.env.REGISTRY.head(`${name}/manifests/${key}`);
        if (res === null) {
          console.error(`Manifest with digest ${key} doesn't exist`);
          return new ManifestError("BLOB_UNKNOWN", `unknown manifest ${key}`);
        }
      }

      return null;
    }

    const layers: string[] =
      manifest.schemaVersion === 1
        ? manifest.fsLayers.map((layer) => layer.blobSum)
        : [...manifest.layers.map((layer) => layer.digest), manifest.config.digest];
    for (const key of layers) {
      const res = await this.env.REGISTRY.head(`${name}/blobs/${key}`);
      if (res === null) {
        console.error(`Digest ${key} doesn't exist`);
        return new ManifestError("BLOB_UNKNOWN", `unknown blob ${key}`);
      }
    }

    return null;
  }

  async putManifest(
    namespace: string,
    reference: string,
    readableStream: ReadableStream<any>,
    contentType: string,
  ): Promise<PutManifestResponse | RegistryError> {
    const key = await this.gc.markForInsertion(namespace);
    try {
      return this.putManifestInner(namespace, reference, readableStream, contentType);
    } finally {
      // if this fails, at some point it will be expired
      await this.gc.cleanInsertion(namespace, key);
    }
  }

  async claimManifestTag(name: string, reference: string, expectedDigest: string): Promise<ManifestTagClaimResponse> {
    return this.gc.withGarbageCollectionLock(name, async () => {
      const claimKey = this.deletionClaimKey(name, reference);
      const existingClaim = await this.env.REGISTRY.head(claimKey);
      if (existingClaim && deletionClaimIsActive(existingClaim)) {
        return { claimed: false, reason: "already_claimed" };
      }
      if (existingClaim) await this.env.REGISTRY.delete(claimKey);

      const object = await this.env.REGISTRY.head(`${name}/manifests/${reference}`);
      if (!object) return { claimed: false, reason: "not_found" };
      if (!object.checksums.sha256) {
        throw new ServerError("manifest is missing its sha256 checksum");
      }
      if (hexToDigest(object.checksums.sha256) !== expectedDigest) {
        return { claimed: false, reason: "digest_mismatch" };
      }

      const token = crypto.randomUUID();
      await this.env.REGISTRY.put(claimKey, token, {
        customMetadata: {
          token,
          digest: expectedDigest,
          expiresAt: (Date.now() + DELETION_CLAIM_MAX_AGE_MS).toString(),
        },
      });
      return { claimed: true, token };
    });
  }

  async releaseManifestTagClaim(name: string, reference: string, token: string): Promise<boolean> {
    return this.gc.withGarbageCollectionLock(name, async () => {
      const claim = await this.getDeletionClaim(name, reference);
      if (!claim || claim.customMetadata?.token !== token) return false;
      await this.env.REGISTRY.delete(claim.key);
      return true;
    });
  }

  async deleteManifestTag(
    name: string,
    reference: string,
    expectedDigest?: string,
    claimToken?: string,
  ): Promise<DeleteManifestTagResponse> {
    return this.gc.withGarbageCollectionLock(name, async () => {
      const claim = await this.getDeletionClaim(name, reference);
      if (claim && (!claimToken || claim.customMetadata?.token !== claimToken)) {
        return { deleted: false, reason: "claim_mismatch" };
      }
      if (claimToken && !claim) return { deleted: false, reason: "claim_mismatch" };

      const object = await this.env.REGISTRY.head(`${name}/manifests/${reference}`);
      if (!object) {
        if (claim) {
          await this.env.REGISTRY.delete(claim.key);
          return { deleted: true };
        }
        return { deleted: false, reason: "not_found" };
      }
      if (!object.checksums.sha256) {
        throw new ServerError("manifest is missing its sha256 checksum");
      }

      const digest = hexToDigest(object.checksums.sha256);
      if (expectedDigest && digest !== expectedDigest) {
        return { deleted: false, reason: "digest_mismatch" };
      }
      if (claim && claim.customMetadata?.digest !== digest) {
        return { deleted: false, reason: "digest_mismatch" };
      }

      await this.env.REGISTRY.delete(claim ? [object.key, claim.key] : object.key);
      return { deleted: true };
    });
  }

  async putManifestInner(
    name: string,
    reference: string,
    readableStream: ReadableStream<any>,
    contentType: string,
  ): Promise<PutManifestResponse | RegistryError> {
    const gcMarker = await this.gc.getGCMarker(name);
    const env = this.env;
    const sha256 = new crypto.DigestStream("SHA-256");
    const reader = readableStream.getReader();
    const shaWriter = sha256.getWriter();
    const blob = await readableToBlob(reader, shaWriter);
    reader.releaseLock();
    shaWriter.close();
    const digest = await sha256.digest;
    const digestStr = hexToDigest(digest);

    if (reference.startsWith("sha256:") && reference !== digestStr) {
      return {
        response: new ManifestError(
          "DIGEST_INVALID",
          `provided digest ${reference} does not match content digest ${digestStr}`,
        ),
      };
    }

    const text = await blob.text();
    const manifestJSON = JSON.parse(text);
    const manifest = manifestSchema.parse(manifestJSON);
    if (reference !== digestStr && (await this.getDeletionClaim(name, reference))) {
      return { response: new ServerError("manifest tag is pending deletion", 409) };
    }
    const verifyManifestErr = await this.verifyManifest(name, manifest);
    if (verifyManifestErr !== null) return { response: verifyManifestErr };

    if (!(await this.gc.checkCanInsertData(name, gcMarker))) {
      console.error("Manifest can't be uploaded as there is/was a garbage collection going");
      return { response: new ServerError("garbage collection is on-going... check with registry administrator", 500) };
    }

    const putReference = async () => {
      // if the reference is the same as a digest, it's not necessary to insert
      if (reference === digestStr) return;
      return await env.REGISTRY.put(`${name}/manifests/${reference}`, text, {
        sha256: digest,
        httpMetadata: {
          contentType,
        },
      });
    };

    await Promise.all([
      putReference(),
      // this is the "main" manifest
      env.REGISTRY.put(`${name}/manifests/${digestStr}`, text, {
        sha256: digest,
        httpMetadata: {
          contentType,
        },
      }),
    ]);
    return {
      digest: hexToDigest(digest),
      location: `/v2/${name}/manifests/${reference}`,
    };
  }

  async getManifest(name: string, reference: string): Promise<RegistryError | GetManifestResponse> {
    if (!reference.startsWith("sha256:") && (await this.getDeletionClaim(name, reference))) {
      return { response: new Response("manifest tag is pending deletion", { status: 423 }) };
    }
    const [res, err] = await wrap(this.env.REGISTRY.get(`${name}/manifests/${reference}`));
    if (err) {
      return wrapError("getManifest", err);
    }

    if (!res) {
      return {
        response: new Response(JSON.stringify(ManifestUnknownError), { status: 404 }),
      };
    }

    return {
      stream: res.body!,
      digest: hexToDigest(res.checksums.sha256!),
      size: res.size,
      contentType: res.httpMetadata!.contentType!,
    };
  }

  async layerExists(name: string, tag: string): Promise<RegistryError | CheckLayerResponse> {
    const [res, err] = await wrap(this.env.REGISTRY.head(`${name}/blobs/${tag}`));
    if (err) {
      return wrapError("layerExists", err);
    }

    if (!res) {
      return {
        exists: false,
      };
    }

    if (isCasV1Object(res)) {
      const casKey = getCasV1TargetKey(res, tag);
      if (!casKey) {
        return { exists: false };
      }
      const [target, targetErr] = await wrap(this.env.REGISTRY.head(casKey));
      if (targetErr) {
        return wrapError("layerExists", targetErr);
      }
      if (!target || !isCasV1Object(target)) {
        return { exists: false };
      }
      return {
        digest: tag.startsWith("sha256:") ? tag : hexToDigest(target.checksums.sha256!),
        size: target.size,
        exists: true,
      };
    }

    return {
      digest: hexToDigest(res.checksums.sha256!),
      size: res.size,
      exists: true,
    };
  }

  async getLayer(name: string, digest: string): Promise<RegistryError | GetLayerResponse> {
    const [res, err] = await wrap(this.env.REGISTRY.get(`${name}/blobs/${digest}`));
    if (err) {
      return wrapError("getLayer", err);
    }

    if (!res) {
      return {
        response: new Response(JSON.stringify(BlobUnknownError), { status: 404 }),
      };
    }

    if (isCasV1Object(res)) {
      try {
        await res.body?.cancel();
      } catch {
        // body cancellation is best-effort
      }
      const casKey = getCasV1TargetKey(res, digest);
      if (!casKey) {
        return {
          response: new Response(JSON.stringify(BlobUnknownError), { status: 404 }),
        };
      }
      const [target, targetErr] = await wrap(this.env.REGISTRY.get(casKey));
      if (targetErr) {
        return wrapError("getLayer", targetErr);
      }
      if (!target || !isCasV1Object(target)) {
        return {
          response: new Response(JSON.stringify(BlobUnknownError), { status: 404 }),
        };
      }
      return {
        stream: target.body!,
        digest: digest.startsWith("sha256:") ? digest : hexToDigest(target.checksums.sha256!),
        size: target.size,
      };
    }

    const resolved = await resolveUuidPointerIfNeeded(this.env, digest, res);
    return {
      stream: resolved.stream,
      // if the request was by digest, keep that digest stable even if the underlying r2 object lacks checksums
      digest: digest.startsWith("sha256:") ? digest : hexToDigest(res.checksums.sha256!),
      size: resolved.size,
    };
  }

  async startUpload(namespace: string): Promise<RegistryError | UploadObject> {
    // Generate a unique ID for this upload
    const uuid = crypto.randomUUID();

    const upload = await this.env.REGISTRY.createMultipartUpload(uuid);
    const state = {
      uploadId: upload.uploadId,
      parts: [],
      registryUploadId: uuid,
      byteRange: 0,
      name: namespace,
      chunks: [],
    };
    const hashedJwtState = await encodeState(state, this.env);
    return {
      maximumBytesPerChunk: MAXIMUM_CHUNK_UPLOAD_SIZE,
      minimumBytesPerChunk: MINIMUM_CHUNK,
      id: uuid,
      location: `/v2/${namespace}/blobs/uploads/${uuid}?_stateHash=${hashedJwtState.hash}`,
      range: [0, 0],
    };
  }

  async startDirectUpload(
    namespace: string,
    opts: { digest: string; size?: number },
  ): Promise<DirectUploadInfo | RegistryError> {
    try {
      if (!opts.digest || !opts.digest.startsWith("sha256:")) {
        throw new Error("digest must be sha256");
      }
      const uploadId = crypto.randomUUID();
      const objectKey = `${namespace}/blobs/${opts.digest}`;
      const expirationSeconds = 24 * 60 * 60; // 24 hours

      const requiresMultipart = !!(opts.size && opts.size > DIRECT_DEFAULT_PART_SIZE);
      const bucket: R2Bucket & {
        createSignedUrl?: (options: {
          key: string;
          expiration: number;
          method?: string;
          headers?: Record<string, string>;
        }) => Promise<{ url: string; expiration?: number | Date; headers?: Record<string, string> }>;
      } = this.env.REGISTRY as any;

      const state: State = {
        parts: [],
        chunks: [],
        uploadId: "",
        registryUploadId: uploadId,
        byteRange: 0,
        name: namespace,
        direct: {
          objectKey,
          expectedDigest: opts.digest,
          size: opts.size,
        },
      };

      if (requiresMultipart) {
        const totalSize = opts.size!;
        const hasSigningConfig =
          !!this.env.R2_SIGNING_ACCESS_KEY_ID &&
          !!this.env.R2_SIGNING_SECRET_ACCESS_KEY &&
          !!this.env.R2_PRESIGN_BUCKET_NAME &&
          !!this.env.R2_PRESIGN_ACCOUNT_ID;
        if (!hasSigningConfig) {
          return {
            response: new Response(
              JSON.stringify({
                message:
                  "direct uploads over 5GiB require signing credentials (R2_SIGNING_ACCESS_KEY_ID, R2_SIGNING_SECRET_ACCESS_KEY, R2_PRESIGN_BUCKET_NAME, R2_PRESIGN_ACCOUNT_ID)",
              }),
              {
                status: 501,
                headers: { "Content-Type": "application/json" },
              },
            ),
          };
        }

        const multipart = await this.env.REGISTRY.createMultipartUpload(objectKey);
        state.uploadId = multipart.uploadId;
        state.direct!.multipart = {
          uploadId: multipart.uploadId,
          partSize: DIRECT_DEFAULT_PART_SIZE,
          totalParts: 0,
        };

        const partsPlan = planDirectMultipartParts(totalSize);
        if (partsPlan.length > 10000) {
          return {
            response: new Response(
              JSON.stringify({ message: "layer is too large for multipart (over 10,000 parts)" }),
              {
                status: 400,
                headers: { "Content-Type": "application/json" },
              },
            ),
          };
        }

        if (partsPlan.length > 0) {
          state.direct!.multipart.partSize = partsPlan[0].size;
        }

        const presignedParts: DirectUploadPart[] = [];
        for (const plan of partsPlan) {
          const url = await presignDirectUploadWithAwsClient(this.env, objectKey, expirationSeconds, {
            query: {
              uploadId: multipart.uploadId,
              partNumber: plan.partNumber.toString(),
            },
          });
          if (!url) {
            return {
              response: new Response(
                JSON.stringify({
                  message: "direct uploads require signing credentials in this environment",
                }),
                { status: 501, headers: { "Content-Type": "application/json" } },
              ),
            };
          }

          presignedParts.push({
            partNumber: plan.partNumber,
            size: plan.size,
            start: plan.start,
            end: plan.end,
            uploadUrl: url,
          });
        }

        state.direct!.multipart.totalParts = presignedParts.length;

        const hashedState = await encodeState(state, this.env);
        return {
          upload: {
            id: uploadId,
            location: `/v2/${namespace}/blobs/uploads/${uploadId}?_stateHash=${hashedState.hash}`,
            range: [0, 0],
          },
          expiresIn: expirationSeconds,
          parts: presignedParts,
        };
      }

      let uploadUrl: string | undefined;
      let signedHeaders: Record<string, string> | undefined;
      let expiresIn = expirationSeconds;
      if (bucket && typeof bucket.createSignedUrl === "function") {
        const signed = await bucket.createSignedUrl({
          key: objectKey,
          expiration: expirationSeconds,
          method: "PUT",
          headers: {
            "Content-Type": "application/octet-stream",
          },
        });
        if (signed && signed.url) {
          uploadUrl = signed.url;
          signedHeaders = signed.headers;
          if (typeof signed.expiration === "number") {
            expiresIn = signed.expiration;
          } else if (signed.expiration instanceof Date) {
            expiresIn = Math.max(1, Math.floor((signed.expiration.getTime() - Date.now()) / 1000));
          }
        }
      }

      if (!uploadUrl) {
        const fallbackUrl = await presignDirectUploadWithAwsClient(this.env, objectKey, expirationSeconds);
        if (!fallbackUrl) {
          return {
            response: new Response(
              JSON.stringify({ message: "direct uploads require signing credentials in this environment" }),
              {
                status: 501,
                headers: { "Content-Type": "application/json" },
              },
            ),
          };
        }
        uploadUrl = fallbackUrl;
      }

      const hashedState = await encodeState(state, this.env);
      return {
        upload: {
          id: uploadId,
          location: `/v2/${namespace}/blobs/uploads/${uploadId}?_stateHash=${hashedState.hash}`,
          range: [0, 0],
        },
        uploadUrl,
        headers: signedHeaders,
        expiresIn,
      };
    } catch (err) {
      return wrapError("startDirectUpload", err);
    }
  }

  async startSharedDirectUpload(
    namespace: string,
    opts: { digest: string; size: number },
  ): Promise<SharedDirectUploadBeginResponse | RegistryError> {
    try {
      return await this.sharedBlobs.begin(namespace, opts);
    } catch (err) {
      return wrapError("startSharedDirectUpload", err);
    }
  }

  async getUpload(namespace: string, uploadId: string): Promise<UploadObject | RegistryError> {
    const state = await getUploadState(namespace, uploadId, this.env, undefined);
    if (state === null) {
      return {
        response: new Response(null, { status: 404 }),
      };
    }
    // kind of unreachable, as RangeErrors are only thrown for invalid states
    if (state instanceof RangeError) {
      return { response: new InternalError() };
    }

    return {
      id: uploadId,
      maximumBytesPerChunk: MAXIMUM_CHUNK_UPLOAD_SIZE,
      minimumBytesPerChunk: MINIMUM_CHUNK,
      location: `/v2/${namespace}/blobs/uploads/${uploadId}?_stateHash=${state.hash}`,
      // Note that the HTTP Range header byte ranges are inclusive and that will be honored, even in non-standard use cases.
      range: [0, state.state.byteRange - 1],
    };
  }

  async uploadChunk(
    namespace: string,
    uploadId: string,
    location: string,
    stream: ReadableStream<any>,
    length?: number | undefined,
    range?: [number, number] | undefined,
  ): Promise<RegistryError | UploadObject> {
    const urlObject = new URL("https://r2-registry.com" + location);
    const stateHash = urlObject.searchParams.get("_stateHash");
    if (stateHash === null) {
      console.error("State hash is missing");
      return { response: new InternalError() };
    }

    const hashedState = await getUploadState(namespace, uploadId, this.env, stateHash);
    if (hashedState instanceof RangeError)
      return {
        response: hashedState,
      };

    const state = hashedState?.state;
    if (!state) {
      return { response: new InternalError() };
    }

    const [start, end] = range ?? [undefined, undefined];
    if (
      start !== undefined &&
      end !== undefined &&
      (state.byteRange !== +start || state.byteRange >= +end || +start >= +end)
    ) {
      return { response: new RangeError(stateHash, state) };
    }

    if (state.parts.length >= 10000) {
      console.error("We're trying to upload 1k parts");
      return { response: new InternalError() };
    }

    const upload = this.env.REGISTRY.resumeMultipartUpload(state.registryUploadId, state.uploadId);
    const uuid = state.registryUploadId;
    const env = this.env;

    // This function tries to handle the following cases:
    //  1. Normal case where all chunks are the same and they are all above 5MiB except the last one
    //  2. Case where the chunk is bigger than 5GiB, in that case it will try to split it
    //  3. Case where the chunk is less than the previous one and the previous one was already different
    //
    // The reason we have to do this is that we have to attend the rules of R2:
    // Limitations
    //    Object part sizes must be at least 5MiB but no larger than 5GiB. All parts except the last one must be the same size. The last part has no minimum size, but must be the same or smaller than the other parts.
    //    The maximum number of parts is 10,000.
    //    Most S3 clients conform to these expectations.
    const appendStreamKnownLength = async (stream: ReadableStream, size: number) => {
      // This is the normal code-path, hopefully by hinting with headers on the POST call all clients respect this
      if (
        (state.chunks.length === 0 ||
          (state.chunks[state.chunks.length - 1].size === size &&
            state.chunks[state.chunks.length - 1].type === "multi-part-chunk")) &&
        size <= MAXIMUM_CHUNK &&
        size >= MINIMUM_CHUNK
      ) {
        state.chunks.push({
          type: "multi-part-chunk",
          size,
          uploadId: uuid,
        });
        const part = await upload.uploadPart(state.parts.length + 1, stream);
        state.parts.push(part);
        return;
      }

      // This happens when maximum chunk's is surpassed, so we basically have to split this stream.
      // You can test very easy this branch of code by putting MAXIMUM_CHUNK == MINIMUM_CHUNK and docker pushing against the server.
      if (size > MAXIMUM_CHUNK) {
        for await (const [reader, chunkSize] of split(stream, size, MAXIMUM_CHUNK)) {
          await appendStreamKnownLength(reader, chunkSize);
        }

        return undefined;
      }

      const lastChunk = state.chunks.length ? state.chunks[state.chunks.length - 1] : undefined;
      // This is a bad scenario, we uploaded a chunk and we have to copy.
      if (
        env.PUSH_COMPATIBILITY_MODE === "full" &&
        lastChunk &&
        (lastChunk.type === "small-chunk" || lastChunk.type === "multi-part-chunk-no-same-size")
      ) {
        // nullability: getChunkStream for small-chunk always returns stream
        const chunkStream = (await getChunkBlob(env, lastChunk))!;
        // pop as we're going to override last part
        state.chunks.pop();
        state.parts.pop();
        const blob = await readerToBlob(stream);
        const streamCombined = new Blob([chunkStream, blob]);
        await appendStreamKnownLength(limit(streamCombined.stream(), size + lastChunk.size), size + lastChunk.size);
        return;
      }

      // Only allow this branch when the last pushed chunk is multi-part-chunk
      // as we will upload the part directly. This is a normal workflow if the client is a good citizen
      if (
        (lastChunk && lastChunk.size > size) ||
        (size < MINIMUM_CHUNK && (!lastChunk || lastChunk.type === "multi-part-chunk"))
      ) {
        const path = getHelperR2Path(uuid);
        state.chunks.push({
          type: size < MINIMUM_CHUNK ? "small-chunk" : "multi-part-chunk-no-same-size",
          size,
          uploadId: uuid,
          r2Path: path,
        });

        if (env.PUSH_COMPATIBILITY_MODE === "full") {
          const [stream1, stream2] = limit(stream, size).tee();
          const partTask = upload.uploadPart(state.parts.length + 1, stream1);
          // We can totally disable this, however we are risking that the client sends another small chunk.
          // Maybe instead we can throw range error
          const dateInOneHour = new Date();
          dateInOneHour.setTime(dateInOneHour.getTime() + 60 * 60 * 1000);
          const headers = {
            // https://www.rfc-editor.org/rfc/rfc1123 date format
            // Objects will typically be removed from a bucket within 24 hours of the x-amz-expiration value.
            "x-amz-expiration": dateInOneHour.toUTCString(),
          } as const;
          const r2RegistryObjectTask = env.REGISTRY.put(path, stream2, {
            httpMetadata: new Headers(headers),
            customMetadata: headers,
          });
          state.parts.push(await partTask);
          await r2RegistryObjectTask;
          return;
        }

        state.parts.push(await upload.uploadPart(state.parts.length + 1, stream));
        return;
      }

      // we know here that size >= MINIMUM_CHUNK and size >= lastChunk.size, this is just super inefficient, maybe in the future just throw RangeError here...
      if (env.PUSH_COMPATIBILITY_MODE === "full" && lastChunk && size >= lastChunk.size) {
        console.warn(
          "The client is being a bad citizen by trying to send a new chunk bigger than the chunk it sent. If this is giving problems disable this codepath altogether",
        );
        for await (const [chunk, chunkSize] of split(stream, size, lastChunk.size)) {
          await appendStreamKnownLength(chunk, chunkSize);
        }

        return undefined;
      }

      if (env.PUSH_COMPATIBILITY_MODE === "full") {
        throw new ServerError("unreachable", 500);
      }

      return new RangeError(stateHash, state);
    };

    if (length === undefined) {
      console.error("Length needs to be defined");
      return {
        response: new InternalError(),
      };
    }

    const res = await appendStreamKnownLength(stream, length);
    state.byteRange += length;
    if (res instanceof RangeError)
      return {
        response: res,
      };

    const hashedJwtState = await encodeState(state, env);
    return {
      id: uuid,
      range: [0, state.byteRange - 1],
      location: `/v2/${namespace}/blobs/uploads/${uuid}?_stateHash=${hashedJwtState.hash}`,
    };
  }

  async finishUpload(
    namespace: string,
    uploadId: string,
    location: string,
    expectedSha: string,
    stream?: ReadableStream<any> | undefined,
    length?: number | undefined,
    headers?: Headers,
  ): Promise<RegistryError | FinishedUploadObject> {
    const urlObject = new URL("https://r2-registry.com" + location);
    const stateHash = urlObject.searchParams.get("_stateHash");

    const hashedState = await getUploadState(namespace, uploadId, this.env, stateHash ?? undefined);
    if (hashedState === null) {
      const sharedSession = await this.sharedBlobs.loadSession(uploadId);
      if (sharedSession) {
        if (this.env.SHARED_BLOBS_ENABLED !== "true") {
          return {
            response: new Response(JSON.stringify({ message: "shared blob uploads are not enabled" }), {
              status: 501,
              headers: jsonHeaders(),
            }),
          };
        }
        if (!hasCapability(this.env.AUTH_PAYLOAD, "push")) {
          return {
            response: new Response(JSON.stringify({ message: "shared blob uploads require push capability" }), {
              status: 403,
              headers: jsonHeaders(),
            }),
          };
        }
        try {
          return await this.sharedBlobs.finish(namespace, sharedSession, stateHash, expectedSha);
        } catch (err) {
          return wrapError("finishUpload.shared", err);
        }
      }
    }

    if (stateHash === null) {
      return { response: new InternalError() };
    }

    if (hashedState instanceof RangeError) {
      return {
        response: hashedState,
      };
    }
    if (hashedState === null || !hashedState.state) {
      return { response: new Response(null, { status: 404 }) };
    }
    const state = hashedState.state;

    if (state.direct) {
      if (state.direct.expectedDigest !== expectedSha) {
        return {
          response: new RangeError(stateHash, state),
        };
      }

      if (state.direct.multipart) {
        const partsHeader = parseDirectPartsHeader(headers?.get(DIRECT_PARTS_HEADER) ?? null);
        if (!partsHeader || partsHeader.length === 0 || partsHeader.length !== state.direct.multipart.totalParts) {
          return {
            response: new Response(
              JSON.stringify({ message: "direct multipart uploads require complete part metadata" }),
              { status: 400, headers: jsonHeaders() },
            ),
          };
        }

        const upload = this.env.REGISTRY.resumeMultipartUpload(state.direct.objectKey, state.direct.multipart.uploadId);
        await upload.complete(
          partsHeader.map((part) => ({
            partNumber: part.partNumber,
            etag: part.etag,
          })),
        );
      }

      const finalHead = await waitForObjectHead(this.env, state.direct.objectKey);
      if (!finalHead || !finalHead.checksums.sha256) {
        console.warn("direct finalize: missing checksum metadata, trusting client digest", state.direct.objectKey);
      } else if (hexToDigest(finalHead.checksums.sha256) !== expectedSha) {
        return {
          response: new RangeError(stateHash, state),
        };
      }

      await this.env.REGISTRY.delete(getRegistryUploadsPath(state));
      return {
        digest: expectedSha,
        location: `/v2/${namespace}/blobs/${expectedSha}`,
      };
    }

    const uuid = state.registryUploadId;
    if (state.parts.length === 0) {
      if (!stream) {
        console.error("There has been an upload with zero parts and the body is null");
        return {
          response: new InternalError(),
        };
      }

      if (length && length > MAXIMUM_CHUNK) {
        console.error("Surpasses MAXIMUM_CHUNK");
        return {
          response: new InternalError(),
        };
      }

      await this.env.REGISTRY.put(`${namespace}/blobs/${expectedSha}`, stream, {
        sha256: (expectedSha as string).slice(SHA256_PREFIX_LEN),
      });
    } else {
      const upload = this.env.REGISTRY.resumeMultipartUpload(uuid, state.uploadId);
      // TODO: Handle one last buffer here
      await upload.complete(state.parts);
      const obj = await this.env.REGISTRY.get(uuid);
      const put = this.env.REGISTRY.put(`${namespace}/blobs/${expectedSha}`, obj!.body, {
        sha256: (expectedSha as string).slice(SHA256_PREFIX_LEN),
      });

      await put;
      await this.env.REGISTRY.delete(uuid);
    }

    await this.env.REGISTRY.delete(getRegistryUploadsPath(state));

    return {
      digest: expectedSha,
      location: `/v2/${namespace}/blobs/${expectedSha}`,
    };
  }

  async cancelUpload(name: string, uploadId: UploadId): Promise<true | RegistryError> {
    const hashedState = await getUploadState(name, uploadId, this.env, undefined);
    if (hashedState === null) {
      const sharedSession = await this.sharedBlobs.loadSession(uploadId);
      if (sharedSession) {
        if (!hasCapability(this.env.AUTH_PAYLOAD, "push")) {
          return {
            response: new Response(JSON.stringify({ message: "shared blob uploads require push capability" }), {
              status: 403,
              headers: jsonHeaders(),
            }),
          };
        }
        try {
          return await this.sharedBlobs.cancel(name, uploadId, sharedSession);
        } catch (err) {
          return wrapError("cancelUpload.shared", err);
        }
      }
    }

    if (hashedState instanceof RangeError) {
      return { response: new InternalError() };
    }
    if (hashedState === null || !hashedState.state) {
      return { response: new Response(null, { status: 404 }) };
    }
    const state = hashedState.state;

    if (state.direct && state.direct.multipart) {
      const upload = this.env.REGISTRY.resumeMultipartUpload(state.direct.objectKey, state.direct.multipart.uploadId);
      await upload.abort();
    } else if (state.uploadId) {
      const upload = this.env.REGISTRY.resumeMultipartUpload(state.registryUploadId, state.uploadId);
      await upload.abort();
    }
    return true;
  }

  async monolithicUpload(
    namespace: string,
    sha256: string,
    stream: ReadableStream,
    size?: number,
  ): Promise<FinishedUploadObject | RegistryError | false> {
    if (!size) {
      const blob = await readableToBlob(stream.getReader());
      stream = blob.stream();
      size = blob.size;
    }

    if (size > MAXIMUM_CHUNK) {
      return false;
    }

    await this.env.REGISTRY.put(`${namespace}/blobs/${sha256}`, stream, {
      sha256: (sha256 as string).slice(SHA256_PREFIX_LEN),
    });
    return {
      digest: sha256,
      location: `/v2/${namespace}/blobs/${sha256}`,
    };
  }

  async garbageCollection(
    namespace: string,
    mode: GarbageCollectionMode,
    options?: { dryRun?: boolean; excludedReferences?: string[] },
  ) {
    return this.gc.collect({ name: namespace, mode, ...options });
  }
}
