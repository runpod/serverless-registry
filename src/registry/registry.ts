import { Env } from "../..";
import { InternalError } from "../errors";
import { errorString } from "../utils";
import z from "zod";
import { GarbageCollectionMode, GarbageCollectionResult } from "./garbage-collector";
import type { SharedDirectUploadBeginResponse } from "./shared-blob-store";

const HOSTNAME_PATTERN = /^(?=.{1,253}$)([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)*[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$/;

// A bare DNS hostname: no scheme, port, path, userinfo, wildcard or IP literal.
const realmHostname = z
  .string()
  .trim()
  .toLowerCase()
  .regex(HOSTNAME_PATTERN, "expected a bare hostname")
  .refine((host) => !/^[0-9.]+$/.test(host), "IP addresses are not allowed");

// Defines a registry and how it's configured
const registryConfiguration = z.object({
  registry: z.string().url(),
  password_env: z.string(),
  username: z.string(),
  // Extra hosts, besides the registry host, that may serve this registry's token realm
  // (for example "gitlab.com" for registry.gitlab.com). Credentials are only ever sent to these hosts.
  auth_realm_hosts: realmHostname.array().optional(),
});

export type RegistryConfiguration = z.infer<typeof registryConfiguration>;

export function registries(env: Env): RegistryConfiguration[] {
  if (env.REGISTRIES_JSON === undefined || env.REGISTRIES_JSON.length === 0) {
    return [];
  }

  try {
    const jsonObject = JSON.parse(env.REGISTRIES_JSON);
    return registryConfiguration.array().parse(jsonObject);
  } catch (err) {
    console.error("Error parsing registries JSON: " + errorString(err));
    return [];
  }
}

// Registry error contains an HTTP response that is returned by the underlying registry implementation
export type RegistryError = {
  response: Response;
};

// Response of manifestExists call
export type CheckManifestResponse =
  | {
      exists: true;
      size: number;
      digest: string;
      contentType: string;
    }
  | {
      exists: false;
    };

export type ListRepositoriesResponse = {
  repositories: string[];
  cursor?: string;
};

// Response layerExists call
export type CheckLayerResponse =
  | {
      exists: true;
      size: number;
      digest: string;
    }
  | {
      exists: false;
    };

// represents an upload transaction id
export type UploadId = string;

// upload object to use to continue an upload
export type UploadObject = {
  id: UploadId;
  location: string;
  // inclusive content range
  range: [number, number];

  minimumBytesPerChunk?: number;
  maximumBytesPerChunk?: number;
};

export type DirectUploadPart = {
  partNumber: number;
  size: number;
  start: number;
  end: number;
  uploadUrl: string;
  headers?: Record<string, string>;
};

export type DirectUploadInfo = {
  upload: UploadObject;
  uploadUrl?: string;
  expiresIn: number;
  headers?: Record<string, string>;
  parts?: DirectUploadPart[];
};

// response when you finish an upload
export type FinishedUploadObject = {
  digest: string;
  location: string;
};

// returned by getManifest when it successfully retrieves a manifest
export type GetManifestResponse = {
  stream: ReadableStream;
  digest: string;
  size: number;
  contentType: string;
};

// returned by getLayer when it successfully retrieves a layer
export type GetLayerResponse = {
  contentRange?: string;
  stream: ReadableStream;
  digest: string;
  size: number;
};

// returned by putManifest when it successfully uploads a manifest
export type PutManifestResponse = {
  digest: string;
  location: string;
};

export type DeleteManifestTagResponse =
  | { deleted: true }
  | { deleted: false; reason: "not_found" | "digest_mismatch" | "claim_mismatch" };

export type ManifestTagClaimResponse =
  | { claimed: true; token: string }
  | { claimed: false; reason: "not_found" | "digest_mismatch" | "already_claimed" };

// Registry interface to an implementation
export interface Registry {
  // All read operations supported by a registry

  // checks whether the manifest exists in the registry
  manifestExists(namespace: string, tag: string): Promise<CheckManifestResponse | RegistryError>;

  // listing repositories in the registry
  listRepositories(limit?: number, last?: string): Promise<ListRepositoriesResponse | RegistryError>;

  // gets the manifest by namespace + digest
  getManifest(namespace: string, digest: string): Promise<GetManifestResponse | RegistryError>;

  // checks that a layer exists
  layerExists(namespace: string, digest: string): Promise<CheckLayerResponse | RegistryError>;

  // get a layer stream from the registry
  getLayer(namespace: string, digest: string): Promise<GetLayerResponse | RegistryError>;

  // put manifest uploads a manifest into the registry
  putManifest(
    namespace: string,
    reference: string,
    readableStream: ReadableStream<any>,
    contentType: string,
  ): Promise<PutManifestResponse | RegistryError>;

  claimManifestTag(
    namespace: string,
    reference: string,
    expectedDigest: string,
  ): Promise<ManifestTagClaimResponse>;

  releaseManifestTagClaim(namespace: string, reference: string, token: string): Promise<boolean>;

  deleteManifestTag(
    namespace: string,
    reference: string,
    expectedDigest?: string,
    claimToken?: string,
  ): Promise<DeleteManifestTagResponse>;

  // starts a new upload
  startUpload(namespace: string): Promise<UploadObject | RegistryError>;

  // starts a new direct upload (pre-signed url)
  startDirectUpload(
    namespace: string,
    opts: { digest: string; size?: number },
  ): Promise<DirectUploadInfo | RegistryError>;

  // starts a shared content-addressed direct upload (trusted builder only)
  startSharedDirectUpload(
    namespace: string,
    opts: { digest: string; size: number },
  ): Promise<SharedDirectUploadBeginResponse | RegistryError>;

  // cancels an upload
  cancelUpload(namespace: string, uploadId: UploadId): Promise<true | RegistryError>;

  // gets an existing upload
  getUpload(namespace: string, uploadId: UploadId): Promise<UploadObject | RegistryError>;

  // does a monolithic upload. if it returns false it means that the registry doesn't
  // support it and the caller should try to fallback to chunked upload
  monolithicUpload(
    namespace: string,
    expectedSha: string,
    stream: ReadableStream,
    // For a more optimal upload
    size?: number,
  ): Promise<FinishedUploadObject | RegistryError | false>;

  // uploads a chunk
  uploadChunk(
    namespace: string,
    uploadId: string,
    location: string,
    stream: ReadableStream,
    // for a more optimal upload. Some clients might require it
    length?: number,
    range?: [number, number] | undefined,
  ): Promise<UploadObject | RegistryError>;

  // finishes an upload
  finishUpload(
    namespace: string,
    uploadId: string,
    location: string,
    expectedDigest: string,
    stream?: ReadableStream,
    length?: number,
    headers?: Headers,
  ): Promise<FinishedUploadObject | RegistryError>;

  garbageCollection(
    namespace: string,
    mode: GarbageCollectionMode,
    options?: { dryRun?: boolean; excludedReferences?: string[] },
  ): Promise<GarbageCollectionResult>;
}

export function wrapError(method: string, err: unknown): RegistryError {
  console.error(method, "error:", errorString(err));
  return {
    response: new InternalError(),
  };
}
