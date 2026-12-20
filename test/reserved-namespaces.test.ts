import { describe, expect, test } from "vitest";
import { createExecutionContext, env, waitOnExecutionContext } from "cloudflare:test";
import worker, { Env } from "../index";
import v2Router from "../src/router";
import { EMPTY_SHA256_DIGEST } from "../src/registry/references";

const repositoryRoutes = [
  ["GET", "/manifests/latest"],
  ["HEAD", "/manifests/latest"],
  ["PUT", "/manifests/latest"],
  ["DELETE", "/manifests/latest"],
  ["GET", `/blobs/${EMPTY_SHA256_DIGEST}`],
  ["HEAD", `/blobs/${EMPTY_SHA256_DIGEST}`],
  ["DELETE", `/blobs/${EMPTY_SHA256_DIGEST}`],
  ["POST", "/blobs/uploads/"],
  ["POST", "/blobs/uploads/direct"],
  ["GET", "/blobs/uploads/upload-id"],
  ["PATCH", "/blobs/uploads/upload-id"],
  ["PUT", "/blobs/uploads/upload-id"],
  ["DELETE", "/blobs/uploads/upload-id"],
  ["GET", "/tags/list"],
  ["POST", "/gc"],
] as const;

// Throw on any storage/client access: rejection must happen before a handler
// reads storage, calls an upstream, parses an upload, or runs garbage collection.
const noHandlerEnv = new Proxy({} as Env, {
  get(_target, property) {
    throw new Error(`Reserved repository reached handler: ${String(property)}`);
  },
});

describe("reserved repository namespaces", () => {
  for (const repository of ["_blobs", "_uploads", "_reserved/nested", "_maintenance"]) {
    test.each(repositoryRoutes)(`${repository}: %s %s is rejected before handler access`, async (method, suffix) => {
      const response = await v2Router.handle(
        new Request(`https://registry.com/v2/${repository}${suffix}`, { method }),
        noHandlerEnv,
      );
      expect(response.status).toBe(400);
      expect(await response.json()).toEqual({ message: "repository name cannot use reserved '_' prefix" });
    });
  }

  for (const repository of ["_blobs", "_uploads/nested"]) {
    test.each([
      ["GET", "/tags"],
      ["POST", "/tags/latest/claim"],
      ["DELETE", "/tags/latest/claim"],
    ])(`maintenance ${repository}: %s %s is rejected before handler access`, async (method, suffix) => {
      const response = await v2Router.handle(
        new Request(`https://registry.com/v2/_maintenance/${repository}${suffix}`, { method }),
        noHandlerEnv,
      );
      expect(response.status).toBe(400);
    });
  }

  test("catalog, maintenance endpoints, and ordinary nested repositories still work", async () => {
    const repository = "namespace-check/nested";
    await (env as Env).REGISTRY.put(`${repository}/manifests/latest`, "{}", {
      sha256: await crypto.subtle.digest("SHA-256", new TextEncoder().encode("{}")),
    });
    for (const path of [
      "/v2/",
      "/v2/_catalog",
      "/v2/_maintenance/repositories",
      `/v2/_maintenance/${repository}/tags`,
      `/v2/${repository}/tags/list`,
      // Only the top-level namespace is reserved, not nested path components.
      "/v2/ordinary/_nested/tags/list",
    ]) {
      const ctx = createExecutionContext();
      const response = await worker.fetch(
        new Request(`https://registry.com${path}`, {
          headers: { Authorization: `Basic ${btoa("hello:world")}` },
        }),
        env as Env,
        ctx,
      );
      await waitOnExecutionContext(ctx);
      expect(response.status, path).toBe(200);
      if (path.endsWith(`${repository}/tags`)) {
        expect(await response.json()).toMatchObject({ tags: [{ reference: "latest" }] });
      }
      if (path.endsWith(`${repository}/tags/list`)) {
        expect(await response.json()).toMatchObject({ name: repository, tags: ["latest"] });
      }
    }
  });
});
