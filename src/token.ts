import { decode } from "@cfworker/base64url";
import jwt from "@tsndr/cloudflare-worker-jwt";
import {
  RegistryTokenCapability,
  RegistryAuthProtocolTokenPayload,
  stripUsernamePasswordFromHeader,
  Authenticator,
} from "./auth";
import v2Router, { rejectInternalRepository } from "./router";

export function importKeyFromBase64(key: string): string {
  // Decodes the base64 value and performs unicode normalization.
  return decode(key);
}

export async function newRegistryTokens(jwtPublicKey: string): Promise<RegistryTokens> {
  return new RegistryTokens(importKeyFromBase64(jwtPublicKey));
}

export class RegistryTokens implements Authenticator {
  private jwtPublicKey: string;
  authmode: string;

  constructor(jwtPublicKey: string) {
    this.authmode = "RegistryTokens";
    this.jwtPublicKey = jwtPublicKey;
  }

  /**
   * Very util function that showcases how do we generate private and public keys
   *
   * @example
   *    // Sample usage:
   *    try {
   *      const [privateKey, publicKey] = await RegistryTokens.createPrivateAndPublicKey();
   *      const registryTokens = await newRegistryTokens(publicKey);
   *      const token = await registryTokens.createToken("some-account-id", ["pull", "push"], 30, privateKey, "https://hello.com");
   *      const result = await registryTokens.verifyToken(request, token);
   *      console.log(JSON.stringify(result));
   *    } catch (err) {
   *      console.log("Error generating keys:", err.message);
   *    }
   */
  static async createPrivateAndPublicKey(): Promise<[string, string]> {
    const key = (await crypto.subtle.generateKey({ name: "ECDSA", namedCurve: "P-256" }, true, [
      "sign",
      "verify",
    ])) as CryptoKeyPair;
    const exportedPrivateKey = btoa(JSON.stringify(await crypto.subtle.exportKey("jwk", key.privateKey)));
    const exportedPublicKey = btoa(JSON.stringify(await crypto.subtle.exportKey("jwk", key.publicKey)));
    return [exportedPrivateKey, exportedPublicKey];
  }

  async createToken(
    accountID: string,
    caps: RegistryTokenCapability[],
    expirationMinutes: number,
    privateKeyString: string,
    registryUrl: string,
  ): Promise<string> {
    const privateKey = importKeyFromBase64(privateKeyString);
    // password is the signed JWT from the tokenPayload. Clients would treat this as an opaque identifier
    const tokenPayload: RegistryAuthProtocolTokenPayload = {
      username: "v0",
      account_id: accountID,
      capabilities: caps,
      exp: Math.floor(Date.now() / 1000) + 60 * expirationMinutes,
      aud: registryUrl,
    };

    const token = await jwt.sign(tokenPayload, privateKey, {
      algorithm: "RS256",
    });

    return token;
  }

  static checkIfRegistryBasePath(request: Request): boolean {
    const pathname = new URL(request.url).pathname;
    return pathname === "/" || pathname === "/v2/";
  }

  static checkIfGarbageCollectionPath(request: Request): boolean {
    return new URL(request.url).pathname.endsWith("/gc");
  }

  static checkIfMaintenancePath(request: Request): boolean {
    return new URL(request.url).pathname.startsWith("/v2/_maintenance/");
  }

  static checkIfUploadCancelPath(request: Request): boolean {
    return /^\/v2\/.+\/blobs\/uploads\/[^/]+$/.test(new URL(request.url).pathname);
  }

  async verifyToken(
    request: Request,
    token: string,
  ): Promise<{
    verified: boolean;
    payload: RegistryAuthProtocolTokenPayload | null;
  }> {
    try {
      // first verify the JWT
      if (!(await jwt.verify(token, this.jwtPublicKey, { algorithm: "RS256" }))) {
        console.warn("verifyToken: jwt.verify() failed");
        return { verified: false, payload: null };
      }

      // the JWT signature is valid, decode it now
      const decoded = jwt.decode(token);
      const payload = decoded.payload as RegistryAuthProtocolTokenPayload;
      return RegistryTokens.verifyPayload(request, payload);
    } catch (error) {
      // If the verification fails (e.g., due to token expiration or signature mismatch),
      // jwt.verify() will throw an error which we can catch here.

      // We could throw this error further up to allow more specific error handling,
      // or simply return {verified: false, payload: null  }to indicate token verification failure.
      console.warn(`verifyToken: ${(error as Error).message}`);
      return { verified: false, payload: null };
    }
  }

  static verifyPayload(request: Request, payload: RegistryAuthProtocolTokenPayload) {
    // Check if token has expired
    const now = Math.floor(Date.now() / 1000);
    if (payload.exp && now >= payload.exp) {
      // The token has expired
      console.warn(`verifyV0Token: failed jwt verification: the token has expired`);
      return { verified: false, payload: null };
    }
    // ensure capabilities are satisfied
    switch (request.method) {
      // PULL or PUSH methods
      case "HEAD":
        // HEAD requests can be used by pushers like docker
        // accept either pull or push, since clients may HEAD before deciding which flow to use
        if (!payload.capabilities.includes("pull") && !payload.capabilities.includes("push")) {
          console.warn(
            `verifyToken: failed jwt verification: missing any capability for HEAD request in ${request.url}`,
          );
          return { verified: false, payload: null };
        }
        if (!checkHasPermissionToImage(payload, request)) {
          console.warn(
            `verifyToken: failed jwt verification: image name ${payload?.imageName} does not match the token's image name in ${request.url}`,
          );
          return { verified: false, payload: null };
        }
        break;
      // PULL method
      case "GET": {
        const isRegistryBasePath = RegistryTokens.checkIfRegistryBasePath(request);
        if (isRegistryBasePath && payload.capabilities.length === 0) {
          console.warn(
            "verifyToken: failed jwt verification: missing any capabilities for GET request to registry base path",
          );
          return { verified: false, payload: null };
        }

        if (isRegistryBasePath) {
          return { verified: true, payload };
        }

        if (!payload.capabilities.includes("pull")) {
          console.warn(
            `verifyToken: failed jwt verification: missing "pull" capability for ${request.method} HTTP method in ${request.url}`,
          );
          return { verified: false, payload: null };
        }
        if (RegistryTokens.checkIfMaintenancePath(request) && !payload.capabilities.includes("delete")) {
          console.warn(
            `verifyToken: failed jwt verification: missing "delete" capability for maintenance path in ${request.url}`,
          );
          return { verified: false, payload: null };
        }
        if (!checkHasPermissionToImage(payload, request)) {
          console.warn(
            `verifyToken: failed jwt verification: image name ${payload?.imageName} does not match the token's image name in ${request.url}`,
          );
          return { verified: false, payload: null };
        }
        break;
      }

      // PUSH methods
      case "POST":
        if (RegistryTokens.checkIfMaintenancePath(request)) {
          if (!payload.capabilities.includes("pull") || !payload.capabilities.includes("delete")) {
            console.warn(`verifyToken: failed jwt verification: missing maintenance capability in ${request.url}`);
            return { verified: false, payload: null };
          }
        } else if (RegistryTokens.checkIfGarbageCollectionPath(request)) {
          if (!payload.capabilities.includes("delete")) {
            console.warn(
              `verifyToken: failed jwt verification: missing "delete" capability for ${request.method} HTTP method in ${request.url}`,
            );
            return { verified: false, payload: null };
          }
        } else if (!payload.capabilities.includes("push")) {
          console.warn(
            `verifyToken: failed jwt verification: missing "push" capability for ${request.method} HTTP method`,
          );
          return { verified: false, payload: null };
        }
        if (!checkHasPermissionToImage(payload, request)) {
          console.warn(
            `verifyToken: failed jwt verification: image name ${payload?.imageName} does not match the token's image name in ${request.url}`,
          );
          return { verified: false, payload: null };
        }
        break;
      case "PUT":
      case "PATCH":
        if (!payload.capabilities.includes("push")) {
          console.warn(
            `verifyToken: failed jwt verification: missing "push" capability for ${request.method} HTTP method`,
          );
          return { verified: false, payload: null };
        }
        if (!checkHasPermissionToImage(payload, request)) {
          console.warn(
            `verifyToken: failed jwt verification: image name ${payload?.imageName} does not match the token's image name in ${request.url}`,
          );
          return { verified: false, payload: null };
        }
        break;
      // DELETE is a destructive operation, it requires an explicit "delete" capability,
      // except cancelling an in-progress upload session which also permits "push".
      case "DELETE":
        if (RegistryTokens.checkIfUploadCancelPath(request)) {
          if (!payload.capabilities.includes("delete") && !payload.capabilities.includes("push")) {
            console.warn(
              `verifyToken: failed jwt verification: missing "push" or "delete" capability for DELETE upload cancel in ${request.url}`,
            );
            return { verified: false, payload: null };
          }
        } else if (!payload.capabilities.includes("delete")) {
          console.warn(
            `verifyToken: failed jwt verification: missing "delete" capability for ${request.method} HTTP method in ${request.url}`,
          );
          return { verified: false, payload: null };
        }
        if (!checkHasPermissionToImage(payload, request)) {
          console.warn(
            `verifyToken: failed jwt verification: image name ${payload?.imageName} does not match the token's image name in ${request.url}`,
          );
          return { verified: false, payload: null };
        }
        break;
      default:
        return { verified: false, payload: null };
    }
    return { verified: true, payload };
  }

  async checkCredentials(request: Request): Promise<{
    verified: boolean;
    payload: RegistryAuthProtocolTokenPayload | null;
  }> {
    const res = stripUsernamePasswordFromHeader(request);
    if ("verified" in res) {
      return res;
    }
    const [, password] = res;
    return this.verifyToken(request, password);
  }
}

/**
 * Returns the repository name the v2 router will dispatch this request to, or
 * undefined when the matching route has no repository (or nothing matches).
 *
 * Walks v2Router's own route table with the same rules itty-router uses (method
 * or ALL, first endpoint match wins, regex against the raw pathname), so method,
 * route precedence and the greedy :name+ capture can't drift from real dispatch.
 * Namespace guards reject internal names but continue routing ordinary names;
 * their broad captures do not identify the endpoint's repository.
 */
const routedRepositoryName = (request: Request): string | undefined => {
  const { pathname } = new URL(request.url);
  for (const [method, pattern, handlers] of v2Router.routes) {
    if (handlers.every((handler) => handler === rejectInternalRepository)) continue;
    if (method !== request.method && method !== "ALL") continue;
    const match = pathname.match(pattern);
    if (match) return match.groups?.name;
  }
  return undefined;
};

/**
 * Checks that an image-scoped token only reaches its own repository.
 *
 * Authentication runs before routing, so req.params.name isn't available yet;
 * the routed name is resolved from the route table instead and must equal
 * payload.imageName exactly. Tokens without imageName are not image-scoped.
 */
const checkHasPermissionToImage = (payload: RegistryAuthProtocolTokenPayload, request: Request) => {
  if (!payload?.imageName) return true;
  return routedRepositoryName(request) === payload.imageName;
};
