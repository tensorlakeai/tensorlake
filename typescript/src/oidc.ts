import { open } from "node:fs/promises";
import * as defaults from "./defaults.js";

export const DEFAULT_OIDC_AUDIENCE = "https://api.tensorlake.ai";
const REFRESH_MARGIN_MS = 60_000;
const DEFAULT_TIMEOUT_MS = 15_000;
const MAX_TOKEN_FILE_BYTES = 64 * 1024;
const MAX_ERROR_BODY_CHARS = 512;

export class OidcAuthError extends Error {
  readonly statusCode?: number;

  constructor(message: string, statusCode?: number) {
    super(message);
    this.name = "OidcAuthError";
    this.statusCode = statusCode;
  }
}

export interface OidcWorkloadToken {
  token: string;
  tokenType: "Bearer";
  expiresAt: string;
  expiresIn: number;
  organizationId: string;
  projectId: string;
  policyId: string;
  scope: "member" | "project:admin";
}

export interface AmbientOidcTokenOptions {
  /** Expected audience when requesting a token from GitHub Actions OIDC. */
  audience?: string;
  /** Path to a file containing an external OIDC JWT (e.g. Kubernetes SA token). */
  tokenFile?: string;
  /** Request timeout in milliseconds for ambient OIDC endpoints (default: 15000). */
  timeoutMs?: number;
}

export interface ExchangeOidcTokenOptions extends AmbientOidcTokenOptions {
  /** External OIDC JWT. When omitted, ambient runtime sources are checked. */
  token?: string;
  /** Target Tensorlake project ID (`project_...`). Defaults to `TENSORLAKE_PROJECT_ID`. */
  projectId?: string;
  /** Target OIDC trust policy ID (`oidc_pol_...`). Defaults to `TENSORLAKE_OIDC_POLICY_ID`. */
  policyId?: string;
  /** Tensorlake API base URL. Defaults to `TENSORLAKE_API_URL` or `https://api.tensorlake.ai`. */
  apiUrl?: string;
}

export interface OidcTokenManagerOptions extends AmbientOidcTokenOptions {
  projectId?: string;
  policyId?: string;
  apiUrl?: string;
  /** Optional custom callback returning a fresh external OIDC JWT. */
  tokenProvider?: () => string | Promise<string>;
}

function nonEmptyEnv(name: string): string | undefined {
  const value = process.env[name]?.trim();
  return value ? value : undefined;
}

export function isLocalhostUrl(rawUrl: string): boolean {
  try {
    const { hostname } = new URL(rawUrl);
    const bare =
      hostname.startsWith("[") && hostname.endsWith("]")
        ? hostname.slice(1, -1)
        : hostname;
    return bare === "localhost" || bare === "127.0.0.1" || bare === "::1";
  } catch {
    return false;
  }
}

function validateOidcHttpUrl(rawUrl: string, label: string): URL {
  let parsed: URL;
  try {
    parsed = new URL(rawUrl);
  } catch {
    throw new OidcAuthError(`Invalid ${label}`);
  }
  if (parsed.protocol === "https:") {
    return parsed;
  }
  if (parsed.protocol === "http:" && isLocalhostUrl(rawUrl)) {
    return parsed;
  }
  if (parsed.protocol === "http:") {
    throw new OidcAuthError(
      `${label} must use https:// (http:// is only permitted for localhost)`,
    );
  }
  throw new OidcAuthError(`${label} must use https://`);
}

function truncateErrorBody(body: string): string {
  const trimmed = body.trim();
  if (trimmed.length <= MAX_ERROR_BODY_CHARS) {
    return trimmed;
  }
  return `${trimmed.slice(0, MAX_ERROR_BODY_CHARS)}…`;
}

async function readTokenFile(filePath: string): Promise<string> {
  let buf: Buffer;
  let bytesRead: number;
  try {
    const fh = await open(filePath, "r");
    try {
      buf = Buffer.alloc(MAX_TOKEN_FILE_BYTES + 1);
      const res = await fh.read(buf, 0, MAX_TOKEN_FILE_BYTES + 1, 0);
      bytesRead = res.bytesRead;
    } finally {
      await fh.close();
    }
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    throw new OidcAuthError(
      `Failed to read OIDC token file ${filePath}: ${message}`,
    );
  }
  if (bytesRead > MAX_TOKEN_FILE_BYTES) {
    throw new OidcAuthError(
      `OIDC token file ${filePath} exceeds maximum allowed size of ${MAX_TOKEN_FILE_BYTES} bytes`,
    );
  }
  const trimmed = buf.subarray(0, bytesRead).toString("utf8").trim();
  if (!trimmed) {
    throw new OidcAuthError(`OIDC token file ${filePath} is empty`);
  }
  return trimmed;
}

async function fetchGithubActionsOidcToken(
  requestUrl: string,
  requestToken: string,
  audience: string,
  timeoutMs: number,
): Promise<string> {
  const url = validateOidcHttpUrl(requestUrl, "ACTIONS_ID_TOKEN_REQUEST_URL");
  url.searchParams.set("audience", audience);

  const response = await fetch(url.toString(), {
    method: "GET",
    redirect: "manual",
    headers: {
      Authorization: `Bearer ${requestToken}`,
      Accept: "application/json; api-version=2.0",
    },
    signal: AbortSignal.timeout(timeoutMs),
  });

  if (
    response.type === "opaqueredirect" ||
    (response.status >= 300 && response.status < 400)
  ) {
    throw new OidcAuthError(
      `GitHub Actions OIDC endpoint returned an unexpected redirect (HTTP ${response.status})`,
      response.status,
    );
  }

  const body = await response.text();
  if (!response.ok) {
    throw new OidcAuthError(
      `Failed to request GitHub Actions OIDC token (HTTP ${response.status}): ${truncateErrorBody(body)}`,
      response.status,
    );
  }

  let parsed: { value?: unknown };
  try {
    parsed = JSON.parse(body) as { value?: unknown };
  } catch {
    throw new OidcAuthError(
      "GitHub Actions OIDC endpoint returned invalid JSON",
    );
  }

  if (typeof parsed.value !== "string" || !parsed.value.trim()) {
    throw new OidcAuthError(
      "GitHub Actions OIDC endpoint returned an empty token",
    );
  }
  return parsed.value.trim();
}

/**
 * Resolve an external OIDC JWT from the ambient runtime environment.
 *
 * Lookup order:
 * 1. `options.tokenFile`
 * 2. `TENSORLAKE_OIDC_TOKEN`
 * 3. `TENSORLAKE_OIDC_TOKEN_FILE`
 * 4. `VERCEL_OIDC_TOKEN`
 * 5. GitHub Actions (`ACTIONS_ID_TOKEN_REQUEST_URL` + `ACTIONS_ID_TOKEN_REQUEST_TOKEN`)
 */
export async function getAmbientOidcToken(
  options?: AmbientOidcTokenOptions,
): Promise<string | undefined> {
  if (options?.tokenFile) {
    return readTokenFile(options.tokenFile);
  }

  const explicit = nonEmptyEnv("TENSORLAKE_OIDC_TOKEN");
  if (explicit) {
    return explicit;
  }

  const envFile = nonEmptyEnv("TENSORLAKE_OIDC_TOKEN_FILE");
  if (envFile) {
    return readTokenFile(envFile);
  }

  const vercelToken = nonEmptyEnv("VERCEL_OIDC_TOKEN");
  if (vercelToken) {
    return vercelToken;
  }

  const ghUrl = nonEmptyEnv("ACTIONS_ID_TOKEN_REQUEST_URL");
  const ghToken = nonEmptyEnv("ACTIONS_ID_TOKEN_REQUEST_TOKEN");
  if (ghUrl && ghToken) {
    const audience =
      options?.audience?.trim() ||
      nonEmptyEnv("TENSORLAKE_OIDC_AUDIENCE") ||
      DEFAULT_OIDC_AUDIENCE;
    return fetchGithubActionsOidcToken(
      ghUrl,
      ghToken,
      audience,
      options?.timeoutMs ?? DEFAULT_TIMEOUT_MS,
    );
  }

  return undefined;
}

/**
 * Exchange an external OIDC JWT at `POST /platform/v1/auth/oidc/token` for a
 * short-lived, project-scoped Tensorlake workload token (`tl_wt_*`).
 */
export async function exchangeOidcToken(
  options?: ExchangeOidcTokenOptions,
): Promise<OidcWorkloadToken> {
  const projectId = options?.projectId?.trim() || nonEmptyEnv("TENSORLAKE_PROJECT_ID");
  const policyId = options?.policyId?.trim() || nonEmptyEnv("TENSORLAKE_OIDC_POLICY_ID");
  if (!projectId && !policyId) {
    throw new OidcAuthError(
      "Either projectId (or TENSORLAKE_PROJECT_ID) or policyId " +
        "(or TENSORLAKE_OIDC_POLICY_ID) is required for OIDC token exchange.",
    );
  }

  const externalToken =
    options?.token?.trim() || (await getAmbientOidcToken(options));
  if (!externalToken) {
    throw new OidcAuthError(
      "No external OIDC token found. Pass `token`, set TENSORLAKE_OIDC_TOKEN or " +
        "TENSORLAKE_OIDC_TOKEN_FILE, or run on Vercel / GitHub Actions with OIDC enabled.",
    );
  }

  let apiUrl = options?.apiUrl ?? defaults.API_URL;
  while (apiUrl.endsWith("/")) {
    apiUrl = apiUrl.slice(0, -1);
  }
  const endpoint = `${apiUrl}/platform/v1/auth/oidc/token`;
  validateOidcHttpUrl(endpoint, "OIDC exchange API URL");
  const payload: Record<string, string> = { token: externalToken };
  if (projectId) payload.projectId = projectId;
  if (policyId) payload.policyId = policyId;

  const response = await fetch(endpoint, {
    method: "POST",
    redirect: "manual",
    headers: {
      "Content-Type": "application/json",
      Accept: "application/json",
    },
    body: JSON.stringify(payload),
    signal: AbortSignal.timeout(options?.timeoutMs ?? DEFAULT_TIMEOUT_MS),
  });

  if (
    response.type === "opaqueredirect" ||
    (response.status >= 300 && response.status < 400)
  ) {
    throw new OidcAuthError(
      `Tensorlake OIDC exchange endpoint returned an unexpected redirect (HTTP ${response.status})`,
      response.status,
    );
  }

  const rawBody = await response.text();
  if (!response.ok) {
    let message = truncateErrorBody(rawBody);
    try {
      const parsed = JSON.parse(rawBody) as {
        message?: unknown;
        error?: unknown;
      };
      if (typeof parsed.message === "string" && parsed.message.trim()) {
        message = parsed.message;
      } else if (typeof parsed.error === "string" && parsed.error.trim()) {
        message = parsed.error;
      }
    } catch {
      // keep truncated raw text fallback
    }
    throw new OidcAuthError(
      `OIDC token exchange failed (HTTP ${response.status}): ${message}`,
      response.status,
    );
  }

  const data = JSON.parse(rawBody) as Partial<OidcWorkloadToken>;
  if (
    typeof data.token !== "string" ||
    typeof data.expiresAt !== "string" ||
    typeof data.expiresIn !== "number" ||
    typeof data.organizationId !== "string" ||
    typeof data.projectId !== "string" ||
    typeof data.policyId !== "string" ||
    (data.scope !== "member" && data.scope !== "project:admin")
  ) {
    throw new OidcAuthError(
      "Tensorlake OIDC exchange endpoint returned an unexpected payload",
    );
  }

  return {
    token: data.token,
    tokenType: "Bearer",
    expiresAt: data.expiresAt,
    expiresIn: data.expiresIn,
    organizationId: data.organizationId,
    projectId: data.projectId,
    policyId: data.policyId,
    scope: data.scope,
  };
}

function computeRefreshAtMs(exchanged: OidcWorkloadToken, nowMs: number): number {
  const parsedExpiry = Date.parse(exchanged.expiresAt);
  const remainingFromIso = Number.isFinite(parsedExpiry)
    ? Math.max(0, parsedExpiry - nowMs)
    : exchanged.expiresIn * 1000;
  const effectiveMs = Math.min(remainingFromIso, exchanged.expiresIn * 1000);
  if (effectiveMs > REFRESH_MARGIN_MS) {
    return nowMs + (effectiveMs - REFRESH_MARGIN_MS);
  }
  return nowMs + Math.floor(effectiveMs / 2);
}

/**
 * Caches exchanged `tl_wt_*` workload tokens, coalesces concurrent refreshes,
 * and refreshes automatically before expiry.
 */
export class OidcTokenManager {
  private readonly options: OidcTokenManagerOptions;
  private cached?: { token: string; refreshAtMs: number };
  private inflight?: Promise<string>;

  constructor(options: OidcTokenManagerOptions = {}) {
    this.options = options;
  }

  async getToken(): Promise<string> {
    const now = Date.now();
    if (this.cached && now < this.cached.refreshAtMs) {
      return this.cached.token;
    }
    if (this.inflight) {
      return this.inflight;
    }

    const work = (async () => {
      const providedToken = this.options.tokenProvider
        ? await this.options.tokenProvider()
        : undefined;
      const exchanged = await exchangeOidcToken({
        token: providedToken,
        projectId: this.options.projectId,
        policyId: this.options.policyId,
        apiUrl: this.options.apiUrl,
        audience: this.options.audience,
        tokenFile: this.options.tokenFile,
        timeoutMs: this.options.timeoutMs,
      });
      this.cached = {
        token: exchanged.token,
        refreshAtMs: computeRefreshAtMs(exchanged, Date.now()),
      };
      return exchanged.token;
    })();

    this.inflight = work;
    try {
      return await work;
    } finally {
      this.inflight = undefined;
    }
  }
}

export function hasAmbientOidcEnv(projectId?: string): boolean {
  const hasTarget = Boolean(
    projectId?.trim() ||
      nonEmptyEnv("TENSORLAKE_PROJECT_ID") ||
      nonEmptyEnv("TENSORLAKE_OIDC_POLICY_ID"),
  );
  if (!hasTarget) {
    return false;
  }
  return Boolean(
    nonEmptyEnv("TENSORLAKE_OIDC_TOKEN") ||
      nonEmptyEnv("TENSORLAKE_OIDC_TOKEN_FILE") ||
      nonEmptyEnv("VERCEL_OIDC_TOKEN") ||
      (nonEmptyEnv("ACTIONS_ID_TOKEN_REQUEST_URL") &&
        nonEmptyEnv("ACTIONS_ID_TOKEN_REQUEST_TOKEN")),
  );
}

/**
 * Resolve an effective bearer token for async SDK entrypoints (`Sandbox.create`,
 * `Sandbox.connect`, etc.). Explicit `apiKey` / `TENSORLAKE_API_KEY` always
 * takes precedence over OIDC.
 */
export async function resolveBearerTokenForOptions(options?: {
  apiKey?: string;
  apiUrl?: string;
  projectId?: string;
  oidcToken?: string;
  oidcPolicyId?: string;
  oidcAudience?: string;
}): Promise<string | undefined> {
  const explicitKey = options?.apiKey?.trim() || nonEmptyEnv("TENSORLAKE_API_KEY");
  if (explicitKey) {
    return explicitKey;
  }

  const apiUrl = options?.apiUrl ?? defaults.API_URL;
  const explicitOidc = Boolean(
    options?.oidcToken?.trim() || options?.oidcPolicyId?.trim(),
  );
  if (explicitOidc) {
    const exchanged = await exchangeOidcToken({
      token: options?.oidcToken,
      projectId: options?.projectId,
      policyId: options?.oidcPolicyId,
      audience: options?.oidcAudience,
      apiUrl,
    });
    return exchanged.token;
  }

  if (!isLocalhostUrl(apiUrl) && hasAmbientOidcEnv(options?.projectId)) {
    const exchanged = await exchangeOidcToken({
      projectId: options?.projectId,
      audience: options?.oidcAudience,
      apiUrl,
    });
    return exchanged.token;
  }

  return undefined;
}
