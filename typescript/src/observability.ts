import * as defaults from "./defaults.js";
import { SandboxError } from "./errors.js";
import type { Traced } from "./traced.js";
import {
  callNative,
  loadNativeSandboxBinding,
  type NativeAttachShellCommandOptions,
  type NativeHostedProxyEnvOptions,
  type NativeMintBootstrapTokenOptions,
  type NativeMintProxyTokenOptions,
  type NativeObservabilityClient,
  type TracedJson,
} from "./native-sandbox.js";
import { releaseNativeHandle } from "./native-worker-client.js";

export const DEFAULT_OBSD_INSTALLER_URL = "https://get.tensorlake.ai/obsd.sh";
export const DEFAULT_OBSD_VERSION = "latest";
export const DEFAULT_OBSD_PROVIDER = "generic_vm";

export interface HostedProxyEnv {
  HTTP_PROXY: string;
  HTTPS_PROXY: string;
  http_proxy: string;
  https_proxy: string;
}

export interface BootstrapCredentials {
  org_id: string;
  project_id: string;
  sandbox_id: string;
  provider: string;
  template_id: string;
  bootstrap_token: string;
  bootstrap_expires_at: number;
  proxy_token?: string | null;
  proxy_expires_at?: number | null;
  ingest_endpoint?: string | null;
  gateway_url?: string | null;
  proxy_env?: HostedProxyEnv | null;
}

export interface ObservabilityClientOptions {
  apiUrl?: string;
  apiKey?: string;
  /**
   * Tensorlake Cloud namespace (defaults to `TENSORLAKE_NAMESPACE` / `INDEXIFY_NAMESPACE`
   * / `"default"`). Pass `""` when targeting a standalone self-hosted `obsd-server` (`/v1/...`).
   */
  namespace?: string;
  organizationId?: string;
  projectId?: string;
  requestTimeout?: number;
  timeoutMs?: number;
}

export interface CreateBootstrapTokenOptions {
  sandboxId?: string;
  provider?: string;
  templateId?: string;
  ttlS?: number;
  maxTtlS?: number;
  includeProxyToken?: boolean;
  proxyTtlS?: number;
  orgId?: string;
  projectId?: string;
}

export interface AttachOptions extends CreateBootstrapTokenOptions {
  sandboxId: string;
  ingestEndpoint?: string;
  version?: string;
  installerUrl?: string;
  tags?: Record<string, string>;
}

export interface AttachResult<T = unknown> {
  credentials: Traced<BootstrapCredentials>;
  command: string;
  execResult: T;
}

export interface MintBootstrapTokenOptions {
  seedKey?: string;
  sandboxId?: string;
  provider?: string;
  templateId?: string;
  ttlS?: number;
  maxTtlS?: number;
  nowUnix?: number;
}

export interface MintProxyTokenOptions {
  seedKey?: string;
  sandboxId?: string;
  ttlS?: number;
  nowUnix?: number;
}

export interface BuildHostedProxyEnvOptions {
  gatewayUrl: string;
  token?: string;
  seedKey?: string;
  sandboxId?: string;
  ttlS?: number;
}

export interface BuildAttachShellCommandOptions {
  endpoint: string;
  bootstrapToken: string;
  sandboxId: string;
  provider?: string;
  templateId?: string;
  version?: string;
  installerUrl?: string;
  tags?: Record<string, string>;
}

export interface AttachWithSeedKeyOptions {
  endpoint: string;
  sandboxId: string;
  provider?: string;
  templateId?: string;
  seedKey?: string;
  ttlS?: number;
  maxTtlS?: number;
  version?: string;
  installerUrl?: string;
  tags?: Record<string, string>;
}

export interface ListAlertsOptions {
  sandboxId?: string;
  severity?: string;
  format?: string;
  limit?: number;
}

export interface ListResponsesOptions {
  sandboxId?: string;
  limit?: number;
}

export interface SearchFlowsOptions {
  domain?: string;
  ip?: string;
  ja4?: string;
}

export interface CreateSigningKeyOptions {
  name?: string;
  kid?: string;
  pubkeyB64?: string;
  orgId?: string;
  projectId?: string;
}

export interface CreateProxyKeyOptions {
  name?: string;
  ttlS?: number;
  orgId?: string;
  projectId?: string;
}

export interface BandwidthUsageOptions {
  sandboxId?: string;
  from?: number;
  to?: number;
  groupBy?: string;
}

export interface ListAuditLogsOptions {
  action?: string;
  actor?: string;
  limit?: number;
}

function attachTraceId<T extends object>(value: T, traceId: string): Traced<T> {
  return Object.assign(value, { traceId }) as Traced<T>;
}

function parseTracedJson<T extends object = Record<string, unknown>>(
  traced: TracedJson,
): Traced<T> {
  const parsed = (traced.json ? JSON.parse(traced.json) : {}) as T;
  return attachTraceId(parsed, traced.traceId);
}

function resolveRequestTimeoutMs(options?: ObservabilityClientOptions): number {
  if (options?.timeoutMs !== undefined) return options.timeoutMs;
  if (options?.requestTimeout !== undefined) return options.requestTimeout * 1000;
  return defaults.DEFAULT_HTTP_TIMEOUT_MS;
}

function resolveNamespace(options?: ObservabilityClientOptions): string {
  if (options?.namespace !== undefined) return options.namespace;
  return (
    process.env.TENSORLAKE_NAMESPACE ??
    process.env.INDEXIFY_NAMESPACE ??
    defaults.NAMESPACE
  );
}

/**
 * Offline-mint a single-use Flow A `obsd_boot.<claims>.<sig>` token in native Rust (~30us).
 * Reads `OBSD_SEED_KEY` from the environment if `seedKey` is omitted.
 */
export async function mintBootstrapToken(
  options?: MintBootstrapTokenOptions,
): Promise<string> {
  const binding = loadNativeSandboxBinding();
  if (typeof binding.mintBootstrapToken !== "function") {
    throw new SandboxError(
      "native binding does not export mintBootstrapToken; rebuild with 'npm run build:native'",
    );
  }
  const nativeOpts: NativeMintBootstrapTokenOptions = {};
  if (options?.seedKey !== undefined) nativeOpts.seedKey = options.seedKey;
  if (options?.sandboxId !== undefined) nativeOpts.sandboxId = options.sandboxId;
  if (options?.provider !== undefined) nativeOpts.provider = options.provider;
  if (options?.templateId !== undefined) nativeOpts.templateId = options.templateId;
  if (options?.ttlS !== undefined) nativeOpts.ttlS = options.ttlS;
  if (options?.maxTtlS !== undefined) nativeOpts.maxTtlS = options.maxTtlS;
  if (options?.nowUnix !== undefined) nativeOpts.nowUnix = options.nowUnix;
  return callNative(() => Promise.resolve(binding.mintBootstrapToken!(nativeOpts)));
}

/**
 * Offline-mint a short-lived `obsd_pxy.<claims>.<sig>` token in native Rust (~30us)
 * for authenticating directly against Tensorlake's hosted egress proxy.
 */
export async function mintProxyToken(
  options?: MintProxyTokenOptions,
): Promise<string> {
  const binding = loadNativeSandboxBinding();
  if (typeof binding.mintProxyToken !== "function") {
    throw new SandboxError(
      "native binding does not export mintProxyToken; rebuild with 'npm run build:native'",
    );
  }
  const nativeOpts: NativeMintProxyTokenOptions = {};
  if (options?.seedKey !== undefined) nativeOpts.seedKey = options.seedKey;
  if (options?.sandboxId !== undefined) nativeOpts.sandboxId = options.sandboxId;
  if (options?.ttlS !== undefined) nativeOpts.ttlS = options.ttlS;
  if (options?.nowUnix !== undefined) nativeOpts.nowUnix = options.nowUnix;
  return callNative(() => Promise.resolve(binding.mintProxyToken!(nativeOpts)));
}

/**
 * Build `HTTP_PROXY`/`HTTPS_PROXY` env vars targeting Tensorlake's hosted proxy,
 * backed by native Rust token minting.
 */
export async function buildHostedProxyEnv(
  options: BuildHostedProxyEnvOptions,
): Promise<HostedProxyEnv> {
  const binding = loadNativeSandboxBinding();
  if (typeof binding.buildHostedProxyEnv !== "function") {
    throw new SandboxError(
      "native binding does not export buildHostedProxyEnv; rebuild with 'npm run build:native'",
    );
  }
  const nativeOpts: NativeHostedProxyEnvOptions = {
    gatewayUrl: options.gatewayUrl,
  };
  if (options.token !== undefined) nativeOpts.token = options.token;
  if (options.seedKey !== undefined) nativeOpts.seedKey = options.seedKey;
  if (options.sandboxId !== undefined) nativeOpts.sandboxId = options.sandboxId;
  if (options.ttlS !== undefined) nativeOpts.ttlS = options.ttlS;
  const raw = await callNative(() =>
    Promise.resolve(binding.buildHostedProxyEnv!(nativeOpts)),
  );
  return JSON.parse(raw) as HostedProxyEnv;
}

/**
 * Build an idempotent POSIX shell command that writes `/tmp/.obsd-bootstrap.tok` (0600),
 * installs `obsd` (with SHA-256 verification) if needed, and starts `obsd daemon` detached.
 */
export async function buildAttachShellCommand(
  options: BuildAttachShellCommandOptions,
): Promise<string> {
  const binding = loadNativeSandboxBinding();
  if (typeof binding.buildAttachShellCommand !== "function") {
    throw new SandboxError(
      "native binding does not export buildAttachShellCommand; rebuild with 'npm run build:native'",
    );
  }
  const nativeOpts: NativeAttachShellCommandOptions = {
    endpoint: options.endpoint,
    bootstrapToken: options.bootstrapToken,
    sandboxId: options.sandboxId,
    provider: options.provider ?? DEFAULT_OBSD_PROVIDER,
    templateId: options.templateId ?? "",
    version: options.version ?? DEFAULT_OBSD_VERSION,
    installerUrl: options.installerUrl ?? DEFAULT_OBSD_INSTALLER_URL,
  };
  if (options.tags !== undefined) nativeOpts.tags = options.tags;
  return callNative(() =>
    Promise.resolve(binding.buildAttachShellCommand!(nativeOpts)),
  );
}

/**
 * Attach `obsd` to any running external sandbox (E2B, Modal, Daytona, Docker, SSH) in one
 * offline call using `OBSD_SEED_KEY` (zero control-plane network round-trips).
 */
export async function attachWithSeedKey<T>(
  execFn: (command: string) => T | Promise<T>,
  options: AttachWithSeedKeyOptions,
): Promise<T> {
  const bootstrapToken = await mintBootstrapToken({
    seedKey: options.seedKey,
    sandboxId: options.sandboxId,
    provider: options.provider ?? DEFAULT_OBSD_PROVIDER,
    templateId: options.templateId ?? "",
    ttlS: options.ttlS,
    maxTtlS: options.maxTtlS,
  });
  const command = await buildAttachShellCommand({
    endpoint: options.endpoint,
    bootstrapToken,
    sandboxId: options.sandboxId,
    provider: options.provider,
    templateId: options.templateId,
    version: options.version,
    installerUrl: options.installerUrl,
    tags: options.tags,
  });
  return execFn(command);
}

/**
 * Client for Tensorlake Sandbox Observability & Runtime Security, backed by the
 * Rust cloud SDK via napi-rs.
 *
 * Works for both Tensorlake-managed sandboxes and external sandbox providers
 * (E2B, Modal, Daytona, Docker, SSH). Exchanges `TENSORLAKE_API_KEY` for short-lived
 * sandbox-scoped `obsd_boot` / `obsd_pxy` credentials so long-lived keys never enter
 * the sandbox VM.
 */
export class ObservabilityClient {
  private readonly native: NativeObservabilityClient;

  constructor(options?: ObservabilityClientOptions) {
    const apiUrl = options?.apiUrl ?? process.env.TENSORLAKE_API_URL ?? defaults.API_URL;
    const apiKey = options?.apiKey ?? process.env.TENSORLAKE_API_KEY ?? defaults.API_KEY ?? null;
    const namespace = resolveNamespace(options);
    const timeoutSec = resolveRequestTimeoutMs(options) / 1000;

    const binding = loadNativeSandboxBinding();
    if (typeof binding.NativeObservabilityClient !== "function") {
      throw new SandboxError(
        "native binding does not export NativeObservabilityClient; rebuild with 'npm run build:native'",
      );
    }

    this.native = new binding.NativeObservabilityClient(
      apiUrl,
      apiKey,
      options?.organizationId ?? null,
      options?.projectId ?? null,
      namespace,
      `tensorlake-typescript-sdk/${defaults.SDK_VERSION}`,
      timeoutSec,
    );
  }

  static fromEnv(): ObservabilityClient {
    return new ObservabilityClient();
  }

  close(): void {
    releaseNativeHandle(this.native);
  }

  async createBootstrapToken(
    options?: CreateBootstrapTokenOptions,
  ): Promise<Traced<BootstrapCredentials>> {
    const payload: Record<string, unknown> = {};
    if (options?.sandboxId !== undefined) payload.sandbox_id = options.sandboxId;
    if (options?.provider !== undefined) payload.provider = options.provider;
    if (options?.templateId !== undefined) payload.template_id = options.templateId;
    if (options?.ttlS !== undefined) payload.ttl_s = options.ttlS;
    if (options?.maxTtlS !== undefined) payload.max_ttl_s = options.maxTtlS;
    if (options?.includeProxyToken !== undefined) {
      payload.include_proxy_token = options.includeProxyToken;
    }
    if (options?.proxyTtlS !== undefined) payload.proxy_ttl_s = options.proxyTtlS;
    if (options?.orgId !== undefined) payload.org_id = options.orgId;
    if (options?.projectId !== undefined) payload.project_id = options.projectId;

    const traced = await callNative(() =>
      this.native.createBootstrapToken(JSON.stringify(payload)),
    );
    return parseTracedJson<BootstrapCredentials>(traced);
  }

  /**
   * Attach `obsd` to any running sandbox (Tensorlake, E2B, Modal, Daytona, Docker, SSH).
   *
   * Exchanges `TENSORLAKE_API_KEY` for a single-use 120s bootstrap token (and optional
   * hosted proxy credentials), constructs the idempotent install+launch command in Rust,
   * executes it via `execFn`, and returns the minted credentials and command output.
   */
  async attach<T>(
    execFn: (command: string) => T | Promise<T>,
    options: AttachOptions,
  ): Promise<AttachResult<T>> {
    const credentials = await this.createBootstrapToken({
      sandboxId: options.sandboxId,
      provider: options.provider ?? DEFAULT_OBSD_PROVIDER,
      templateId: options.templateId ?? "",
      ttlS: options.ttlS,
      maxTtlS: options.maxTtlS,
      includeProxyToken: options.includeProxyToken ?? true,
      proxyTtlS: options.proxyTtlS,
      orgId: options.orgId,
      projectId: options.projectId,
    });

    const endpoint = (
      options.ingestEndpoint ??
      credentials.ingest_endpoint ??
      ""
    ).trim();
    if (!endpoint) {
      throw new SandboxError(
        "Server did not return ingest_endpoint; pass ingestEndpoint: 'https://...'",
      );
    }

    const command = await buildAttachShellCommand({
      endpoint,
      bootstrapToken: credentials.bootstrap_token,
      sandboxId: options.sandboxId,
      provider: options.provider ?? DEFAULT_OBSD_PROVIDER,
      templateId: options.templateId ?? "",
      version: options.version,
      installerUrl: options.installerUrl,
      tags: options.tags,
    });

    const execResult = await execFn(command);
    return { credentials, command, execResult };
  }

  async listSandboxes(): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() => this.native.listSandboxes());
    return parseTracedJson(traced);
  }

  async getTimeline(sandboxId: string): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() => this.native.getTimeline(sandboxId));
    return parseTracedJson(traced);
  }

  async getSbom(sandboxId: string): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() => this.native.getSbom(sandboxId));
    return parseTracedJson(traced);
  }

  async getSandboxVulns(
    sandboxId: string,
    onlyInUse = false,
  ): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() =>
      this.native.getSandboxVulns(sandboxId, onlyInUse),
    );
    return parseTracedJson(traced);
  }

  async triggerForensicSnapshot(
    sandboxId: string,
  ): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() =>
      this.native.triggerForensicSnapshot(sandboxId),
    );
    return parseTracedJson(traced);
  }

  async listForensics(): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() => this.native.listForensics());
    return parseTracedJson(traced);
  }

  async getForensicDetail(
    snapshotId: string,
  ): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() =>
      this.native.getForensicDetail(snapshotId),
    );
    return parseTracedJson(traced);
  }

  async listAlerts(
    options?: ListAlertsOptions,
  ): Promise<Traced<Record<string, unknown>>> {
    const payload: Record<string, unknown> = {};
    if (options?.sandboxId !== undefined) payload.sandbox_id = options.sandboxId;
    if (options?.severity !== undefined) payload.severity = options.severity;
    if (options?.format !== undefined) payload.format = options.format;
    if (options?.limit !== undefined) payload.limit = options.limit;
    const traced = await callNative(() =>
      this.native.listAlerts(JSON.stringify(payload)),
    );
    return parseTracedJson(traced);
  }

  async listResponses(
    options?: ListResponsesOptions,
  ): Promise<Traced<Record<string, unknown>>> {
    const payload: Record<string, unknown> = {};
    if (options?.sandboxId !== undefined) payload.sandbox_id = options.sandboxId;
    if (options?.limit !== undefined) payload.limit = options.limit;
    const traced = await callNative(() =>
      this.native.listResponses(JSON.stringify(payload)),
    );
    return parseTracedJson(traced);
  }

  async listRules(): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() => this.native.listRules());
    return parseTracedJson(traced);
  }

  async getPolicy(): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() => this.native.getPolicy());
    return parseTracedJson(traced);
  }

  async putPolicy(
    policy: Record<string, unknown>,
  ): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() =>
      this.native.putPolicy(JSON.stringify(policy)),
    );
    return parseTracedJson(traced);
  }

  async deletePolicy(): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() => this.native.deletePolicy());
    return parseTracedJson(traced);
  }

  async searchFlows(
    options?: SearchFlowsOptions,
  ): Promise<Traced<Record<string, unknown>>> {
    const payload: Record<string, unknown> = {};
    if (options?.domain !== undefined) payload.domain = options.domain;
    if (options?.ip !== undefined) payload.ip = options.ip;
    if (options?.ja4 !== undefined) payload.ja4 = options.ja4;
    const traced = await callNative(() =>
      this.native.searchFlows(JSON.stringify(payload)),
    );
    return parseTracedJson(traced);
  }

  async searchPackages(name: string): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() => this.native.searchPackages(name));
    return parseTracedJson(traced);
  }

  async listSigningKeys(): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() => this.native.listSigningKeys());
    return parseTracedJson(traced);
  }

  async createSigningKey(
    options?: CreateSigningKeyOptions,
  ): Promise<Traced<Record<string, unknown>>> {
    const payload: Record<string, unknown> = {};
    if (options?.name !== undefined) payload.name = options.name;
    if (options?.kid !== undefined) payload.kid = options.kid;
    if (options?.pubkeyB64 !== undefined) payload.pubkey_b64 = options.pubkeyB64;
    if (options?.orgId !== undefined) payload.org_id = options.orgId;
    if (options?.projectId !== undefined) payload.project_id = options.projectId;
    const traced = await callNative(() =>
      this.native.createSigningKey(JSON.stringify(payload)),
    );
    return parseTracedJson(traced);
  }

  async revokeSigningKey(kid: string): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() => this.native.revokeSigningKey(kid));
    return parseTracedJson(traced);
  }

  async listProxyKeys(): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() => this.native.listProxyKeys());
    return parseTracedJson(traced);
  }

  async createProxyKey(
    options?: CreateProxyKeyOptions,
  ): Promise<Traced<Record<string, unknown>>> {
    const payload: Record<string, unknown> = {};
    if (options?.name !== undefined) payload.name = options.name;
    if (options?.ttlS !== undefined) payload.ttl_s = options.ttlS;
    if (options?.orgId !== undefined) payload.org_id = options.orgId;
    if (options?.projectId !== undefined) payload.project_id = options.projectId;
    const traced = await callNative(() =>
      this.native.createProxyKey(JSON.stringify(payload)),
    );
    return parseTracedJson(traced);
  }

  async revokeProxyKey(keyId: string): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() => this.native.revokeProxyKey(keyId));
    return parseTracedJson(traced);
  }

  async getBandwidthUsage(
    options?: BandwidthUsageOptions,
  ): Promise<Traced<Record<string, unknown>>> {
    const payload: Record<string, unknown> = {};
    if (options?.sandboxId !== undefined) payload.sandbox_id = options.sandboxId;
    if (options?.from !== undefined) payload.from = options.from;
    if (options?.to !== undefined) payload.to = options.to;
    if (options?.groupBy !== undefined) payload.group_by = options.groupBy;
    const traced = await callNative(() =>
      this.native.getBandwidthUsage(JSON.stringify(payload)),
    );
    return parseTracedJson(traced);
  }

  async listAuditLogs(
    options?: ListAuditLogsOptions,
  ): Promise<Traced<Record<string, unknown>>> {
    const payload: Record<string, unknown> = {};
    if (options?.action !== undefined) payload.action = options.action;
    if (options?.actor !== undefined) payload.actor = options.actor;
    if (options?.limit !== undefined) payload.limit = options.limit;
    const traced = await callNative(() =>
      this.native.listAuditLogs(JSON.stringify(payload)),
    );
    return parseTracedJson(traced);
  }

  async verifyAuditLogs(): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() => this.native.verifyAuditLogs());
    return parseTracedJson(traced);
  }

  async listBaselines(): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() => this.native.listBaselines());
    return parseTracedJson(traced);
  }

  async getBaseline(templateId: string): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() => this.native.getBaseline(templateId));
    return parseTracedJson(traced);
  }

  async lockBaseline(
    templateId: string,
    mode?: string,
  ): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() =>
      this.native.lockBaseline(templateId, mode ?? null),
    );
    return parseTracedJson(traced);
  }

  async deleteBaseline(
    templateId: string,
  ): Promise<Traced<Record<string, unknown>>> {
    const traced = await callNative(() => this.native.deleteBaseline(templateId));
    return parseTracedJson(traced);
  }
}
