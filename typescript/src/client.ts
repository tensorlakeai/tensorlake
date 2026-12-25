import * as defaults from "./defaults.js";
import { hasAmbientOidcEnv, isLocalhostUrl } from "./oidc.js";
import { enumValue, withRaw } from "./enum.js";
import {
  RemoteAPIError,
  SandboxError,
  SandboxPending,
  formatErrorDetails,
} from "./errors.js";
import type { Traced } from "./traced.js";
import { LifecycleOwner } from "./lifecycle-owner.js";
import {
  loadNativeSandboxBinding,
  type NativeErrorContext,
  type NativeSandboxClient,
  type TracedJson,
} from "./native-sandbox.js";
import {
  type ArchivedSandboxInfo,
  type AttachFileSystemOptions,
  type CopiedSandboxResponse,
  type CopySandboxOptions,
  type CopySandboxResponse,
  type ClaimSandboxOptions,
  type CreateAndConnectOptions,
  type CreateNetworkOptions,
  type NetworkInfo,
  type NetworkDetails,
  type CreatePoolOptions,
  type CreateSandboxOptions,
  type CreateSandboxPoolResponse,
  type CreateSandboxResponse,
  type CreateSnapshotResponse,
  type FileSystemMount,
  type GetSandboxLogsOptions,
  type GpuRequest,
  type ListArchivedSandboxesOptions,
  type ListArchivedSandboxesResponse,
  type SandboxClientOptions,
  type SandboxInfo,
  type SandboxLogsResponse,
  type PendingSandboxRecord,
  type ReadyOptions,
  type SandboxPortAccess,
  type SandboxPoolInfo,
  type SandboxProcessLogFiltersResponse,
  SandboxStatus,
  SandboxCapability,
  isSandboxPending,
  type SnapshotAndWaitOptions,
  type SnapshotInfo,
  type SnapshotOptions,
  SnapshotStatus,
  type SnapshotWaitCondition,
  type SuspendResumeOptions,
  type UpdatePoolOptions,
  type UpdateSandboxOptions,
  type ResourceResizeWaitOptions,
  fromSnakeKeys,
  toSnakeKeys,
} from "./models.js";
import { PendingSandbox, type PendingSandboxBinding } from "./pending-sandbox.js";
import { Sandbox, routingClient } from "./sandbox.js";
import { nowMs, logSdkTimingEvent, logSdkTiming } from "./sdk-timings.js";
import { explicitProxyUrlOverride } from "./url.js";

/** Seconds between `GET /sandboxes/{id}` polls while waiting for a sandbox to run (ADR 0086). */
export const DEFAULT_WAIT_POLL_INTERVAL_SEC = 2;

function parseResponse<T>(raw: unknown, idField?: string): T {
  const response = fromSnakeKeys(raw, idField) as Record<string, unknown> | null;
  if (idField === "sandboxId" && response && "network" in response) {
    response.networkMembership = response.network;
    delete response.network;
  }
  if (Array.isArray(response?.capabilities)) {
    response.capabilities = response.capabilities.map((value) =>
      enumValue(SandboxCapability, value),
    );
  }
  return response as T;
}

function parseSnapshot<T extends CreateSnapshotResponse>(raw: Record<string, unknown>): T {
  if (raw === null || typeof raw !== "object" || Array.isArray(raw)) {
    throw new SandboxError("Invalid snapshot response: expected an object");
  }
  if (raw.status == null) {
    throw new SandboxError("Invalid snapshot response: missing status");
  }
  return withRaw({
    ...parseResponse<Record<string, unknown>>(raw, "snapshotId"),
    status: enumValue(SnapshotStatus, raw.status),
  } as T, raw);
}

const GPU_MODELS = new Set<string>([
  "A100-40GB",
  "A100-80GB",
  "H100",
  "T4",
  "A6000",
  "RTX-PRO-6000",
  "L40",
  "A10",
]);

/**
 * Client-side mirror of the server's HTTP 400 for invalid snapshot pins: a
 * mount that pins `snapshotId` must also be `readOnly`, so callers fail fast
 * (and offline) instead of round-tripping to the server.
 */
function requireReadOnlySnapshotPin(
  fileSystemId: string,
  mountPath: string,
  readOnly: boolean | undefined,
  snapshotId: string | undefined,
): void {
  if (snapshotId != null && readOnly !== true) {
    throw new SandboxError(
      `file system mount '${fileSystemId}' at '${mountPath}' sets snapshotId ` +
        "without readOnly: snapshot-pinned mounts are read-only",
    );
  }
}

/**
 * Map a `FileSystemMount` to its wire form. `read_only` and `prefetch` are
 * included only when `true`, and `snapshot_id` only when set: older servers
 * deserialize mount bodies with `deny_unknown_fields` and would reject an
 * explicit `false` (or an unknown pin field).
 */
function fileSystemMountToWire(fs: FileSystemMount): Record<string, unknown> {
  requireReadOnlySnapshotPin(fs.fileSystemId, fs.mountPath, fs.readOnly, fs.snapshotId);
  return {
    file_system_id: fs.fileSystemId,
    mount_path: fs.mountPath,
    ...(fs.readOnly === true ? { read_only: true } : {}),
    ...(fs.prefetch === true ? { prefetch: true } : {}),
    ...(fs.snapshotId != null ? { snapshot_id: fs.snapshotId } : {}),
    ...(fs.owner != null ? { owner: fs.owner } : {}),
  };
}

function gpuRequest(
  gpu: GpuRequest | undefined,
  gpus: number | undefined,
  gpuModel: string | undefined,
): Array<{ count: number; model: string }> | undefined {
  if (gpu != null) {
    if (gpus != null || gpuModel != null) {
      throw new SandboxError("gpu cannot be combined with gpus or gpuModel");
    }
    gpus = gpu.count;
    gpuModel = gpu.model;
  }
  if (gpus == null) {
    if (gpuModel == null) return undefined;
    gpus = 1;
  }
  if (!Number.isInteger(gpus) || gpus < 1) {
    throw new SandboxError("gpus must be a positive integer");
  }
  gpuModel = gpuModel ?? "A10";
  if (!GPU_MODELS.has(gpuModel)) {
    throw new SandboxError(`unsupported GPU model: ${gpuModel}`);
  }
  return [{ count: gpus, model: gpuModel }];
}

// Internal copies must keep the original caller's credentials even if the
// process environment changes before the next request.
const resolvedCredentials = Symbol("resolvedCredentials");
const parentClient = Symbol("parentClient");

function acquire(client: SandboxClient): SandboxClient {
  const options: SandboxClientOptions & { [parentClient]: SandboxClient } = {
    [parentClient]: client,
  };
  return new SandboxClient(options, true);
}

/** @internal Keep an operation on its original transport across every await. */
export async function withLifecycleClient<T>(
  parent: SandboxClient,
  run: (client: SandboxClient) => Promise<T>,
): Promise<T> {
  const client = acquire(parent);
  try {
    return await run(client);
  } finally {
    client.close();
  }
}

/**
 * Client for managing TensorLake sandboxes, pools, and snapshots.
 *
 * This is a thin shim over the Rust core ({@link NativeSandboxClient}): every
 * call marshals a request to JSON, delegates the RPC (URL resolution,
 * namespacing, retries, connection pooling) to Rust, and reshapes the JSON
 * response. There is no TypeScript-side HTTP transport.
 */
export class SandboxClient {
  readonly #owner: LifecycleOwner;
  readonly #clientOptions: SandboxClientOptions & { [resolvedCredentials]: true };
  private readonly requestTimeoutMs: number;

  /** @internal Pass `true` to suppress the deprecation warning when used by `Sandbox.create()` / `Sandbox.connect()`. */
  constructor(options?: SandboxClientOptions, _internal = false) {
    if (!_internal) {
      console.warn(
        "[tensorlake] SandboxClient is deprecated; use Sandbox.create() / Sandbox.connect() instead.",
      );
    }
    if (options && parentClient in options) {
      const parent = options[parentClient] as SandboxClient;
      this.#owner = parent.#owner.acquire();
      this.#clientOptions = parent.#clientOptions;
      this.requestTimeoutMs = parent.requestTimeoutMs;
      return;
    }
    const resolved = options != null && resolvedCredentials in options;
    const apiUrl = options?.apiUrl ?? defaults.API_URL;
    const apiKey = resolved
      ? options.apiKey
      : options?.apiKey?.trim() || process.env.TENSORLAKE_API_KEY?.trim() || undefined;
    const { organizationId, projectId } = options ?? {};
    const namespace = options?.namespace ?? defaults.NAMESPACE;
    this.requestTimeoutMs = resolveRequestTimeoutMs(options);

    let effectiveOidcToken = options?.oidcToken?.trim() || undefined;
    let effectiveOidcPolicyId = options?.oidcPolicyId?.trim() || undefined;
    let effectiveOidcAudience = options?.oidcAudience?.trim() || undefined;

    // Forward live per-invocation env tokens to the persistent native worker
    // thread when no API key is configured (skipping token files so Rust
    // re-reads rotating files from disk on refresh).
    if (!resolved && !apiKey && !isLocalhostUrl(apiUrl)) {
      const explicitOidc = Boolean(
        effectiveOidcToken || effectiveOidcPolicyId || effectiveOidcAudience,
      );
      if (explicitOidc || hasAmbientOidcEnv(projectId)) {
        if (!effectiveOidcToken && !process.env.TENSORLAKE_OIDC_TOKEN_FILE?.trim()) {
          effectiveOidcToken =
            process.env.TENSORLAKE_OIDC_TOKEN?.trim() ||
            process.env.VERCEL_OIDC_TOKEN?.trim() ||
            undefined;
        }
        if (!effectiveOidcPolicyId) {
          effectiveOidcPolicyId =
            process.env.TENSORLAKE_OIDC_POLICY_ID?.trim() || undefined;
        }
        if (!effectiveOidcAudience) {
          effectiveOidcAudience =
            process.env.TENSORLAKE_OIDC_AUDIENCE?.trim() || undefined;
        }
      }
    }

    this.#clientOptions = {
      [resolvedCredentials]: true,
      apiUrl,
      apiKey,
      organizationId,
      projectId,
      namespace,
      timeoutMs: this.requestTimeoutMs,
      oidcToken: effectiveOidcToken,
      oidcPolicyId: effectiveOidcPolicyId,
      oidcAudience: effectiveOidcAudience,
    };
    const binding = loadNativeSandboxBinding();
    const hasOidcArgs = Boolean(
      effectiveOidcToken || effectiveOidcPolicyId || effectiveOidcAudience,
    );
    const native = hasOidcArgs
      ? new binding.NativeSandboxClient(
          apiUrl,
          apiKey ?? null,
          organizationId ?? null,
          projectId ?? null,
          namespace,
          null,
          this.requestTimeoutMs / 1000,
          effectiveOidcToken ?? null,
          effectiveOidcPolicyId ?? null,
          effectiveOidcAudience ?? null,
        )
      : new binding.NativeSandboxClient(
          apiUrl,
          apiKey ?? null,
          organizationId ?? null,
          projectId ?? null,
          namespace,
          null,
          this.requestTimeoutMs / 1000,
        );
    this.#owner = new LifecycleOwner(native);
  }

  /**
   * Create an API-key client for TensorLake Cloud. Ingress selects the authorized
   * organization/project; explicit scope options are forwarded only as compatibility headers.
   */
  static forCloud(options?: {
    apiKey?: string;
    organizationId?: string;
    projectId?: string;
    apiUrl?: string;
    requestTimeout?: number;
    timeoutMs?: number;
    oidcToken?: string;
    oidcPolicyId?: string;
    oidcAudience?: string;
  }): SandboxClient {
    return new SandboxClient({
      apiUrl: options?.apiUrl ?? "https://api.tensorlake.ai",
      apiKey: options?.apiKey,
      organizationId: options?.organizationId,
      projectId: options?.projectId,
      requestTimeout: options?.requestTimeout,
      timeoutMs: options?.timeoutMs,
      oidcToken: options?.oidcToken,
      oidcPolicyId: options?.oidcPolicyId,
      oidcAudience: options?.oidcAudience,
    });
  }

  /** Create a client for a local Indexify server. */
  static forLocalhost(options?: {
    apiUrl?: string;
    namespace?: string;
    requestTimeout?: number;
    timeoutMs?: number;
  }): SandboxClient {
    return new SandboxClient({
      apiUrl: options?.apiUrl ?? "http://localhost:8900",
      namespace: options?.namespace ?? "default",
      requestTimeout: options?.requestTimeout,
      timeoutMs: options?.timeoutMs,
    });
  }

  close(): void {
    this.#owner.close();
  }

  /** @internal Recreate a lifecycle client without retaining its transport. */
  _lifecycleFactory(): () => SandboxClient {
    const options = this.#clientOptions;
    return () => new SandboxClient(options, true);
  }

  private async withRequestTimeout<T>(
    requestTimeout: number | undefined,
    run: (client: SandboxClient) => Promise<T>,
  ): Promise<T> {
    return withLifecycleClient(this, async (client) => {
      const timeoutMs = requestTimeout == null
        ? this.requestTimeoutMs
        : secondsToMillis(requestTimeout);
      if (timeoutMs === this.requestTimeoutMs) return run(client);

      const timed = new SandboxClient({ ...this.#clientOptions, timeoutMs }, true);
      try {
        return await run(timed);
      } finally {
        timed.close();
      }
    });
  }

  // --- Native marshalling helpers ---

  /** Run a native JSON call and reshape it into a `Traced<T>`. */
  private async tracedJson<T extends object>(
    fn: (native: NativeSandboxClient) => Promise<TracedJson>,
    idField?: string,
    context?: NativeErrorContext,
  ): Promise<Traced<T>> {
    const { traceId, json } = await this.#owner.request(fn, context);
    return Object.assign(parseResponse<T>(JSON.parse(json), idField), {
      traceId,
    }) as Traced<T>;
  }

  /** Run a native JSON call and reshape it into a plain `T` (no trace id). */
  private async plainJson<T>(
    fn: (native: NativeSandboxClient) => Promise<TracedJson>,
    idField?: string,
    context?: NativeErrorContext,
  ): Promise<T> {
    const { json } = await this.#owner.request(fn, context);
    return parseResponse<T>(JSON.parse(json), idField);
  }

  /** Create a private network in the current project. */
  async createNetwork(options: CreateNetworkOptions = {}): Promise<Traced<NetworkInfo>> {
    const { id, cidr } = options;
    return this.tracedJson<NetworkInfo>((native) =>
      native.createNetwork(JSON.stringify({ id, cidr })),
    );
  }

  /** List networks in the current project. */
  async listNetworks(): Promise<Traced<NetworkInfo[]>> {
    const { networks, traceId } = await this.tracedJson<{ networks: NetworkInfo[] }>(
      (native) => native.listNetworks(),
    );
    return Object.assign(networks, { traceId });
  }

  /** Get a network and its members' private addresses. */
  async getNetwork(networkId: string): Promise<Traced<NetworkDetails>> {
    return this.tracedJson<NetworkDetails>((native) => native.getNetwork(networkId));
  }

  /** Delete an empty network. */
  async deleteNetwork(networkId: string): Promise<void> {
    await this.#owner.request((native) => native.deleteNetwork(networkId));
  }

  // --- Sandbox CRUD ---

  /**
   * Create a new sandbox.
   *
   * With `wait` unset or `true` the server waits for readiness for at most
   * the request timeout and answers the blocking create's record (`status`
   * may already be `running`); this is the wire behaviour unchanged. With
   * `wait: false` the server answers as soon as the sandbox is durable and
   * this returns a {@link PendingSandbox} at once: `pending.ready()` waits
   * for it, `pending.status()` looks at it, and `connect(sandboxId)`
   * collects it from any other process. Give the sandbox a `name` when a
   * retry of this call must not create a second one: a repeated name is an
   * HTTP 409, and `Sandbox.getOrCreate` resolves it. Use
   * `createAndConnect()` for a blocking, ready-to-use handle.
   */
  async create<O extends CreateSandboxOptions = CreateSandboxOptions>(
    options?: O,
  ): Promise<
    O extends { wait: false } ? PendingSandbox : Traced<CreateSandboxResponse>
  >;
  async create(
    options?: CreateSandboxOptions,
  ): Promise<PendingSandbox | Traced<CreateSandboxResponse>> {
    if (options?.wait === false) {
      return this.requestPending(options, { ownsSandbox: false });
    }
    const body = SandboxClient.buildCreateRequestBody(options);
    return this.tracedJson<CreateSandboxResponse>(
      (native) => native.createSandbox(JSON.stringify(body)),
      "sandboxId",
    );
  }

  /**
   * @internal Send the create with `wait: false` and return the pending
   * handle, bound to this client so `ready()` / `status()` work.
   */
  async requestPending(
    options: CreateSandboxOptions | undefined,
    binding: {
      proxyUrl?: string;
      requestTimeout?: number;
      ownsSandbox: boolean;
    },
  ): Promise<PendingSandbox> {
    const body = SandboxClient.buildCreateRequestBody({
      ...options,
      wait: false,
    });
    return withLifecycleClient(this, async (client) => {
      const record = await client.tracedJson<PendingSandboxRecord>((native) =>
        native.createSandboxNoWait(JSON.stringify(body)),
      );
      return new PendingSandbox(record, {
        client: acquire(client),
        proxyUrl: binding.proxyUrl,
        requestTimeout: binding.requestTimeout,
        requestedName: options?.name ?? null,
        ownsSandbox: binding.ownsSandbox,
        traceId: record.traceId,
      });
    });
  }

  /** @internal Implementation of `PendingSandbox.ready`. */
  async _ready(
    sandboxId: string,
    binding: PendingSandboxBinding,
    options?: ReadyOptions,
  ): Promise<Sandbox> {
    return withLifecycleClient(this, async (client) => {
      const budget = options?.timeout ?? client.requestTimeoutMs / 1000;
      const observed = await client.waitForSandbox(
        sandboxId,
        budget,
        options?.pollInterval ?? DEFAULT_WAIT_POLL_INTERVAL_SEC,
      );
      return client.settleWait(observed, {
        budget,
        proxyUrl: binding.proxyUrl,
        requestTimeout: binding.requestTimeout,
        cancelOnTimeout: options?.cancelOnTimeout ?? false,
        requestedName: binding.requestedName,
        ownsSandbox: binding.ownsSandbox,
        traceId: binding.traceId,
      });
    });
  }

  /**
   * Poll `get` every `pollInterval` seconds until the sandbox leaves
   * `pending` or `timeout` elapses, resolving with the last observation.
   * Never rejects for a timeout and never deletes.
   */
  private async waitForSandbox(
    sandboxId: string,
    timeout: number,
    pollInterval: number,
  ): Promise<Traced<SandboxInfo>> {
    if (!Number.isFinite(timeout) || timeout < 0) {
      throw new SandboxError("timeout must be a non-negative number of seconds");
    }
    if (!Number.isFinite(pollInterval) || pollInterval <= 0) {
      throw new SandboxError("pollInterval must be a positive number of seconds");
    }
    return this.tracedJson<SandboxInfo>(
      (native) => native.waitForSandbox(sandboxId, timeout, pollInterval),
      "sandboxId",
      { sandboxId, notFoundKind: "sandbox" },
    );
  }

  /** Turn the last observed sandbox state into a handle or an error. */
  private async settleWait(
    observed: Traced<SandboxInfo>,
    options: {
      budget: number;
      proxyUrl?: string;
      requestTimeout?: number;
      cancelOnTimeout: boolean;
      requestedName?: string | null;
      ownsSandbox?: boolean;
      traceId?: string;
    },
  ): Promise<Sandbox> {
    const { status, sandboxId } = observed;
    if (isSandboxPending(status)) {
      if (options.cancelOnTimeout) {
        try {
          await this.delete(sandboxId);
        } catch {
          // ignore cleanup failures
        }
        throw new SandboxError(
          `Sandbox ${sandboxId} did not start within ${options.budget}s`,
          { reason: observed.pendingReason, sandboxId },
        );
      }
      throw new SandboxPending(sandboxId, {
        pendingReason: observed.pendingReason,
        timeout: options.budget,
      });
    }
    if (status === SandboxStatus.RUNNING) {
      const explicitProxyUrl =
        options.proxyUrl ?? explicitProxyUrlOverride() ?? undefined;
      const selectedProxyUrl = await this.#owner.selectSandboxProxyUrl(
        sandboxId,
        observed.sandboxUrl ?? null,
        observed.ingressEndpoint ?? null,
        explicitProxyUrl ?? null,
      );
      const sandbox = this.connect(
        sandboxId,
        selectedProxyUrl,
        observed.routingHint,
        options.requestTimeout,
        explicitProxyUrl,
      );
      if (options.ownsSandbox) sandbox._setOwner(this);
      else sandbox._setLifecycleClient(this);
      sandbox.traceId = options.traceId ?? observed.traceId;
      sandbox._setLifecycleIdentifier(sandboxId);
      sandbox._setName(observed.name ?? options.requestedName ?? null);
      return sandbox;
    }
    if (status === SandboxStatus.TERMINATED || status === SandboxStatus.FAILED) {
      throw startupFailure(sandboxId, status, {
        errorDetails: observed.errorDetails,
        terminationReason: observed.terminationReason,
      });
    }
    throw new SandboxError(
      `Sandbox ${sandboxId} is ${status}, not running; ` +
        (status === SandboxStatus.SUSPENDED
          ? "resume it to run it again"
          : "wait for it to settle"),
      { reason: String(status), sandboxId },
    );
  }

  /**
   * Routing for a lazy `connect` handle. A sandbox that is still pending is
   * waited on here rather than failing: readiness is a property of the
   * sandbox, not of the create call that requested it.
   */
  private async resolveRoutingInfo(
    identifier: string,
    requestTimeout?: number,
  ): Promise<Traced<SandboxInfo>> {
    const info = await this.get(identifier);
    if (info.status !== SandboxStatus.PENDING) return info;
    const budget = requestTimeout ?? this.requestTimeoutMs / 1000;
    const observed = await this.waitForSandbox(
      info.sandboxId,
      budget,
      DEFAULT_WAIT_POLL_INTERVAL_SEC,
    );
    if (isSandboxPending(observed.status)) {
      throw new SandboxPending(observed.sandboxId, {
        pendingReason: observed.pendingReason,
        timeout: budget,
      });
    }
    if (
      observed.status === SandboxStatus.TERMINATED ||
      observed.status === SandboxStatus.FAILED
    ) {
      throw startupFailure(observed.sandboxId, observed.status, {
        errorDetails: observed.errorDetails,
        terminationReason: observed.terminationReason,
      });
    }
    return observed;
  }

  /** @internal Build the create wire body; shared by `create` and `createAndConnect`. */
  static buildCreateRequestBody(
    options?: CreateSandboxOptions,
  ): Record<string, unknown> {
    const gpuResources = gpuRequest(
      options?.gpu,
      options?.gpus,
      options?.gpuModel,
    );
    const restoringSnapshot = options?.snapshotId != null;
    const resources: Record<string, unknown> = {
      ...(!restoringSnapshot || options?.cpus != null
        ? { cpus: options?.cpus ?? 1.0 }
        : {}),
      ...(!restoringSnapshot || options?.memoryMb != null
        ? { memory_mb: options?.memoryMb ?? 1024 }
        : {}),
      ...(options?.diskMb != null ? { disk_mb: options.diskMb } : {}),
      ...(gpuResources != null ? { gpus: gpuResources } : {}),
    };
    const body: Record<string, unknown> = {};
    if (options?.capabilities != null) body.capabilities = options.capabilities;
    if (Object.keys(resources).length > 0) body.resources = resources;

    if (options?.image != null) body.image = options.image;
    if (options?.timeoutSecs != null) body.timeout_secs = options.timeoutSecs;
    if (options?.entrypoint != null) body.entrypoint = options.entrypoint;
    if (options?.snapshotId != null) body.snapshot_id = options.snapshotId;
    if (options?.allowUnauthenticatedAccess != null) {
      body.allow_unauthenticated_access = options.allowUnauthenticatedAccess;
    }
    if (options?.exposedPorts != null) {
      body.exposed_ports = normalizeUserPorts(options.exposedPorts);
    }
    if (options?.name != null) body.name = options.name;
    if (options?.fileSystems != null && options.fileSystems.length > 0) {
      body.file_systems = options.fileSystems.map(fileSystemMountToWire);
    }

    if (options?.networkMembership != null) {
      body.network_membership = toSnakeKeys(options.networkMembership);
    }
    if (
      options?.allowInternetAccess === false ||
      options?.allowOut != null ||
      options?.denyOut != null ||
      options?.allowIn != null ||
      options?.denyIn != null
    ) {
      body.network = {
        allow_internet_access: options?.allowInternetAccess ?? true,
        allow_out: options?.allowOut ?? [],
        deny_out: options?.denyOut ?? [],
        allow_in: options?.allowIn,
        deny_in: options?.denyIn,
      };
    }
    if (options?.autoResume != null) body.auto_resume = options.autoResume;
    if (options?.maxPendingSecs != null) {
      if (
        !Number.isInteger(options.maxPendingSecs) ||
        options.maxPendingSecs < 0
      ) {
        throw new SandboxError("maxPendingSecs must be a non-negative integer");
      }
      body.max_pending_secs = options.maxPendingSecs;
    }
    // Sent only when false so older servers keep accepting the body.
    if (options?.wait === false) body.wait = false;
    return body;
  }

  /** Get current state and metadata for a sandbox by ID. */
  async get(sandboxId: string): Promise<Traced<SandboxInfo>> {
    return this.tracedJson<SandboxInfo>(
      (native) => native.getSandbox(sandboxId),
      "sandboxId",
      { sandboxId, notFoundKind: "sandbox" },
    );
  }

  /** List all sandboxes in the namespace. */
  async list(): Promise<Traced<SandboxInfo[]>> {
    const { traceId, json } = await this.#owner.request((native) =>
      native.listSandboxes(),
    );
    const parsed = JSON.parse(json) as {
      sandboxes?: Record<string, unknown>[];
    };
    const sandboxes = (parsed.sandboxes ?? []).map(
      (s) => parseResponse<SandboxInfo>(s, "sandboxId"),
    );
    return Object.assign(sandboxes, { traceId });
  }

  /**
   * List archived (terminated) sandboxes in the namespace.
   *
   * Archived sandboxes are terminated sandboxes parked in the server's
   * archived sandboxes store until the server-configured TTL expires.
   */
  async listArchived(
    options?: ListArchivedSandboxesOptions,
  ): Promise<Traced<ListArchivedSandboxesResponse>> {
    const { traceId, json } = await this.#owner.request((native) =>
      native.listArchivedSandboxes(
        options?.limit ?? null,
        options?.cursor ?? null,
        options?.direction ?? null,
      ),
    );
    const parsed = JSON.parse(json) as {
      sandboxes?: Record<string, unknown>[];
      prev_cursor?: string;
      next_cursor?: string;
    };
    const sandboxes = (parsed.sandboxes ?? []).map(
      (s) => parseResponse<ArchivedSandboxInfo>(s, "sandboxId"),
    );
    const response: ListArchivedSandboxesResponse = {
      sandboxes,
      prevCursor: parsed.prev_cursor,
      nextCursor: parsed.next_cursor,
    };
    return Object.assign(response, { traceId });
  }

  /** Get a single archived sandbox by id. */
  async getArchived(sandboxId: string): Promise<Traced<ArchivedSandboxInfo>> {
    return this.tracedJson<ArchivedSandboxInfo>(
      (native) => native.getArchivedSandbox(sandboxId),
      "sandboxId",
      { sandboxId, notFoundKind: "sandbox" },
    );
  }

  /** Read persisted logs for a sandbox. */
  async getLogs(
    sandboxId: string,
    options?: GetSandboxLogsOptions,
  ): Promise<Traced<SandboxLogsResponse>> {
    const body = {
      sandbox_id: sandboxId,
      levels: options?.levels ?? [],
      process_ids: options?.processIds ?? [],
      next_token: options?.nextToken,
      head: options?.head,
      tail: options?.tail,
      body: options?.body,
    };
    const { traceId, json } = await this.#owner.request(
      (native) => native.getSandboxLogs(JSON.stringify(body)),
      { sandboxId, notFoundKind: "sandbox" },
    );
    return Object.assign(JSON.parse(json) as SandboxLogsResponse, { traceId });
  }

  /** List sandbox processes available as persisted-log filters. */
  async listLogProcesses(
    sandboxId: string,
  ): Promise<Traced<SandboxProcessLogFiltersResponse>> {
    const { traceId, json } = await this.#owner.request(
      (native) => native.listSandboxLogProcesses(sandboxId),
      { sandboxId, notFoundKind: "sandbox" },
    );
    return Object.assign(JSON.parse(json) as SandboxProcessLogFiltersResponse, {
      traceId,
    });
  }

  /**
   * Update properties or resize a running sandbox. Which runtimes and
   * dimensions support a live resize is decided by the server, whose policy
   * error is thrown unchanged.
   * Resource names match create. Resize waits by default; wait=false returns
   * admission. Timeout leaves the resize running and reports its generation.
   * Wait, timeout, and pollInterval are ignored on non-resource updates.
   * A no-op returns current resources with absent or earlier resize metadata.
   */
  async update(
    sandboxId: string,
    options: UpdateSandboxOptions,
  ): Promise<Traced<SandboxInfo>> {
    const body: Record<string, unknown> = {};
    const resources: Record<string, number> = {};
    for (const [field, wire, value] of [
      ["cpus", "cpus", options.cpus],
      ["memoryMb", "memory_mb", options.memoryMb],
      ["diskMb", "disk_mb", options.diskMb],
    ] as const) {
      if (value === undefined) continue;
      if (typeof value !== "number" || !Number.isSafeInteger(value) || value <= 0) {
        throw new SandboxError(
          `${field} ${String(value)} must be a finite positive ${field === "cpus" ? "whole-vCPU count" : "integer number of MiB"}`,
        );
      }
      resources[wire] = value;
    }
    const resizing = Object.keys(resources).length > 0;
    if (resizing) {
      validateResizeWait(options);
      if (
        options.name != null ||
        options.allowUnauthenticatedAccess != null ||
        options.exposedPorts != null ||
        options.autoResume != null ||
        options.network !== undefined
      ) {
        throw new SandboxError(
          "resources cannot be combined with other sandbox update fields",
        );
      }
      body.resources = resources;
    }
    if (options.autoResume != null) body.auto_resume = options.autoResume;
    if (options.name != null) body.name = options.name;
    if (options.allowUnauthenticatedAccess != null) {
      body.allow_unauthenticated_access = options.allowUnauthenticatedAccess;
    }
    if (options.exposedPorts != null) {
      body.exposed_ports = normalizeUserPorts(options.exposedPorts);
    }
    // Tri-state network policy: omit to keep the current policy, `null` to
    // clear it to unrestricted egress, an object to replace it.
    if (options.network !== undefined) {
      body.network =
        options.network === null ? null : toSnakeKeys(options.network);
    }
    if (Object.keys(body).length === 0) {
      throw new SandboxError(
        "At least one sandbox update field must be provided.",
      );
    }
    return this.tracedJson<SandboxInfo>(
      (native) => resizing
        ? native.updateSandbox(
            sandboxId, JSON.stringify(body), options.wait ?? true,
            options.timeout ?? 300, options.pollInterval ?? 1,
          )
        : native.updateSandbox(sandboxId, JSON.stringify(body)),
      "sandboxId",
      { sandboxId, notFoundKind: "sandbox" },
    );
  }

  /** Wait for this exact generation. Timeout leaves the resize running. */
  async waitForResourceResize(
    sandboxId: string,
    generation: number,
    options: ResourceResizeWaitOptions = {},
  ): Promise<Traced<SandboxInfo>> {
    validateResizeWait(options);
    if (!Number.isSafeInteger(generation) || generation < 1) {
      throw new SandboxError("generation must be a positive safe integer");
    }
    return this.tracedJson<SandboxInfo>(
      (native) => native.waitForResourceResize(
        sandboxId, generation, options.timeout ?? 300, options.pollInterval ?? 1,
      ),
      "sandboxId",
      { sandboxId, notFoundKind: "sandbox" },
    );
  }

  /** Get the current proxy port settings for a sandbox. */
  async getPortAccess(sandboxId: string): Promise<SandboxPortAccess> {
    const info = await this.get(sandboxId);
    return {
      allowUnauthenticatedAccess: info.allowUnauthenticatedAccess ?? false,
      exposedPorts: dedupeAndSortPorts(info.exposedPorts ?? []),
      ingressEndpoint: info.ingressEndpoint,
      sandboxUrl: info.sandboxUrl,
    };
  }

  /** Add one or more user ports to the sandbox proxy allowlist. */
  async exposePorts(
    sandboxId: string,
    ports: number[],
    options?: { allowUnauthenticatedAccess?: boolean },
  ): Promise<SandboxInfo> {
    return withLifecycleClient(this, async (client) => {
      const requestedPorts = normalizeUserPorts(ports);
      const current = await client.getPortAccess(sandboxId);
      const desiredPorts = dedupeAndSortPorts([
        ...current.exposedPorts,
        ...requestedPorts,
      ]);
      return client.update(sandboxId, {
        allowUnauthenticatedAccess:
          options?.allowUnauthenticatedAccess ??
          current.allowUnauthenticatedAccess,
        exposedPorts: desiredPorts,
      });
    });
  }

  /** Remove one or more user ports from the sandbox proxy allowlist. */
  async unexposePorts(
    sandboxId: string,
    ports: number[],
  ): Promise<SandboxInfo> {
    return withLifecycleClient(this, async (client) => {
      const requestedPorts = normalizeUserPorts(ports);
      const current = await client.getPortAccess(sandboxId);
      const toRemove = new Set(requestedPorts);
      const desiredPorts = current.exposedPorts.filter(
        (port) => !toRemove.has(port),
      );
      return client.update(sandboxId, {
        allowUnauthenticatedAccess: desiredPorts.length
          ? current.allowUnauthenticatedAccess
          : false,
        exposedPorts: desiredPorts,
      });
    });
  }

  /** Terminate and delete a sandbox. */
  async delete(sandboxId: string): Promise<void> {
    await this.#owner.request((native) => native.deleteSandbox(sandboxId), {
      sandboxId,
      notFoundKind: "sandbox",
    });
  }

  /**
   * Suspend a named sandbox, preserving its state for later resume.
   *
   * Only sandboxes created with a `name` can be suspended; ephemeral sandboxes
   * cannot. By default blocks until the sandbox is fully `Suspended`. Pass
   * `{ wait: false }` to return immediately after the request is sent
   * (fire-and-return); the server processes the suspend asynchronously.
   *
   * The server answers as soon as the suspend completes. When its wait runs
   * out first, or the server does not support waiting, the rest of `timeout`
   * is spent polling every `pollInterval` seconds.
   */
  async suspend(
    sandboxId: string,
    options?: SuspendResumeOptions,
  ): Promise<void> {
    return withLifecycleClient(this, async (client) => {
      await client.changeLifecycle(
        sandboxId,
        "suspend",
        SandboxStatus.SUSPENDED,
        (native) => native.suspendSandbox(sandboxId),
        (native, waitSec) => native.suspendSandboxAndWait(sandboxId, waitSec),
        options,
      );
    });
  }

  /**
   * Resume a suspended sandbox and bring it back to `Running`.
   *
   * By default blocks until the sandbox is `Running` and routable. Pass
   * `{ wait: false }` to return immediately after the request is sent
   * (fire-and-return); the server processes the resume asynchronously.
   *
   * The server answers as soon as the sandbox runs. When its wait runs out
   * first, or the server does not support waiting, the rest of `timeout` is
   * spent polling every `pollInterval` seconds.
   */
  async resume(
    sandboxId: string,
    options?: SuspendResumeOptions,
  ): Promise<void> {
    return withLifecycleClient(this, async (client) => {
      await client.changeLifecycle(
        sandboxId,
        "resume",
        SandboxStatus.RUNNING,
        (native) => native.resumeSandbox(sandboxId),
        (native, waitSec) => native.resumeSandboxAndWait(sandboxId, waitSec),
        options,
      );
    });
  }

  /**
   * Send a suspend or resume. With `wait`, the server waits for `target` and
   * answers whether it was reached; when its wait runs out first, the rest of
   * the timeout is spent polling.
   */
  private async changeLifecycle(
    sandboxId: string,
    action: "suspend" | "resume",
    target: SandboxStatus,
    send: (native: NativeSandboxClient) => Promise<string>,
    sendAndWait: (native: NativeSandboxClient, waitSec: number) => Promise<boolean>,
    options?: SuspendResumeOptions,
  ): Promise<void> {
    const context = { sandboxId, notFoundKind: "sandbox" } as const;
    if (options?.wait === false) {
      await this.#owner.request(send, context);
      return;
    }
    const timeout = options?.timeout ?? 300;
    const pollInterval = options?.pollInterval ?? 1;
    const deadline = Date.now() + timeout * 1000;
    let settled: boolean;
    try {
      settled = await this.#owner.request(
        (native) => sendAndWait(native, timeout),
        context,
      );
    } catch (error) {
      if (!(error instanceof RemoteAPIError) || error.statusCode !== 409) {
        throw error;
      }
      // The request failed or another one superseded it. A concurrent
      // request may still have reached the target.
      if ((await this.get(sandboxId)).status === target) return;
      throw error;
    }
    if (settled) return;
    while (Date.now() < deadline) {
      const info = await this.get(sandboxId);
      if (info.status === target) return;
      if (info.status === SandboxStatus.TERMINATED) {
        throw new SandboxError(
          `Sandbox ${sandboxId} terminated while waiting for ${action}`,
        );
      }
      await sleep(pollInterval * 1000);
    }
    throw new SandboxError(
      `Sandbox ${sandboxId} did not ${action} within ${timeout}s`,
    );
  }

  /**
   * Attach a registered file system to a running sandbox at `mountPath`.
   *
   * The mount completes asynchronously on the dataplane; the returned
   * `SandboxInfo` already reflects the new entry in `fileSystems`.
   *
   * `options.snapshotId` pins the mount to a specific filesystem snapshot
   * and requires `options.readOnly: true`.
   */
  async attachFileSystem(
    sandboxId: string,
    fileSystemId: string,
    mountPath: string,
    options?: AttachFileSystemOptions,
  ): Promise<Traced<SandboxInfo>> {
    requireReadOnlySnapshotPin(
      fileSystemId,
      mountPath,
      options?.readOnly,
      options?.snapshotId,
    );
    return this.tracedJson<SandboxInfo>(
      (native) =>
        native.attachFileSystem(
          sandboxId,
          fileSystemId,
          mountPath,
          options?.readOnly === true,
          options?.prefetch === true,
          options?.snapshotId ?? null,
          options?.owner ?? null,
        ),
      "sandboxId",
      { sandboxId, notFoundKind: "sandbox" },
    );
  }

  /**
   * Detach the file system mounted at `mountPath` from a running sandbox.
   *
   * The unmount completes asynchronously on the dataplane; the returned
   * `SandboxInfo` already reflects the removed `fileSystems` entry.
   */
  async detachFileSystem(
    sandboxId: string,
    mountPath: string,
  ): Promise<Traced<SandboxInfo>> {
    return this.tracedJson<SandboxInfo>(
      (native) => native.detachFileSystem(sandboxId, mountPath),
      "sandboxId",
      { sandboxId, notFoundKind: "sandbox" },
    );
  }

  /**
   * Claim a warm sandbox from a pool, creating one if no warm containers are
   * available. Claim-specific file systems are ready before the sandbox is
   * reported as running.
   */
  async claim(
    poolId: string,
    options?: ClaimSandboxOptions,
  ): Promise<Traced<CreateSandboxResponse>> {
    const requestJson =
      options?.fileSystems != null && options.fileSystems.length > 0
        ? JSON.stringify({
            file_systems: options.fileSystems.map(fileSystemMountToWire),
          })
        : undefined;
    return this.tracedJson<CreateSandboxResponse>(
      (native) =>
        requestJson == null
          ? native.claimSandbox(poolId)
          : native.claimSandbox(poolId, requestJson),
      "sandboxId",
      { poolId, notFoundKind: "pool" },
    );
  }

  /**
   * Live-copy a running sandbox.
   *
   * The server creates `times` running copies from the source sandbox. Partial
   * responses can include failed copies; inspect each returned sandbox's
   * `status` and `reason`.
   */
  async copy(
    sandboxId: string,
    options?: CopySandboxOptions,
  ): Promise<Traced<CopySandboxResponse>> {
    const times = options?.times ?? 1;
    if (!Number.isInteger(times) || times < 1) {
      throw new SandboxError("times must be a positive integer");
    }
    return this.withRequestTimeout(options?.requestTimeout, async (client) => {
      const { traceId, json } = await client.#owner.request(
        (native) => native.copySandbox(sandboxId, times),
        { sandboxId, notFoundKind: "sandbox" },
      );
      const parsed = JSON.parse(json) as {
        source_sandbox_id: string;
        sandboxes: unknown[];
      };
      return {
        sourceSandboxId: parsed.source_sandbox_id,
        sandboxes: parsed.sandboxes.map((sandbox) =>
          parseResponse<CopiedSandboxResponse>(sandbox, "sandboxId"),
        ),
        traceId,
      };
    });
  }

  // --- Snapshots ---

  /**
   * Request a snapshot of a running sandbox's filesystem.
   *
   * This call **returns immediately** with a `snapshotId` and `in_progress`
   * status — the snapshot is created asynchronously. Poll `getSnapshot()` until
   * `local_ready`, `completed`, or `failed`, or use `snapshotAndWait()` to
   * block automatically.
   */
  async snapshot(
    sandboxId: string,
    options?: SnapshotOptions,
  ): Promise<CreateSnapshotResponse> {
    const { json } = await this.#owner.request(
      (native) =>
        native.createSnapshot(sandboxId, options?.snapshotType ?? null),
      { sandboxId, notFoundKind: "sandbox" },
    );
    return parseSnapshot<CreateSnapshotResponse>(JSON.parse(json));
  }

  /** Get current status and metadata for a snapshot by ID. */
  async getSnapshot(snapshotId: string): Promise<Traced<SnapshotInfo>> {
    const { traceId, json } = await this.#owner.request(
      (native) => native.getSnapshot(snapshotId),
    );
    return Object.assign(parseSnapshot<SnapshotInfo>(JSON.parse(json)), { traceId });
  }

  /** List all snapshots in the namespace. */
  async listSnapshots(): Promise<Traced<SnapshotInfo[]>> {
    return parseSnapshotList(
      await this.#owner.request((native) => native.listSnapshots()),
    );
  }

  /**
   * List snapshots taken from one sandbox (its ID or name), from the
   * sandbox's own listing rather than the whole namespace's.
   */
  async listSandboxSnapshots(sandboxId: string): Promise<Traced<SnapshotInfo[]>> {
    return parseSnapshotList(
      await this.#owner.request((native) => native.listSandboxSnapshots(sandboxId)),
    );
  }

  /** Delete a snapshot by ID. */
  async deleteSnapshot(snapshotId: string): Promise<void> {
    await this.#owner.request((native) => native.deleteSnapshot(snapshotId));
  }

  /**
   * Create a snapshot and block until it is locally ready.
   *
   * Combines `snapshot()` with polling `getSnapshot()` until `local_ready`
   * or `completed`. Pass `{ waitUntil: "completed" }` when durable
   * `snapshotUri` metadata is required.
   */
  async snapshotAndWait(
    sandboxId: string,
    options?: SnapshotAndWaitOptions,
  ): Promise<Traced<SnapshotInfo>> {
    return withLifecycleClient(this, async (client) => {
      const timeout = options?.timeout ?? 300;
      const pollInterval = options?.pollInterval ?? 1;
      const waitUntil = options?.waitUntil ?? "local_ready";

      const result = await client.snapshot(sandboxId, {
        snapshotType: options?.snapshotType,
      });
      const deadline = Date.now() + timeout * 1000;

      while (Date.now() < deadline) {
        const info = await client.getSnapshot(result.snapshotId);
        if (snapshotStatusSatisfiesWaitCondition(info.status, waitUntil))
          return info;
        if (info.status === SnapshotStatus.FAILED) {
          throw new SandboxError(
            `Snapshot ${result.snapshotId} failed: ${info.error}`,
          );
        }
        if (info.status === SnapshotStatus.DELETING) {
          throw new SandboxError(
            `Snapshot ${result.snapshotId} is being deleted`,
          );
        }
        await sleep(pollInterval * 1000);
      }

      throw new SandboxError(
        `Snapshot ${result.snapshotId} did not reach ${waitUntil} within ${timeout}s`,
      );
    });
  }

  // --- Pools ---

  /** Create a new sandbox pool with warm pre-booted containers. */
  async createPool(
    options: CreatePoolOptions,
  ): Promise<CreateSandboxPoolResponse> {
    const gpus = gpuRequest(options.gpu, options.gpus, options.gpuModel);
    const body: Record<string, unknown> = {
      image: options.image,
      resources: {
        cpus: options.cpus ?? 1.0,
        memory_mb: options.memoryMb ?? 1024,
        ...(options.diskMb != null ? { disk_mb: options.diskMb } : {}),
        ...(gpus != null ? { gpus } : {}),
      },
      timeout_secs: options.timeoutSecs ?? 0,
    };

    if (options.capabilities != null) body.capabilities = options.capabilities;
    if (options.entrypoint != null) body.entrypoint = options.entrypoint;
    if (options.maxContainers != null)
      body.max_containers = options.maxContainers;
    if (options.warmContainers != null)
      body.warm_containers = options.warmContainers;
    if (options.network != null) body.network = toSnakeKeys(options.network);

    return this.plainJson<CreateSandboxPoolResponse>(
      (native) => native.createPool(JSON.stringify(body)),
      "poolId",
    );
  }

  /** Get current state and metadata for a sandbox pool by ID. */
  async getPool(poolId: string): Promise<SandboxPoolInfo> {
    return this.plainJson<SandboxPoolInfo>(
      (native) => native.getPool(poolId),
      "poolId",
      { poolId, notFoundKind: "pool" },
    );
  }

  /** List all sandbox pools in the namespace. */
  async listPools(): Promise<Traced<SandboxPoolInfo[]>> {
    const { traceId, json } = await this.#owner.request((native) => native.listPools());
    const parsed = JSON.parse(json) as { pools?: Record<string, unknown>[] };
    const pools = (parsed.pools ?? []).map(
      (p) => parseResponse<SandboxPoolInfo>(p, "poolId"),
    );
    return Object.assign(pools, { traceId });
  }

  /**
   * Replace a pool configuration. Omit `network` to keep the pool's current
   * network policy, set it to replace the policy, or pass `null` to remove the
   * policy entirely. On a change the service recycles the pool's unclaimed
   * warm containers onto the new policy, while containers already claimed by
   * sandboxes keep the policy they booted with. CPU, memory, disk, GPU
   * allocation, image, and entrypoint changes likewise recycle unclaimed warm
   * containers asynchronously. If suitable capacity is unavailable, stale warm
   * containers are not used as a fallback.
   */
  async updatePool(
    poolId: string,
    options: UpdatePoolOptions,
  ): Promise<SandboxPoolInfo> {
    const gpus = gpuRequest(options.gpu, options.gpus, options.gpuModel);
    const body: Record<string, unknown> = {
      image: options.image,
      resources: {
        cpus: options.cpus ?? 1.0,
        memory_mb: options.memoryMb ?? 1024,
        ...(options.diskMb != null ? { disk_mb: options.diskMb } : {}),
        ...(gpus != null ? { gpus } : {}),
      },
      timeout_secs: options.timeoutSecs ?? 0,
    };

    if (options.entrypoint != null) body.entrypoint = options.entrypoint;
    if (options.maxContainers != null)
      body.max_containers = options.maxContainers;
    if (options.warmContainers != null)
      body.warm_containers = options.warmContainers;
    // Tri-state: omit to keep the current policy, `null` to clear it, an
    // object to replace it.
    if (options.network !== undefined) {
      body.network =
        options.network === null ? null : toSnakeKeys(options.network);
    }

    return this.plainJson<SandboxPoolInfo>(
      (native) => native.updatePool(poolId, JSON.stringify(body)),
      "poolId",
      { poolId, notFoundKind: "pool" },
    );
  }

  /** Delete a sandbox pool. Fails if the pool has active containers. */
  async deletePool(poolId: string): Promise<void> {
    await this.#owner.request((native) => native.deletePool(poolId), {
      poolId,
      notFoundKind: "pool",
    });
  }

  // --- Connect ---

  /** Return a `Sandbox` handle for an existing running sandbox without verifying it exists. */
  connect(
    identifier: string,
    proxyUrl?: string,
    routingHint?: string,
    requestTimeout?: number,
    explicitProxyUrl?: string,
  ): Sandbox {
    const explicitProxyUrlProvided = arguments.length >= 5;
    const resolvedExplicitProxyUrl = explicitProxyUrlProvided
      ? (explicitProxyUrl ?? undefined)
      : (proxyUrl ?? explicitProxyUrlOverride() ?? undefined);
    // Lazy routing must remain usable even if the issuing client closes.
    const client = acquire(this);
    try {
      const options = {
        [routingClient]: { client, owner: client.#owner },
        sandboxId: identifier,
        proxyUrl,
        explicitProxyUrl: resolvedExplicitProxyUrl,
        apiKey: this.#clientOptions.apiKey,
        organizationId: this.#clientOptions.organizationId,
        projectId: this.#clientOptions.projectId,
        routingHint,
        resolveProxyInfo: (currentIdentifier: string) =>
          withLifecycleClient(client, (request) =>
            request.resolveRoutingInfo(currentIdentifier, requestTimeout),
          ),
        requestTimeout,
      };
      return new Sandbox(options);
    } catch (error) {
      client.close();
      throw error;
    }
  }

  /**
   * Create a sandbox, wait for it to reach `Running`, and return a connected handle.
   *
   * The create waits on the server, which answers as soon as the sandbox
   * runs, with `requestTimeout` as the wait budget. The returned `Sandbox`
   * auto-terminates when `terminate()` is called.
   *
   * **When the wait runs out the sandbox is not deleted.** A `SandboxPending`
   * is thrown with the sandbox id, and the sandbox keeps its place in the
   * queue and starts whenever capacity arrives; `connect` with that id to
   * collect it, or `delete` it to give up. Pass
   * `cancelOnTimeout: true` for the previous behaviour (delete, then throw
   * `SandboxError`), or set `maxPendingSecs` to let the server fail it after
   * a bound. A pool claim (`poolId`) answers from the server-side wait; a
   * claim that is still starting is then waited on the same way.
   */
  async createAndConnect(options?: CreateAndConnectOptions): Promise<Sandbox> {
    if (
      options?.poolId != null &&
      (options.allowUnauthenticatedAccess != null || options.exposedPorts != null)
    ) {
      throw new SandboxError(
        "allowUnauthenticatedAccess and exposedPorts cannot be combined with poolId: " +
          "pool claims inherit access settings from the pool.",
      );
    }
    const requestTimeout =
      options?.requestTimeout ??
      options?.startupTimeout ??
      this.requestTimeoutMs / 1000;
    return this.withRequestTimeout(requestTimeout, (client) =>
      client.createAndConnectWithin(options, requestTimeout),
    );
  }

  private async createAndConnectWithin(
    options: CreateAndConnectOptions | undefined,
    requestTimeout: number,
  ): Promise<Sandbox> {
    const opStart = nowMs();
    const deadline = Date.now() + secondsToMillis(requestTimeout);
    logSdkTimingEvent("sandbox.create", "start", {
      request_timeout_s: requestTimeout,
      image: options?.image,
      pool_id: options?.poolId,
    });

    // claim() never sends options.name to the server, so only create() should fall
    // back to it locally when the server response omits a name.
    const requestedName =
      options?.poolId != null ? null : (options?.name ?? null);
    const createStart = nowMs();
    let result: Traced<CreateSandboxResponse>;
    if (
      options?.poolId != null &&
      (options.networkMembership != null || options.allowIn != null || options.denyIn != null)
    ) {
      throw new SandboxError("Network membership and inbound rules cannot be set when claiming a pool sandbox");
    }
    if (options?.poolId != null && options.capabilities != null) {
      throw new SandboxError("capabilities cannot be set when claiming from a pool");
    }
    if (options?.poolId != null && options.autoResume != null) {
      throw new SandboxError("autoResume cannot be set when claiming from a pool");
    }
    if (options?.poolId != null) {
      result = await this.claim(options.poolId, {
        fileSystems: options.fileSystems,
      });
      logSdkTiming("sandbox.create", "claim_response", createStart, {
        sandbox_id: result.sandboxId,
        status: result.status,
        server_trace_id: result.traceId,
      });
    } else {
      // The server waits on its own state changes and answers as soon as the
      // sandbox runs, fails, or the request timeout (less a response grace)
      // runs out. A timed-out sandbox stays queued.
      const body = SandboxClient.buildCreateRequestBody({
        ...options,
        wait: undefined,
      });
      result = await this.tracedJson<CreateSandboxResponse>(
        (native) => native.createSandboxAndWait(JSON.stringify(body)),
        "sandboxId",
      );
      logSdkTiming("sandbox.create", "create_response", createStart, {
        sandbox_id: result.sandboxId,
        status: result.status,
        server_trace_id: result.traceId,
      });
    }
    if (result.status === SandboxStatus.RUNNING) {
      const explicitProxyUrl =
        options?.proxyUrl ?? explicitProxyUrlOverride() ?? undefined;
      const selectedProxyUrl = await this.#owner.selectSandboxProxyUrl(
        result.sandboxId,
        result.sandboxUrl ?? null,
        result.ingressEndpoint ?? null,
        explicitProxyUrl ?? null,
      );
      const sandbox = this.connect(
        result.sandboxId,
        selectedProxyUrl,
        result.routingHint,
        requestTimeout,
        explicitProxyUrl,
      );
      sandbox._setOwner(this);
      sandbox.traceId = result.traceId;
      sandbox._setLifecycleIdentifier(result.sandboxId);
      sandbox._setName(result.name ?? requestedName);
      logSdkTiming("sandbox.create", "complete", opStart, {
        sandbox_id: result.sandboxId,
        status: SandboxStatus.RUNNING,
        server_trace_id: result.traceId,
      });
      return sandbox;
    }
    if (
      result.status === SandboxStatus.SUSPENDED ||
      result.status === SandboxStatus.TERMINATED ||
      result.status === SandboxStatus.FAILED
    ) {
      throw startupFailure(result.sandboxId, result.status, {
        errorDetails: result.errorDetails,
        terminationReason: result.terminationReason ?? result.reason,
      });
    }
    const sandboxId = result.sandboxId;
    const traceId = result.traceId;

    // A `timeout` answer: the sandbox exists and keeps its place in the
    // queue. Poll it with whatever budget is left (a zero budget observes its
    // state once without sleeping).
    const remaining = Math.max(0, (deadline - Date.now()) / 1000);
    const observed = await this.waitForSandbox(
      sandboxId,
      remaining,
      options?.pollInterval ?? DEFAULT_WAIT_POLL_INTERVAL_SEC,
    );
    const sandbox = await this.settleWait(observed, {
      budget: requestTimeout,
      proxyUrl: options?.proxyUrl,
      requestTimeout,
      cancelOnTimeout: options?.cancelOnTimeout ?? false,
      requestedName,
      ownsSandbox: true,
      traceId,
    });
    logSdkTiming("sandbox.create", "complete", opStart, {
      sandbox_id: sandboxId,
      status: SandboxStatus.RUNNING,
      server_trace_id: traceId,
      routing_hint: observed.routingHint,
      ingress_endpoint: observed.ingressEndpoint,
      sandbox_url: observed.sandboxUrl,
    });
    return sandbox;
  }
}

function startupFailure(
  sandboxId: string,
  status: SandboxStatus | string,
  options: { errorDetails?: unknown; terminationReason?: string },
): SandboxError {
  return new SandboxError(formatStartupFailureMessage(sandboxId, status, options), {
    reason: options.terminationReason,
    sandboxId,
  });
}

function resolveRequestTimeoutMs(options?: {
  requestTimeout?: number;
  timeoutMs?: number;
}): number {
  if (options?.requestTimeout != null) {
    return secondsToMillis(options.requestTimeout);
  }
  if (options?.timeoutMs != null) {
    validateTimeoutMs(options.timeoutMs);
    return options.timeoutMs;
  }
  return defaults.DEFAULT_HTTP_TIMEOUT_MS;
}

function secondsToMillis(seconds: number): number {
  if (!Number.isFinite(seconds) || seconds <= 0) {
    throw new SandboxError(
      "requestTimeout must be a positive number of seconds",
    );
  }
  return Math.ceil(seconds * 1000);
}

function validateTimeoutMs(timeoutMs: number): void {
  if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
    throw new SandboxError(
      "timeoutMs must be a positive number of milliseconds",
    );
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function snapshotStatusSatisfiesWaitCondition(
  status: SnapshotStatus,
  waitUntil: SnapshotWaitCondition,
): boolean {
  if (waitUntil === "local_ready") {
    return (
      status === SnapshotStatus.LOCAL_READY ||
      status === SnapshotStatus.COMPLETED
    );
  }
  return status === SnapshotStatus.COMPLETED;
}

function formatStartupFailureMessage(
  sandboxId: string,
  status: SandboxStatus | string,
  options: {
    errorDetails?: unknown;
    terminationReason?: string;
  },
): string {
  let prefix =
    status === SandboxStatus.TERMINATED
      ? `Sandbox ${sandboxId} terminated during startup`
      : `Sandbox ${sandboxId} became ${status} during startup`;
  if (options.terminationReason) {
    prefix += ` (${options.terminationReason})`;
  }
  const detail = formatErrorDetails(options.errorDetails);
  if (detail) {
    return `${prefix}: ${detail}`;
  }
  return prefix;
}

const RESERVED_SANDBOX_MANAGEMENT_PORT = 9501;

function normalizeUserPorts(ports: number[]): number[] {
  return dedupeAndSortPorts(ports.map(validateUserPort));
}

function validateUserPort(port: number): number {
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new SandboxError(`invalid port '${port}'`);
  }
  if (port === RESERVED_SANDBOX_MANAGEMENT_PORT) {
    throw new SandboxError("port 9501 is reserved for sandbox management");
  }
  return port;
}

function dedupeAndSortPorts(ports: number[]): number[] {
  return [...new Set(ports)].sort((a, b) => a - b);
}

function validateResizeWait(options: ResourceResizeWaitOptions): void {
  const timeout = options.timeout ?? 300;
  const poll = options.pollInterval ?? 1;
  if (typeof timeout !== "number" || !Number.isFinite(timeout) || timeout < 0) {
    throw new SandboxError("timeout must be finite and non-negative");
  }
  if (typeof poll !== "number" || !Number.isFinite(poll) || poll <= 0) {
    throw new SandboxError("pollInterval must be finite and positive");
  }
}

/** Parse a `{ snapshots: [...] }` listing into traced snapshot records. */
function parseSnapshotList({ traceId, json }: TracedJson): Traced<SnapshotInfo[]> {
  const parsed = JSON.parse(json) as { snapshots?: unknown } | null;
  if (parsed !== null && (typeof parsed !== "object" || Array.isArray(parsed))) {
    throw new SandboxError("Invalid snapshot list response: expected an object");
  }
  const records = parsed?.snapshots ?? [];
  if (!Array.isArray(records)) {
    throw new SandboxError("Invalid snapshot list response: snapshots must be an array");
  }
  const snapshots = records.map((s) => parseSnapshot<SnapshotInfo>(s));
  return Object.assign(snapshots, { traceId });
}
