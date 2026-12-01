import { afterEach, describe, expect, it, vi } from "vitest";
import {
  __setNativeSandboxBindingForTest,
  type NativeObservabilityClient,
  type NativeSandboxBinding,
} from "../src/native-sandbox.js";
import {
  ObservabilityClient,
  attachWithSeedKey,
  buildAttachShellCommand,
  buildHostedProxyEnv,
  mintBootstrapToken,
  mintProxyToken,
} from "../src/observability.js";
import { RemoteAPIError, SandboxError } from "../src/errors.js";

function installFakeObservabilityBinding() {
  const ctorArgs: unknown[][] = [];
  const methods: Record<string, ReturnType<typeof vi.fn>> = {
    createBootstrapToken: vi.fn(async () => ({
      traceId: "trace-boot",
      json: JSON.stringify({
        org_id: "org_acme",
        project_id: "prj_demo",
        sandbox_id: "sbx_ext_1",
        provider: "e2b",
        template_id: "agent-v1",
        bootstrap_token: "obsd_boot.abc.def",
        bootstrap_expires_at: 1800000120,
        proxy_token: "obsd_pxy.abc.def",
        proxy_expires_at: 1800003600,
        ingest_endpoint: "https://ingest.tensorlake.ai",
        gateway_url: "https://proxy.tensorlake.ai:8443",
        proxy_env: {
          HTTP_PROXY: "https://obsd_pxy.abc.def:@proxy.tensorlake.ai:8443",
          HTTPS_PROXY: "https://obsd_pxy.abc.def:@proxy.tensorlake.ai:8443",
          http_proxy: "https://obsd_pxy.abc.def:@proxy.tensorlake.ai:8443",
          https_proxy: "https://obsd_pxy.abc.def:@proxy.tensorlake.ai:8443",
        },
      }),
    })),
    listSandboxes: vi.fn(async () => ({
      traceId: "trace-sbx",
      json: JSON.stringify({ sandboxes: [{ sandbox_id: "sbx_ext_1" }] }),
    })),
    listAlerts: vi.fn(async () => ({
      traceId: "trace-alerts",
      json: JSON.stringify({ alerts: [{ rule_id: "PUBLIC_PORT_SCAN" }] }),
    })),
    listRules: vi.fn(async () => ({
      traceId: "trace-rules",
      json: JSON.stringify({ rules: [{ rule_id: "PUBLIC_PORT_SCAN" }] }),
    })),
    getPolicy: vi.fn(async () => ({
      traceId: "trace-get-pol",
      json: JSON.stringify({ policy: { egress_allowlist: ["api.openai.com"] } }),
    })),
    putPolicy: vi.fn(async () => ({
      traceId: "trace-put-pol",
      json: JSON.stringify({ status: "ok" }),
    })),
    getBandwidthUsage: vi.fn(async () => ({
      traceId: "trace-bw",
      json: JSON.stringify({ total_bytes: 4096 }),
    })),
    getTimeline: vi.fn(async () => {
      throw new Error(
        JSON.stringify({
          category: "remote_api",
          status: 404,
          message: "sandbox not found",
        }),
      );
    }),
  };

  const mintBootstrap = vi.fn(async () => "obsd_boot.offline.sig");
  const mintProxy = vi.fn(async () => "obsd_pxy.offline.sig");
  const buildProxyEnv = vi.fn(async () =>
    JSON.stringify({
      HTTP_PROXY: "https://obsd_pxy.offline.sig:@proxy.tensorlake.ai:8443",
      HTTPS_PROXY: "https://obsd_pxy.offline.sig:@proxy.tensorlake.ai:8443",
      http_proxy: "https://obsd_pxy.offline.sig:@proxy.tensorlake.ai:8443",
      https_proxy: "https://obsd_pxy.offline.sig:@proxy.tensorlake.ai:8443",
    }),
  );
  const buildCmd = vi.fn(
    async (opts: { endpoint: string; bootstrapToken: string; sandboxId: string }) =>
      `obsd daemon --endpoint ${opts.endpoint} --sandbox-id ${opts.sandboxId} --tok ${opts.bootstrapToken}`,
  );

  const binding: NativeSandboxBinding = {
    validateManagedName: vi.fn(),
    NativeSandboxClient: class {} as unknown as NativeSandboxBinding["NativeSandboxClient"],
    NativeSandboxProxyClient:
      class {} as unknown as NativeSandboxBinding["NativeSandboxProxyClient"],
    NativeObservabilityClient: class {
      constructor(...args: unknown[]) {
        ctorArgs.push(args);
        return methods as unknown as NativeObservabilityClient;
      }
    } as unknown as NativeSandboxBinding["NativeObservabilityClient"],
    mintBootstrapToken: mintBootstrap,
    mintProxyToken: mintProxy,
    buildHostedProxyEnv: buildProxyEnv,
    buildAttachShellCommand: buildCmd,
  };

  __setNativeSandboxBindingForTest(binding);
  return { ctorArgs, methods, mintBootstrap, mintProxy, buildProxyEnv, buildCmd };
}

describe("ObservabilityClient", () => {
  afterEach(() => {
    __setNativeSandboxBindingForTest(undefined);
    vi.restoreAllMocks();
  });

  it("exchanges API key for bootstrap credentials and attaches via execFn", async () => {
    const stub = installFakeObservabilityBinding();
    const client = new ObservabilityClient({
      apiUrl: "https://api.tensorlake.ai",
      apiKey: "tl_test_key",
      namespace: "prj_demo",
      timeoutMs: 15_000,
    });

    expect(stub.ctorArgs[0]?.slice(0, 5)).toEqual([
      "https://api.tensorlake.ai",
      "tl_test_key",
      null,
      null,
      "prj_demo",
    ]);
    expect(stub.ctorArgs[0]?.[6]).toBe(15);

    const ran: string[] = [];
    const res = await client.attach(
      async (cmd) => {
        ran.push(cmd);
        return { exitCode: 0 };
      },
      {
        sandboxId: "sbx_ext_1",
        provider: "e2b",
        templateId: "agent-v1",
        tags: { team: "ml" },
      },
    );

    expect(res.credentials.bootstrap_token).toBe("obsd_boot.abc.def");
    expect(res.credentials.traceId).toBe("trace-boot");
    expect(res.execResult).toEqual({ exitCode: 0 });
    expect(ran).toHaveLength(1);
    expect(ran[0]).toContain("https://ingest.tensorlake.ai");
    expect(ran[0]).toContain("obsd_boot.abc.def");
    client.close();
  });

  it("forwards query params, policy updates, and translates native errors", async () => {
    const stub = installFakeObservabilityBinding();
    const client = new ObservabilityClient({
      apiUrl: "http://127.0.0.1:8080",
      apiKey: "admin",
      namespace: "",
      organizationId: "org_acme",
      projectId: "prj_prod",
    });

    const sandboxes = await client.listSandboxes();
    expect(sandboxes.traceId).toBe("trace-sbx");
    expect(sandboxes.sandboxes).toEqual([{ sandbox_id: "sbx_ext_1" }]);

    const alerts = await client.listAlerts({
      sandboxId: "sbx_ext_1",
      severity: "critical",
      limit: 25,
    });
    expect(alerts.traceId).toBe("trace-alerts");
    expect(stub.methods.listAlerts).toHaveBeenCalledWith(
      JSON.stringify({
        sandbox_id: "sbx_ext_1",
        severity: "critical",
        limit: 25,
      }),
    );

    await client.putPolicy({ egress_allowlist: ["api.openai.com"] });
    const pol = await client.getPolicy();
    expect(pol.traceId).toBe("trace-get-pol");

    const bw = await client.getBandwidthUsage({
      sandboxId: "sbx_ext_1",
      groupBy: "hour",
    });
    expect(bw.total_bytes).toBe(4096);

    await expect(client.getTimeline("missing")).rejects.toBeInstanceOf(
      RemoteAPIError,
    );
    client.close();
  });

  it("delegates offline Flow A helpers and attachWithSeedKey to native Rust", async () => {
    const stub = installFakeObservabilityBinding();

    const boot = await mintBootstrapToken({
      seedKey: "obsd_seed.test",
      sandboxId: "sbx_modal_1",
      provider: "modal",
      ttlS: 120,
    });
    expect(boot).toBe("obsd_boot.offline.sig");
    expect(stub.mintBootstrap).toHaveBeenCalledTimes(1);

    const pxy = await mintProxyToken({
      seedKey: "obsd_seed.test",
      sandboxId: "sbx_modal_1",
    });
    expect(pxy).toBe("obsd_pxy.offline.sig");

    const env = await buildHostedProxyEnv({
      gatewayUrl: "https://proxy.tensorlake.ai:8443",
      seedKey: "obsd_seed.test",
      sandboxId: "sbx_modal_1",
    });
    expect(env.HTTP_PROXY).toContain("obsd_pxy.offline.sig");

    const cmd = await buildAttachShellCommand({
      endpoint: "https://ingest.tensorlake.ai",
      bootstrapToken: boot,
      sandboxId: "sbx_modal_1",
      provider: "modal",
    });
    expect(cmd).toContain("sbx_modal_1");

    const executed: string[] = [];
    const out = await attachWithSeedKey(
      (c) => {
        executed.push(c);
        return "ok";
      },
      {
        endpoint: "https://ingest.tensorlake.ai",
        sandboxId: "sbx_modal_1",
        provider: "modal",
        seedKey: "obsd_seed.test",
      },
    );
    expect(out).toBe("ok");
    expect(executed).toHaveLength(1);
  });

  it("throws when server omits ingest_endpoint and caller omits ingestEndpoint", async () => {
    const stub = installFakeObservabilityBinding();
    stub.methods.createBootstrapToken.mockResolvedValueOnce({
      traceId: "trace-no-ep",
      json: JSON.stringify({
        org_id: "org_acme",
        project_id: "prj_demo",
        sandbox_id: "sbx_1",
        provider: "docker",
        template_id: "",
        bootstrap_token: "obsd_boot.abc.def",
        bootstrap_expires_at: 1800000120,
        ingest_endpoint: null,
      }),
    });
    const client = new ObservabilityClient({
      apiUrl: "https://api.tensorlake.ai",
      apiKey: "k",
    });
    await expect(
      client.attach(() => undefined, { sandboxId: "sbx_1", provider: "docker" }),
    ).rejects.toBeInstanceOf(SandboxError);
    client.close();
  });
});
