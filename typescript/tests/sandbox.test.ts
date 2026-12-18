import { afterEach, describe, expect, it, vi } from "vitest";
import { Sandbox } from "../src/sandbox.js";
import { SandboxClient } from "../src/client.js";
import { CommandExitReason, ProcessStatus, SandboxStatus } from "../src/models.js";
import { SandboxError } from "../src/errors.js";
import { cancelNativeCall, closeNativeHandle } from "../src/native-worker-protocol.js";
import { clearNativeStub, installNativeStub } from "./native-stub.js";

// Every sandbox/lifecycle op is served by the Rust core; install a fake native
// binding (shared `installNativeStub`) to drive both the proxy (process/file/
// stream ops) and the management client (lifecycle ops).

describe("Sandbox", () => {
  afterEach(() => {
    clearNativeStub();
    vi.restoreAllMocks();
    vi.unstubAllEnvs();
    delete process.env.TENSORLAKE_SDK_TIMINGS;
    delete process.env.TENSORLAKE_SDK_TIMING_PAYLOADS;
    delete process.env.TENSORLAKE_SANDBOX_PROXY_URL;
  });

  function makeSandbox(id = "sbx-test"): Sandbox {
    return new Sandbox({
      sandboxId: id,
      proxyUrl: "http://localhost:9443",
    });
  }

  describe("close", () => {
    function setup() {
      const releaseClient = vi.fn();
      const releaseProxy = vi.fn();
      const running = vi.fn(async () => ({
        traceId: "t",
        json: JSON.stringify({
          sandbox_id: "sbx-1",
          status: "running",
          sandbox_url: "http://localhost:9443",
        }),
      }));
      const stub = installNativeStub({
        client: {
          [closeNativeHandle]: releaseClient,
          getSandbox: running,
          createSandbox: running,
        },
        proxy: { [closeNativeHandle]: releaseProxy },
      });
      const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
      return { stub, releaseClient, releaseProxy, warn };
    }

    it("releases a status-only handle immediately, including after a failed request", async () => {
      const { stub, releaseClient, warn } = setup();
      stub.client.getSandbox.mockRejectedValueOnce(new Error("missing"));
      const sandbox = await Sandbox.connect({ sandboxId: "missing" });
      await expect(sandbox.status()).rejects.toThrow("missing");
      sandbox.close();
      sandbox.close();
      expect(releaseClient).toHaveBeenCalledOnce();
      expect(stub.client.deleteSandbox).not.toHaveBeenCalled();
      expect(warn).not.toHaveBeenCalled();
    });

    it("pins concurrent buffered proxy requests through failure and repeated close", async () => {
      const { stub, releaseProxy } = setup();
      const sandbox = makeSandbox();
      const pending = Promise.withResolvers<string>();
      stub.proxy.writeFile.mockReturnValueOnce(pending.promise);
      stub.proxy.getProcess.mockRejectedValueOnce(new Error("process missing"));

      const write = sandbox.writeFile("/result", Buffer.from("data"));
      const lookup = sandbox.getProcess("missing");
      sandbox.close();
      sandbox.close();

      await expect(lookup).rejects.toThrow("process missing");
      await expect(sandbox.health()).rejects.toThrow("closed");
      expect(stub.proxy.health).not.toHaveBeenCalled();
      expect(releaseProxy).not.toHaveBeenCalled();
      pending.resolve("trace");
      await write;
      expect(releaseProxy).toHaveBeenCalledOnce();
    });

    it("cancels every live stream while a buffered run is still pending", async () => {
      const { stub, releaseProxy } = setup();
      const sandbox = makeSandbox();
      const run = Promise.withResolvers<{ traceId: string; events: string[] }>();
      stub.proxy.runProcess.mockReturnValueOnce(run.promise);
      const streams = [stub.proxy.followStdout, stub.proxy.followStderr].map((follow) => {
        const { promise, resolve } = Promise.withResolvers<string>();
        const cancel = vi.fn(() => resolve("trace"));
        follow.mockReturnValueOnce(Object.assign(promise, { [cancelNativeCall]: cancel }));
        return cancel;
      });
      const command = sandbox.run("sleep");
      const stdout = sandbox.followStdout(1)[Symbol.asyncIterator]().next();
      const stderr = sandbox.followStderr(1)[Symbol.asyncIterator]().next();
      sandbox.close();
      sandbox.close();
      for (const cancel of streams) expect(cancel).toHaveBeenCalledOnce();
      expect(releaseProxy).not.toHaveBeenCalled();
      expect((await stdout).done).toBe(true);
      expect((await stderr).done).toBe(true);
      run.resolve({ traceId: "trace", events: [] });
      await command;
      expect(releaseProxy).toHaveBeenCalledOnce();
    });

    it("recreates only the lifecycle client on first deprecated use", async () => {
      const { stub, releaseClient, releaseProxy, warn } = setup();
      vi.stubEnv("TENSORLAKE_API_KEY", undefined);
      const sandbox = await Sandbox.getOrCreate("demo", {
        apiUrl: "https://api.tensorlake.ai",
        oidcToken: "original-token",
        oidcPolicyId: "original-policy",
        oidcAudience: "original-audience",
        requestTimeout: 17,
      });
      const original = stub.clientCtorArgs;
      sandbox.close();
      sandbox.close();
      expect(releaseClient).toHaveBeenCalledOnce();
      expect(releaseProxy).toHaveBeenCalledOnce();
      await expect(sandbox.health()).rejects.toThrow("closed");
      expect(stub.clientCtorArgs).toBe(original);
      expect(warn).not.toHaveBeenCalled();

      vi.stubEnv("TENSORLAKE_API_KEY", "another-caller");
      expect(await sandbox.status()).toBe(SandboxStatus.RUNNING);
      expect(stub.clientCtorArgs).not.toBe(original);
      expect(stub.clientCtorArgs).toEqual(original);
      await sandbox.resume();
      await expect(sandbox.health()).rejects.toThrow("closed");
      expect(stub.client.connectProxy).toHaveBeenCalledOnce();
      expect(warn).toHaveBeenCalledOnce();
      expect(warn).toHaveBeenCalledWith(expect.stringMatching(/deprecated.*Sandbox.connect/));
      sandbox.close();
      expect(releaseClient).toHaveBeenCalledTimes(2);
    });

    it("cleans up a legacy terminate after close even if deletion fails", async () => {
      const { stub, releaseClient, warn } = setup();
      const sandbox = await Sandbox.create();
      sandbox.close();
      stub.client.deleteSandbox.mockRejectedValueOnce(new Error("delete failed"));
      await expect(sandbox.terminate()).rejects.toThrow("delete failed");
      expect(warn).toHaveBeenCalledOnce();
      expect(releaseClient).toHaveBeenCalledTimes(2);
      await sandbox.terminate();
      expect(stub.client.deleteSandbox).toHaveBeenCalledOnce();
      await expect(sandbox.info()).rejects.toThrow("no lifecycle client");
    });

    it("leaves caller and pending clients open and releases private timeout clients", async () => {
      const { releaseClient } = setup();
      const client = new SandboxClient({}, true);
      (await client.createAndConnect()).close();
      const pending = await Sandbox.create({ wait: false });
      (await pending.ready()).close();
      await pending.status();
      expect(releaseClient).not.toHaveBeenCalled();
      (await client.createAndConnect({ requestTimeout: 37 })).close();
      expect(releaseClient).toHaveBeenCalledOnce();
      client.close();
      expect(releaseClient).toHaveBeenCalledTimes(2);
    });
  });

  describe("constructor", () => {
    it("requires an explicit proxyUrl for direct construction", () => {
      expect(() => new Sandbox({ sandboxId: "sbx-direct" })).toThrow(SandboxError);
      expect(() => new Sandbox({ sandboxId: "sbx-direct" })).toThrow(
        /proxyUrl is required/,
      );
    });

    it("sets sandboxId", () => {
      installNativeStub();
      const sbx = makeSandbox("sbx-abc");
      expect(sbx.sandboxId).toBe("sbx-abc");
      sbx.close();
    });

    it("uses explicit requestTimeout for proxy operations", async () => {
      const stub = installNativeStub({
        proxy: {
          health: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ healthy: true }),
          })),
        },
      });

      const sbx = await Sandbox.connect({
        sandboxId: "sbx-abc",
        proxyUrl: "http://localhost:9443",
        requestTimeout: 10,
      });
      await sbx.health();
      // Sandbox.connect wires the shared lifecycle native client, so the proxy
      // is minted via connectProxy(proxyUrl, sandboxId, routingHint,
      // requestTimeoutSec); the explicit timeout flows through as the 4th arg.
      expect(stub.client.connectProxy).toHaveBeenCalledWith(
        "http://localhost:9443",
        "sbx-abc",
        null,
        10,
      );
      sbx.close();
    });
  });

  describe("sandboxId", () => {
    it("is null-outcome and switches from name to canonical id after status()", async () => {
      const stub = installNativeStub({
        client: {
          getSandbox: vi.fn(async (id: string) => ({
            traceId: "t",
            json: JSON.stringify({
              sandbox_id: "sbx-canonical",
              name: id,
              status: "running",
              sandbox_url: "https://sbx-canonical.sandbox.tensorlake.ai",
            }),
          })),
        },
      });

      const sbx = await Sandbox.connect({ sandboxId: "demo-name" });
      // A handle opened by name knows only the name until the server
      // answers; `create`/`connect` handles have no bind outcome.
      expect(sbx.sandboxId).toBe("demo-name");
      expect(sbx.bindOutcome).toBeNull();
      expect(sbx.bindInfo).toBeNull();

      await sbx.status();

      expect(stub.client.getSandbox).toHaveBeenCalledWith("demo-name");
      expect(sbx.sandboxId).toBe("sbx-canonical");
      expect(sbx.name).toBe("demo-name");
      sbx.close();
    });

    it("leaves bindOutcome and bindInfo null for create()", async () => {
      installNativeStub({
        client: {
          createSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              sandbox_id: "sbx-created",
              status: "running",
              sandbox_url: "https://sbx-created.sandbox.tensorlake.ai",
              routing_hint: "hint-created",
            }),
          })),
        },
      });

      const sbx = await Sandbox.create({
        apiKey: "key",
        apiUrl: "https://api.tensorlake.ai",
      });

      expect(sbx.sandboxId).toBe("sbx-created");
      expect(sbx.bindOutcome).toBeNull();
      expect(sbx.bindInfo).toBeNull();
      sbx.close();
    });
  });

  describe("copy", () => {
    it("uses the lifecycle client", async () => {
      const stub = installNativeStub({
        client: {
          copySandbox: vi.fn(async (sandboxId: string, times: number) => {
            expect(sandboxId).toBe("sbx-abc");
            expect(times).toBe(3);
            return {
              traceId: "t",
              json: JSON.stringify({
                source_sandbox_id: "sbx-abc",
                sandboxes: [{ sandbox_id: "copy-1", status: "running" }],
              }),
            };
          }),
        },
      });

      const sbx = await Sandbox.connect({
        sandboxId: "sbx-abc",
        proxyUrl: "http://localhost:9443",
        apiUrl: "http://localhost:8900",
      });
      const response = await sbx.copy({ times: 3 });

      expect(response.sourceSandboxId).toBe("sbx-abc");
      expect(response.sandboxes[0].sandboxId).toBe("copy-1");
      expect(stub.client.copySandbox).toHaveBeenCalled();
      sbx.close();
    });
  });

  describe("resume", () => {
    function sandboxInfo(overrides: Record<string, unknown> = {}) {
      return JSON.stringify({
        id: "sbx-1",
        namespace: "default",
        status: "running",
        resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
        sandbox_url: "https://old.sandbox.tensorlake.ai",
        routing_hint: "old-hint",
        ...overrides,
      });
    }

    it("refreshes proxy routing after blocking resume", async () => {
      const responses = [
        sandboxInfo(),
        sandboxInfo({
          sandbox_url: "https://new.sandbox.tensorlake.ai",
          routing_hint: "new-hint",
        }),
        sandboxInfo({
          sandbox_url: "https://new.sandbox.tensorlake.ai",
          routing_hint: "new-hint",
        }),
      ];
      const stub = installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: responses.shift()!,
          })),
          resumeSandbox: vi.fn(async () => "t"),
        },
        proxy: {
          health: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ healthy: true }),
          })),
        },
      });

      const sbx = await Sandbox.connect({
        sandboxId: "stable-name",
        apiKey: "key",
        apiUrl: "https://api.tensorlake.ai",
        requestTimeout: 7,
      });
      await sbx.health();
      await sbx.resume({ timeout: 2, pollInterval: 0.01 });

      expect(stub.client.connectProxy).toHaveBeenNthCalledWith(
        1,
        "https://old.sandbox.tensorlake.ai",
        "sbx-1",
        "old-hint",
        7,
      );
      expect(stub.client.connectProxy).toHaveBeenNthCalledWith(
        2,
        "https://new.sandbox.tensorlake.ai",
        "sbx-1",
        "new-hint",
        7,
      );
      sbx.close();
    });

    it("does not refresh proxy routing for wait=false", async () => {
      const stub = installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: sandboxInfo(),
          })),
          resumeSandbox: vi.fn(async () => "t"),
        },
        proxy: {
          health: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ healthy: true }),
          })),
        },
      });

      const sbx = await Sandbox.connect({
        sandboxId: "stable-name",
        apiKey: "key",
        apiUrl: "https://api.tensorlake.ai",
      });
      await sbx.health();
      await sbx.resume({ wait: false });

      expect(stub.client.connectProxy).toHaveBeenCalledOnce();
      expect(stub.client.resumeSandbox).toHaveBeenCalledWith("sbx-1");
      sbx.close();
    });

    it("keeps caller proxyUrl as the explicit override across resume rebind", async () => {
      const stub = installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: sandboxInfo({
              sandbox_url: "https://server-after-resume.tensorlake.ai",
              routing_hint: "new-hint",
            }),
          })),
          resumeSandbox: vi.fn(async () => "t"),
          selectSandboxProxyUrl: vi.fn(
            (
              _sandboxId: string,
              sandboxUrl?: string | null,
              _ingressEndpoint?: string | null,
              explicitProxyUrl?: string | null,
            ) => explicitProxyUrl ?? sandboxUrl ?? "",
          ),
        },
      });

      const sbx = await Sandbox.connect({
        sandboxId: "sbx-1",
        proxyUrl: "https://caller-proxy.example.com",
        apiKey: "key",
        apiUrl: "https://api.tensorlake.ai",
        requestTimeout: 7,
      });

      await sbx.resume({ timeout: 2, pollInterval: 0.01 });

      expect(stub.client.selectSandboxProxyUrl).toHaveBeenCalledWith(
        "sbx-1",
        "https://server-after-resume.tensorlake.ai",
        null,
        "https://caller-proxy.example.com",
      );
      expect(stub.client.connectProxy).toHaveBeenNthCalledWith(
        2,
        "https://caller-proxy.example.com",
        "sbx-1",
        "new-hint",
        7,
      );
      sbx.close();
    });

    it("keeps the connect-time env proxy override across resume rebind", async () => {
      process.env.TENSORLAKE_SANDBOX_PROXY_URL = "https://initial-env.example.com";
      const responses = [
        sandboxInfo({
          sandbox_url: undefined,
          routing_hint: "old-hint",
        }),
        sandboxInfo({
          sandbox_url: undefined,
          routing_hint: "new-hint",
        }),
        sandboxInfo({
          sandbox_url: undefined,
          routing_hint: "new-hint",
        }),
      ];
      const stub = installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: responses.shift()!,
          })),
          resumeSandbox: vi.fn(async () => "t"),
          selectSandboxProxyUrl: vi.fn(
            (
              _sandboxId: string,
              sandboxUrl?: string | null,
              _ingressEndpoint?: string | null,
              explicitProxyUrl?: string | null,
            ) => explicitProxyUrl ?? sandboxUrl ?? "",
          ),
        },
        proxy: {
          health: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ healthy: true }),
          })),
        },
      });

      const sbx = await Sandbox.connect({
        sandboxId: "stable-name",
        apiKey: "key",
        apiUrl: "https://api.tensorlake.ai",
        requestTimeout: 7,
      });
      await sbx.health();
      process.env.TENSORLAKE_SANDBOX_PROXY_URL = "https://later-env.example.com";

      await sbx.resume({ timeout: 2, pollInterval: 0.01 });

      expect(stub.client.selectSandboxProxyUrl).toHaveBeenNthCalledWith(
        1,
        "sbx-1",
        null,
        null,
        "https://initial-env.example.com",
      );
      expect(stub.client.selectSandboxProxyUrl).toHaveBeenNthCalledWith(
        2,
        "sbx-1",
        null,
        null,
        "https://initial-env.example.com",
      );
      expect(stub.client.connectProxy).toHaveBeenNthCalledWith(
        2,
        "https://initial-env.example.com",
        "sbx-1",
        "new-hint",
        7,
      );
      sbx.close();
    });

    it("does not treat create-time server URL as an explicit resume override", async () => {
      const stub = installNativeStub({
        client: {
          createSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              sandbox_id: "sbx-1",
              status: "running",
              sandbox_url: "https://old.sandbox.tensorlake.ai",
              routing_hint: "old-hint",
            }),
          })),
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: sandboxInfo({
              sandbox_url: "https://new.sandbox.tensorlake.ai",
              routing_hint: "new-hint",
            }),
          })),
          resumeSandbox: vi.fn(async () => "t"),
          selectSandboxProxyUrl: vi.fn(
            (
              _sandboxId: string,
              sandboxUrl?: string | null,
              _ingressEndpoint?: string | null,
              explicitProxyUrl?: string | null,
            ) => explicitProxyUrl ?? sandboxUrl ?? "",
          ),
        },
      });

      const sbx = await Sandbox.create({
        apiKey: "key",
        apiUrl: "https://api.tensorlake.ai",
        requestTimeout: 7,
      });
      await sbx.resume({ timeout: 2, pollInterval: 0.01 });

      expect(stub.client.selectSandboxProxyUrl).toHaveBeenNthCalledWith(
        1,
        "sbx-1",
        "https://old.sandbox.tensorlake.ai",
        null,
        null,
      );
      expect(stub.client.selectSandboxProxyUrl).toHaveBeenNthCalledWith(
        2,
        "sbx-1",
        "https://new.sandbox.tensorlake.ai",
        null,
        null,
      );
      expect(stub.client.connectProxy).toHaveBeenNthCalledWith(
        2,
        "https://new.sandbox.tensorlake.ai",
        "sbx-1",
        "new-hint",
        7,
      );
      sbx.close();
    });
  });

  describe("run", () => {
    it.each([true, false])("returns the native output limit result (truncated=%s)", async (outputTruncated) => {
      const stub = installNativeStub({
        proxy: {
          runProcessWithOutputLimit: vi.fn(async () => ({
            traceId: "limited-run",
            events: [
              JSON.stringify({ line: "bounded", stream: "stdout" }),
              JSON.stringify({ exit_code: null, signal: 9, reason: "timed_out" }),
            ],
            outputTruncated,
          })),
        },
      });
      const sbx = makeSandbox();
      try {
        expect(await sbx.run("rg", { args: ["pattern", "."], maxOutputBytes: 1024 })).toEqual({
          traceId: "limited-run", stdout: "bounded", stderr: "", exitCode: -9,
          reason: CommandExitReason.TIMED_OUT, timedOut: true, outputTruncated,
        });
        expect(stub.proxy.runProcess).not.toHaveBeenCalled();
        const [body, limit] = stub.proxy.runProcessWithOutputLimit.mock.calls[0];
        expect(JSON.parse(body)).toEqual({ command: "rg", args: ["pattern", "."] });
        expect(limit).toBe(1024);
      } finally {
        sbx.close();
      }
    });

    it("allows a zero-byte output limit", async () => {
      const stub = installNativeStub();
      const sbx = makeSandbox();
      try {
        await sbx.run("echo", { maxOutputBytes: 0 });
        expect(stub.proxy.runProcessWithOutputLimit).toHaveBeenCalledWith('{"command":"echo"}', 0);
      } finally {
        sbx.close();
      }
    });

    it.each([-1, 1.5, NaN, Infinity, 0x1_0000_0000])("rejects invalid output limits before starting a command: %s", async (maxOutputBytes) => {
      const stub = installNativeStub();
      const sbx = makeSandbox();
      try {
        await expect(sbx.run("echo", { maxOutputBytes })).rejects.toThrow(RangeError);
        expect(stub.proxy.runProcess).not.toHaveBeenCalled();
        expect(stub.proxy.runProcessWithOutputLimit).not.toHaveBeenCalled();
      } finally {
        sbx.close();
      }
    });

    /** A buffered run_process event list (each event a JSON string). */
    function runEvents(events: unknown[]): { traceId: string; events: string[] } {
      return { traceId: "t", events: events.map((e) => JSON.stringify(e)) };
    }

    it("runs a command and returns result", async () => {
      installNativeStub({
        proxy: {
          runProcess: vi.fn(async (json: string) => {
            const body = JSON.parse(json);
            expect(body.user).toBe("1000:1000");
            return runEvents([
              { pid: 42, started_at: 1700000000 },
              { line: "hello", timestamp: 1700000000.1, stream: "stdout" },
              { exit_code: 0 },
            ]);
          }),
        },
      });

      const sbx = makeSandbox();
      const result = await sbx.run("echo", { args: ["hello"], user: "1000:1000" });
      expect(result.exitCode).toBe(0);
      expect(result.stdout).toBe("hello");
      expect(result.stderr).toBe("");
      expect(result.reason).toBe(CommandExitReason.EXITED);
      expect(result.timedOut).toBe(false);
      sbx.close();
    });

    it("reports a run killed by its timeout", async () => {
      installNativeStub({
        proxy: {
          runProcess: vi.fn(async () =>
            runEvents([
              { pid: 42, started_at: 1700000000 },
              { exit_code: null, signal: 9, oom_killed: false, reason: "timed_out" },
            ]),
          ),
        },
      });

      const sbx = makeSandbox();
      const result = await sbx.run("sleep", { args: ["100"], timeout: 1 });
      expect(result.exitCode).toBe(-9);
      expect(result.reason).toBe(CommandExitReason.TIMED_OUT);
      expect(result.timedOut).toBe(true);
      sbx.close();
    });

    it("emits SDK timings without payloads by default", async () => {
      process.env.TENSORLAKE_SDK_TIMINGS = "1";
      const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});
      installNativeStub({
        proxy: {
          runProcess: vi.fn(async () =>
            runEvents([{ pid: 42, started_at: 1700000000 }, { exit_code: 0 }]),
          ),
          readFile: vi.fn(async () => ({
            traceId: "t",
            data: Buffer.from("secret"),
          })),
        },
      });

      const sbx = makeSandbox();
      await sbx.run("echo");
      await sbx.readFile("/home/tl-user/secret.txt");

      // run() now emits only `start` and `complete` phases (the per-request
      // stream_headers/stream_complete phases were SSE artifacts of the old
      // undici path).
      expect(errorSpy).toHaveBeenCalledWith(
        expect.stringContaining("[tensorlake:sdk-timing] op=sandbox.run phase=start"),
      );
      expect(errorSpy).toHaveBeenCalledWith(
        expect.stringContaining("command_length=4"),
      );
      // The command payload must not leak when payloads are disabled.
      expect(errorSpy.mock.calls.some(([line]) => String(line).includes("command=echo"))).toBe(
        false,
      );
      expect(errorSpy).toHaveBeenCalledWith(
        expect.stringContaining("phase=complete"),
      );
      // The read file path/contents must never leak into timings.
      expect(errorSpy.mock.calls.some(([line]) => String(line).includes("secret.txt"))).toBe(
        false,
      );
      expect(errorSpy.mock.calls.some(([line]) => String(line).includes("secret"))).toBe(
        false,
      );
      sbx.close();
    });

    it("omits the process user by default", async () => {
      installNativeStub({
        proxy: {
          runProcess: vi.fn(async (json: string) => {
            const body = JSON.parse(json);
            // No user requested -> field omitted so the sandbox resolves the
            // image's configured user (image USER, falling back to root).
            expect(body.user).toBeUndefined();
            return runEvents([
              { pid: 42, started_at: 1700000000 },
              { exit_code: 0 },
            ]);
          }),
        },
      });

      const sbx = makeSandbox();
      await sbx.run("echo");
      sbx.close();
    });
  });

  describe("listProcesses", () => {
    it("returns an array with traceId", async () => {
      installNativeStub({
        proxy: {
          listProcesses: vi.fn(async () => ({
            traceId: "trace-list",
            json: JSON.stringify({
              processes: [
                {
                  pid: 42,
                  status: "running",
                  command: "bash",
                  args: [],
                  stdin_writable: false,
                  started_at: 1700000000,
                },
              ],
            }),
          })),
        },
      });

      const sbx = makeSandbox();
      const procs = await sbx.listProcesses();

      expect(Array.isArray(procs)).toBe(true);
      expect(procs).toHaveLength(1);
      expect(procs[0].pid).toBe(42);
      expect(typeof procs.traceId).toBe("string");
      expect(procs.traceId.length).toBeGreaterThan(0);
      sbx.close();
    });

    it("list comprehension pattern works on result", async () => {
      installNativeStub({
        proxy: {
          listProcesses: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              processes: [
                { pid: 1, status: "running", command: "bash", args: [], stdin_writable: false, started_at: 1700000000 },
                { pid: 2, status: "exited", command: "ls", args: [], stdin_writable: false, started_at: 1700000001 },
              ],
            }),
          })),
        },
      });

      const sbx = makeSandbox();
      const procs = await sbx.listProcesses();
      const pids = procs.map((p) => p.pid);

      expect(pids).toEqual([1, 2]);
      sbx.close();
    });
  });

  describe("startProcess", () => {
    it("sends correct payload", async () => {
      installNativeStub({
        proxy: {
          startProcess: vi.fn(async (json: string) => {
            const body = JSON.parse(json);
            expect(body.command).toBe("bash");
            expect(body.args).toEqual(["-c", "ls"]);
            expect(body.working_dir).toBe("/tmp");
            expect(body.user).toEqual({ uid: 1000, gid: 1000 });
            return {
              traceId: "t",
              json: JSON.stringify({
                pid: 1,
                status: "running",
                command: "bash",
                args: ["-c", "ls"],
                stdin_writable: false,
                started_at: 1700000000,
              }),
            };
          }),
        },
      });

      const sbx = makeSandbox();
      const proc = await sbx.startProcess("bash", {
        args: ["-c", "ls"],
        workingDir: "/tmp",
        user: { uid: 1000, gid: 1000 },
      });
      expect(proc.pid).toBe(1);
      expect(proc.status).toBe(ProcessStatus.RUNNING);
      sbx.close();
    });

    it("omits the process user by default", async () => {
      installNativeStub({
        proxy: {
          startProcess: vi.fn(async (json: string) => {
            const body = JSON.parse(json);
            // No user requested -> field omitted so the sandbox resolves the
            // image's configured user (image USER, falling back to root).
            expect(body.user).toBeUndefined();
            return {
              traceId: "t",
              json: JSON.stringify({
                pid: 1,
                status: "running",
                command: "bash",
                args: [],
                stdin_writable: false,
                started_at: 1700000000,
              }),
            };
          }),
        },
      });

      const sbx = makeSandbox();
      await sbx.startProcess("bash");
      sbx.close();
    });

    it("sends managed process options and parses managed metadata", async () => {
      installNativeStub({
        proxy: {
          startProcess: vi.fn(async (json: string) => {
            const body = JSON.parse(json);
            expect(body.name).toBe("web");
            expect(body.restart).toEqual({
              policy: "always",
              max_restarts: 10,
              initial_backoff_ms: 250,
            });
            expect(body.health_check).toEqual({
              type: "http",
              port: 8000,
              path: "/health",
              interval_ms: 5000,
            });
            return {
              traceId: "t",
              json: JSON.stringify({
                handle: 7,
                pid: 1,
                status: "running",
                command: "bash",
                args: [],
                stdin_writable: false,
                started_at: 1700000000,
                managed: {
                  id: "managed-1",
                  name: "web",
                  status: "running",
                  restart_count: 0,
                  restart: {
                    policy: "always",
                    max_restarts: 10,
                    initial_backoff_ms: 250,
                    max_backoff_ms: 30000,
                  },
                  health_check: {
                    type: "http",
                    port: 8000,
                    path: "/health",
                    interval_ms: 5000,
                  },
                  health_status: "healthy",
                  consecutive_health_failures: 0,
                },
              }),
            };
          }),
        },
      });

      const sbx = makeSandbox();
      const proc = await sbx.startProcess("bash", {
        name: "web",
        restart: {
          policy: "always",
          maxRestarts: 10,
          initialBackoffMs: 250,
        },
        healthCheck: {
          type: "http",
          port: 8000,
          path: "/health",
          intervalMs: 5000,
        },
      });
      expect(proc.handle).toBe(7);
      expect(proc.managed?.name).toBe("web");
      expect(proc.managed?.restartCount).toBe(0);
      expect(proc.managed?.restart.initialBackoffMs).toBe(250);
      expect(proc.managed?.healthCheck?.intervalMs).toBe(5000);
      sbx.close();
    });

    it("rejects a numeric managed-process name client-side", async () => {
      installNativeStub();
      const sbx = makeSandbox();
      await expect(sbx.startProcess("bash", { name: "123" })).rejects.toThrow();
      sbx.close();
    });

    it("addresses a process by name or pid (segment is stringified)", async () => {
      const stub = installNativeStub();
      const sbx = makeSandbox();
      await sbx.killProcess("web");
      await sbx.killProcess(1234);
      expect(stub.proxy.killProcess).toHaveBeenNthCalledWith(1, "web");
      expect(stub.proxy.killProcess).toHaveBeenNthCalledWith(2, "1234");
      sbx.close();
    });
  });

  describe("restartProcess", () => {
    it("restarts the process by PID", async () => {
      const stub = installNativeStub({
        proxy: {
          restartProcess: vi.fn(async (process: string) => {
            expect(process).toBe("42");
            return {
              traceId: "t",
              json: JSON.stringify({
                handle: 8,
                pid: 43,
                status: "running",
                command: "bash",
                args: [],
                stdin_writable: false,
                started_at: 1700000001,
                managed: {
                  id: "managed-1",
                  name: "web",
                  status: "running",
                  restart_count: 1,
                  restart: {
                    policy: "always",
                    initial_backoff_ms: 500,
                    max_backoff_ms: 30000,
                  },
                  health_status: "healthy",
                  consecutive_health_failures: 0,
                },
              }),
            };
          }),
        },
      });

      const sbx = makeSandbox();
      const proc = await sbx.restartProcess(42);
      expect(proc.pid).toBe(43);
      expect(proc.managed?.restartCount).toBe(1);
      expect(stub.proxy.restartProcess).toHaveBeenCalledWith("42");
      sbx.close();
    });
  });

  describe("file operations", () => {
    it("reads a file", async () => {
      const stub = installNativeStub({
        proxy: {
          readFile: vi.fn(async (path: string) => {
            expect(path).toBe("/tmp/test.txt");
            return {
              traceId: "t",
              data: Buffer.from([72, 101, 108, 108, 111]),
            };
          }),
        },
      });

      const sbx = makeSandbox();
      const data = await sbx.readFile("/tmp/test.txt");
      expect(new TextDecoder().decode(data)).toBe("Hello");
      expect(stub.proxy.readFile).toHaveBeenCalledWith("/tmp/test.txt");
      sbx.close();
    });

    it("writes a file", async () => {
      const stub = installNativeStub();

      const sbx = makeSandbox();
      await sbx.writeFile(
        "/tmp/out.txt",
        new TextEncoder().encode("content"),
      );
      const [path, content] = stub.proxy.writeFile.mock.calls[0];
      expect(path).toBe("/tmp/out.txt");
      expect(Buffer.isBuffer(content)).toBe(true);
      expect((content as Buffer).toString()).toBe("content");
      sbx.close();
    });

    it("lists a directory", async () => {
      installNativeStub({
        proxy: {
          listDirectory: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              path: "/tmp",
              entries: [
                { name: "file.txt", is_dir: false, size: 100, modified_at: 1700000000 },
                { name: "subdir", is_dir: true, size: null, modified_at: null },
              ],
            }),
          })),
        },
      });

      const sbx = makeSandbox();
      const listing = await sbx.listDirectory("/tmp");
      expect(listing.path).toBe("/tmp");
      expect(listing.entries).toHaveLength(2);
      expect(listing.entries[0].name).toBe("file.txt");
      expect(listing.entries[0].isDir).toBe(false);
      expect(listing.entries[1].name).toBe("subdir");
      expect(listing.entries[1].isDir).toBe(true);
      sbx.close();
    });
  });

  describe("health", () => {
    it("returns health status", async () => {
      installNativeStub({
        proxy: {
          health: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ healthy: true }),
          })),
        },
      });

      const sbx = makeSandbox();
      const health = await sbx.health();
      expect(health.healthy).toBe(true);
      sbx.close();
    });
  });

  describe("daemonInfo", () => {
    it("returns daemon info", async () => {
      installNativeStub({
        proxy: {
          info: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              version: "1.0.0",
              uptime_secs: 3600,
              running_processes: 2,
              total_processes: 10,
            }),
          })),
        },
      });

      const sbx = makeSandbox();
      const info = await sbx.daemonInfo();
      expect(info.version).toBe("1.0.0");
      expect(info.uptimeSecs).toBe(3600);
      expect(info.runningProcesses).toBe(2);
      sbx.close();
    });
  });

  describe("name / status / update", () => {
    function sandboxInfoBody(overrides: Record<string, unknown> = {}) {
      return JSON.stringify({
        id: "sbx-1",
        namespace: "default",
        status: "running",
        resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
        ...overrides,
      });
    }

    it("connect() is lazy — info() populates name on demand", async () => {
      const stub = installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: sandboxInfoBody({ name: "my-sandbox" }),
          })),
        },
      });

      const sbx = await Sandbox.connect({
        sandboxId: "sbx-1",
        apiUrl: "http://localhost:8900",
      });
      expect(sbx.name).toBeNull(); // lazy: no GET on connect
      expect(stub.client.getSandbox).not.toHaveBeenCalled();
      await sbx.info();
      expect(sbx.name).toBe("my-sandbox");
      sbx.close();
    });

    it("connect() leaves name null until info() is called", async () => {
      installNativeStub();
      const sbx = await Sandbox.connect({
        sandboxId: "sbx-1",
        apiUrl: "http://localhost:8900",
      });
      expect(sbx.name).toBeNull();
      sbx.close();
    });

    it("status() fetches fresh status from the server every call", async () => {
      const responses = [
        sandboxInfoBody({ status: "running" }),
        sandboxInfoBody({ status: "suspended" }),
      ];
      installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: responses.shift()!,
          })),
        },
      });

      const sbx = await Sandbox.connect({
        sandboxId: "sbx-1",
        apiUrl: "http://localhost:8900",
      });
      expect(await sbx.status()).toBe(SandboxStatus.RUNNING);
      expect(await sbx.status()).toBe(SandboxStatus.SUSPENDED);
      sbx.close();
    });

    it("status() throws when no lifecycle client is wired", async () => {
      installNativeStub();
      const sbx = makeSandbox();
      await expect(sbx.status()).rejects.toThrow(SandboxError);
      sbx.close();
    });

    it("update() updates the sandbox and refreshes the local name", async () => {
      const stub = installNativeStub({
        client: {
          updateSandbox: vi.fn(async (id: string, json: string) => {
            expect(id).toBe("sbx-1");
            const body = JSON.parse(json);
            expect(body.name).toBe("renamed");
            expect(body.exposed_ports).toEqual([8080]);
            return {
              traceId: "t",
              json: sandboxInfoBody({ name: "renamed", exposed_ports: [8080] }),
            };
          }),
        },
      });

      const sbx = await Sandbox.connect({
        sandboxId: "sbx-1",
        apiUrl: "http://localhost:8900",
      });
      expect(sbx.name).toBeNull(); // lazy connect: no initial GET

      const info = await sbx.update({ name: "renamed", exposedPorts: [8080] });

      expect(stub.client.updateSandbox).toHaveBeenCalledOnce();
      expect(info.name).toBe("renamed");
      expect(sbx.name).toBe("renamed");
      sbx.close();
    });

    it("update() throws when no lifecycle client is wired", async () => {
      installNativeStub();
      const sbx = makeSandbox();
      await expect(sbx.update({ name: "x" })).rejects.toThrow(SandboxError);
      sbx.close();
    });

    it("lifecycle calls stay pinned to canonical sandbox ID after the first mutating call resolves it", async () => {
      const updateSandbox = vi.fn(async (id: string) => {
        // First mutating call uses the name; response reveals the canonical UUID.
        expect(id).toBe("my-original-name");
        return {
          traceId: "t",
          json: sandboxInfoBody({ id: "sbx-1", name: "renamed-by-handle" }),
        };
      });
      const getSandbox = vi.fn(async (id: string) => {
        expect(id).toBe("sbx-1");
        return {
          traceId: "t",
          json: sandboxInfoBody({ id: "sbx-1", name: "renamed-by-handle", status: "running" }),
        };
      });
      installNativeStub({ client: { updateSandbox, getSandbox } });

      const sbx = await Sandbox.connect({
        sandboxId: "my-original-name",
        apiUrl: "http://localhost:8900",
      });
      await sbx.update({ name: "renamed-by-handle" });
      expect(await sbx.status()).toBe(SandboxStatus.RUNNING);
      expect(sbx.name).toBe("renamed-by-handle");

      expect(updateSandbox).toHaveBeenCalledOnce();
      expect(updateSandbox).toHaveBeenCalledWith("my-original-name", expect.any(String));
      // After update resolves the canonical ID, subsequent calls use the UUID.
      expect(getSandbox).toHaveBeenCalledWith("sbx-1");
      sbx.close();
    });

    it("checkpoint() uses canonical sandbox ID after renaming a SandboxClient.connect(name) handle", async () => {
      const updateSandbox = vi.fn(async (id: string) => {
        expect(id).toBe("my-original-name");
        return {
          traceId: "t",
          json: sandboxInfoBody({ id: "sbx-1", name: "renamed-by-handle" }),
        };
      });
      const createSnapshot = vi.fn(async (id: string) => {
        expect(id).toBe("sbx-1");
        return {
          traceId: "t",
          json: JSON.stringify({ snapshot_id: "snap-1", status: "in_progress" }),
        };
      });
      installNativeStub({ client: { updateSandbox, createSnapshot } });

      const client = new SandboxClient({ apiUrl: "http://localhost:8900" }, true);
      const sbx = client.connect("my-original-name");
      sbx._setOwner(client);

      await sbx.update({ name: "renamed-by-handle" });
      await sbx.checkpoint({ wait: false });

      expect(createSnapshot).toHaveBeenCalledWith("sbx-1", null);
      sbx.close();
      client.close();
    });

    it("listSnapshots() reads the canonical sandbox ID's listing after renaming a SandboxClient.connect(name) handle", async () => {
      const updateSandbox = vi.fn(async (id: string) => {
        expect(id).toBe("my-original-name");
        return {
          traceId: "t",
          json: sandboxInfoBody({ id: "sbx-1", name: "renamed-by-handle" }),
        };
      });
      const listSandboxSnapshots = vi.fn(async (id: string) => {
        expect(id).toBe("sbx-1");
        return {
          traceId: "t",
          json: JSON.stringify({
            snapshots: [{ snapshot_id: "snap-1", sandbox_id: "sbx-1", status: "completed" }],
          }),
        };
      });
      installNativeStub({ client: { updateSandbox, listSandboxSnapshots } });

      const client = new SandboxClient({ apiUrl: "http://localhost:8900" }, true);
      const sbx = client.connect("my-original-name");
      sbx._setOwner(client);

      await sbx.update({ name: "renamed-by-handle" });
      const snaps = await sbx.listSnapshots();

      expect(listSandboxSnapshots).toHaveBeenCalledTimes(1);
      expect(snaps).toHaveLength(1);
      expect(snaps[0].snapshotId).toBe("snap-1");
      sbx.close();
      client.close();
    });
  });

  describe("file systems", () => {
    function fsSandboxInfoBody(overrides: Record<string, unknown> = {}) {
      return JSON.stringify({
        id: "sbx-abc",
        namespace: "default",
        status: "running",
        resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
        ...overrides,
      });
    }

    it("create() serializes fileSystems into the request body", async () => {
      let captured: Record<string, unknown> | undefined;
      installNativeStub({
        client: {
          createSandbox: vi.fn(async (json: string) => {
            captured = JSON.parse(json);
            return { traceId: "t", json: fsSandboxInfoBody() };
          }),
        },
      });

      const client = new SandboxClient(
        { apiUrl: "http://localhost:8900" },
        /* _internal */ true,
      );
      await client.create({
        fileSystems: [
          { fileSystemId: "file_system_abc", mountPath: "/mnt/skills" },
        ],
      });
      expect(captured?.file_systems).toEqual([
        { file_system_id: "file_system_abc", mount_path: "/mnt/skills" },
      ]);
    });

    it("create() includes mount modes only when true", async () => {
      let captured: Record<string, unknown> | undefined;
      installNativeStub({
        client: {
          createSandbox: vi.fn(async (json: string) => {
            captured = JSON.parse(json);
            return { traceId: "t", json: fsSandboxInfoBody() };
          }),
        },
      });

      const client = new SandboxClient(
        { apiUrl: "http://localhost:8900" },
        /* _internal */ true,
      );
      await client.create({
        fileSystems: [
          {
            fileSystemId: "file_system_abc",
            mountPath: "/mnt/skills",
            readOnly: true,
            prefetch: true,
          },
          {
            fileSystemId: "file_system_def",
            mountPath: "/mnt/data",
            readOnly: false,
            prefetch: false,
          },
        ],
      });
      expect(captured?.file_systems).toEqual([
        {
          file_system_id: "file_system_abc",
          mount_path: "/mnt/skills",
          read_only: true,
          prefetch: true,
        },
        { file_system_id: "file_system_def", mount_path: "/mnt/data" },
      ]);
    });

    it("create() includes the snapshot pin only when set", async () => {
      let captured: Record<string, unknown> | undefined;
      installNativeStub({
        client: {
          createSandbox: vi.fn(async (json: string) => {
            captured = JSON.parse(json);
            return { traceId: "t", json: fsSandboxInfoBody() };
          }),
        },
      });

      const client = new SandboxClient(
        { apiUrl: "http://localhost:8900" },
        /* _internal */ true,
      );
      await client.create({
        fileSystems: [
          {
            fileSystemId: "file_system_abc",
            mountPath: "/mnt/skills",
            readOnly: true,
            snapshotId: "0abc123def",
          },
          {
            fileSystemId: "file_system_def",
            mountPath: "/mnt/data",
          },
        ],
      });
      expect(captured?.file_systems).toEqual([
        {
          file_system_id: "file_system_abc",
          mount_path: "/mnt/skills",
          read_only: true,
          snapshot_id: "0abc123def",
        },
        { file_system_id: "file_system_def", mount_path: "/mnt/data" },
      ]);
    });

    it("create() rejects a snapshot pin without readOnly before calling native", async () => {
      const createSandbox = vi.fn();
      installNativeStub({ client: { createSandbox } });

      const client = new SandboxClient(
        { apiUrl: "http://localhost:8900" },
        /* _internal */ true,
      );
      await expect(
        client.create({
          fileSystems: [
            {
              fileSystemId: "file_system_abc",
              mountPath: "/mnt/skills",
              snapshotId: "0abc123def",
            },
          ],
        }),
      ).rejects.toThrow(/snapshot-pinned mounts are read-only/);
      expect(createSandbox).not.toHaveBeenCalled();
    });

    it("create() omits file_systems when none are provided", async () => {
      let captured: Record<string, unknown> | undefined;
      installNativeStub({
        client: {
          createSandbox: vi.fn(async (json: string) => {
            captured = JSON.parse(json);
            return { traceId: "t", json: fsSandboxInfoBody() };
          }),
        },
      });

      const client = new SandboxClient(
        { apiUrl: "http://localhost:8900" },
        /* _internal */ true,
      );
      await client.create({});
      expect(captured && "file_systems" in captured).toBe(false);
    });

    it("attachFileSystem() calls the native client and returns updated mounts", async () => {
      const stub = installNativeStub({
        client: {
          attachFileSystem: vi.fn(
            async (sandboxId: string, fileSystemId: string, mountPath: string) => {
              expect(sandboxId).toBe("sbx-abc");
              expect(fileSystemId).toBe("file_system_abc");
              expect(mountPath).toBe("/mnt/skills");
              return {
                traceId: "t",
                json: fsSandboxInfoBody({
                  file_systems: [
                    { file_system_id: "file_system_abc", mount_path: "/mnt/skills" },
                  ],
                }),
              };
            },
          ),
        },
      });

      const sbx = await Sandbox.connect({
        sandboxId: "sbx-abc",
        apiUrl: "http://localhost:8900",
      });
      const info = await sbx.attachFileSystem(
        "file_system_abc",
        "/mnt/skills",
      );
      expect(info.fileSystems).toEqual([
        { fileSystemId: "file_system_abc", mountPath: "/mnt/skills" },
      ]);
      expect(stub.client.attachFileSystem).toHaveBeenCalledOnce();
      sbx.close();
    });

    it("attachFileSystem() threads mount modes and surfaces them in the response", async () => {
      const stub = installNativeStub({
        client: {
          attachFileSystem: vi.fn(
            async (
              sandboxId: string,
              fileSystemId: string,
              mountPath: string,
              readOnly?: boolean,
              prefetch?: boolean,
            ) => {
              expect(sandboxId).toBe("sbx-abc");
              expect(fileSystemId).toBe("file_system_abc");
              expect(mountPath).toBe("/mnt/skills");
              expect(readOnly).toBe(true);
              expect(prefetch).toBe(true);
              return {
                traceId: "t",
                json: fsSandboxInfoBody({
                  file_systems: [
                    {
                      file_system_id: "file_system_abc",
                      mount_path: "/mnt/skills",
                      read_only: true,
                      prefetch: true,
                    },
                  ],
                }),
              };
            },
          ),
        },
      });

      const sbx = await Sandbox.connect({
        sandboxId: "sbx-abc",
        apiUrl: "http://localhost:8900",
      });
      const info = await sbx.attachFileSystem("file_system_abc", "/mnt/skills", {
        readOnly: true,
        prefetch: true,
      });
      expect(info.fileSystems).toEqual([
        {
          fileSystemId: "file_system_abc",
          mountPath: "/mnt/skills",
          readOnly: true,
          prefetch: true,
        },
      ]);
      expect(stub.client.attachFileSystem).toHaveBeenCalledOnce();
      sbx.close();
    });

    it("attachFileSystem() sends false mount modes when no options are given", async () => {
      const attachFileSystem = vi.fn(
        async (
          _sandboxId: string,
          _fileSystemId: string,
          _mountPath: string,
          readOnly?: boolean,
          prefetch?: boolean,
        ) => {
          expect(readOnly).toBe(false);
          expect(prefetch).toBe(false);
          return {
            traceId: "t",
            json: fsSandboxInfoBody({
              file_systems: [
                { file_system_id: "file_system_abc", mount_path: "/mnt/skills" },
              ],
            }),
          };
        },
      );
      installNativeStub({ client: { attachFileSystem } });

      const sbx = await Sandbox.connect({
        sandboxId: "sbx-abc",
        apiUrl: "http://localhost:8900",
      });
      const info = await sbx.attachFileSystem("file_system_abc", "/mnt/skills");
      expect(info.fileSystems).toEqual([
        { fileSystemId: "file_system_abc", mountPath: "/mnt/skills" },
      ]);
      expect(attachFileSystem).toHaveBeenCalledOnce();
      sbx.close();
    });

    it("attachFileSystem() threads the snapshot pin and surfaces it in the response", async () => {
      const stub = installNativeStub({
        client: {
          attachFileSystem: vi.fn(
            async (
              sandboxId: string,
              fileSystemId: string,
              mountPath: string,
              readOnly?: boolean,
              prefetch?: boolean,
              snapshotId?: string | null,
            ) => {
              expect(sandboxId).toBe("sbx-abc");
              expect(fileSystemId).toBe("file_system_abc");
              expect(mountPath).toBe("/mnt/skills");
              expect(readOnly).toBe(true);
              expect(prefetch).toBe(false);
              expect(snapshotId).toBe("0abc123def");
              return {
                traceId: "t",
                json: fsSandboxInfoBody({
                  file_systems: [
                    {
                      file_system_id: "file_system_abc",
                      mount_path: "/mnt/skills",
                      read_only: true,
                      snapshot_id: "0abc123def",
                    },
                  ],
                }),
              };
            },
          ),
        },
      });

      const sbx = await Sandbox.connect({
        sandboxId: "sbx-abc",
        apiUrl: "http://localhost:8900",
      });
      const info = await sbx.attachFileSystem("file_system_abc", "/mnt/skills", {
        readOnly: true,
        snapshotId: "0abc123def",
      });
      expect(info.fileSystems).toEqual([
        {
          fileSystemId: "file_system_abc",
          mountPath: "/mnt/skills",
          readOnly: true,
          snapshotId: "0abc123def",
        },
      ]);
      expect(stub.client.attachFileSystem).toHaveBeenCalledOnce();
      sbx.close();
    });

    it("attachFileSystem() rejects a snapshot pin without readOnly before calling native", async () => {
      const attachFileSystem = vi.fn();
      installNativeStub({ client: { attachFileSystem } });

      const sbx = await Sandbox.connect({
        sandboxId: "sbx-abc",
        apiUrl: "http://localhost:8900",
      });
      await expect(
        sbx.attachFileSystem("file_system_abc", "/mnt/skills", {
          snapshotId: "0abc123def",
        }),
      ).rejects.toThrow(/snapshot-pinned mounts are read-only/);
      expect(attachFileSystem).not.toHaveBeenCalled();
      sbx.close();
    });

    it("detachFileSystem() calls the native client with the mount path", async () => {
      const stub = installNativeStub({
        client: {
          detachFileSystem: vi.fn(
            async (sandboxId: string, mountPath: string) => {
              expect(sandboxId).toBe("sbx-abc");
              expect(mountPath).toBe("/mnt/skills");
              return {
                traceId: "t",
                json: fsSandboxInfoBody({ file_systems: [] }),
              };
            },
          ),
        },
      });

      const sbx = await Sandbox.connect({
        sandboxId: "sbx-abc",
        apiUrl: "http://localhost:8900",
      });
      const info = await sbx.detachFileSystem("/mnt/skills");
      expect(info.fileSystems).toEqual([]);
      expect(stub.client.detachFileSystem).toHaveBeenCalledOnce();
      sbx.close();
    });

    it("listFileSystems() reads the sandbox's current mounts", async () => {
      installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: fsSandboxInfoBody({
              file_systems: [
                { file_system_id: "file_system_abc", mount_path: "/mnt/skills" },
              ],
            }),
          })),
        },
      });

      const sbx = await Sandbox.connect({
        sandboxId: "sbx-abc",
        apiUrl: "http://localhost:8900",
      });
      const mounts = await sbx.listFileSystems();
      expect(mounts.map((m) => m.fileSystemId)).toEqual(["file_system_abc"]);
      expect(mounts[0].mountPath).toBe("/mnt/skills");
      sbx.close();
    });
  });

  describe("getOrCreate proxy seeding", () => {
    it("sends one getSandbox request for a running sandbox across getOrCreate, bindInfo, and a proxy op", async () => {
      const stub = installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "trace-running",
            json: JSON.stringify({
              id: "sbx-1",
              name: "demo-name",
              namespace: "default",
              status: "running",
              image: "agent:v2",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
              sandbox_url: "https://sbx-1.sandbox.tensorlake.ai",
              routing_hint: "hint-running",
            }),
          })),
        },
        proxy: {
          health: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ healthy: true }),
          })),
        },
      });

      const sbx = await Sandbox.getOrCreate("demo-name", {
        apiKey: "key",
        apiUrl: "https://api.tensorlake.ai",
      });
      const image = sbx.bindInfo?.image;
      await sbx.health();

      expect(sbx.bindOutcome).toBe("attached");
      expect(image).toBe("agent:v2");
      expect(sbx.bindInfo?.status).toBe(SandboxStatus.RUNNING);
      expect(stub.client.getSandbox).toHaveBeenCalledTimes(1);
      expect(stub.client.connectProxy).toHaveBeenCalledTimes(1);
      expect(stub.client.connectProxy).toHaveBeenCalledWith(
        "https://sbx-1.sandbox.tensorlake.ai",
        "sbx-1",
        "hint-running",
        null,
      );
      sbx.close();
    });

    it("sends one getSandbox request for a suspended sandbox with resume=false", async () => {
      const stub = installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "trace-suspended",
            json: JSON.stringify({
              id: "sbx-2",
              name: "demo-suspended",
              namespace: "default",
              status: "suspended",
              image: "agent:v1",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
              sandbox_url: "https://sbx-2.sandbox.tensorlake.ai",
            }),
          })),
        },
        proxy: {
          health: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ healthy: true }),
          })),
        },
      });

      const sbx = await Sandbox.getOrCreate("demo-suspended", {
        apiKey: "key",
        apiUrl: "https://api.tensorlake.ai",
        resume: false,
      });
      const status = sbx.bindInfo?.status;
      await sbx.health();

      expect(sbx.bindOutcome).toBe("attached");
      expect(status).toBe(SandboxStatus.SUSPENDED);
      expect(stub.client.getSandbox).toHaveBeenCalledTimes(1);
      expect(stub.client.connectProxy).toHaveBeenCalledTimes(1);
      expect(stub.client.connectProxy).toHaveBeenCalledWith(
        "https://sbx-2.sandbox.tensorlake.ai",
        "sbx-2",
        null,
        null,
      );
      sbx.close();
    });

    it.each([undefined, "   "])(
      "skips seeding and resolves lazily when sandboxUrl is %j",
      async (missingUrl) => {
        const responses = [
          JSON.stringify({
            id: "sbx-3",
            name: "demo-fallback",
            namespace: "default",
            status: "running",
            resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
            ...(missingUrl !== undefined ? { sandbox_url: missingUrl } : {}),
          }),
          JSON.stringify({
            id: "sbx-3",
            name: "demo-fallback",
            namespace: "default",
            status: "running",
            resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
            sandbox_url: "https://sbx-3.sandbox.tensorlake.ai",
            routing_hint: "hint-lazy",
          }),
        ];
        const stub = installNativeStub({
          client: {
            getSandbox: vi.fn(async () => ({
              traceId: "t",
              json: responses.shift()!,
            })),
          },
          proxy: {
            health: vi.fn(async () => ({
              traceId: "t",
              json: JSON.stringify({ healthy: true }),
            })),
          },
        });

        const sbx = await Sandbox.getOrCreate("demo-fallback", {
          apiKey: "key",
          apiUrl: "https://api.tensorlake.ai",
        });

        expect(sbx.bindOutcome).toBe("attached");
        expect(sbx.bindInfo?.sandboxId).toBe("sbx-3");
        expect(stub.client.getSandbox).toHaveBeenCalledTimes(1);
        expect(stub.client.connectProxy).not.toHaveBeenCalled();

        await sbx.health();

        expect(stub.client.getSandbox).toHaveBeenCalledTimes(2);
        expect(stub.client.connectProxy).toHaveBeenCalledTimes(1);
        expect(stub.client.connectProxy).toHaveBeenCalledWith(
          "https://sbx-3.sandbox.tensorlake.ai",
          "sbx-3",
          "hint-lazy",
          null,
        );
        sbx.close();
      },
    );

    it("does not replace an explicit proxyUrl during seeding", async () => {
      const stub = installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "sbx-4",
              name: "demo-explicit",
              namespace: "default",
              status: "running",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
              sandbox_url: "https://server.sandbox.tensorlake.ai",
              routing_hint: "server-hint",
            }),
          })),
        },
        proxy: {
          health: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ healthy: true }),
          })),
        },
      });

      const sbx = await Sandbox.getOrCreate("demo-explicit", {
        apiKey: "key",
        apiUrl: "https://api.tensorlake.ai",
        proxyUrl: "https://caller-proxy.example.com",
      });
      await sbx.health();

      expect(sbx.bindOutcome).toBe("attached");
      expect(sbx.bindInfo?.sandboxId).toBe("sbx-4");
      expect(stub.client.getSandbox).toHaveBeenCalledTimes(1);
      expect(stub.client.connectProxy).toHaveBeenCalledTimes(1);
      expect(stub.client.connectProxy).toHaveBeenCalledWith(
        "https://caller-proxy.example.com",
        "demo-explicit",
        null,
        null,
      );
      sbx.close();
    });
  });

  describe("ptyWsUrl", () => {
    it("constructs correct WSS URL for https", () => {
      installNativeStub();
      const sbx = new Sandbox({
        sandboxId: "sbx-1",
        proxyUrl: "https://sandbox.tensorlake.ai",
      });
      const url = sbx.ptyWsUrl("sess-1");
      expect(url).toBe(
        "wss://sandbox.tensorlake.ai/api/v1/pty/sess-1/ws",
      );
      sbx.close();
    });

    it("constructs correct WS URL for http localhost", () => {
      installNativeStub();
      const sbx = makeSandbox("sbx-1");
      const url = sbx.ptyWsUrl("sess-1");
      expect(url).toBe(
        "ws://localhost:9443/api/v1/pty/sess-1/ws",
      );
      sbx.close();
    });
  });
});
