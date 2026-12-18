import { build } from "esbuild";
import { execFile } from "node:child_process";
import { once } from "node:events";
import { promisify } from "node:util";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { Worker } from "node:worker_threads";
import { setTimeout as delay } from "node:timers/promises";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  NativeWorkerClient,
  createWorkerBinding,
  releaseNativeHandle,
} from "../src/native-worker-client.js";
import {
  nativeEventStream,
  callNative,
  type NativeSandboxProxyClient,
} from "../src/native-sandbox.js";
import { RemoteAPIError } from "../src/errors.js";
import { buildNativeWorker } from "../scripts/build-native-worker.mjs";

let directory: string;
let workerPath: string;
const execFileAsync = promisify(execFile);
beforeAll(async () => {
  directory = await mkdtemp(path.join(tmpdir(), "tensorlake-worker-test-"));
  workerPath = path.join(directory, "worker.cjs");
  await build({
    entryPoints: [path.resolve("src/native-worker.ts")],
    outfile: workerPath,
    bundle: true,
    platform: "node",
    format: "cjs",
    plugins: [
      {
        name: "native-fixture",
        setup(builder) {
          builder.onResolve({ filter: /native-binding\.js$/ }, () => ({
            path: path.resolve("tests/fixtures/native-worker-binding.ts"),
          }));
        },
      },
    ],
  });
});
afterAll(async () => {
  await rm(directory, { recursive: true, force: true });
});

const health = async (proxy: NativeSandboxProxyClient) =>
  JSON.parse((await proxy.health()).json);
const setup = () => {
  const resolve = vi.fn(() => workerPath);
  const binding = createWorkerBinding(new NativeWorkerClient(resolve));
  const client = new binding.NativeSandboxClient("http://localhost", "first");
  const proxy = client.connectProxy("http://localhost", "sandbox");
  return { binding, client, proxy, resolve };
};

describe("native worker boundary", () => {
  it.each([
    ["cjs", "--require", "cli"], ["cjs", "--require", "env"],
    ["esm", "--import", "cli"], ["esm", "--import", "env"],
    ["esm", "--require", "cli"], ["esm", "--require", "env"],
    ["cjs", "--import", "cli"], ["cjs", "--import", "env"],
  ])("isolates %s workers from %s preloads supplied by %s", async (format, flag, source) => {
    const testDir = await mkdtemp(path.join(directory, "preload-"));
    const log = path.join(testDir, "preloads.txt");
    const preload = path.join(testDir, flag === "--require" ? "preload.cjs" : "preload.mjs");
    await writeFile(preload, flag === "--require"
      ? `require('node:fs').appendFileSync(process.env.TENSORLAKE_TEST_PRELOAD_LOG, String(require('node:worker_threads').threadId) + '\\n');`
      : `import {appendFileSync} from 'node:fs'; import {threadId} from 'node:worker_threads'; appendFileSync(process.env.TENSORLAKE_TEST_PRELOAD_LOG, String(threadId) + '\\n');`);
    const driver = path.join(testDir, format === "esm" ? "driver.mjs" : "driver.cjs");
    await build({
      stdin: { contents: `
        import {NativeWorkerClient} from './native-worker-client.ts';
        (async () => {
          const before = process.env.NODE_OPTIONS;
          const runtime = new NativeWorkerClient(() => ${JSON.stringify(workerPath)});
          const client = runtime.handle('NativeSandboxProxyClient', ['http://localhost', 'test']);
          await client.health();
          if (process.env.NODE_OPTIONS !== before) throw Error('Parent environment changed');
        })().catch(error => { console.error(error); process.exitCode = 1; });
      `, resolveDir: path.resolve("src"), loader: "ts" },
      outfile: driver, bundle: true, platform: "node", format: format as "cjs" | "esm",
      define: { __SDK_VERSION__: '"test"' }, logLevel: "silent",
    });
    await execFileAsync(process.execPath, [
      ...(source === "cli" ? [flag, preload] : []), driver,
    ], { timeout: 5000, env: { ...process.env, TENSORLAKE_TEST_PRELOAD_LOG: log, NODE_OPTIONS: source === "env" ? `${flag}=${JSON.stringify(preload)}` : "" } });
    expect(await readFile(log, "utf8")).toBe("0\n");
  });
  it("builds the worker for native-only checkouts without removing staged addons", async () => {
    const output = path.join(directory, "native-only");
    const addon = path.join(output, "native", "linux-x64", "tensorlake-node.node");
    await mkdir(path.dirname(addon), { recursive: true });
    await writeFile(addon, "staged addon");
    await buildNativeWorker(output);
    expect(await readFile(addon, "utf8")).toBe("staged addon");
    expect(await readFile(path.join(output, "native-worker.cjs"), "utf8")).toContain("worker_threads");
  });
  it("loads an emitted native binding from the path supplied by its parent", async () => {
    const output = path.join(directory, "asset-worker");
    await buildNativeWorker(output);
    const bindingPath = path.join(output, "binding.cjs");
    await writeFile(bindingPath, `module.exports = {
      NativeSandboxProxyClient: class { health() { return { traceId: 'asset', json: '{}' }; } }
    };`);
    const worker = new Worker(path.join(output, "native-worker.cjs"), {
      workerData: { tensorlakeNativeBindingPath: bindingPath },
    });
    try {
      worker.postMessage({ type: "create", handle: { id: 1, kind: "NativeSandboxProxyClient", args: [] } });
      worker.postMessage({ type: "call", id: 2, handleId: 1, method: "health", args: [] });
      const [message] = await once(worker, "message");
      expect(message).toEqual({ type: "result", id: 2, value: { traceId: "asset", json: "{}" } });
    } finally {
      await worker.terminate();
    }
  });
  it("preserves custom worker URL callbacks", async () => {
    const resolve = vi.fn(() => pathToFileURL(workerPath));
    const binding = createWorkerBinding(new NativeWorkerClient(resolve));
    const proxy = new binding.NativeSandboxProxyClient("http://localhost", "custom");
    expect(resolve).not.toHaveBeenCalled();
    expect((await health(proxy)).threadId).toBeGreaterThan(0);
    expect(resolve).toHaveBeenCalledOnce();
    releaseNativeHandle(proxy);
  });
  it("keeps constructors lazy and the event loop live during cold loading; shares clients across concurrent proxies", async () => {
    const { binding, client, proxy, resolve } = setup();
    const second = client.connectProxy("http://localhost", "second");
    expect(resolve).not.toHaveBeenCalled();
    let ticks = 0;
    const timer = setInterval(() => ticks++, 10);
    try {
      const [a, b] = await Promise.all([health(proxy), health(second)]);
      expect(ticks).toBeGreaterThan(10);
      expect(a.threadId).toBeGreaterThan(0);
      expect(a.clientId).toBe(b.clientId);
      expect(a.clients).toBe(1);
      const other = new binding.NativeSandboxClient(
        "http://localhost",
        "second",
      ).connectProxy("http://localhost", "third");
      expect((await health(other)).key).toBe("second");
      expect((await health(proxy)).key).toBe("first");
      expect(resolve).toHaveBeenCalledOnce();
      expect(await client.selectSandboxProxyUrl("id", "http://selected")).toBe(
        "http://selected",
      );
      await expect(binding.validateManagedName("")).rejects.toThrow(
        "empty name",
      );
    } finally {
      clearInterval(timer);
    }
  });

  it("preserves bytes, nested uploads, trace IDs and typed errors across structured clone", async () => {
    const { binding, proxy } = setup();
    expect(await proxy.readFile("/file")).toEqual({
      traceId: "bytes",
      data: new Uint8Array([0, 255, 128, 7]),
    });
    const data = Buffer.from([0, 255, 128, 7]);
    expect(await proxy.writeFile("/file", data)).toBe("00ff8007");
    expect(data.byteLength).toBe(4); // Caller buffers must never be detached.
    const repository = new binding.NativeRepositoryClient!("http://localhost");
    expect(
      await repository.pushFilesystemFiles(
        "fs",
        [{ path: "a", content: Buffer.from("nested") }],
        [],
        [],
        [],
        "m",
        "main",
      ),
    ).toEqual({ traceId: "repo", json: "nested" });
    await expect(
      callNative(() => proxy.getProcess("missing")),
    ).rejects.toBeInstanceOf(RemoteAPIError);
  });

  it("applies backpressure at the consumer and cancels on early return", async () => {
    const { proxy } = setup();
    const stream = nativeEventStream((emit) => proxy.followStdout("7", emit));
    expect((await stream.next()).value).toEqual({ line: "0" });
    await delay(50);
    expect((await health(proxy)).events).toBe(1);
    expect((await stream.next()).value).toEqual({ line: "1" });
    await stream.return(undefined);
    await delay(20);
    expect((await health(proxy)).cancelled).toBe(1);
  });

  it("aborts a quiet stream and does not start an already-aborted stream", async () => {
    const { proxy } = setup();
    const controller = new AbortController();
    const stream = nativeEventStream(
      (emit) => proxy.followStdout("quiet", emit),
      undefined,
      controller.signal,
    );
    const next = stream.next();
    await health(proxy);
    controller.abort();
    expect((await next).done).toBe(true);
    await delay(20);
    expect((await health(proxy)).cancelled).toBe(1);
    const start = vi.fn();
    expect(
      (await nativeEventStream(start, undefined, controller.signal).next())
        .done,
    ).toBe(true);
    expect(start).not.toHaveBeenCalled();
  });

  it("drains a finite stream in order and cancels when a callback fails", async () => {
    const { proxy } = setup();
    const lines = [];
    for await (const event of nativeEventStream((emit) =>
      proxy.followStdout("7", emit),
    ))
      lines.push(event.line);
    expect(lines).toEqual(Array.from({ length: 100 }, (_, i) => String(i)));
    await expect(
      proxy.followStdout("7", () => {
        throw new Error("consumer failed");
      }),
    ).rejects.toThrow("consumer failed");
    await delay(20);
    expect((await health(proxy)).cancelled).toBe(1);
  });

  it("releases a proxy without invalidating siblings and rejects calls after close", async () => {
    const { client, proxy } = setup();
    const sibling = client.connectProxy("http://localhost", "sibling");
    const stream = nativeEventStream((emit) =>
      proxy.followStdout("quiet", emit),
    );
    const next = stream.next();
    await health(sibling);
    releaseNativeHandle(proxy);
    expect((await next).done).toBe(true);
    await expect(proxy.health()).rejects.toThrow("closed");
    expect((await health(sibling)).clientId).toBe(1);
    releaseNativeHandle(client);
    expect((await health(sibling)).clientId).toBe(1);
  });

  it("releases the temporary parent of a proxy first used after the parent closes", async () => {
    const { client, proxy } = setup();
    releaseNativeHandle(client);
    expect(await health(proxy)).toMatchObject({ clients: 1, closedClients: 1 });
    releaseNativeHandle(proxy);
  });

  it("rejects every in-flight call on worker failure and recreates handles only for new calls", async () => {
    const { proxy, resolve } = setup();
    await health(proxy);
    const results = await Promise.allSettled([
      proxy.getProcess("pending"),
      proxy.getProcess("crash"),
    ]);
    for (const result of results) {
      expect(result.status).toBe("rejected");
      if (result.status === "rejected")
        expect(result.reason.message).toContain("not retried");
    }
    expect((await health(proxy)).clients).toBe(1);
    expect(resolve).toHaveBeenCalledTimes(2);
  });
});
