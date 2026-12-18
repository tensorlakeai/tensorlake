import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { MessageChannel } from "node:worker_threads";
import { build } from "esbuild";

// Add a barrier only to a disposable copy of the real worker. Messages from
// the same port are ordered, so the count includes every preceding release.
const root = fileURLToPath(new URL("../", import.meta.url));
const dir = mkdtempSync(path.join(root, ".lifecycle-"));
const worker = path.join(dir, "worker.cjs");
const { version } = JSON.parse(readFileSync(path.join(root, "package.json")));
const runtimeKey = Symbol.for(`tensorlake.native.worker.${version}.v1`);
writeFileSync(worker, readFileSync(path.join(root, "dist/native-worker.cjs"), "utf8") + `
port.on("message", request => {
  if (request.type === "count") request.reply.postMessage(handles.size);
});
`);
const configure = path.join(dir, "configure.mjs");
await build({
  entryPoints: [path.join(root, "src/native-worker-client.ts")],
  outfile: configure, bundle: true, platform: "node", format: "esm",
  define: { __SDK_VERSION__: JSON.stringify(version) },
});
const { configureNativeWorker } = await import(pathToFileURL(configure).href);
configureNativeWorker(() => worker);
const { Sandbox, SandboxClient, RepositoryClient, UsageClient } = await import("../dist/index.js");

async function handles() {
  const { port1, port2 } = new MessageChannel();
  try {
    globalThis[runtimeKey].worker.postMessage({ type: "count", reply: port2 }, [port2]);
    const [count] = await once(port1, "message", { signal: AbortSignal.timeout(3000) });
    return count;
  } finally {
    port1.close();
  }
}

const sockets = new Set();
const retained = [];
let responses, requests, onRequest;
const server = createServer(async (req, res) => {
  for await (const _ of req) { /* drain body */ }
  requests.push(req.method);
  const response = responses.shift();
  assert.ok(response, `unexpected ${req.method} ${req.url}`);
  await onRequest?.(requests.length);
  res.writeHead(response.code ?? 200, { "Content-Type": "application/json" });
  res.end(JSON.stringify(response));
});
server.keepAliveTimeout = 60_000;
server.on("connection", (socket) => {
  sockets.add(socket);
  socket.on("close", () => sockets.delete(socket));
});
server.listen(0, "127.0.0.1");
await once(server, "listening");
const apiUrl = `http://127.0.0.1:${server.address().port}`;
const options = { apiUrl, apiKey: "test" };
const connect = () => Sandbox.connect({ ...options, sandboxId: "sb-1", proxyUrl: apiUrl });
const running = { sandbox_id: "sb-1", status: "running", sandbox_url: apiUrl };
const info = { id: "sb-1", status: "running", sandbox_url: apiUrl, namespace: "default",
  resources: { cpus: 1, memory_mb: 512, disk_mb: 1024 } };
const created = { snapshot_id: "snap", status: "in_progress" };
const progress = { ...created, namespace: "default", sandbox_id: "sb-1" };
const done = { ...progress, status: "completed" };
const denied = { code: 403 };

function script(...replies) {
  responses = replies;
  requests = [];
  onRequest = undefined;
}

async function released(...objects) {
  retained.push(...objects);
  assert.deepEqual(responses, []);
  assert.equal(await handles(), 0, "native worker retained a client");
  await Promise.all([...sockets].map(socket =>
    once(socket, "close", { signal: AbortSignal.timeout(3000) }),
  ));
  assert.equal(sockets.size, 0);
}

try {
  // Close in the dispatching turn, before the worker or HTTP server can
  // signal readiness. Rust may first poll the N-API future after close().
  for (const [method, verb, reply] of [
    ["status", "GET", info],
    ["create", "POST", running],
    ["get", "GET", info],
    ["delete", "DELETE", {}],
  ]) {
    const count = 240;
    script(...Array(count).fill(reply));
    onRequest = async index => {
      if (index === 1) assert.equal(await handles(), 1);
    };
    for (let i = 0; i < count; i++) {
      const target = method === "status"
        ? await Sandbox.connect({ ...options, sandboxId: "sb-1" })
        : new SandboxClient(options, true);
      const operation = method === "status" || method === "create"
        ? target[method]()
        : target[method]("sb-1");
      target.close();
      const result = await operation;
      retained.push(target, operation);
      assert.equal(requests.length, i + 1, method);
      assert.equal(requests[i], verb);
      if (method === "status") assert.equal(result, "running");
      if (method === "get" || method === "create") assert.equal(result.sandboxId, "sb-1");
    }
    await released();
  }

  // A real HTTP error must survive same-turn close and retain its status.
  // Repository and usage requests have the same asynchronous N-API boundary.
  for (const [client, start] of [
    [new SandboxClient(options, true), c => c.delete("sb-1")],
    [new RepositoryClient(options), c => c.list()],
    [new UsageClient({ ...options, organizationId: "org" }), c => c.summary()],
  ]) {
    script(denied);
    onRequest = async () => assert.equal(await handles(), 1);
    const operation = start(client);
    client.close();
    await assert.rejects(operation, { statusCode: 403 });
    assert.equal(requests.length, 1);
    await released(client, operation);
  }

  for (const stage of ["create", "claim", "poll", "pending", "connect"]) {
    const parent = new SandboxClient(options, true);
    if (stage === "connect") {
      script(info, { healthy: true });
      const sandbox = parent.connect("name");
      onRequest = () => parent.close();
      assert.equal((await sandbox.health()).healthy, true);
      sandbox.close();
      await released(parent, sandbox);
      continue;
    }
    const first = stage === "pending" ? [{ sandbox_id: "sb-1", state: "pending" }, info, info]
      : stage === "poll" ? [{ sandbox_id: "sb-1", status: "pending" }, info] : [running];
    script(...first, info, { healthy: true }, {});
    onRequest = index => {
      if (index === (stage === "poll" ? 2 : 1)) {
        parent.close();
        parent.close();
      }
    };
    const operation = stage === "pending" ? parent.create({ wait: false })
      : parent.createAndConnect(stage === "claim" ? { poolId: "pool" } : {});
    let sandbox = await operation;
    if (stage === "pending") {
      const pending = sandbox;
      assert.equal((await pending.status()).status, "running");
      sandbox = await pending.ready();
      // Pending handles support repeated ready() and have no public close.
      pending.binding.client.close();
    }
    assert.equal(await sandbox.status(), "running");
    assert.equal((await sandbox.health()).healthy, true);
    await sandbox.terminate();
    assert.equal(requests.at(-1), "DELETE");
    await released(parent, operation, sandbox);
  }

  for (const stage of ["post", "afterPost", "intermediate", "sleep", "final"]) {
    const sandbox = await connect();
    script(created, progress, done);
    onRequest = async index => {
      if (index === ({ post: 1, intermediate: 2, final: 3 })[stage]) {
        sandbox.close();
        sandbox.close();
        assert.equal(await handles(), 1);
      }
    };
    const original = SandboxClient.prototype.snapshot;
    const setTimer = globalThis.setTimeout;
    try {
      if (stage === "afterPost") {
        SandboxClient.prototype.snapshot = async function (...args) {
          const result = await original.apply(this, args);
          sandbox.close();
          return result;
        };
      }
      if (stage === "sleep") {
        globalThis.setTimeout = (fn, ms, ...args) => {
          const timer = setTimer(fn, ms, ...args);
          if (ms === 13) queueMicrotask(() => sandbox.close());
          return timer;
        };
      }
      const operation = sandbox.checkpoint({ pollInterval: 0.013 });
      assert.equal((await operation).snapshotId, "snap");
      assert.deepEqual(requests, ["POST", "GET", "GET"]);
      await released(sandbox, operation);
    } finally {
      SandboxClient.prototype.snapshot = original;
      globalThis.setTimeout = setTimer;
    }
  }

  {
    const sandbox = await connect();
    script(created, created, done, done);
    let firstStarted, releaseFirst;
    const started = new Promise(resolve => { firstStarted = resolve; });
    const resume = new Promise(resolve => { releaseFirst = resolve; });
    onRequest = async index => {
      if (index === 1) {
        firstStarted();
        await resume;
      } else if (index === 2) {
        sandbox.close();
      }
    };
    const first = sandbox.checkpoint();
    await started;
    const second = sandbox.checkpoint();
    await second;
    assert.equal(await handles(), 1);
    releaseFirst();
    await first;
    await released(sandbox, first, second);
  }

  for (const [stage, replies] of [
    ["post", [denied]], ["poll", [created, denied]], ["timeout", [created]], ["terminate", [denied]],
  ]) {
    const sandbox = await connect();
    script(...replies);
    onRequest = () => sandbox.close();
    const operation = stage === "terminate" ? sandbox.terminate() :
      sandbox.checkpoint({ timeout: stage === "timeout" ? 0 : 10 });
    await assert.rejects(operation, stage === "timeout" ? /did not reach/ : { statusCode: 403 });
    await released(sandbox, operation);
  }

  for (const method of ["exposePorts", "unexposePorts"]) {
    const parent = new SandboxClient(options, true);
    script(info, info);
    onRequest = () => parent.close();
    const operation = parent[method]("sb-1", [8080]);
    await operation;
    assert.deepEqual(requests, ["GET", "PATCH"]);
    await released(parent, operation);
  }

  for (const [method, replies] of [
    ["suspend", [{ code: 202 }, { ...info, status: "suspended" }]],
    ["resume", [{ code: 202 }, info, info]],
    ["resume", [{}, info]], ["resume", [{ code: 409 }, info, info]],
    ["getLogs", [info, { logs: [] }]], ["listLogProcesses", [info, { processes: [] }]],
  ]) {
    const sandbox = await connect();
    script(...replies);
    onRequest = () => sandbox.close();
    const operation = sandbox[method]();
    await operation;
    await assert.rejects(sandbox.health(), /closed/);
    await released(sandbox, operation);
  }
  console.log("Native lifecycle ownership passed. All worker handles and sockets returned to zero.");
} finally {
  server.closeAllConnections();
  server.close();
  rmSync(dir, { recursive: true, force: true });
}
