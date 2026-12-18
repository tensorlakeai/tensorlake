import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import path from "node:path";
import { setImmediate as tick } from "node:timers/promises";
import { fileURLToPath, pathToFileURL } from "node:url";
import { MessageChannel } from "node:worker_threads";
import { build } from "esbuild";
import { WebSocketServer } from "ws";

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
const { APIClient, FilesystemAPIError, Sandbox, SandboxClient, RepositoryClient, UsageClient } = await import("../dist/index.js");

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
  if (typeof response === "function") return response(req, res);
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

  // Exercise both same-turn close and close just after worker dispatch.
  const data = Buffer.from("data");
  const write = sandbox => sandbox.writeFile("/result", data);
  for (const [method, verb, start, reply] of [
    ["health", "GET", s => s.health(), { healthy: true }],
    ["readFile", "GET", s => s.readFile("/result"), (_, res) => res.end(data)],
    ["writeFile", "PUT", write, {}],
    ["deleteFile", "DELETE", s => s.deleteFile("/result"), {}],
    ["Promise.all", "PUT", write, {}],
  ]) {
    const count = 240;
    script(...Array(count).fill(reply));
    for (let i = 0; i < count; i++) {
      const sandbox = await connect();
      const operation = start(sandbox);
      try {
        if (method === "Promise.all") {
          const sibling = tick().then(() => { throw new Error("sibling failed"); });
          await assert.rejects(Promise.all([operation, sibling]), /sibling failed/);
        } else if (i % 2) {
          await tick();
        }
      } finally {
        sandbox.close();
      }
      const result = await operation;
      retained.push(sandbox, operation);
      assert.equal(requests.length, i + 1, method);
      assert.equal(requests[i], verb);
      if (method === "health") assert.equal(result.healthy, true);
      if (method === "readFile") assert.deepEqual(Buffer.from(result), data);
    }
    await released();
  }

  {
    const sandbox = await connect();
    script(denied);
    const operation = write(sandbox);
    sandbox.close();
    await assert.rejects(operation, { statusCode: 403 });
    assert.deepEqual(requests, ["PUT"]);
    await released(sandbox, operation);
  }

  // The write cannot finish until the old stream disconnects. Both close
  // and a routing refresh must cancel the stream independently of the write.
  for (const action of ["close", "refresh"]) {
    const sandbox = await connect();
    const started = Promise.withResolvers();
    const finish = Promise.withResolvers();
    let disconnected;
    script(
      (_, res) => {
        disconnected = once(res, "close", { signal: AbortSignal.timeout(3000) });
        res.writeHead(200, { "Content-Type": "text/event-stream" });
        res.write('data: {"line":"alive","timestamp":0}\n\n');
      },
      async (_, res) => {
        started.resolve();
        await finish.promise;
        res.end("{}");
      },
      ...(action === "refresh" ? [{}, info, { healthy: true }] : []),
    );
    const stream = sandbox.followStdout("quiet")[Symbol.asyncIterator]();
    assert.equal((await stream.next()).value.line, "alive");
    const next = stream.next();
    const operation = write(sandbox);
    await started.promise;
    if (action === "refresh") {
      await sandbox.resume();
      assert.equal((await sandbox.health()).healthy, true);
      assert.equal(await handles(), 3); // lifecycle, old proxy, new proxy
    }
    if (action === "close") sandbox.close();
    await disconnected;
    assert.equal((await next).done, true);
    sandbox.close();
    assert.equal(await handles(), 1, "only the old write should still own a proxy");
    finish.resolve();
    await operation;
    await released(sandbox, stream, next, operation);
  }

  // The POST has reached the server when the parent closes. The PTY must
  // still attach and support kill, or roll back the allocation on failure.
  for (const accept of [true, false]) {
    const sandbox = await connect();
    const ws = new WebSocketServer({ noServer: true });
    const ready = Promise.withResolvers();
    server.once("upgrade", (req, socket, head) => {
      assert.equal(req.url, "/api/v1/pty/sess/ws");
      assert.equal(req.headers["x-pty-token"], "secret");
      if (!accept) {
        socket.end("HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n");
        return;
      }
      ws.handleUpgrade(req, socket, head, client => {
        client.once("message", data => ready.resolve(data));
      });
    });
    script({ session_id: "sess", token: "secret" }, (req, res) => {
      assert.equal(req.url, "/api/v1/pty/sess");
      res.end("{}");
    });
    onRequest = index => { if (index === 1) sandbox.close(); };
    const operation = sandbox.createPty({ command: "sh" });
    if (accept) {
      const pty = await operation;
      assert.deepEqual(await ready.promise, Buffer.from([2]));
      await pty.kill();
      pty.disconnect();
      retained.push(pty);
    } else {
      await assert.rejects(operation, /403/);
    }
    ws.close();
    assert.deepEqual(requests, ["POST", "DELETE"]);
    await assert.rejects(sandbox.createPty({ command: "sh" }), /closed/);
    await released(sandbox, operation);
  }

  // The PTY always reconnects to A, even when the sandbox now routes to B.
  for (const stage of ["close", "refresh", "refreshClose", "retry", "direct"]) {
    const otherRequests = [];
    const other = createServer((req, res) => {
      otherRequests.push(req.method);
      res.end('{"healthy":true}');
    });
    other.listen(0, "127.0.0.1");
    await once(other, "listening");
    const replacement = { ...info, sandbox_url: "http://127.0.0.1:" + other.address().port };
    const ws = new WebSocketServer({ noServer: true });
    const input = Promise.withResolvers();
    let upgrades = 0;
    const upgrade = (req, socket, head) => {
      assert.equal(req.url, "/api/v1/pty/sess/ws");
      assert.equal(req.headers["x-pty-token"], "secret");
      upgrades++;
      if (stage === "retry" && upgrades === 2) {
        socket.end("HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n");
        return;
      }
      ws.handleUpgrade(req, socket, head, client => {
        client.on("message", data => {
          if (data[0] === 0) input.resolve(data.subarray(1).toString());
        });
      });
    };
    server.on("upgrade", upgrade);
    try {
      const refresh = stage.startsWith("refresh");
      const direct = stage === "direct";
      script(
        ...(direct ? [] : [info]),
        { session_id: "sess", token: "secret" },
        ...(refresh ? [{}, replacement] : []),
        (req, res) => {
          assert.equal(req.method, "DELETE");
          assert.equal(req.url, "/api/v1/pty/sess");
          assert.equal(req.headers.authorization, "Bearer test");
          res.end("{}");
        });
      const sandbox = direct
        ? new Sandbox({ sandboxId: "sb-1", apiKey: "test", proxyUrl: apiUrl })
        : await Sandbox.connect({ ...options, sandboxId: "sb-1" });
      const pty = await sandbox.createPty({ command: "sh" });
      const closed = once(pty.socket, "close");
      pty.disconnect();
      await closed;
      if (refresh) {
        await sandbox.resume();
        assert.equal((await sandbox.health()).healthy, true);
        assert.deepEqual(otherRequests, ["GET"]);
      }
      if (direct) sandbox.close();
      if (stage === "retry") {
        sandbox.close();
        await assert.rejects(pty.connect(), /403/);
        assert.equal(await handles(), 0);
      }
      await pty.connect();
      if (stage !== "refresh") sandbox.close();
      await pty.sendInput("echo hello\n");
      assert.equal(await input.promise, "echo hello\n");
      await pty.kill();
      assert.equal(upgrades, stage === "retry" ? 3 : 2);
      assert.deepEqual(otherRequests, refresh ? ["GET"] : []);
      const ended = once(pty.socket, "close");
      pty.disconnect();
      await ended;
      sandbox.close();
      await released(sandbox, pty);
    } finally {
      server.off("upgrade", upgrade);
      for (const client of ws.clients) client.terminate();
      ws.close();
      other.closeAllConnections();
      other.close();
    }
  }

  // The caller reconnects from the final output callback. The process has
  // already exited, so only the old socket can supply the session result.
  for (const notification of ["frame", "close reason"]) {
    const ws = new WebSocketServer({ noServer: true });
    const upgrade = (req, socket, head) => {
      ws.handleUpgrade(req, socket, head, client => {
        client.on("message", data => {
          if (data[0] !== 0) return; // wait for input after READY
          socket.cork();
          client.send(Buffer.from([0, 120]));
          if (notification === "frame") client.send(Buffer.from([3, 0, 0, 0, 7]));
          else client.close(1000, "exit:7");
          socket.uncork();
        });
      });
    };
    server.once("upgrade", upgrade);
    const sandbox = await connect();
    try {
      script({ session_id: "sess", token: "secret" });
      const pty = await sandbox.createPty({ command: "sh" });
      const closed = once(pty.socket, "close");
      const reconnect = Promise.withResolvers();
      const exits = [];
      pty.onExit(code => exits.push(code));
      server.once("upgrade", (_, socket) => {
        socket.end("HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n");
      });
      pty.onData(() => {
        pty.disconnect();
        reconnect.resolve(assert.rejects(pty.connect(), /404/));
      });
      await pty.sendInput("go");
      await Promise.all([closed, reconnect.promise]);
      assert.deepEqual(exits, [7]);
      assert.equal(await pty.wait(), 7);
      sandbox.close();
      await released(sandbox, pty);
    } finally {
      for (const client of ws.clients) client.terminate();
      ws.close();
    }
  }

  // Retain every original error and its traceback through the release checks.
  {
    const client = new APIClient(options);
    const errors = [];
    script(...Array(30).fill(denied));
    for (let i = 0; i < 30; i++) {
      await assert.rejects(client.listFileSystems(), error => {
        errors.push(error);
        return error instanceof FilesystemAPIError && error.statusCode === 403;
      });
    }
    assert.equal(errors.length, 30);
    assert.equal(requests.length, 30);
    await released(client, errors);
    const token = Buffer.from(JSON.stringify({ iss: "project_123" })).toString("base64url");
    script({
      token: "header." + token + ".signature", tokenType: "bearer",
      expiresAt: "2099-01-01T00:00:00Z", gitUsername: "test", repoPattern: "*", scopes: [],
    }, { project: "project_123", repos: [] });
    assert.deepEqual(await client.listFileSystems(), []);
    client.close();
    await released(client);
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
  console.log("Native lifecycle and proxy ownership passed. All worker handles and sockets returned to zero.");
} finally {
  server.closeAllConnections();
  server.close();
  rmSync(dir, { recursive: true, force: true });
}
