import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { setTimeout as delay } from "node:timers/promises";

const require = createRequire(import.meta.url);
const { loadNative } = require("../lib/runtime.cjs");
const binding = loadNative();
const server = createServer((_request, response) => response.writeHead(404).end("{}"));
server.listen(0, "127.0.0.1");
await once(server, "listening");
const url = `http://127.0.0.1:${server.address().port}`;

async function afterFailure(client, call, error) {
  const ref = new WeakRef(client);
  await assert.rejects(async () => call(client), error);
  return ref;
}

try {
  const lifecycle = () => new binding.NativeSandboxClient(url, "test");
  const clients = [
    ["sandbox lookup", await afterFailure(lifecycle(), (c) => c.getSandbox("missing"), /404/)],
    ["sandbox create", await afterFailure(lifecycle(), (c) => c.createSandboxAndWait("{}"), /404/)],
    ["invalid argument", await afterFailure(lifecycle(), (c) => c.getSandbox({}), /string/i)],
    ["sandbox proxy", await afterFailure(
      new binding.NativeSandboxProxyClient(url, "sandbox", "test"),
      (c) => c.getProcess("missing"), /404/,
    )],
    ["repository", await afterFailure(
      new binding.NativeRepositoryClient(url, "test", null, "project"),
      (c) => c.listRepos(), /404/,
    )],
    ["usage", await afterFailure(
      new binding.NativeUsageClient(url, "test", "org"),
      (c) => c.summary("1d"), /404/,
    )],
    ["tunnel", await afterFailure(
      new binding.NativeTcpTunnel(),
      (c) => c.listen(url, {}, 5901, "127.0.0.1", 0, -1), /timeout/,
    )],
  ];

  // HTTP resources are owned by the native receivers. Verify that every
  // receiver becomes unreachable, independently of RSS or allocator behavior.
  let retained = [];
  for (let i = 0; i < 50; i++) {
    await delay(10);
    global.gc();
    retained = clients.filter(([, ref]) => ref.deref()).map(([label]) => label);
    if (retained.length === 0) break;
  }
  assert.deepEqual(retained, [], "Rejected native calls retained their client");
} finally {
  server.closeAllConnections();
  await new Promise((resolve) => server.close(resolve));
}
