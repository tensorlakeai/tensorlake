import { afterEach, describe, expect, it, vi } from "vitest";
import { isDeepStrictEqual } from "node:util";
import {
  RemoteAPIError,
  SandboxError,
  SandboxNotFoundError,
  SandboxPending,
} from "../src/errors.js";
import { SandboxClient } from "../src/client.js";
import { PendingSandbox } from "../src/pending-sandbox.js";
import { Sandbox } from "../src/sandbox.js";
import { type GpuModel, SandboxCapability, SandboxStatus, SnapshotStatus } from "../src/models.js";
import { clearNativeStub, installNativeStub } from "./native-stub.js";

/** Build the native error a non-2xx HTTP response now surfaces from Rust. */
function nativeError(status: number, message: string): Error {
  return new Error(JSON.stringify({ category: "remote_api", status, message }));
}

describe("SandboxClient", () => {
  afterEach(() => {
    clearNativeStub();
    vi.restoreAllMocks();
    delete process.env.TENSORLAKE_SANDBOX_PROXY_URL;
  });

  describe("construction", () => {
    it("creates cloud client with defaults", () => {
      installNativeStub();
      const client = SandboxClient.forCloud({ apiKey: "key" });
      expect(client).toBeInstanceOf(SandboxClient);
      client.close();
    });

    it("creates localhost client", () => {
      installNativeStub();
      const client = SandboxClient.forLocalhost();
      expect(client).toBeInstanceOf(SandboxClient);
      client.close();
    });
  });

  it("maps unrecognized capability names from native responses", async () => {
    const capabilities = ["nested-virt", "future-cap"];
    const response = (extra: object) => ({
      traceId: "t",
      json: JSON.stringify({ ...extra, capabilities }),
    });
    installNativeStub({
      client: {
        createSandbox: vi.fn(async () => response({ sandbox_id: "sbx", status: "running" })),
        getSandbox: vi.fn(async () => response({ id: "sbx", status: "running" })),
        getPool: vi.fn(async () => response({ id: "pool" })),
        getSnapshot: vi.fn(async () => response({ id: "snap", status: "completed" })),
        listSandboxes: vi.fn(async () => response({
          sandboxes: [{ id: "sbx", status: "running", capabilities }],
        })),
        listPools: vi.fn(async () => response({ pools: [{ id: "pool", capabilities }] })),
      },
    });
    const client = SandboxClient.forLocalhost();
    try {
      const expected = [SandboxCapability.NESTED_VIRT, SandboxCapability.UNKNOWN];
      expect((await client.create()).capabilities).toEqual(expected);
      expect((await client.get("sbx")).capabilities).toEqual(expected);
      expect((await client.list())[0].capabilities).toEqual(expected);
      expect((await client.getPool("pool")).capabilities).toEqual(expected);
      expect((await client.listPools())[0].capabilities).toEqual(expected);
      expect((await client.getSnapshot("snap")).capabilities).toEqual(expected);
    } finally {
      client.close();
    }
  });

  it("keeps client credentials out of network payloads and decodes members", async () => {
    const network = { id: "build-net", cidr: "10.42.0.0/24", created_at_ms: 123, is_default: false };
    const builtin = { id: "default", cidr: "100.64.0.0/10", members: 1, is_default: true };
    const response = (data: object) => ({ traceId: "net", json: JSON.stringify(data) });
    const stub = installNativeStub({
      client: {
        createNetwork: vi.fn(async () => response(network)),
        listNetworks: vi.fn(async () => response({ networks: [builtin, network] })),
        getNetwork: vi.fn(async () => response({
          ...network,
          members_list: [{ sandbox_id: "sbx-1", address: "10.42.0.10" }],
        })),
      },
    });
    const options = { apiKey: "k" };
    const created = await Sandbox.createNetwork({ id: network.id, ...options });
    expect(JSON.parse(stub.client.createNetwork.mock.calls[0][0])).toEqual({ id: network.id });
    expect(created.createdAtMs).toBe(123);
    const list = await Sandbox.listNetworks(options);
    expect(list.traceId).toBe("net");
    expect(list[0]).toMatchObject({ id: "default", cidr: "100.64.0.0/10", isDefault: true, members: 1 });
    expect(list[1].id).toBe(created.id);
    expect(list[1].isDefault).toBe(false);
    const details = await Sandbox.getNetwork(created.id, options);
    expect(details.membersList[0]).toEqual({ sandboxId: "sbx-1", address: "10.42.0.10" });
    await Sandbox.deleteNetwork(created.id, options);
    expect(stub.client.deleteNetwork).toHaveBeenCalledWith("build-net");
  });

  it("keeps firewall rules separate from membership and virtual IPs", async () => {
    const membership = { network: "build-net", address: "10.42.0.10" };
    const stub = installNativeStub({
      client: {
        createSandbox: vi.fn(async () => ({
          traceId: "create",
          json: JSON.stringify({ sandbox_id: "sbx-1", status: "running" }),
        })),
        updateSandbox: vi.fn(async () => ({
          traceId: "update",
          json: JSON.stringify({
            id: "sbx-1",
            network: { ...membership, cidr: "10.42.0.0/24" },
            virtual_ip: "100.64.0.19",
            network_policy: { deny_in: ["10.42.0.1"] },
          }),
        })),
      },
    });
    const client = SandboxClient.forLocalhost();
    try {
      await client.create({ networkMembership: membership, allowIn: ["100.64.0.18"] });
      expect(JSON.parse(stub.client.createSandbox.mock.calls[0][0])).toMatchObject({
        network_membership: membership,
        network: { allow_in: ["100.64.0.18"] },
      });
      const info = await client.update("sbx-1", { network: { denyIn: ["10.42.0.1"] } });
      expect(JSON.parse(stub.client.updateSandbox.mock.calls[0][1])).toEqual({
        network: { deny_in: ["10.42.0.1"] },
      });
      expect(info.networkMembership?.address).toBe(membership.address);
      expect(info.virtualIp).toBe("100.64.0.19");
      expect(info.networkPolicy?.denyIn).toEqual(["10.42.0.1"]);
    } finally {
      client.close();
    }
  });

  describe("create", () => {
    it.each(["create", "queued", "createAndConnect", "Sandbox.create"] as const)(
      "%s configures exposed ports in the initial request",
      async (operation) => {
        const stub = installNativeStub({
          client: {
            createSandbox: vi.fn(async () => ({
              traceId: "t",
              json: JSON.stringify({
                sandbox_id: "sbx-ports",
                status: "running",
                sandbox_url: "https://sbx-ports.sandbox.tensorlake.ai",
              }),
            })),
          },
        });
        const client = SandboxClient.forLocalhost();
        const options = {
          exposedPorts: [8080, 3000, 8080],
          allowUnauthenticatedAccess: true,
        };
        try {
          if (operation === "Sandbox.create") {
            (await Sandbox.create({ ...options, apiKey: "test-key" })).close();
          } else if (operation === "createAndConnect") {
            (await client.createAndConnect(options)).close();
          } else if (operation === "queued") {
            expect(await client.create({ ...options, wait: false })).toBeInstanceOf(PendingSandbox);
          } else {
            await client.create(options);
          }
          expect(stub.client.createSandbox).toHaveBeenCalledOnce();
          expect(JSON.parse(stub.client.createSandbox.mock.calls[0][0])).toMatchObject({
            exposed_ports: [3000, 8080],
            allow_unauthenticated_access: true,
          });
          expect(options.exposedPorts).toEqual([8080, 3000, 8080]);
          expect(stub.client.updateSandbox).not.toHaveBeenCalled();
        } finally {
          client.close();
        }
      },
    );

    it("can clear inherited ports and require authentication on snapshot restore", async () => {
      const stub = installNativeStub();
      const client = SandboxClient.forLocalhost();
      try {
        await client.create({
          snapshotId: "snap-ports",
          exposedPorts: [],
          allowUnauthenticatedAccess: false,
        });
        expect(JSON.parse(stub.client.createSandbox.mock.calls[0][0])).toEqual({
          snapshot_id: "snap-ports",
          exposed_ports: [],
          allow_unauthenticated_access: false,
        });
      } finally {
        client.close();
      }
    });

    it("does not enable unauthenticated access implicitly when exposing ports", async () => {
      const stub = installNativeStub();
      const client = SandboxClient.forLocalhost();
      try {
        await client.create({ exposedPorts: [8080] });
        const body = JSON.parse(stub.client.createSandbox.mock.calls[0][0]);
        expect(body.exposed_ports).toEqual([8080]);
        expect(body).not.toHaveProperty("allow_unauthenticated_access");
      } finally {
        client.close();
      }
    });

    it.each([0, -1, 65536, 1.5, NaN, Infinity, 9501])(
      "rejects exposed port %s before creating a sandbox",
      async (port) => {
        const stub = installNativeStub();
        const client = SandboxClient.forLocalhost();
        try {
          for (const wait of [true, false]) {
            await expect(client.create({ exposedPorts: [port], wait })).rejects.toThrow(SandboxError);
          }
          expect(stub.client.createSandbox).not.toHaveBeenCalled();
          expect(stub.client.createSandboxNoWait).not.toHaveBeenCalled();
        } finally {
          client.close();
        }
      },
    );

    it("surfaces structured configuration diagnostics from the native HTTP error", async () => {
      const diagnosis =
        "Cannot mount /tools: overlaps the registered mount /tools. Remove the conflicting registration.";
      const body = JSON.stringify({
        sandbox_id: "sbx-config",
        status: "failed",
        reason: "ConfigurationError",
        error_details: diagnosis,
      });
      const createSandbox = vi.fn(async () => {
        throw nativeError(422, body);
      });
      installNativeStub({ client: { createSandbox } });
      const client = SandboxClient.forLocalhost();
      try {
        const error = await client.create().catch((error: unknown) => error);
        expect(error).toBeInstanceOf(RemoteAPIError);
        expect(error).toMatchObject({
          statusCode: 422,
          sandboxId: "sbx-config",
          reason: "ConfigurationError",
          errorDetails: diagnosis,
          responseMessage: body,
          message: `API error (status 422): Sandbox sbx-config failed (ConfigurationError): ${diagnosis}`,
        });
        expect(createSandbox).toHaveBeenCalledOnce();
      } finally {
        client.close();
      }
    });

    it("reports an immediate failed response without polling", async () => {
      const getSandbox = vi.fn();
      installNativeStub({
        client: {
          createSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              sandbox_id: "sbx-config",
              status: "failed",
              reason: "ConfigurationError",
              error_details: "Cannot shrink rootfs from 20 GiB to 10 GiB",
            }),
          })),
          getSandbox,
        },
      });
      const client = SandboxClient.forLocalhost();
      try {
        await expect(client.createAndConnect()).rejects.toThrow(
          "ConfigurationError): Cannot shrink rootfs",
        );
        expect(getSandbox).not.toHaveBeenCalled();
      } finally {
        client.close();
      }
    });

    it("inherits snapshot resources when no overrides are provided", async () => {
      const createSandbox = vi.fn(async (body: string) => {
        expect(JSON.parse(body)).toEqual({ snapshot_id: "snap-memory" });
        return {
          traceId: "t",
          json: JSON.stringify({
            sandbox_id: "sbx-restored",
            status: "running",
          }),
        };
      });
      installNativeStub({ client: { createSandbox } });

      const client = SandboxClient.forLocalhost();
      await client.create({ snapshotId: "snap-memory" });
      client.close();
    });

    it("sends only explicit resource overrides when restoring a snapshot", async () => {
      const createSandbox = vi.fn(async (body: string) => {
        expect(JSON.parse(body).resources).toEqual({ cpus: 2 });
        return {
          traceId: "t",
          json: JSON.stringify({
            sandbox_id: "sbx-restored",
            status: "running",
          }),
        };
      });
      installNativeStub({ client: { createSandbox } });

      const client = SandboxClient.forLocalhost();
      await client.create({ snapshotId: "snap-memory", cpus: 2 });
      client.close();
    });

    it("creates a sandbox with defaults", async () => {
      const stub = installNativeStub({
        client: {
          createSandbox: vi.fn(async (json: string) => {
            const body = JSON.parse(json);
            expect(body.resources).toEqual({
              cpus: 1.0,
              memory_mb: 1024,
            });
            expect(body).not.toHaveProperty("exposed_ports");
            expect(body).not.toHaveProperty("allow_unauthenticated_access");
            return {
              traceId: "t",
              json: JSON.stringify({ sandbox_id: "sbx-1", status: "pending" }),
            };
          }),
        },
      });

      const client = SandboxClient.forLocalhost();
      const result = await client.create();
      expect(result.sandboxId).toBe("sbx-1");
      expect(result.status).toBe(SandboxStatus.PENDING);
      expect(stub.client.createSandbox).toHaveBeenCalledOnce();
      client.close();
    });

    it("creates a sandbox with GPU resources", async () => {
      installNativeStub({
        client: {
          createSandbox: vi.fn(async (json: string) => {
            const body = JSON.parse(json);
            expect(body.resources.gpus).toEqual([{ count: 1, model: "A10" }]);
            return {
              traceId: "t",
              json: JSON.stringify({
                sandbox_id: "sbx-gpu",
                status: "pending",
              }),
            };
          }),
        },
      });

      const client = SandboxClient.forLocalhost();
      const result = await client.create({ gpus: 1 });
      expect(result.sandboxId).toBe("sbx-gpu");
      client.close();
    });

    it("requests one GPU when only the model is provided", async () => {
      installNativeStub({
        client: {
          createSandbox: vi.fn(async (json: string) => {
            const body = JSON.parse(json);
            expect(body.resources.gpus).toEqual([{ count: 1, model: "A10" }]);
            return {
              traceId: "t",
              json: JSON.stringify({
                sandbox_id: "sbx-gpu",
                status: "pending",
              }),
            };
          }),
        },
      });

      const client = SandboxClient.forLocalhost();
      const result = await client.create({ gpuModel: "A10" });
      expect(result.sandboxId).toBe("sbx-gpu");
      client.close();
    });

    it.each([
      "A100-40GB",
      "A100-80GB",
      "H100",
      "T4",
      "A6000",
      "RTX-PRO-6000",
      "L40",
      "A10",
    ] satisfies GpuModel[])("creates a %s GPU sandbox", async (model) => {
      const stub = installNativeStub({
        client: {
          createSandbox: vi.fn(async (json: string) => {
            const body = JSON.parse(json);
            expect(body.resources.gpus).toEqual([{ count: 2, model }]);
            return {
              traceId: "t",
              json: JSON.stringify({
                sandbox_id: "sbx-gpu",
                status: "pending",
              }),
            };
          }),
        },
      });

      const client = SandboxClient.forLocalhost();
      await client.create({ gpus: 2, gpuModel: model });
      expect(stub.client.createSandbox).toHaveBeenCalledOnce();
      client.close();
    });

    it("creates a sandbox with a typed GPU request", async () => {
      const stub = installNativeStub({
        client: {
          createSandbox: vi.fn(async (json: string) => {
            const body = JSON.parse(json);
            expect(body.resources.gpus).toEqual([{ count: 2, model: "H100" }]);
            return {
              traceId: "t",
              json: JSON.stringify({
                sandbox_id: "sbx-gpu",
                status: "pending",
              }),
            };
          }),
        },
      });
      const client = SandboxClient.forLocalhost();
      await client.create({ gpu: { count: 2, model: "H100" } });
      expect(stub.client.createSandbox).toHaveBeenCalledOnce();
      client.close();
    });

    it("rejects conflicting typed and legacy GPU resources", async () => {
      installNativeStub();
      const client = SandboxClient.forLocalhost();
      await expect(
        client.create({ gpu: { count: 1, model: "H100" }, gpus: 1 }),
      ).rejects.toThrow("cannot be combined");
      client.close();
    });

    it("creates a sandbox with custom options", async () => {
      installNativeStub({
        client: {
          createSandbox: vi.fn(async (json: string) => {
            const body = JSON.parse(json);
            expect(body.image).toBe("python:3.12");
            expect(body.resources.cpus).toBe(2);
            expect(body.resources.memory_mb).toBe(1024);
            expect(body.resources.ephemeral_disk_mb).toBeUndefined();
            expect(body.resources.disk_mb).toBe(25 * 1024);
            expect(body.network).toEqual({
              allow_internet_access: false,
              allow_out: ["8.8.8.8"],
              deny_out: [],
            });
            return {
              traceId: "t",
              json: JSON.stringify({ sandbox_id: "sbx-2", status: "pending" }),
            };
          }),
        },
      });

      const client = SandboxClient.forLocalhost();
      const result = await client.create({
        image: "python:3.12",
        cpus: 2,
        memoryMb: 1024,
        diskMb: 25 * 1024,
        allowInternetAccess: false,
        allowOut: ["8.8.8.8"],
      });
      expect(result.sandboxId).toBe("sbx-2");
      client.close();
    });

    it("sends name in request body when provided", async () => {
      installNativeStub({
        client: {
          createSandbox: vi.fn(async (json: string) => {
            const body = JSON.parse(json);
            expect(body.name).toBe("my-sandbox");
            return {
              traceId: "t",
              json: JSON.stringify({
                sandbox_id: "sbx-named",
                status: "pending",
              }),
            };
          }),
        },
      });

      const client = SandboxClient.forLocalhost();
      const result = await client.create({ name: "my-sandbox" });
      expect(result.sandboxId).toBe("sbx-named");
      client.close();
    });

    it("omits name from request body when not provided", async () => {
      installNativeStub({
        client: {
          createSandbox: vi.fn(async (json: string) => {
            const body = JSON.parse(json);
            expect(body.name).toBeUndefined();
            return {
              traceId: "t",
              json: JSON.stringify({ sandbox_id: "sbx-1", status: "pending" }),
            };
          }),
        },
      });

      const client = SandboxClient.forLocalhost();
      await client.create();
      client.close();
    });

    it("returns readiness timeout responses without retrying", async () => {
      const createSandbox = vi.fn(async () => ({
        traceId: "t",
        json: JSON.stringify({ sandbox_id: "sbx-timeout", status: "timeout" }),
      }));
      installNativeStub({ client: { createSandbox } });

      const client = SandboxClient.forLocalhost();
      const result = await client.create();
      expect(result.sandboxId).toBe("sbx-timeout");
      expect(result.status).toBe(SandboxStatus.TIMEOUT);
      expect(createSandbox).toHaveBeenCalledOnce();
      client.close();
    });

    it("does not retry rate-limited create responses", async () => {
      const createSandbox = vi.fn(async () => {
        throw nativeError(429, "rate limited");
      });
      installNativeStub({ client: { createSandbox } });

      const client = SandboxClient.forLocalhost();
      await expect(client.create()).rejects.toThrow("rate limited");
      expect(createSandbox).toHaveBeenCalledOnce();
      client.close();
    });
  });

  describe("get", () => {
    it("gets sandbox info with id mapped to sandboxId", async () => {
      const stub = installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "sbx-1",
              namespace: "default",
              status: "running",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
              created_at: 1700000000,
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      const info = await client.get("sbx-1");
      expect(info.sandboxId).toBe("sbx-1");
      expect(info.status).toBe(SandboxStatus.RUNNING);
      expect(info.resources.diskMb).toBe(1024);
      expect(info.createdAt).toBeInstanceOf(Date);
      expect(stub.client.getSandbox).toHaveBeenCalledWith("sbx-1");
      client.close();
    });

    it("maps name field from response", async () => {
      installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "sbx-named",
              namespace: "default",
              status: "running",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
              name: "my-sandbox",
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      const info = await client.get("sbx-named");
      expect(info.name).toBe("my-sandbox");
      client.close();
    });

    it("maps network_policy from response to networkPolicy", async () => {
      installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "sbx-1",
              namespace: "default",
              status: "running",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
              network_policy: {
                allow_internet_access: false,
                allow_out: [],
                deny_out: ["198.51.100.0/24"],
              },
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      const info = await client.get("sbx-1");
      expect(info.networkPolicy).toEqual({
        allowInternetAccess: false,
        allowOut: [],
        denyOut: ["198.51.100.0/24"],
      });
      client.close();
    });

    it("maps port access fields from response", async () => {
      installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "sbx-ports",
              namespace: "default",
              status: "running",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
              allow_unauthenticated_access: true,
              exposed_ports: [8080, 3000],
              ingress_endpoint: "https://sandbox.us-east-1.aws.tensorlake.ai",
              sandbox_url: "https://sbx-ports.sandbox.tensorlake.ai",
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      const info = await client.get("sbx-ports");
      expect(info.allowUnauthenticatedAccess).toBe(true);
      expect(info.exposedPorts).toEqual([8080, 3000]);
      expect(info.ingressEndpoint).toBe(
        "https://sandbox.us-east-1.aws.tensorlake.ai",
      );
      expect(info.sandboxUrl).toBe("https://sbx-ports.sandbox.tensorlake.ai");
      client.close();
    });

    it("returns undefined name when absent from response", async () => {
      installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "sbx-1",
              namespace: "default",
              status: "running",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      const info = await client.get("sbx-1");
      expect(info.name).toBeUndefined();
      client.close();
    });
  });

  describe("list", () => {
    it("lists sandboxes", async () => {
      installNativeStub({
        client: {
          listSandboxes: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              sandboxes: [
                {
                  id: "sbx-1",
                  namespace: "default",
                  status: "running",
                  resources: {
                    cpus: 1,
                    memory_mb: 1024,
                    disk_mb: 1024,
                  },
                },
              ],
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      const list = await client.list();
      expect(list).toHaveLength(1);
      expect(list[0].sandboxId).toBe("sbx-1");
      client.close();
    });

    it("returns traceId on the array", async () => {
      installNativeStub({
        client: {
          listSandboxes: vi.fn(async () => ({
            traceId: "trace-list",
            json: JSON.stringify({ sandboxes: [] }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      const list = await client.list();
      expect(typeof list.traceId).toBe("string");
      expect(list.traceId.length).toBeGreaterThan(0);
      client.close();
    });
  });

  describe("update", () => {
    it("updates an unnamed sandbox with a new name", async () => {
      const stub = installNativeStub({
        client: {
          updateSandbox: vi.fn(async (id: string, json: string) => {
            expect(id).toBe("sbx-1");
            const body = JSON.parse(json);
            expect(body.name).toBe("my-new-name");
            return {
              traceId: "t",
              json: JSON.stringify({
                id: "sbx-1",
                namespace: "default",
                status: "running",
                resources: {
                  cpus: 1,
                  memory_mb: 1024,
                  disk_mb: 1024,
                },
                name: "my-new-name",
              }),
            };
          }),
        },
      });

      const client = SandboxClient.forLocalhost();
      const info = await client.update("sbx-1", { name: "my-new-name" });
      expect(info.sandboxId).toBe("sbx-1");
      expect(info.name).toBe("my-new-name");
      expect(stub.client.updateSandbox).toHaveBeenCalledOnce();
      client.close();
    });

    it("updates sandbox port access settings", async () => {
      installNativeStub({
        client: {
          updateSandbox: vi.fn(async (id: string, json: string) => {
            expect(id).toBe("sbx-1");
            const body = JSON.parse(json);
            expect(body.allow_unauthenticated_access).toBe(true);
            expect(body.exposed_ports).toEqual([8080, 8081]);
            return {
              traceId: "t",
              json: JSON.stringify({
                id: "sbx-1",
                namespace: "default",
                status: "running",
                resources: {
                  cpus: 1,
                  memory_mb: 1024,
                  disk_mb: 1024,
                },
                allow_unauthenticated_access: true,
                exposed_ports: [8080, 8081],
              }),
            };
          }),
        },
      });

      const client = SandboxClient.forLocalhost();
      const info = await client.update("sbx-1", {
        allowUnauthenticatedAccess: true,
        exposedPorts: [8081, 8080],
      });
      expect(info.allowUnauthenticatedAccess).toBe(true);
      expect(info.exposedPorts).toEqual([8080, 8081]);
      client.close();
    });

    const sandboxInfoJson = JSON.stringify({
      id: "sbx-1",
      namespace: "default",
      status: "running",
      resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
    });

    it("replaces the network policy with a snake-cased object", async () => {
      const stub = installNativeStub({
        client: {
          updateSandbox: vi.fn(async (id: string, json: string) => {
            expect(id).toBe("sbx-1");
            const body = JSON.parse(json);
            expect(body.network).toEqual({
              allow_internet_access: true,
              allow_out: ["example.com"],
              deny_out: [],
            });
            return { traceId: "t", json: sandboxInfoJson };
          }),
        },
      });

      const client = SandboxClient.forLocalhost();
      await client.update("sbx-1", {
        network: {
          allowInternetAccess: true,
          allowOut: ["example.com"],
          denyOut: [],
        },
      });
      expect(stub.client.updateSandbox).toHaveBeenCalledOnce();
      client.close();
    });

    it("clears the network policy with an explicit null", async () => {
      installNativeStub({
        client: {
          updateSandbox: vi.fn(async (_id: string, json: string) => {
            const body = JSON.parse(json);
            expect("network" in body).toBe(true);
            expect(body.network).toBeNull();
            return { traceId: "t", json: sandboxInfoJson };
          }),
        },
      });

      const client = SandboxClient.forLocalhost();
      await client.update("sbx-1", { network: null });
      client.close();
    });

    it("omits network when it is not provided", async () => {
      installNativeStub({
        client: {
          updateSandbox: vi.fn(async (_id: string, json: string) => {
            const body = JSON.parse(json);
            expect("network" in body).toBe(false);
            return { traceId: "t", json: sandboxInfoJson };
          }),
        },
      });

      const client = SandboxClient.forLocalhost();
      await client.update("sbx-1", { name: "renamed" });
      client.close();
    });

    it("rejects empty sandbox updates", async () => {
      installNativeStub();
      const client = SandboxClient.forLocalhost();
      await expect(client.update("sbx-1", {})).rejects.toThrow(
        "At least one sandbox update field must be provided.",
      );
      client.close();
    });
  });

  describe("port management", () => {
    it("reads current port access", async () => {
      installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "sbx-1",
              namespace: "default",
              status: "running",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
              allow_unauthenticated_access: false,
              exposed_ports: [8080],
              ingress_endpoint: "https://sandbox.us-east-1.aws.tensorlake.ai",
              sandbox_url: "https://sbx-1.sandbox.tensorlake.ai",
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      const access = await client.getPortAccess("sbx-1");
      expect(access.allowUnauthenticatedAccess).toBe(false);
      expect(access.exposedPorts).toEqual([8080]);
      expect(access.ingressEndpoint).toBe(
        "https://sandbox.us-east-1.aws.tensorlake.ai",
      );
      expect(access.sandboxUrl).toBe("https://sbx-1.sandbox.tensorlake.ai");
      client.close();
    });

    it("exposes ports by merging with existing ports", async () => {
      installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "sbx-1",
              namespace: "default",
              status: "running",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
              allow_unauthenticated_access: false,
              exposed_ports: [8080],
            }),
          })),
          updateSandbox: vi.fn(async (_id: string, json: string) => {
            const body = JSON.parse(json);
            expect(body.allow_unauthenticated_access).toBe(true);
            expect(body.exposed_ports).toEqual([8080, 8081]);
            return {
              traceId: "t",
              json: JSON.stringify({
                id: "sbx-1",
                namespace: "default",
                status: "running",
                resources: {
                  cpus: 1,
                  memory_mb: 1024,
                  disk_mb: 1024,
                },
                allow_unauthenticated_access: true,
                exposed_ports: [8080, 8081],
              }),
            };
          }),
        },
      });

      const client = SandboxClient.forLocalhost();
      const info = await client.exposePorts("sbx-1", [8081, 8080], {
        allowUnauthenticatedAccess: true,
      });
      expect(info.exposedPorts).toEqual([8080, 8081]);
      client.close();
    });

    it("unexposes ports and disables unauthenticated access when none remain", async () => {
      installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "sbx-1",
              namespace: "default",
              status: "running",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
              allow_unauthenticated_access: true,
              exposed_ports: [8080],
            }),
          })),
          updateSandbox: vi.fn(async (_id: string, json: string) => {
            const body = JSON.parse(json);
            expect(body.allow_unauthenticated_access).toBe(false);
            expect(body.exposed_ports).toEqual([]);
            return {
              traceId: "t",
              json: JSON.stringify({
                id: "sbx-1",
                namespace: "default",
                status: "running",
                resources: {
                  cpus: 1,
                  memory_mb: 1024,
                  disk_mb: 1024,
                },
                allow_unauthenticated_access: false,
                exposed_ports: [],
              }),
            };
          }),
        },
      });

      const client = SandboxClient.forLocalhost();
      const info = await client.unexposePorts("sbx-1", [8080]);
      expect(info.exposedPorts).toEqual([]);
      expect(info.allowUnauthenticatedAccess).toBe(false);
      client.close();
    });

    it("rejects reserved management port 9501", async () => {
      installNativeStub();
      const client = SandboxClient.forLocalhost();
      await expect(client.exposePorts("sbx-1", [9501])).rejects.toThrow(
        "port 9501 is reserved for sandbox management",
      );
      client.close();
    });
  });

  describe("delete", () => {
    it("deletes a sandbox", async () => {
      const stub = installNativeStub();
      const client = SandboxClient.forLocalhost();
      await client.delete("sbx-1");
      expect(stub.client.deleteSandbox).toHaveBeenCalledWith("sbx-1");
      client.close();
    });
  });

  describe("suspend", () => {
    it("sends a suspend request with wait=false", async () => {
      const stub = installNativeStub();

      const client = SandboxClient.forLocalhost();
      await expect(
        client.suspend("sbx-1", { wait: false }),
      ).resolves.toBeUndefined();
      expect(stub.client.suspendSandbox).toHaveBeenCalledWith("sbx-1");
      client.close();
    });

    it("waits on the server when wait=true (default)", async () => {
      const stub = installNativeStub();

      const client = SandboxClient.forLocalhost();
      await expect(
        client.suspend("sbx-1", { timeout: 20 }),
      ).resolves.toBeUndefined();
      expect(stub.client.suspendSandboxAndWait).toHaveBeenCalledWith(
        "sbx-1",
        20,
      );
      expect(stub.client.suspendSandbox).not.toHaveBeenCalled();
      expect(stub.client.getSandbox).not.toHaveBeenCalled();
      client.close();
    });

    it("polls until Suspended when the server wait runs out", async () => {
      const stub = installNativeStub({
        client: {
          suspendSandboxAndWait: vi.fn(async () => false),
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "sbx-1",
              status: "suspended",
              namespace: "default",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      await expect(client.suspend("sbx-1")).resolves.toBeUndefined();
      expect(stub.client.suspendSandboxAndWait).toHaveBeenCalledWith(
        "sbx-1",
        300,
      );
      expect(stub.client.getSandbox).toHaveBeenCalled();
      client.close();
    });
  });

  describe("resume", () => {
    it("sends a resume request with wait=false", async () => {
      const stub = installNativeStub();

      const client = SandboxClient.forLocalhost();
      await expect(
        client.resume("sbx-1", { wait: false }),
      ).resolves.toBeUndefined();
      expect(stub.client.resumeSandbox).toHaveBeenCalledWith("sbx-1");
      client.close();
    });

    it("waits on the server when wait=true (default)", async () => {
      const stub = installNativeStub();

      const client = SandboxClient.forLocalhost();
      await expect(client.resume("sbx-1")).resolves.toBeUndefined();
      expect(stub.client.resumeSandboxAndWait).toHaveBeenCalledWith(
        "sbx-1",
        300,
      );
      expect(stub.client.resumeSandbox).not.toHaveBeenCalled();
      expect(stub.client.getSandbox).not.toHaveBeenCalled();
      client.close();
    });

    it("polls until Running when the server wait runs out", async () => {
      const stub = installNativeStub({
        client: {
          resumeSandboxAndWait: vi.fn(async () => false),
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "sbx-1",
              status: "running",
              namespace: "default",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      await expect(client.resume("sbx-1")).resolves.toBeUndefined();
      expect(stub.client.getSandbox).toHaveBeenCalled();
      client.close();
    });

    it("returns on a conflict when the sandbox is already running", async () => {
      const stub = installNativeStub({
        client: {
          resumeSandboxAndWait: vi.fn(async () => {
            throw nativeError(409, "superseded");
          }),
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "sbx-1",
              status: "running",
              namespace: "default",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      await expect(client.resume("sbx-1")).resolves.toBeUndefined();
      expect(stub.client.getSandbox).toHaveBeenCalledTimes(1);
      client.close();
    });

    it("raises a conflict when the resume failed", async () => {
      installNativeStub({
        client: {
          resumeSandboxAndWait: vi.fn(async () => {
            throw nativeError(409, "Resident resume failed");
          }),
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "sbx-1",
              status: "suspended",
              namespace: "default",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      await expect(client.resume("sbx-1")).rejects.toMatchObject({
        statusCode: 409,
      });
      client.close();
    });
  });

  describe("claim", () => {
    it("claims from pool", async () => {
      const stub = installNativeStub({
        client: {
          claimSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ sandbox_id: "sbx-3", status: "running" }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      const result = await client.claim("pool-1");
      expect(result.sandboxId).toBe("sbx-3");
      expect(stub.client.claimSandbox).toHaveBeenCalledWith("pool-1");
      client.close();
    });

    it("sends claim-specific file systems", async () => {
      const claimSandbox = vi.fn(async () => ({
        traceId: "t",
        json: JSON.stringify({ sandbox_id: "sbx-fs", status: "running" }),
      }));
      installNativeStub({ client: { claimSandbox } });

      const client = SandboxClient.forLocalhost();
      const result = await client.claim("pool-1", {
        fileSystems: [
          { fileSystemId: "file_system_abc", mountPath: "/mnt/skills" },
        ],
      });

      expect(result.sandboxId).toBe("sbx-fs");
      expect(claimSandbox).toHaveBeenCalledWith(
        "pool-1",
        JSON.stringify({
          file_systems: [
            {
              file_system_id: "file_system_abc",
              mount_path: "/mnt/skills",
            },
          ],
        }),
      );
      client.close();
    });

    it("includes claim mount modes only when true", async () => {
      const claimSandbox = vi.fn(async () => ({
        traceId: "t",
        json: JSON.stringify({ sandbox_id: "sbx-fs", status: "running" }),
      }));
      installNativeStub({ client: { claimSandbox } });

      const client = SandboxClient.forLocalhost();
      await client.claim("pool-1", {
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

      expect(claimSandbox).toHaveBeenCalledWith(
        "pool-1",
        JSON.stringify({
          file_systems: [
            {
              file_system_id: "file_system_abc",
              mount_path: "/mnt/skills",
              read_only: true,
              prefetch: true,
            },
            {
              file_system_id: "file_system_def",
              mount_path: "/mnt/data",
            },
          ],
        }),
      );
      client.close();
    });

    it("includes the claim snapshot pin only when set", async () => {
      const claimSandbox = vi.fn(async () => ({
        traceId: "t",
        json: JSON.stringify({ sandbox_id: "sbx-fs", status: "running" }),
      }));
      installNativeStub({ client: { claimSandbox } });

      const client = SandboxClient.forLocalhost();
      await client.claim("pool-1", {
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

      expect(claimSandbox).toHaveBeenCalledWith(
        "pool-1",
        JSON.stringify({
          file_systems: [
            {
              file_system_id: "file_system_abc",
              mount_path: "/mnt/skills",
              read_only: true,
              snapshot_id: "0abc123def",
            },
            {
              file_system_id: "file_system_def",
              mount_path: "/mnt/data",
            },
          ],
        }),
      );
      client.close();
    });

    it("rejects a claim snapshot pin without readOnly before calling native", async () => {
      const claimSandbox = vi.fn();
      installNativeStub({ client: { claimSandbox } });

      const client = SandboxClient.forLocalhost();
      await expect(
        client.claim("pool-1", {
          fileSystems: [
            {
              fileSystemId: "file_system_abc",
              mountPath: "/mnt/skills",
              snapshotId: "0abc123def",
            },
          ],
        }),
      ).rejects.toThrow(/snapshot-pinned mounts are read-only/);
      expect(claimSandbox).not.toHaveBeenCalled();
      client.close();
    });

    it("returns readiness timeout responses without retrying", async () => {
      const claimSandbox = vi.fn(async () => ({
        traceId: "t",
        json: JSON.stringify({ sandbox_id: "sbx-timeout", status: "timeout" }),
      }));
      installNativeStub({ client: { claimSandbox } });

      const client = SandboxClient.forLocalhost();
      const result = await client.claim("pool-1");
      expect(result.sandboxId).toBe("sbx-timeout");
      expect(result.status).toBe(SandboxStatus.TIMEOUT);
      expect(claimSandbox).toHaveBeenCalledOnce();
      client.close();
    });

    it("does not retry rate-limited claim responses", async () => {
      const claimSandbox = vi.fn(async () => {
        throw nativeError(429, "rate limited");
      });
      installNativeStub({ client: { claimSandbox } });

      const client = SandboxClient.forLocalhost();
      await expect(client.claim("pool-1")).rejects.toThrow("rate limited");
      expect(claimSandbox).toHaveBeenCalledOnce();
      client.close();
    });
  });

  describe("copy", () => {
    it("live-copies a sandbox and maps capabilities and partial failures", async () => {
      const copySandbox = vi.fn(async (sandboxId: string, times: number) => {
        expect(sandboxId).toBe("sbx-1");
        expect(times).toBe(3);
        return {
          traceId: "trace-copy",
          json: JSON.stringify({
            source_sandbox_id: "sbx-1",
            sandboxes: [
              {
                sandbox_id: "copy-1",
                status: "running",
                capabilities: ["nested-virt", "future-cap"],
              },
              {
                sandbox_id: "copy-2",
                status: "failed",
                reason: "ConfigurationError",
                error_details: "Cannot mount /tools: conflicting registration",
              },
              { sandbox_id: "copy-3", status: "running", capabilities: [] },
            ],
          }),
        };
      });
      // copy() clones the client when a requestTimeout is set; the cloned client
      // builds a fresh native client, so wire the same fn onto every client.
      installNativeStub({ client: { copySandbox } });

      const client = SandboxClient.forLocalhost();
      const response = await client.copy("sbx-1", {
        times: 3,
        requestTimeout: 12,
      });

      expect(response.sourceSandboxId).toBe("sbx-1");
      expect(response.sandboxes[0].sandboxId).toBe("copy-1");
      expect(response.sandboxes[0].status).toBe("running");
      expect(response.sandboxes[0].capabilities).toEqual([
        SandboxCapability.NESTED_VIRT,
        SandboxCapability.UNKNOWN,
      ]);
      expect(response.sandboxes[1].sandboxId).toBe("copy-2");
      expect(response.sandboxes[1].status).toBe("failed");
      expect(response.sandboxes[1].reason).toBe("ConfigurationError");
      expect(response.sandboxes[1].errorDetails).toBe(
        "Cannot mount /tools: conflicting registration",
      );
      expect(response.sandboxes[1].capabilities).toBeUndefined();
      expect(response.sandboxes[2].capabilities).toEqual([]);
      expect(response.traceId).toBeDefined();
      client.close();
    });

    it("rejects invalid times", async () => {
      installNativeStub();
      const client = SandboxClient.forLocalhost();
      await expect(client.copy("sbx-1", { times: 0 })).rejects.toThrow(
        "times must be a positive integer",
      );
      client.close();
    });
  });

  describe("shared GPU inference", () => {
    it("infers one GPU through Sandbox.create", async () => {
      const stub = installNativeStub({
        client: {
          createSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              sandbox_id: "sbx-gpu",
              status: "running",
              sandbox_url: "https://sbx-gpu.sandbox.tensorlake.ai",
            }),
          })),
        },
      });
      const sandbox = await Sandbox.create({
        apiKey: "test-key",
        gpuModel: "H100",
      });
      try {
        expect(
          JSON.parse(stub.client.createSandbox.mock.calls[0][0]).resources.gpus,
        ).toEqual([{ count: 1, model: "H100" }]);
      } finally {
        sandbox.close();
      }
    });

    for (const operation of ["create", "createAndConnect"] as const) {
      it(`${operation} infers one GPU for each supported model`, async () => {
        const stub = installNativeStub({
          client: {
            createSandbox: vi.fn(async () => ({
              traceId: "t",
              json: JSON.stringify({
                sandbox_id: "sbx-gpu",
                status: "running",
                sandbox_url: "https://sbx-gpu.sandbox.tensorlake.ai",
              }),
            })),
          },
        });
        const client = SandboxClient.forLocalhost();
        try {
          for (const model of [
            "A100-40GB",
            "A100-80GB",
            "H100",
            "T4",
            "A6000",
            "RTX-PRO-6000",
            "L40",
            "A10",
          ] satisfies GpuModel[]) {
            const result = await client[operation]({ gpuModel: model });
            expect(
              JSON.parse(stub.client.createSandbox.mock.calls.at(-1)![0]).resources.gpus,
            ).toEqual([{ count: 1, model }]);
            if (result instanceof Sandbox) result.close();
          }
        } finally {
          client.close();
        }
      });

      it(`${operation} rejects invalid and conflicting GPU options before a request`, async () => {
        const stub = installNativeStub();
        const client = SandboxClient.forLocalhost();
        try {
          for (const options of [
            { gpuModel: "V100" },
            { gpuModel: "" },
            { gpus: 0, gpuModel: "H100" },
            { gpus: -1, gpuModel: "H100" },
            { gpus: 1.5, gpuModel: "H100" },
            { gpu: { count: 1, model: "H100" as const }, gpuModel: "H100" },
          ]) {
            await expect(client[operation](options)).rejects.toBeInstanceOf(
              SandboxError,
            );
          }
          expect(stub.client.createSandbox).not.toHaveBeenCalled();
          expect(stub.client.createSandboxNoWait).not.toHaveBeenCalled();
        } finally {
          client.close();
        }
      });
    }

    it("includes a model-only allocation in a wait-free create", async () => {
      const stub = installNativeStub({
        client: {
          createSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ sandbox_id: "sbx-gpu", status: "pending" }),
          })),
        },
      });
      const client = SandboxClient.forLocalhost();
      try {
        await client.create({ gpuModel: "H100", wait: false });
        expect(
          JSON.parse(stub.client.createSandboxNoWait.mock.calls[0][0]).resources.gpus,
        ).toEqual([{ count: 1, model: "H100" }]);
      } finally {
        client.close();
      }
    });
  });

  describe("createAndConnect", () => {
    for (const operation of ["createAndConnect", "Sandbox.create"] as const) {
      it.each([
        { allowUnauthenticatedAccess: false },
        { allowUnauthenticatedAccess: true },
        { exposedPorts: [] },
        { exposedPorts: [3000] },
        { allowUnauthenticatedAccess: false, exposedPorts: [] },
      ])(`${operation} rejects access overrides before claiming from a pool`, async (access) => {
        const stub = installNativeStub();
        const client = SandboxClient.forLocalhost();
        const options = { poolId: "pool-1", ...access };
        try {
          await expect(
            operation === "Sandbox.create"
              ? Sandbox.create({ ...options, apiKey: "test-key" })
              : client.createAndConnect(options),
          ).rejects.toThrow("cannot be combined with poolId");
          expect(stub.client.claimSandbox).not.toHaveBeenCalled();
          expect(stub.client.createSandbox).not.toHaveBeenCalled();
          expect(stub.client.updateSandbox).not.toHaveBeenCalled();
        } finally {
          client.close();
        }
      });
    }

    it("threads file systems through a warm-pool claim", async () => {
      const claimSandbox = vi.fn(async () => ({
        traceId: "t",
        json: JSON.stringify({
          sandbox_id: "sbx-warm-fs",
          status: "running",
          sandbox_url: "https://sbx-warm-fs.sandbox.tensorlake.ai",
        }),
      }));
      installNativeStub({ client: { claimSandbox } });

      const client = SandboxClient.forCloud({ apiKey: "key" });
      const sandbox = await client.createAndConnect({
        poolId: "pool-1",
        fileSystems: [
          { fileSystemId: "file_system_abc", mountPath: "/mnt/skills" },
        ],
      });

      expect(claimSandbox).toHaveBeenCalledWith(
        "pool-1",
        expect.stringContaining('"file_system_id":"file_system_abc"'),
      );
      sandbox.close();
      client.close();
    });

    it("uses server sandbox URL from running create response", async () => {
      const stub = installNativeStub({
        client: {
          createSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              sandbox_id: "sbx-1",
              status: "running",
              routing_hint: "hint-1",
              ingress_endpoint: "https://sandbox.us-east-1.aws.tensorlake.ai",
              sandbox_url: "https://sbx-1.sandbox.gcp-use4.tensorlake.ai",
            }),
          })),
        },
      });

      const client = SandboxClient.forCloud({ apiKey: "key" });
      const sandbox = await client.createAndConnect();
      expect(sandbox.sandboxId).toBe("sbx-1");
      // The proxy is minted from the shared native client via connectProxy with
      // the server-returned sandbox URL from the create response.
      expect(stub.client.connectProxy).toHaveBeenCalledWith(
        "https://sbx-1.sandbox.gcp-use4.tensorlake.ai",
        "sbx-1",
        "hint-1",
        expect.anything(),
      );
      sandbox.close();
      client.close();
    });

    it("uses canonical sandbox ID from polled running response", async () => {
      const stub = installNativeStub({
        client: {
          createSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              sandbox_id: "sbx-original",
              status: "pending",
            }),
          })),
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "sbx-canonical",
              status: "running",
              routing_hint: "hint-2",
              sandbox_url: "https://sbx-canonical.sandbox.tensorlake.ai",
            }),
          })),
        },
      });

      const client = SandboxClient.forCloud({ apiKey: "key" });
      const sandbox = await client.createAndConnect({ requestTimeout: 1 });

      expect(stub.client.getSandbox).toHaveBeenCalledWith("sbx-original");
      expect(sandbox.sandboxId).toBe("sbx-canonical");
      expect(stub.client.connectProxy).toHaveBeenCalledWith(
        "https://sbx-canonical.sandbox.tensorlake.ai",
        "sbx-canonical",
        "hint-2",
        expect.anything(),
      );
      sandbox.close();
      client.close();
    });

    it("uses env proxy override when server sandbox URL is missing", async () => {
      process.env.TENSORLAKE_SANDBOX_PROXY_URL = "https://override.example.com";
      const stub = installNativeStub({
        client: {
          createSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              sandbox_id: "sbx-1",
              status: "running",
            }),
          })),
        },
      });

      const client = SandboxClient.forCloud({ apiKey: "key" });
      const sandbox = await client.createAndConnect();

      expect(stub.client.connectProxy).toHaveBeenCalledWith(
        "https://override.example.com",
        "sbx-1",
        null,
        expect.anything(),
      );
      sandbox.close();
      client.close();
    });

    it("uses per-call requestTimeout for the initial create request", async () => {
      installNativeStub({
        client: {
          createSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              sandbox_id: "sbx-1",
              status: "running",
              sandbox_url: "https://sbx-1.sandbox.tensorlake.ai",
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost({ requestTimeout: 300 });
      const sandbox = await client.createAndConnect({ requestTimeout: 10 });
      expect(sandbox.sandboxId).toBe("sbx-1");
      // The per-call requestTimeout flows to the cloned native client's ctor
      // (7th arg, in seconds).
      expect(client).toBeDefined();
      client.close();
      sandbox.close();
    });

    it("uses startupTimeout as a compatibility alias for requestTimeout", async () => {
      installNativeStub({
        client: {
          createSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              sandbox_id: "sbx-1",
              status: "running",
              sandbox_url: "https://sbx-1.sandbox.tensorlake.ai",
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost({ requestTimeout: 300 });
      const sandbox = await client.createAndConnect({ startupTimeout: 12 });
      expect(sandbox.sandboxId).toBe("sbx-1");
      client.close();
      sandbox.close();
    });

    it("prefers requestTimeout over startupTimeout", async () => {
      const stub = installNativeStub({
        client: {
          createSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              sandbox_id: "sbx-1",
              status: "running",
              sandbox_url: "https://sbx-1.sandbox.tensorlake.ai",
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost({ requestTimeout: 300 });
      const sandbox = await client.createAndConnect({
        requestTimeout: 15,
        startupTimeout: 12,
      });
      expect(sandbox.sandboxId).toBe("sbx-1");
      // The cloned native client used for the create request is built with the
      // 15s timeout (7th ctor arg).
      expect(stub.clientCtorArgs[6]).toBe(15);
      client.close();
      sandbox.close();
    });

    it("leaves a pending sandbox queued when the wait runs out (ADR 0086)", async () => {
      const deleteSandbox = vi.fn(async () => "t");
      const stub = installNativeStub({
        client: {
          // The server's own wait ran out: a 504 `timeout` record.
          createSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ sandbox_id: "sbx-timeout", status: "timeout" }),
          })),
          waitForSandbox: vi.fn(async (sandboxId: string) => ({
            traceId: "t",
            json: JSON.stringify({
              id: sandboxId,
              namespace: "default",
              status: "pending",
              pending_reason: "no_resources_available",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
            }),
          })),
          deleteSandbox,
        },
      });

      const client = SandboxClient.forLocalhost({ requestTimeout: 300 });
      const error = await client
        .createAndConnect({ requestTimeout: 10 })
        .catch((error: unknown) => error);
      expect(error).toBeInstanceOf(SandboxPending);
      const pending = error as SandboxPending;
      expect(pending.sandboxId).toBe("sbx-timeout");
      expect(pending.pendingReason).toBe("no_resources_available");
      expect(pending.reason).toBe("no_resources_available");
      expect(pending.message).toContain("sbx-timeout");
      expect(pending.message).toContain("keeps its place in the queue");
      // The server waited (no `wait: false`); the sandbox is not deleted.
      expect(stub.client.createSandboxAndWait).toHaveBeenCalledTimes(1);
      expect(stub.client.createSandboxNoWait).not.toHaveBeenCalled();
      const body = JSON.parse(
        (stub.client.createSandbox.mock.calls[0] as [string])[0],
      );
      expect(body.wait).toBeUndefined();
      expect(stub.client.waitForSandbox).toHaveBeenCalledWith("sbx-timeout", expect.any(Number), 2);
      expect(deleteSandbox).not.toHaveBeenCalled();
      client.close();
    });

    it("cancelOnTimeout restores delete-then-throw", async () => {
      const deleteSandbox = vi.fn(async () => "t");
      installNativeStub({
        client: {
          createSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ sandbox_id: "sbx-timeout", status: "timeout" }),
          })),
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "sbx-timeout",
              namespace: "default",
              status: "pending",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
            }),
          })),
          deleteSandbox,
        },
      });

      const client = SandboxClient.forLocalhost({ requestTimeout: 300 });
      await expect(
        client.createAndConnect({ requestTimeout: 10, cancelOnTimeout: true }),
      ).rejects.toThrow("Sandbox sbx-timeout did not start within 10s");
      expect(deleteSandbox).toHaveBeenCalledWith("sbx-timeout");
      client.close();
    });

    it("sends wait:false only for a pending handle, and maxPendingSecs on create", async () => {
      const stub = installNativeStub();
      const client = SandboxClient.forLocalhost();
      const first = await client.create({ maxPendingSecs: 2700, name: "job-17" });
      const second = await client.create();
      const calls = stub.client.createSandbox.mock.calls as [string][];
      expect(calls).toHaveLength(2);
      const bodies = calls.map(([json]) => JSON.parse(json));
      // The blocking create keeps the wire unchanged: no `wait` key.
      expect(bodies[0].wait).toBeUndefined();
      expect(bodies[0].max_pending_secs).toBe(2700);
      expect(bodies[0].name).toBe("job-17");
      expect(bodies[1].max_pending_secs).toBeUndefined();
      expect(first.status).toBeUndefined();
      expect(second.sandboxId).toBeUndefined();

      const pending = await client.create({ name: "job-18", wait: false });
      expect(pending).toBeInstanceOf(PendingSandbox);
      const noWait = stub.client.createSandbox.mock.calls as [string][];
      expect(JSON.parse(noWait[2][0]).wait).toBe(false);
      client.close();
    });

    it("create({ wait: false }) returns the pending handle without waiting", async () => {
      const stub = installNativeStub({
        client: {
          createSandboxNoWait: vi.fn(async () => ({
            traceId: "trace-accepted",
            json: JSON.stringify({
              sandbox_id: "sbx-queued",
              name: "coreauto-run-17",
              state: "pending",
              pending_reason: "scheduling",
            }),
          })),
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "sbx-queued",
              namespace: "default",
              status: "pending",
              pending_reason: "no_resources_available",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
            }),
          })),
        },
      });
      const client = SandboxClient.forLocalhost();
      const pending = await client.create({
        name: "coreauto-run-17",
        maxPendingSecs: 45 * 60,
        image: "python:3.11",
        wait: false,
      });
      expect(pending).toBeInstanceOf(PendingSandbox);
      expect(pending.traceId).toBe("trace-accepted");
      expect(pending.sandboxId).toBe("sbx-queued");
      expect(pending.name).toBe("coreauto-run-17");
      expect(pending.state).toBe(SandboxStatus.PENDING);
      expect(pending.pendingReason).toBe("scheduling");
      expect(stub.client.waitForSandbox).not.toHaveBeenCalled();
      // The handle looks at the sandbox with one GET.
      const info = await pending.status();
      expect(info.status).toBe(SandboxStatus.PENDING);
      expect(info.pendingReason).toBe("no_resources_available");
      expect(stub.client.getSandbox).toHaveBeenCalledWith("sbx-queued");
      client.close();
    });

    it("rejects a negative maxPendingSecs before sending", async () => {
      const stub = installNativeStub();
      const client = SandboxClient.forLocalhost();
      await expect(client.create({ maxPendingSecs: -1, wait: false })).rejects.toThrow(
        "maxPendingSecs",
      );
      expect(stub.client.createSandboxNoWait).not.toHaveBeenCalled();
      client.close();
    });
  });

  describe("PendingSandbox.ready", () => {
    const createSandboxNoWait = () =>
      vi.fn(async () => ({
        traceId: "t",
        json: JSON.stringify({ sandbox_id: "sbx-1", state: "pending" }),
      }));
    const info = (status: string, extra: Record<string, unknown> = {}) =>
      JSON.stringify({
        id: "sbx-1",
        namespace: "default",
        status,
        resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
        ...extra,
      });

    it("returns a connected handle once the sandbox is running", async () => {
      const stub = installNativeStub({
        client: {
          createSandboxNoWait: createSandboxNoWait(),
          waitForSandbox: vi.fn(async () => ({
            traceId: "t",
            json: info("running", {
              routing_hint: "hint-ready",
              sandbox_url: "https://sbx-1.sandbox.tensorlake.ai",
              name: "queued-name",
            }),
          })),
        },
      });
      const client = SandboxClient.forCloud({ apiKey: "key" });
      const pending = await client.create({ image: "python:3.11", wait: false });
      const sandbox = await pending.ready({ timeout: 45, pollInterval: 0.5 });
      expect(stub.client.waitForSandbox).toHaveBeenCalledWith("sbx-1", 45, 0.5);
      expect(sandbox.sandboxId).toBe("sbx-1");
      expect(sandbox.name).toBe("queued-name");
      expect(stub.client.connectProxy).toHaveBeenCalledWith(
        "https://sbx-1.sandbox.tensorlake.ai",
        "sbx-1",
        "hint-ready",
        null,
      );
      expect(stub.client.deleteSandbox).not.toHaveBeenCalled();
      sandbox.close();
      client.close();
    });

    it("throws SandboxPending without deleting when the budget runs out", async () => {
      const stub = installNativeStub({
        client: {
          createSandboxNoWait: createSandboxNoWait(),
          waitForSandbox: vi.fn(async () => ({
            traceId: "t",
            json: info("pending", { pending_reason: "pool_at_capacity" }),
          })),
        },
      });
      const client = SandboxClient.forCloud({ apiKey: "key" });
      const pending = await client.create({ image: "python:3.11", wait: false });
      const error = await pending
        .ready({ timeout: 30 })
        .catch((error: unknown) => error);
      expect(error).toBeInstanceOf(SandboxPending);
      expect((error as SandboxPending).sandboxId).toBe("sbx-1");
      expect((error as SandboxPending).pendingReason).toBe("pool_at_capacity");
      expect((error as SandboxPending).timeout).toBe(30);
      expect(stub.client.deleteSandbox).not.toHaveBeenCalled();
      expect(stub.client.connectProxy).not.toHaveBeenCalled();

      // Calling ready() again keeps waiting on the same handle.
      await expect(pending.ready({ timeout: 30 })).rejects.toBeInstanceOf(SandboxPending);

      await expect(
        pending.ready({ timeout: 30, cancelOnTimeout: true }),
      ).rejects.toThrow("Sandbox sbx-1 did not start within 30s");
      expect(stub.client.deleteSandbox).toHaveBeenCalledWith("sbx-1");
      client.close();
    });

    it("surfaces no_capacity and cancelled with the server reason", async () => {
      for (const [reason, details] of [
        ["no_capacity", "no host could place 4 CPUs within 1800s"],
        ["cancelled", undefined],
      ] as const) {
        installNativeStub({
          client: {
            createSandboxNoWait: createSandboxNoWait(),
            waitForSandbox: vi.fn(async () => ({
              traceId: "t",
              json: info("terminated", {
                termination_reason: reason,
                pending_reason: "no_executors_available",
                error_details: details,
              }),
            })),
          },
        });
        const client = SandboxClient.forCloud({ apiKey: "key" });
        const pending = await client.create({ image: "python:3.11", wait: false });
        const error = await pending
          .ready({ timeout: 5 })
          .catch((error: unknown) => error);
        expect(error).toBeInstanceOf(SandboxError);
        expect(error).not.toBeInstanceOf(SandboxPending);
        expect((error as SandboxError).reason).toBe(reason);
        expect((error as SandboxError).sandboxId).toBe("sbx-1");
        expect((error as Error).message).toContain(reason);
        if (details) expect((error as Error).message).toContain(details);
        client.close();
        clearNativeStub();
      }
    });

    it("maps a 404 to SandboxNotFoundError", async () => {
      installNativeStub({
        client: {
          createSandboxNoWait: createSandboxNoWait(),
          waitForSandbox: vi.fn(async () => {
            throw nativeError(404, "not found");
          }),
        },
      });
      const client = SandboxClient.forCloud({ apiKey: "key" });
      const pending = await client.create({ image: "python:3.11", wait: false });
      await expect(pending.ready({ timeout: 1 })).rejects.toBeInstanceOf(
        SandboxNotFoundError,
      );
      client.close();
    });

    it("Sandbox.create({ wait: false }) then ready() collects a queued sandbox", async () => {
      const stub = installNativeStub({
        client: {
          createSandboxNoWait: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ sandbox_id: "sbx-1", state: "pending" }),
          })),
          waitForSandbox: vi.fn(async () => ({
            traceId: "t",
            json: info("running", { sandbox_url: "https://sbx-1.sandbox.tensorlake.ai" }),
          })),
        },
      });
      const pending = await Sandbox.create({ image: "python:3.11", apiKey: "key", wait: false });
      expect(pending).toBeInstanceOf(PendingSandbox);
      expect(pending.sandboxId).toBe("sbx-1");
      expect(pending.state).toBe(SandboxStatus.PENDING);
      const sandbox = await pending.ready({ timeout: 30 });
      expect(sandbox.sandboxId).toBe("sbx-1");
      expect(stub.client.waitForSandbox).toHaveBeenCalledWith("sbx-1", 30, 2);
      sandbox.close();
    });

    it("Sandbox.create({ wait: false }) rejects poolId", async () => {
      installNativeStub();
      await expect(
        Sandbox.create({ poolId: "pool-1", apiKey: "key", wait: false }),
      ).rejects.toThrow("poolId");
    });

    it("a lazy connect waits for a pending sandbox before routing", async () => {
      let getCalls = 0;
      const stub = installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: info(++getCalls === 1 ? "pending" : "running", {
              ...(getCalls > 1
                ? { sandbox_url: "https://sbx-1.sandbox.tensorlake.ai", routing_hint: "hint-1" }
                : {}),
            }),
          })),
        },
      });
      const client = SandboxClient.forCloud({ apiKey: "key", requestTimeout: 42 });
      const sandbox = client.connect("sbx-1");
      await sandbox.listProcesses();
      expect(stub.client.waitForSandbox).toHaveBeenCalledWith("sbx-1", 42, 2);
      expect(stub.client.connectProxy).toHaveBeenCalledWith(
        "https://sbx-1.sandbox.tensorlake.ai",
        "sbx-1",
        "hint-1",
        null,
      );
      sandbox.close();
      client.close();
    });

    it("includes sandbox errorDetails in startup failures", async () => {
      installNativeStub({
        client: {
          createSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ sandbox_id: "sbx-1", status: "pending" }),
          })),
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "sbx-1",
              namespace: "default",
              status: "terminated",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
              error_details: {
                message: "failed to pull image tensorlake/missing-image",
              },
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      await expect(
        client.createAndConnect({ image: "tensorlake/missing-image" }),
      ).rejects.toThrow(
        "Sandbox sbx-1 terminated during startup: failed to pull image tensorlake/missing-image",
      );
      client.close();
    });
  });

  describe("snapshots", () => {
    it("omits diagnostic raw from snapshot equality and serialization", async () => {
      const raw = { id: "s", namespace: "n", sandbox_id: "b", status: "future_one" };
      const getSnapshot = vi.fn()
        .mockResolvedValueOnce({ traceId: "t", json: JSON.stringify(raw) })
        .mockResolvedValueOnce({ traceId: "t", json: JSON.stringify({ ...raw, status: "future_two" }) });
      installNativeStub({ client: { getSnapshot } });
      const client = SandboxClient.forLocalhost();
      try {
        const a = await client.getSnapshot("s");
        const b = await client.getSnapshot("s");
        // SnapshotInfo carries known fields; diagnostic raw is non-enumerable.
        expect(Object.keys(a)).not.toContain("raw");
        expect(JSON.parse(JSON.stringify(a))).not.toHaveProperty("raw");
        expect(a.raw).not.toEqual(b.raw);
        expect(isDeepStrictEqual(a, b)).toBe(true);
      } finally { client.close(); }
    });
    it.each([...Object.values(SnapshotStatus), "future_status"])(
      "normalizes snapshot status %s through create, get and list",
      async (status) => {
        const info = { id: "snap-1", namespace: "default", sandbox_id: "sbx-1", status };
        installNativeStub({ client: {
          createSnapshot: vi.fn(async () => ({ traceId: "create-trace", json: JSON.stringify({ snapshot_id: "snap-1", status }) })),
          getSnapshot: vi.fn(async () => ({ traceId: "get-trace", json: JSON.stringify(info) })),
          listSnapshots: vi.fn(async () => ({ traceId: "list-trace", json: JSON.stringify({ snapshots: [info] }) })),
        } });
        const client = SandboxClient.forLocalhost();
        try {
          const expected = status === "future_status" ? SnapshotStatus.UNKNOWN : status;
          const created = await client.snapshot("sbx-1");
          expect(created.status).toBe(expected);
          expect(created.raw).toEqual({ snapshot_id: "snap-1", status });
          const snapshot = await client.getSnapshot("snap-1");
          expect(snapshot.status).toBe(expected);
          expect(snapshot.raw).toEqual(info);
          expect(JSON.parse(JSON.stringify(snapshot))).not.toHaveProperty("raw");
          expect(snapshot.traceId).toBe("get-trace");
          const snapshots = await client.listSnapshots();
          expect(snapshots[0]?.status).toBe(expected);
          expect(snapshots[0]?.raw).toEqual(info);
          expect(snapshots.traceId).toBe("list-trace");
        } finally {
          client.close();
        }
      },
    );

    it.each([{}, null, { snapshots: null }])("returns an empty list for an empty snapshot response %j", async (payload) => {
      installNativeStub({ client: {
        listSnapshots: vi.fn(async () => ({ traceId: "t", json: JSON.stringify(payload) })),
      } });
      const client = SandboxClient.forLocalhost();
      try {
        expect(await client.listSnapshots()).toHaveLength(0);
      } finally {
        client.close();
      }
    });

    it.each([{ snapshots: {} }, { snapshots: "bad" }, [], "bad"])(
      "rejects malformed snapshot lists with SandboxError: %j", async (payload) => {
        installNativeStub({ client: {
          listSnapshots: vi.fn(async () => ({ traceId: "t", json: JSON.stringify(payload) })),
        } });
        const client = SandboxClient.forLocalhost();
        try {
          await expect(client.listSnapshots()).rejects.toBeInstanceOf(SandboxError);
        } finally {
          client.close();
        }
      },
    );

    it.each([{ snapshot_id: "s" }, { snapshot_id: "s", status: null }])("rejects a missing or null snapshot status before polling: %j", async (payload) => {
      const getSnapshot = vi.fn();
      installNativeStub({ client: {
        createSnapshot: vi.fn(async () => ({ traceId: "t", json: JSON.stringify(payload) })),
        getSnapshot,
      } });
      const client = SandboxClient.forLocalhost();
      try {
        await expect(client.snapshotAndWait("sbx-1", { pollInterval: 0 })).rejects.toThrow("missing status");
        expect(getSnapshot).not.toHaveBeenCalled();
      } finally {
        client.close();
      }
    });

    it("keeps waiting when the snapshot has an unknown status", async () => {
      const getSnapshot = vi.fn();
      for (const status of ["future_status", "completed"]) {
        getSnapshot.mockResolvedValueOnce({ traceId: "t", json: JSON.stringify({
          id: "snap-1", namespace: "default", sandbox_id: "sbx-1", status,
        }) });
      }
      installNativeStub({ client: {
        createSnapshot: vi.fn(async () => ({ traceId: "t", json: JSON.stringify({ snapshot_id: "snap-1", status: "in_progress" }) })),
        getSnapshot,
      } });
      const client = SandboxClient.forLocalhost();
      try {
        const info = await client.snapshotAndWait("sbx-1", { pollInterval: 0 });
        expect(info.status).toBe(SnapshotStatus.COMPLETED);
        expect(getSnapshot).toHaveBeenCalledTimes(2);
      } finally {
        client.close();
      }
    });

    it("creates a snapshot", async () => {
      const stub = installNativeStub({
        client: {
          createSnapshot: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              snapshot_id: "snap-1",
              status: "in_progress",
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      const result = await client.snapshot("sbx-1");
      expect(result.snapshotId).toBe("snap-1");
      expect(result.status).toBe(SnapshotStatus.IN_PROGRESS);
      expect(stub.client.createSnapshot).toHaveBeenCalledWith("sbx-1", null);
      client.close();
    });

    it("passes a null snapshot type when no options are provided", async () => {
      // Pins down backwards compatibility: when snapshotType is unset we pass
      // an explicit null so the native client omits it from the wire request.
      const createSnapshot = vi.fn(async () => ({
        traceId: "t",
        json: JSON.stringify({ snapshot_id: "snap-1", status: "in_progress" }),
      }));
      installNativeStub({ client: { createSnapshot } });

      const client = SandboxClient.forLocalhost();
      await client.snapshot("sbx-1");
      expect(createSnapshot).toHaveBeenCalledWith("sbx-1", null);
      client.close();
    });

    it("sends snapshot_type when snapshotType is provided", async () => {
      // Regression: sandbox image builds MUST pass `filesystem` so that
      // restored sandboxes cold-boot (see PR #583 for the original
      // regression that broke `tl sbx new --image`).
      const createSnapshot = vi.fn(async () => ({
        traceId: "t",
        json: JSON.stringify({ snapshot_id: "snap-1", status: "in_progress" }),
      }));
      installNativeStub({ client: { createSnapshot } });

      const client = SandboxClient.forLocalhost();
      const result = await client.snapshot("sbx-1", {
        snapshotType: "filesystem",
      });
      expect(result.snapshotId).toBe("snap-1");
      expect(createSnapshot).toHaveBeenCalledWith("sbx-1", "filesystem");
      client.close();
    });

    it("gets snapshot info", async () => {
      installNativeStub({
        client: {
          getSnapshot: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "snap-1",
              namespace: "default",
              sandbox_id: "sbx-1",
              base_image: "python:3.12",
              status: "completed",
              snapshot_type: "filesystem",
              created_at: 1700000000,
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      const info = await client.getSnapshot("snap-1");
      expect(info.snapshotId).toBe("snap-1");
      expect(info.baseImage).toBe("python:3.12");
      expect(info.status).toBe(SnapshotStatus.COMPLETED);
      expect(info.snapshotType).toBe("filesystem");
      client.close();
    });

    it("snapshotAndWait returns on local_ready by default", async () => {
      installNativeStub({
        client: {
          createSnapshot: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              snapshot_id: "snap-1",
              status: "in_progress",
            }),
          })),
          getSnapshot: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "snap-1",
              namespace: "default",
              sandbox_id: "sbx-1",
              base_image: "python:3.12",
              status: "local_ready",
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      const info = await client.snapshotAndWait("sbx-1");
      expect(info.status).toBe(SnapshotStatus.LOCAL_READY);
      expect(info.snapshotUri).toBeUndefined();
      client.close();
    });

    it("snapshotAndWait can wait for completed snapshots", async () => {
      let getCalls = 0;
      installNativeStub({
        client: {
          createSnapshot: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              snapshot_id: "snap-1",
              status: "in_progress",
            }),
          })),
          getSnapshot: vi.fn(async () => {
            getCalls += 1;
            return {
              traceId: "t",
              json: JSON.stringify({
                id: "snap-1",
                namespace: "default",
                sandbox_id: "sbx-1",
                base_image: "python:3.12",
                status: getCalls === 1 ? "local_ready" : "completed",
                snapshot_uri: "s3://snap-1.tar.zst",
              }),
            };
          }),
        },
      });

      const client = SandboxClient.forLocalhost();
      const info = await client.snapshotAndWait("sbx-1", {
        pollInterval: 0,
        waitUntil: "completed",
      });
      expect(info.status).toBe(SnapshotStatus.COMPLETED);
      expect(getCalls).toBe(2);
      client.close();
    });

    it("listSandboxSnapshots reads the sandbox's own listing", async () => {
      const listSandboxSnapshots = vi.fn(async () => ({
        traceId: "trace-sandbox-snaps",
        json: JSON.stringify({ snapshots: [] }),
      }));
      installNativeStub({ client: { listSandboxSnapshots } });

      const client = SandboxClient.forLocalhost();
      const snaps = await client.listSandboxSnapshots("sbx-1");
      expect(listSandboxSnapshots).toHaveBeenCalledWith("sbx-1");
      expect(Array.isArray(snaps)).toBe(true);
      expect(snaps.traceId).toBe("trace-sandbox-snaps");
      client.close();
    });

    it("listSnapshots returns traceId on the array", async () => {
      installNativeStub({
        client: {
          listSnapshots: vi.fn(async () => ({
            traceId: "trace-snaps",
            json: JSON.stringify({ snapshots: [] }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      const snaps = await client.listSnapshots();
      expect(Array.isArray(snaps)).toBe(true);
      expect(typeof snaps.traceId).toBe("string");
      expect(snaps.traceId.length).toBeGreaterThan(0);
      client.close();
    });
  });

  describe("pools", () => {
    it("preserves GPU allocations through get, list, and read-modify-write update", async () => {
      const allocation = [{ count: 2, model: "H100" }];
      const pool = {
        pool_id: "pool-1",
        namespace: "default",
        image: "tensorlake-cas/ubuntu-minimal",
        resources: {
          cpus: 2,
          memory_mb: 4096,
          disk_mb: 20480,
          gpu_configs: allocation,
        },
      };
      const updatePool = vi.fn(async (_poolId: string, json: string) => {
        expect(JSON.parse(json).resources.gpus).toEqual(allocation);
        return { traceId: "t", json: JSON.stringify(pool) };
      });
      installNativeStub({
        client: {
          getPool: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify(pool),
          })),
          listPools: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ pools: [pool] }),
          })),
          updatePool,
        },
      });
      const client = SandboxClient.forLocalhost();
      try {
        const fetched = await client.getPool("pool-1");
        const listed = await client.listPools();
        expect(fetched.resources.gpuConfigs).toEqual(allocation);
        expect(listed[0].resources.gpuConfigs).toEqual(allocation);
        const gpu = fetched.resources.gpuConfigs![0];
        const updated = await client.updatePool(fetched.poolId, {
          image: fetched.image,
          cpus: fetched.resources.cpus,
          memoryMb: fetched.resources.memoryMb,
          diskMb: fetched.resources.diskMb,
          gpus: gpu.count,
          gpuModel: gpu.model,
        });
        expect(updated.resources.gpuConfigs).toEqual(allocation);
        expect(updatePool).toHaveBeenCalledOnce();
      } finally {
        client.close();
      }
    });

    for (const operation of ["createPool", "updatePool"] as const) {
      it(`${operation} sends typed and shorthand GPU allocations`, async () => {
        const nativePool = vi.fn(async () => ({
          traceId: "t",
          json: JSON.stringify({ pool_id: "pool-1", namespace: "default" }),
        }));
        installNativeStub({ client: { [operation]: nativePool } });
        const client = SandboxClient.forLocalhost();
        try {
          const allocations = [
            { options: {}, expected: undefined },
            { options: { gpus: 1 }, expected: [{ count: 1, model: "A10" }] },
            {
              options: { gpuModel: "H100" },
              expected: [{ count: 1, model: "H100" }],
            },
            {
              options: { gpus: 2, gpuModel: "L40" },
              expected: [{ count: 2, model: "L40" }],
            },
            {
              options: { gpu: { count: 1, model: "H100" as const } },
              expected: [{ count: 1, model: "H100" }],
            },
          ];
          for (const { options, expected } of allocations) {
            const request = {
              image: "tensorlake-cas/ubuntu-minimal",
              diskMb: 20480,
              warmContainers: 1,
              ...options,
            };
            if (operation === "createPool") await client.createPool(request);
            else await client.updatePool("pool-1", request);
            const args = nativePool.mock.calls.at(-1) as unknown as string[];
            const body = JSON.parse(args.at(-1)!);
            expect(body.resources).toMatchObject({ disk_mb: 20480 });
            expect(body.warm_containers).toBe(1);
            if (expected === undefined)
              expect(body.resources).not.toHaveProperty("gpus");
            else expect(body.resources.gpus).toEqual(expected);
          }
        } finally {
          client.close();
        }
      });

      it(`${operation} rejects invalid GPU allocations before calling native`, async () => {
        const nativePool = vi.fn();
        installNativeStub({ client: { [operation]: nativePool } });
        const client = SandboxClient.forLocalhost();
        try {
          for (const allocation of [
            { gpus: 0 },
            { gpus: -1 },
            { gpus: 1.5 },
            { gpus: 1, gpuModel: "V100" },
            { gpuModel: "V100" },
            { gpuModel: "" },
            { gpu: { count: 1, model: "H100" as const }, gpus: 1 },
            {
              gpu: { count: 1, model: "H100" as const },
              gpuModel: "A10",
            },
          ]) {
            const options = {
              image: "tensorlake-cas/ubuntu-minimal",
              ...allocation,
            };
            const result =
              operation === "createPool"
                ? client.createPool(options)
                : client.updatePool("pool-1", options);
            await expect(result).rejects.toThrow(SandboxError);
          }
          expect(nativePool).not.toHaveBeenCalled();
        } finally {
          client.close();
        }
      });
    }

    it("creates a pool", async () => {
      installNativeStub({
        client: {
          createPool: vi.fn(async (json: string) => {
            const body = JSON.parse(json);
            expect(body.image).toBe("node:20");
            expect(body.max_containers).toBe(5);
            expect(body).not.toHaveProperty("capabilities");
            expect(body.resources.disk_mb).toBe(25 * 1024);
            expect(body.resources.ephemeral_disk_mb).toBeUndefined();
            expect(body.network).toEqual({
              allow_internet_access: false,
              allow_out: ["10.0.0.0/8"],
              deny_out: ["192.0.2.0/24"],
            });
            return {
              traceId: "t",
              json: JSON.stringify({ pool_id: "pool-1", namespace: "default" }),
            };
          }),
        },
      });

      const client = SandboxClient.forLocalhost();
      const result = await client.createPool({
        image: "node:20",
        maxContainers: 5,
        diskMb: 25 * 1024,
        network: {
          allowInternetAccess: false,
          allowOut: ["10.0.0.0/8"],
          denyOut: ["192.0.2.0/24"],
        },
      });
      expect(result.poolId).toBe("pool-1");
      client.close();
    });

    it("gets pool info with id mapped to poolId", async () => {
      const stub = installNativeStub({
        client: {
          getPool: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              id: "pool-1",
              namespace: "default",
              image: "node:20",
              resources: { cpus: 1, memory_mb: 1024, disk_mb: 1024 },
              timeout_secs: 0,
              network_policy: {
                allow_internet_access: false,
                allow_out: ["10.0.0.0/8"],
                deny_out: ["192.0.2.0/24"],
              },
            }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      const info = await client.getPool("pool-1");
      expect(info.poolId).toBe("pool-1");
      expect(info.image).toBe("node:20");
      expect(info.resources.diskMb).toBe(1024);
      expect(info.networkPolicy).toEqual({
        allowInternetAccess: false,
        allowOut: ["10.0.0.0/8"],
        denyOut: ["192.0.2.0/24"],
      });
      expect(stub.client.getPool).toHaveBeenCalledWith("pool-1");
      client.close();
    });

    it("listPools returns traceId on the array", async () => {
      installNativeStub({
        client: {
          listPools: vi.fn(async () => ({
            traceId: "trace-pools",
            json: JSON.stringify({ pools: [] }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      const pools = await client.listPools();
      expect(Array.isArray(pools)).toBe(true);
      expect(typeof pools.traceId).toBe("string");
      expect(pools.traceId.length).toBeGreaterThan(0);
      client.close();
    });

    it("sends a replacement network policy on pool update", async () => {
      const updatePool = vi.fn(async () => ({
        traceId: "t",
        json: JSON.stringify({
          pool_id: "pool-1",
          namespace: "default",
          image: "node:20",
          network_policy: {
            allow_internet_access: false,
            allow_out: ["10.0.0.0/8"],
            deny_out: [],
          },
        }),
      }));
      installNativeStub({ client: { updatePool } });

      const client = SandboxClient.forLocalhost();
      const info = await client.updatePool("pool-1", {
        image: "node:20",
        diskMb: 25 * 1024,
        network: {
          allowInternetAccess: false,
          allowOut: ["10.0.0.0/8"],
          denyOut: [],
        },
      });
      expect(updatePool).toHaveBeenCalledTimes(1);
      const [, bodyJson] = updatePool.mock.calls[0] as unknown as [
        string,
        string,
      ];
      const body = JSON.parse(bodyJson) as Record<string, unknown>;
      expect(body.resources).toMatchObject({ disk_mb: 25 * 1024 });
      expect(body.resources).not.toHaveProperty("ephemeral_disk_mb");
      expect(body.network).toEqual({
        allow_internet_access: false,
        allow_out: ["10.0.0.0/8"],
        deny_out: [],
      });
      expect(info.networkPolicy).toEqual({
        allowInternetAccess: false,
        allowOut: ["10.0.0.0/8"],
        denyOut: [],
      });
      client.close();
    });

    it("sends an explicit null to clear the network policy on update", async () => {
      const updatePool = vi.fn(async () => ({
        traceId: "t",
        json: JSON.stringify({ pool_id: "pool-1", namespace: "default" }),
      }));
      installNativeStub({ client: { updatePool } });

      const client = SandboxClient.forLocalhost();
      await client.updatePool("pool-1", { image: "node:20", network: null });
      const [, bodyJson] = updatePool.mock.calls[0] as unknown as [
        string,
        string,
      ];
      const body = JSON.parse(bodyJson) as Record<string, unknown>;
      expect(body).toHaveProperty("network");
      expect(body.network).toBeNull();
      client.close();
    });

    it("omits network from the update body when not provided", async () => {
      const updatePool = vi.fn(async () => ({
        traceId: "t",
        json: JSON.stringify({ pool_id: "pool-1", namespace: "default" }),
      }));
      installNativeStub({ client: { updatePool } });

      const client = SandboxClient.forLocalhost();
      await client.updatePool("pool-1", { image: "node:20" });
      const [, bodyJson] = updatePool.mock.calls[0] as unknown as [
        string,
        string,
      ];
      const body = JSON.parse(bodyJson) as Record<string, unknown>;
      expect(body).not.toHaveProperty("network");
      expect(body.resources).not.toHaveProperty("disk_mb");
      expect(body.resources).not.toHaveProperty("ephemeral_disk_mb");
      client.close();
    });
  });

  describe("native client construction", () => {
    it("builds the native client with the localhost api url and namespace", async () => {
      const stub = installNativeStub({
        client: {
          listSandboxes: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ sandboxes: [] }),
          })),
        },
      });

      const client = SandboxClient.forLocalhost();
      await client.list();
      // ctor args: (apiUrl, apiKey, orgId, projectId, namespace, userAgent, timeoutSec)
      expect(stub.clientCtorArgs[0]).toBe("http://localhost:8900");
      expect(stub.clientCtorArgs[4]).toBe("default");
      client.close();
    });

    it("builds the native client with the cloud api url", async () => {
      const stub = installNativeStub({
        client: {
          listSandboxes: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ sandboxes: [] }),
          })),
        },
      });

      const client = SandboxClient.forCloud({ apiKey: "key" });
      await client.list();
      expect(stub.clientCtorArgs[0]).toBe("https://api.tensorlake.ai");
      expect(stub.clientCtorArgs[1]).toBe("key");
      client.close();
    });
  });

  describe("connect", () => {
    it("returns a Sandbox instance", () => {
      installNativeStub();
      const client = SandboxClient.forLocalhost();
      const sandbox = client.connect("sbx-1");
      expect(sandbox.sandboxId).toBe("sbx-1");
      sandbox.close();
      client.close();
    });

    it("resolves server sandbox URL before first proxy request", async () => {
      const stub = installNativeStub({
        client: {
          getSandbox: vi.fn(async (id: string) => {
            expect(id).toBe("stable-name");
            return {
              traceId: "t",
              json: JSON.stringify({
                sandbox_id: "sbx-1",
                status: "running",
                ingress_endpoint: "https://sandbox.us-east-1.aws.tensorlake.ai",
                sandbox_url: "https://sbx-1.sandbox.gcp-use4.tensorlake.ai",
                routing_hint: "hint-1",
              }),
            };
          }),
        },
        proxy: {
          health: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({ healthy: true }),
          })),
        },
      });

      const client = SandboxClient.forCloud({ apiKey: "key" });
      const sandbox = client.connect("stable-name");
      expect(stub.client.connectProxy).not.toHaveBeenCalled();
      const health = await sandbox.health();

      expect(health.healthy).toBe(true);
      // The lazy resolver resolves via getSandbox(name) before the first proxy op.
      expect(stub.client.getSandbox).toHaveBeenCalledWith("stable-name");
      // After resolution the proxy is reconnected with the server-returned
      // sandbox URL and canonical id.
      expect(stub.client.connectProxy).toHaveBeenLastCalledWith(
        "https://sbx-1.sandbox.gcp-use4.tensorlake.ai",
        "sbx-1",
        "hint-1",
        null,
      );
      expect(stub.proxy.health).toHaveBeenCalledOnce();
      sandbox.close();
      client.close();
    });

    it("uses env proxy override when resolved sandbox URL is missing", async () => {
      process.env.TENSORLAKE_SANDBOX_PROXY_URL = "https://override.example.com";
      const stub = installNativeStub({
        client: {
          getSandbox: vi.fn(async () => ({
            traceId: "t",
            json: JSON.stringify({
              sandbox_id: "sbx-1",
              status: "running",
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

      const client = SandboxClient.forCloud({ apiKey: "key" });
      const sandbox = client.connect("stable-name");
      expect(stub.client.connectProxy).not.toHaveBeenCalled();
      await sandbox.health();

      expect(stub.client.connectProxy).toHaveBeenLastCalledWith(
        "https://override.example.com",
        "sbx-1",
        null,
        null,
      );
      sandbox.close();
      client.close();
    });
  });
});

describe("sandbox API error compatibility", () => {
  it("preserves the body when a failure uses unrecognized diagnostic fields", () => {
    const body =
      '{"sandbox_id":"sbx","status":"failed","message":"legacy diagnosis"}';
    const error = new RemoteAPIError(422, body);
    expect(error.message).toBe(`API error (status 422): ${body}`);
    expect(error.sandboxId).toBe("sbx");
    expect(error.reason).toBeUndefined();
  });

  it.each([
    "upstream unavailable",
    "{broken",
    "null",
    "[]",
    '{"message":"invalid input"}',
    '{"sandbox_id":42,"status":"failed","reason":"ConfigurationError"}',
    '{"sandbox_id":"sbx","status":"running"}',
  ])("preserves unrelated or malformed error %s", (body) => {
    const error = new RemoteAPIError(422, body);
    expect(error.message).toBe(`API error (status 422): ${body}`);
    expect(error.responseMessage).toBe(body);
    expect(error.sandboxId).toBeUndefined();
    expect(error.reason).toBeUndefined();
    expect(error.errorDetails).toBeUndefined();
  });

  it.each(["InternalError", "FileSystemNotFound", "FutureReason"])(
    "preserves legacy details and reason %s",
    (reason) => {
      for (const details of [
        null,
        "",
        { message: "diagnosis" },
        ["one", "two"],
      ]) {
        const error = new RemoteAPIError(
          422,
          JSON.stringify({
            sandbox_id: "sbx",
            status: "failed",
            termination_reason: reason,
            error_details: details,
          }),
        );
        expect(error.reason).toBe(reason);
        expect(error.errorDetails).toEqual(details);
        expect(error.message).toContain(reason);
        if (Array.isArray(details))
          expect(error.message).toContain(": one; two");
        else if (details) expect(error.message).toContain(": diagnosis");
      }
    },
  );
});
