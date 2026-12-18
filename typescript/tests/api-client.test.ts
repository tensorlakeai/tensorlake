import { afterEach, describe, expect, it, vi } from "vitest";
import { APIClient } from "../src/api-client.js";
import { createFileSystem, deleteFileSystem, listFileSystems } from "../src/file-system.js";
import { withFilesystemClient } from "../src/filesystem.js";
import { closeNativeHandle } from "../src/native-worker-protocol.js";
import { clearNativeStub, installNativeStub } from "./native-stub.js";

describe("APIClient", () => {

  afterEach(() => {
    clearNativeStub();
    vi.restoreAllMocks();
    vi.unstubAllEnvs();
  });

  it("releases temporary transports on success, validation and native failure", async () => {
    vi.stubEnv("TENSORLAKE_API_KEY", "test");
    const release = vi.fn();
    const stub = installNativeStub({ repository: { [closeNativeHandle]: release } });
    const client = new APIClient();
    await client.createFileSystem("a");
    await client.listFileSystems();
    await client.deleteFileSystem("a");
    await createFileSystem("b");
    await listFileSystems();
    await deleteFileSystem("b");
    expect(release).toHaveBeenCalledTimes(6);
    await expect(client.createFileSystem("")).rejects.toThrow("empty");
    stub.repository.listFilesystems.mockRejectedValueOnce(new Error("denied"));
    await expect(listFileSystems()).rejects.toThrow("denied");
    expect(release).toHaveBeenCalledTimes(8);
  });

  it("lets a returned filesystem outlive a temporary client", async () => {
    const release = vi.fn();
    const stub = installNativeStub({
      repository: {
        [closeNativeHandle]: release,
        listFilesystemSnapshots: vi.fn(async () => ({ traceId: "trace", json: '{"snapshots":[]}' })),
      },
    });
    const filesystem = await withFilesystemClient({ apiKey: "test" }, client => client.create("a"));
    expect(release).not.toHaveBeenCalled();
    await filesystem.listSnapshots();
    expect(stub.repository.listFilesystemSnapshots).toHaveBeenCalledWith("a");
  });

  it("creates a file system through Artifact Storage with only an API key", async () => {
    const stub = installNativeStub();
    const client = new APIClient({
      apiUrl: "http://localhost:8900",
      apiKey: "api-key",
    });
    const fs = await client.createFileSystem("skills");
    expect(fs.id).toBe("skills");
    expect(stub.repository.createFilesystem).toHaveBeenCalledWith("skills");
    expect(stub.repositoryCtorArgs.slice(0, 4)).toEqual([
      "http://localhost:8900",
      "api-key",
      null,
      null,
    ]);
    client.close();
  });

  it("preserves an explicit region through compatibility creation helpers", async () => {
    const stub = installNativeStub();
    const client = new APIClient({ apiKey: "api-key" });
    await client.createFileSystem("regional", undefined, { region: "eu-central-1" });
    expect(stub.repository.createFilesystem).toHaveBeenLastCalledWith("regional", "eu-central-1");
    client.close();
    vi.stubEnv("TENSORLAKE_API_KEY", "api-key");
    await createFileSystem("helper", undefined, { region: "eu-central-1" });
    expect(stub.repository.createFilesystem).toHaveBeenLastCalledWith("helper", "eu-central-1");
  });

  it("deletes a file system through Artifact Storage", async () => {
    const stub = installNativeStub();
    const client = new APIClient({
      apiUrl: "http://localhost:8900",
      apiKey: "api-key",
    });
    await client.deleteFileSystem("skills");
    expect(stub.repository.deleteFilesystem).toHaveBeenCalledWith("skills");
    client.close();
  });
});
