import { afterEach, describe, expect, it, vi } from "vitest";
import { SandboxClient, withLifecycleClient } from "../src/client.js";
import { LifecycleOwner } from "../src/lifecycle-owner.js";
import type { NativeSandboxClient } from "../src/native-sandbox.js";
import { closeNativeHandle } from "../src/native-worker-protocol.js";
import { clearNativeStub, installNativeStub } from "./native-stub.js";

describe("lifecycle ownership", () => {
  afterEach(clearNativeStub);

  function fixture() {
    const release = vi.fn();
    const native = { [closeNativeHandle]: release } as unknown as NativeSandboxClient;
    return { owner: LifecycleOwner.create(native), native, release };
  }

  it("releases once and rejects acquisition after close", async () => {
    const { owner, release } = fixture();
    owner.close();
    owner.close();
    expect(release).toHaveBeenCalledOnce();
    expect(() => owner.acquire()).toThrow("closed");
    const dispatch = vi.fn();
    await expect(owner.request(dispatch)).rejects.toThrow("closed");
    expect(dispatch).not.toHaveBeenCalled();
  });

  it("keeps parents, children and siblings independently closeable", async () => {
    const { owner: parent, native, release } = fixture();
    const child = parent.acquire();
    child.close();
    const first = parent.acquire();
    const second = parent.acquire();
    parent.close();
    first.close();
    expect(() => first.acquire()).toThrow("closed");
    await second.request(async (shared) => {
      expect(shared).toBe(native);
    });
    expect(release).not.toHaveBeenCalled();
    second.close();
    expect(release).toHaveBeenCalledOnce();
  });

  it("pins concurrent requests before dispatch, including rejected promises", async () => {
    const { owner, release } = fixture();
    let finish!: () => void;
    const gate = new Promise<void>((resolve) => { finish = resolve; });
    const slow = owner.request(() => gate);
    const failed = owner.request(() => Promise.reject(new Error("rejected")));
    owner.close();
    owner.close();
    await expect(failed).rejects.toThrow("rejected");
    expect(release).not.toHaveBeenCalled();
    finish();
    await slow;
    expect(release).toHaveBeenCalledOnce();
  });

  it("releases a request when dispatch throws synchronously", async () => {
    const { owner, release } = fixture();
    const operation = owner.request(() => {
      owner.close();
      expect(release).not.toHaveBeenCalled();
      throw new Error("dispatch failed");
    });
    await expect(operation).rejects.toThrow("dispatch failed");
    expect(release).toHaveBeenCalledOnce();
  });

  it("holds the original client until both overlapping operations settle", async () => {
    const release = vi.fn();
    const stub = installNativeStub({ client: { [closeNativeHandle]: release } });
    const parent = new SandboxClient({}, true);
    const original = stub.clientCtorArgs;
    let finish!: () => void;
    const gate = new Promise<void>((resolve) => { finish = resolve; });
    const pending = withLifecycleClient(parent, async (client) => {
      await gate;
      return client.get("sandbox");
    });
    const failed = withLifecycleClient(parent, async () => {
      throw new Error("failed");
    });
    parent.close();
    await expect(failed).rejects.toThrow("failed");
    await expect(parent.createAndConnect({ requestTimeout: 37 })).rejects.toThrow("closed");
    expect(release).not.toHaveBeenCalled();
    finish();
    await pending;
    expect(stub.clientCtorArgs).toBe(original);
    expect(release).toHaveBeenCalledOnce();
  });
});
