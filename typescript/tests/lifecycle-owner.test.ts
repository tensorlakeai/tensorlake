import { afterEach, describe, expect, it, vi } from "vitest";
import { SandboxClient, withLifecycleClient } from "../src/client.js";
import { LifecycleOwner } from "../src/lifecycle-owner.js";
import type { NativeSandboxClient } from "../src/native-sandbox.js";
import { closeNativeHandle } from "../src/native-worker-protocol.js";
import { clearNativeStub, installNativeStub } from "./native-stub.js";

describe("lifecycle ownership", () => {
  afterEach(clearNativeStub);

  it("releases once and rejects acquisition after close", () => {
    const release = vi.fn();
    const native = { [closeNativeHandle]: release } as unknown as NativeSandboxClient;
    const owner = LifecycleOwner.create(native);
    owner.close();
    owner.close();
    expect(release).toHaveBeenCalledOnce();
    expect(() => owner.acquire()).toThrow("closed");
    expect(() => owner.native).toThrow("closed");
  });

  it("keeps parents, children and siblings independently closeable", () => {
    const release = vi.fn();
    const native = { [closeNativeHandle]: release } as unknown as NativeSandboxClient;
    const parent = LifecycleOwner.create(native);
    const child = parent.acquire();
    child.close();
    const first = parent.acquire();
    const second = parent.acquire();
    parent.close();
    first.close();
    expect(() => first.acquire()).toThrow("closed");
    expect(second.native).toBe(native);
    expect(release).not.toHaveBeenCalled();
    second.close();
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
