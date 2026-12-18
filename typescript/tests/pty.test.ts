import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { reopenNativeProxy } from "../src/native-worker-client.js";
import { closeNativeHandle } from "../src/native-worker-protocol.js";
import type { NativeStub } from "./native-stub.js";

class MockWebSocket {
  static readonly CONNECTING = 0;
  static readonly OPEN = 1;
  static readonly CLOSING = 2;
  static readonly CLOSED = 3;
  static instances: MockWebSocket[] = [];
  static failOnOpen = false;

  readonly url: string;
  readonly options: { headers?: Record<string, string> } | undefined;
  readonly sent: Buffer[] = [];
  readyState = MockWebSocket.CONNECTING;

  private readonly handlers: Record<string, ((...args: any[]) => void)[]> = {};

  constructor(url: string, options?: { headers?: Record<string, string> }) {
    this.url = url;
    this.options = options;
    MockWebSocket.instances.push(this);
    queueMicrotask(() => {
      if (MockWebSocket.failOnOpen) {
        this.emit("error", new Error("mock websocket connect failure"));
        this.emitClose(1011, "mock websocket connect failure");
        return;
      }
      this.readyState = MockWebSocket.OPEN;
      this.emit("open");
    });
  }

  on(event: string, handler: (...args: any[]) => void): this {
    this.handlers[event] ??= [];
    this.handlers[event].push(handler);
    return this;
  }

  send(data: Buffer | Uint8Array, cb?: (error?: Error) => void): void {
    this.sent.push(Buffer.from(data));
    cb?.();
  }

  close(code = 1000, reason = "client disconnect"): void {
    this.readyState = MockWebSocket.CLOSED;
    this.emit("close", code, Buffer.from(reason, "utf8"));
  }

  emitMessage(data: Buffer): void {
    this.emit("message", data);
  }

  emitClose(code: number, reason = ""): void {
    this.readyState = MockWebSocket.CLOSED;
    this.emit("close", code, Buffer.from(reason, "utf8"));
  }

  private emit(event: string, ...args: any[]): void {
    for (const handler of this.handlers[event] ?? []) {
      handler(...args);
    }
  }
}

vi.mock("ws", () => ({
  default: MockWebSocket,
}));

describe("Sandbox PTY", () => {
  let Sandbox: typeof import("../src/sandbox.js").Sandbox;
  let installNativeStub: typeof import("./native-stub.js").installNativeStub;
  let clearNativeStub: typeof import("./native-stub.js").clearNativeStub;

  beforeEach(async () => {
    MockWebSocket.instances = [];
    MockWebSocket.failOnOpen = false;
    // Reset modules so `sandbox.js` (which imports `ws` at module load) is
    // re-evaluated against the hoisted `ws` mock. The native-stub helpers must
    // be re-imported from the same fresh module graph so they target the same
    // `native-sandbox.js` binding cache that `sandbox.js` reads.
    vi.resetModules();
    ({ Sandbox } = await import("../src/sandbox.js"));
    ({ installNativeStub, clearNativeStub } = await import("./native-stub.js"));
  });

  afterEach(() => {
    clearNativeStub();
    vi.restoreAllMocks();
  });

  /** Install a native stub whose createPtySession returns the given session. */
  function installPtyStub(sessionId: string, token: string): NativeStub {
    return installNativeStub({
      proxy: {
        createPtySession: vi.fn(async () => ({
          traceId: "t",
          json: JSON.stringify({ session_id: sessionId, token }),
        })),
      },
    });
  }

  function makeSandbox() {
    return new Sandbox({
      sandboxId: "sbx-1",
      proxyUrl: "https://sandbox.tensorlake.ai",
      apiKey: "test-api-key",
    });
  }

  it("creates a PTY handle, sends READY, streams data, and waits for exit", async () => {
    installPtyStub("sess-1", "tok-1");

    const onData = vi.fn();
    const onExit = vi.fn();
    const sandbox = makeSandbox();
    const pty = await sandbox.createPty({
      command: "/bin/bash",
      onData,
      onExit,
    });

    const socket = MockWebSocket.instances[0];
    expect(socket.url).toBe(
      "wss://sandbox.tensorlake.ai/api/v1/pty/sess-1/ws",
    );
    expect(socket.options?.headers?.["X-PTY-Token"]).toBe("tok-1");
    expect(socket.sent[0]).toEqual(Buffer.from([0x02]));

    socket.emitMessage(Buffer.from([0x00, 0x68, 0x69]));
    expect(new Uint8Array(onData.mock.calls[0][0] as Uint8Array)).toEqual(
      new Uint8Array([0x68, 0x69]),
    );

    socket.emitMessage(Buffer.from([0x03, 0x00, 0x00, 0x00, 0x07]));
    await expect(pty.wait()).resolves.toBe(7);
    expect(onExit).toHaveBeenCalledWith(7);
  });

  it("sends input and resize frames", async () => {
    installPtyStub("sess-2", "tok-2");

    const sandbox = makeSandbox();
    const pty = await sandbox.createPty({ command: "/bin/bash" });
    const socket = MockWebSocket.instances[0];

    await pty.sendInput("pwd\n");
    await pty.resize(120, 40);

    expect(socket.sent[1]).toEqual(Buffer.from([0x00, 0x70, 0x77, 0x64, 0x0a]));
    expect(socket.sent[2]).toEqual(Buffer.from([0x01, 0x00, 0x78, 0x00, 0x28]));
  });

  it("disconnects and reconnects the same PTY handle", async () => {
    installPtyStub("sess-3", "tok-3");

    const sandbox = makeSandbox();
    const pty = await sandbox.createPty({ command: "/bin/bash" });
    const firstSocket = MockWebSocket.instances[0];

    pty.disconnect();
    expect(firstSocket.readyState).toBe(MockWebSocket.CLOSED);

    await pty.connect();
    const secondSocket = MockWebSocket.instances[1];
    expect(secondSocket).not.toBe(firstSocket);
    expect(secondSocket.sent[0]).toEqual(Buffer.from([0x02]));

    secondSocket.emitClose(1000, "exit:0");
    await expect(pty.wait()).resolves.toBe(0);
  });

  it("releases each reconnect owner on failure, disconnect and kill", async () => {
    const stub = installPtyStub("sess", "token");
    const release = vi.fn();
    const remove = vi.fn(async () => "trace");
    const acquire = vi.fn(() => ({ [closeNativeHandle]: release, deletePtySession: remove }));
    Object.assign(stub.proxy, { [reopenNativeProxy]: acquire });
    const sandbox = makeSandbox();
    const pty = await sandbox.connectPty("sess", "token");
    pty.disconnect();
    sandbox.close();
    expect(acquire).not.toHaveBeenCalled();

    MockWebSocket.failOnOpen = true;
    await expect(pty.connect()).rejects.toThrow("mock websocket connect failure");
    expect(release).toHaveBeenCalledTimes(1);

    MockWebSocket.failOnOpen = false;
    await Promise.all([pty.connect(), pty.connect()]);
    expect(acquire).toHaveBeenCalledTimes(2);
    const old = MockWebSocket.instances.at(-1)!;
    pty.disconnect();
    expect(release).toHaveBeenCalledTimes(2);

    await pty.connect();
    old.emitClose(1000);
    expect(release).toHaveBeenCalledTimes(2);
    await pty.kill();
    expect(remove).toHaveBeenCalledWith("sess");
    expect(release).toHaveBeenCalledTimes(3);
    pty.disconnect();
    expect(release).toHaveBeenCalledTimes(3);
  });

  it.each(["frame", "close reason"])(
    "reports a late exit via %s without releasing the replacement connection",
    async (notification) => {
      const stub = installPtyStub("sess", "token");
      const release = vi.fn();
      const acquire = vi.fn(() => ({
        [closeNativeHandle]: release,
        deletePtySession: vi.fn(async () => "trace"),
      }));
      Object.assign(stub.proxy, { [reopenNativeProxy]: acquire });
      const sandbox = makeSandbox();
      const pty = await sandbox.createPty({ command: "sh" });
      const old = MockWebSocket.instances[0];
      // Delay the old close callback until the replacement socket is open.
      vi.spyOn(old, "close").mockImplementation(() => {
        old.readyState = MockWebSocket.CLOSING;
      });
      const onData = vi.fn();
      const onExit = vi.fn();
      pty.onData(onData);
      pty.onExit(onExit);
      pty.disconnect();
      await pty.connect();
      sandbox.close();

      old.emitMessage(Buffer.from([0, 120]));
      if (notification === "frame") old.emitMessage(Buffer.from([3, 0, 0, 0, 7]));
      old.emitClose(1000, notification === "frame" ? "exit:9" : "exit:7");
      expect(onData).not.toHaveBeenCalled();
      expect(onExit).toHaveBeenCalledExactlyOnceWith(7);
      expect(await pty.wait()).toBe(7);
      expect(release).not.toHaveBeenCalled();

      await pty.sendInput("x");
      expect(MockWebSocket.instances[1].sent.at(-1)).toEqual(Buffer.from([0, 120]));
      await pty.kill();
      expect(acquire).toHaveBeenCalledOnce();
      expect(release).toHaveBeenCalledOnce();
      pty.disconnect();
    },
  );

  it("releases a reconnected PTY on remote exit before the socket closes", async () => {
    const stub = installPtyStub("sess", "token");
    const release = vi.fn();
    Object.assign(stub.proxy, { [reopenNativeProxy]: () => ({ [closeNativeHandle]: release }) });
    const pty = await makeSandbox().connectPty("sess", "token");
    pty.disconnect();
    await pty.connect();
    const socket = MockWebSocket.instances.at(-1)!;
    socket.emitMessage(Buffer.from([0x03, 0, 0, 0, 0]));
    expect(await pty.wait()).toBe(0);
    expect(release).toHaveBeenCalledOnce();
    socket.emitClose(1000, "exit:0");
    expect(release).toHaveBeenCalledOnce();
  });

  it("kills a PTY session through the native client", async () => {
    const handle = installPtyStub("sess-4", "tok-4");

    const sandbox = makeSandbox();
    const pty = await sandbox.createPty({ command: "/bin/bash" });

    await expect(pty.kill()).resolves.toBeUndefined();
    expect(handle.proxy.deletePtySession).toHaveBeenCalledWith("sess-4");
  });

  it("cleans up the created PTY session when the initial websocket attach fails", async () => {
    MockWebSocket.failOnOpen = true;
    const handle = installPtyStub("sess-fail", "tok-fail");

    const sandbox = makeSandbox();
    await expect(
      sandbox.createPty({ command: "/bin/bash" }),
    ).rejects.toThrow(/mock websocket connect failure|READY completed/);

    expect(handle.proxy.deletePtySession).toHaveBeenCalledWith("sess-fail");
  });
});
