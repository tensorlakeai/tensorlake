import { afterEach, describe, expect, it, vi } from "vitest";
import { Sandbox } from "../src/sandbox.js";
import { type SandboxInfo, SandboxStatus } from "../src/models.js";
import { type Traced } from "../src/traced.js";
import {
  RemoteAPIError,
  SandboxNotFoundError,
} from "../src/errors.js";

// Sandbox.getOrCreate composes the static create/connect factories and
// instance lifecycle helpers. Spy on them so tests need no native binding.

const NAME = "agent-session-123";

function makeInfo(
  status: SandboxStatus,
  overrides: Partial<SandboxInfo> = {},
): Traced<SandboxInfo> {
  return Object.assign(
    {
      autoResume: true,
      sandboxId: "sbx-uuid-1",
      namespace: "default",
      status,
      image: "my-agent:v1",
      resources: { cpus: 1, memoryMb: 1024, diskMb: 1024 },
      sandboxUrl: "https://sbx-uuid-1.sandbox.tensorlake.ai",
      routingHint: status === SandboxStatus.RUNNING ? "hint-running" : undefined,
      name: NAME,
    },
    overrides,
    { traceId: "trace-1" },
  );
}

interface MockSandbox extends Sandbox {
  info: ReturnType<typeof vi.fn>;
  seedProxyFromInfo: ReturnType<typeof vi.fn>;
  resumeAndRefresh: ReturnType<typeof vi.fn>;
  refreshRoutingWhenRunning: ReturnType<typeof vi.fn>;
  _initialInfo: Traced<SandboxInfo>;
  _runningInfo: Traced<SandboxInfo>;
}

function sandboxMock(status: SandboxStatus): MockSandbox {
  const initialInfo = makeInfo(status);
  const runningInfo = makeInfo(SandboxStatus.RUNNING, {
    routingHint: "hint-after-running",
  });
  return {
    sandboxId: "sbx-uuid-1",
    info: vi.fn(async () => initialInfo),
    close: vi.fn(),
    seedProxyFromInfo: vi.fn(async () => undefined),
    resumeAndRefresh: vi.fn(async () => runningInfo),
    refreshRoutingWhenRunning: vi.fn(async () => runningInfo),
    _initialInfo: initialInfo,
    _runningInfo: runningInfo,
  } as unknown as MockSandbox;
}

describe("Sandbox.getOrCreate", () => {
  afterEach(() => {
    vi.restoreAllMocks();
    vi.useRealTimers();
  });

  it("returns an existing running sandbox without create or resume", async () => {
    const existing = sandboxMock(SandboxStatus.RUNNING);
    const connect = vi.spyOn(Sandbox, "connect").mockResolvedValue(existing);
    const create = vi.spyOn(Sandbox, "create");

    const result = await Sandbox.getOrCreate(NAME);

    expect(result).toBe(existing);
    expect(result.bindOutcome).toBe("attached");
    expect(result.bindInfo).toBe(existing._initialInfo);
    expect(connect).toHaveBeenCalledTimes(1);
    expect(connect).toHaveBeenCalledWith({ sandboxId: NAME });
    expect(existing.info).toHaveBeenCalledTimes(1);
    expect(existing.seedProxyFromInfo).toHaveBeenCalledTimes(1);
    expect(existing.seedProxyFromInfo).toHaveBeenCalledWith(existing._initialInfo);
    expect(create).not.toHaveBeenCalled();
    expect(existing.resumeAndRefresh).not.toHaveBeenCalled();
  });

  it("resumes an existing suspended sandbox", async () => {
    const existing = sandboxMock(SandboxStatus.SUSPENDED);
    vi.spyOn(Sandbox, "connect").mockResolvedValue(existing);

    const result = await Sandbox.getOrCreate(NAME);

    expect(result).toBe(existing);
    expect(result.bindOutcome).toBe("resumed");
    expect(result.bindInfo).toBe(existing._runningInfo);
    expect(result.bindInfo?.status).toBe(SandboxStatus.RUNNING);
    expect(existing.resumeAndRefresh).toHaveBeenCalledTimes(1);
    expect(existing.seedProxyFromInfo).not.toHaveBeenCalled();
  });

  it("skips resume but still checks existence when resume is false", async () => {
    const existing = sandboxMock(SandboxStatus.SUSPENDED);
    vi.spyOn(Sandbox, "connect").mockResolvedValue(existing);

    const result = await Sandbox.getOrCreate(NAME, { resume: false });

    expect(result).toBe(existing);
    // No resume happened, so the outcome is a plain attach even though the
    // sandbox is suspended.
    expect(result.bindOutcome).toBe("attached");
    expect(result.bindInfo).toBe(existing._initialInfo);
    expect(result.bindInfo?.status).toBe(SandboxStatus.SUSPENDED);
    // connect returns a lazy handle, so info() checks existence and provides
    // the routing data for seeding.
    expect(existing.info).toHaveBeenCalledTimes(1);
    expect(existing.seedProxyFromInfo).toHaveBeenCalledTimes(1);
    expect(existing.seedProxyFromInfo).toHaveBeenCalledWith(existing._initialInfo);
    expect(existing.resumeAndRefresh).not.toHaveBeenCalled();
  });

  it("creates the sandbox when the lazy connect handle finds nothing", async () => {
    // The real Sandbox.connect never throws for a missing name: it returns
    // a lazy handle, and the 404 surfaces on the first request. getOrCreate
    // must treat that late SandboxNotFoundError as "name is free".
    const dead = {
      info: vi.fn(async () => {
        throw new SandboxNotFoundError(NAME);
      }),
      resumeAndRefresh: vi.fn(),
      seedProxyFromInfo: vi.fn(),
      close: vi.fn(),
    } as unknown as Sandbox;
    const created = sandboxMock(SandboxStatus.RUNNING);
    vi.spyOn(Sandbox, "connect").mockResolvedValue(dead);
    const create = vi.spyOn(Sandbox, "create").mockResolvedValue(created);

    const result = await Sandbox.getOrCreate(NAME, { resume: false });

    expect(result).toBe(created);
    expect(result.bindOutcome).toBe("created");
    expect(result.bindInfo).toBeNull();
    expect(dead.close).toHaveBeenCalledOnce();
    expect(create).toHaveBeenCalledWith({ name: NAME });
  });

  it("creates the sandbox on first use", async () => {
    const created = sandboxMock(SandboxStatus.RUNNING);
    vi.spyOn(Sandbox, "connect").mockRejectedValue(
      new SandboxNotFoundError(NAME),
    );
    const create = vi.spyOn(Sandbox, "create").mockResolvedValue(created);

    const result = await Sandbox.getOrCreate(NAME, { image: "my-agent" });

    expect(result).toBe(created);
    expect(result.bindOutcome).toBe("created");
    expect(result.bindInfo).toBeNull();
    expect(create).toHaveBeenCalledWith({ image: "my-agent", name: NAME });
    // A fresh create is already running; no info/resume round-trip.
    expect(created.info).not.toHaveBeenCalled();
    expect(created.resumeAndRefresh).not.toHaveBeenCalled();
    expect(created.seedProxyFromInfo).not.toHaveBeenCalled();
  });

  it("attaches to the winner after losing a create race", async () => {
    vi.useFakeTimers();
    const winner = sandboxMock(SandboxStatus.RUNNING);
    const connect = vi
      .spyOn(Sandbox, "connect")
      .mockRejectedValueOnce(new SandboxNotFoundError(NAME))
      .mockResolvedValueOnce(winner);
    vi.spyOn(Sandbox, "create").mockRejectedValue(
      new RemoteAPIError(409, "name is currently claimed"),
    );

    const pending = Sandbox.getOrCreate(NAME);
    await vi.runAllTimersAsync();
    const result = await pending;

    expect(result).toBe(winner);
    expect(result.bindOutcome).toBe("attached");
    expect(result.bindInfo).toBe(winner._initialInfo);
    expect(connect).toHaveBeenCalledTimes(2);
  });

  it("resumes the race winner when it is suspended", async () => {
    vi.useFakeTimers();
    const winner = sandboxMock(SandboxStatus.SUSPENDED);
    vi.spyOn(Sandbox, "connect")
      .mockRejectedValueOnce(new SandboxNotFoundError(NAME))
      .mockResolvedValueOnce(winner);
    vi.spyOn(Sandbox, "create").mockRejectedValue(
      new RemoteAPIError(409, "name is currently claimed"),
    );

    const pending = Sandbox.getOrCreate(NAME);
    await vi.runAllTimersAsync();
    const result = await pending;

    expect(result).toBe(winner);
    expect(result.bindOutcome).toBe("resumed");
    expect(result.bindInfo).toBe(winner._runningInfo);
    expect(winner.resumeAndRefresh).toHaveBeenCalledTimes(1);
  });

  it("waits for a suspending sandbox to settle before resume", async () => {
    // The server rejects resume while a suspend is still in progress, so
    // getOrCreate must wait until the sandbox is Suspended before resuming.
    const suspendingInfo = makeInfo(SandboxStatus.SUSPENDING);
    const runningInfo = makeInfo(SandboxStatus.RUNNING, {
      routingHint: "hint-resumed",
    });
    const settle = vi.fn(async () => SandboxStatus.SUSPENDED);
    const resumeAndRefresh = vi.fn(async () => runningInfo);
    const seed = vi.fn(async () => undefined);
    const winner = {
      sandboxId: "sbx-uuid-1",
      info: vi.fn(async () => suspendingInfo),
      resumeAndRefresh,
      waitOutSuspending: settle,
      seedProxyFromInfo: seed,
    } as unknown as Sandbox;
    vi.spyOn(Sandbox, "connect").mockResolvedValue(winner);
    const create = vi.spyOn(Sandbox, "create");

    const result = await Sandbox.getOrCreate(NAME);

    expect(result).toBe(winner);
    expect(result.bindOutcome).toBe("resumed");
    expect(result.bindInfo).toBe(runningInfo);
    expect(settle).toHaveBeenCalledTimes(1);
    expect(resumeAndRefresh).toHaveBeenCalledTimes(1);
    expect(seed).not.toHaveBeenCalled();
    expect(create).not.toHaveBeenCalled();
  });

  it("reports resumed when another caller resumed the suspending sandbox", async () => {
    // The sandbox was suspended when found and is running on return; the
    // outcome describes what happened to the sandbox, not who sent the
    // resume request.
    const suspendingInfo = makeInfo(SandboxStatus.SUSPENDING);
    const runningInfo = makeInfo(SandboxStatus.RUNNING, {
      routingHint: "hint-resumed-elsewhere",
    });
    const refresh = vi.fn(async () => runningInfo);
    const resumeAndRefresh = vi.fn();
    const seed = vi.fn(async () => undefined);
    const winner = {
      sandboxId: "sbx-uuid-1",
      info: vi.fn(async () => suspendingInfo),
      resumeAndRefresh,
      waitOutSuspending: vi.fn(async () => SandboxStatus.RUNNING),
      refreshRoutingWhenRunning: refresh,
      seedProxyFromInfo: seed,
    } as unknown as Sandbox;
    vi.spyOn(Sandbox, "connect").mockResolvedValue(winner);

    const result = await Sandbox.getOrCreate(NAME);

    expect(result).toBe(winner);
    expect(result.bindOutcome).toBe("resumed");
    expect(result.bindInfo).toBe(runningInfo);
    expect(resumeAndRefresh).not.toHaveBeenCalled();
    expect(refresh).toHaveBeenCalledTimes(1);
    expect(seed).not.toHaveBeenCalled();
  });

  it("waits for a pending sandbox to become running", async () => {
    // Another caller claimed the name but its create is still starting:
    // getOrCreate must block until Running and refresh proxy routing
    // instead of returning an unusable pending handle.
    const pendingInfo = makeInfo(SandboxStatus.PENDING);
    const runningInfo = makeInfo(SandboxStatus.RUNNING, {
      routingHint: "hint-after-pending",
    });
    const refresh = vi.fn(async () => runningInfo);
    const resumeAndRefresh = vi.fn();
    const seed = vi.fn(async () => undefined);
    const pendingSandbox = {
      sandboxId: "sbx-uuid-1",
      info: vi.fn(async () => pendingInfo),
      resumeAndRefresh,
      refreshRoutingWhenRunning: refresh,
      seedProxyFromInfo: seed,
    } as unknown as Sandbox;
    vi.spyOn(Sandbox, "connect").mockResolvedValue(pendingSandbox);
    const create = vi.spyOn(Sandbox, "create");

    const result = await Sandbox.getOrCreate(NAME);

    expect(result).toBe(pendingSandbox);
    expect(result.bindOutcome).toBe("attached");
    expect(result.bindInfo).toBe(runningInfo);
    expect(create).not.toHaveBeenCalled();
    expect(refresh).toHaveBeenCalledTimes(1);
    expect(resumeAndRefresh).not.toHaveBeenCalled();
    expect(seed).not.toHaveBeenCalled();
  });

  it("rethrows non-409 create errors", async () => {
    vi.spyOn(Sandbox, "connect").mockRejectedValue(
      new SandboxNotFoundError(NAME),
    );
    vi.spyOn(Sandbox, "create").mockRejectedValue(
      new RemoteAPIError(400, "Image 'nope' is not registered"),
    );

    await expect(Sandbox.getOrCreate(NAME, { image: "nope" })).rejects.toThrow(
      /status 400/,
    );
  });

  it("rethrows unexpected connect errors", async () => {
    vi.spyOn(Sandbox, "connect").mockRejectedValue(
      new RemoteAPIError(403, "Invalid API key."),
    );
    const create = vi.spyOn(Sandbox, "create");

    await expect(Sandbox.getOrCreate(NAME)).rejects.toThrow(/status 403/);
    expect(create).not.toHaveBeenCalled();
  });

  it("gives up when the name stays unattachable", async () => {
    // Every connect says "not found", every create says "name claimed":
    // the previous holder is stuck terminating. The loop must end with a
    // SandboxError instead of spinning forever.
    vi.useFakeTimers();
    const conflict = new RemoteAPIError(409, "name is currently claimed");
    const connect = vi
      .spyOn(Sandbox, "connect")
      .mockRejectedValue(new SandboxNotFoundError(NAME));
    const create = vi.spyOn(Sandbox, "create").mockRejectedValue(conflict);

    const pending = Sandbox.getOrCreate(NAME);
    const outcome = expect(pending).rejects.toMatchObject({
      name: "SandboxError",
      message: expect.stringContaining(NAME),
      cause: conflict,
    });
    await vi.runAllTimersAsync();
    await outcome;

    expect(connect.mock.calls.length).toBeGreaterThan(1);
    expect(connect).toHaveBeenCalledTimes(create.mock.calls.length);
  });

  it("rejects poolId before touching the server", async () => {
    // A pool claim cannot carry a name on the wire, so a claimed sandbox
    // would be unnamed and every later getOrCreate would claim another one.
    const connect = vi.spyOn(Sandbox, "connect");
    const create = vi.spyOn(Sandbox, "create");

    await expect(
      Sandbox.getOrCreate(NAME, {
        poolId: "pool-1",
      } as Parameters<typeof Sandbox.getOrCreate>[1]),
    ).rejects.toThrow(/poolId/);
    expect(connect).not.toHaveBeenCalled();
    expect(create).not.toHaveBeenCalled();
  });

  it("forwards connection options to connect", async () => {
    const existing = sandboxMock(SandboxStatus.RUNNING);
    const connect = vi.spyOn(Sandbox, "connect").mockResolvedValue(existing);

    await Sandbox.getOrCreate(NAME, {
      apiUrl: "https://api.example.test",
      requestTimeout: 17,
    });

    expect(connect).toHaveBeenCalledWith({
      sandboxId: NAME,
      apiUrl: "https://api.example.test",
      requestTimeout: 17,
    });
  });
});
