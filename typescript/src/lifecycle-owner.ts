import { SandboxError } from "./errors.js";
import {
  callNative,
  type NativeErrorContext,
  type NativeSandboxClient,
  type NativeSandboxProxyClient,
} from "./native-sandbox.js";
import { nativeProxyFactory, releaseNativeHandle } from "./native-worker-client.js";
import { cancelNativeCall, type NativeCall } from "./native-worker-protocol.js";

interface SharedClient<Client extends object = object> {
  native: Client;
  references: number;
}

function release(shared: SharedClient): void {
  if (--shared.references === 0) releaseNativeHandle(shared.native);
}

// Backstop for abandoned handles, including pending sandboxes. Explicit close
// unregisters immediately. The held value must never point back to the owner.
const abandoned = new FinalizationRegistry<SharedClient>(release);

/** One independently closeable reference to a lazy worker descriptor. */
export class NativeClientOwner<Client extends object> {
  private shared?: SharedClient<Client>;

  constructor(source: Client | NativeClientOwner<Client>) {
    const shared = source instanceof NativeClientOwner
      ? source.requireOpen()
      : { native: source, references: 0 };
    this.shared = shared;
    shared.references++;
    abandoned.register(this, shared, this);
  }

  protected requireOpen(): SharedClient<Client> {
    if (!this.shared) throw new SandboxError("Tensorlake native client is closed");
    return this.shared;
  }

  /**
   * Rust may first poll the N-API future after the worker processes close.
   * Retain the descriptor before dispatch, even for a single HTTP request.
   */
  request<T>(
    dispatch: (native: Client) => Promise<T>,
    context?: NativeErrorContext,
  ): Promise<T> {
    return this.requestRaw((native) => callNative(() => dispatch(native), context));
  }

  /** For SDKs with their own native error translation, such as filesystems. */
  async requestRaw<T>(dispatch: (native: Client) => Promise<T>): Promise<T> {
    const shared = this.requireOpen();
    shared.references++;
    try {
      return await dispatch(shared.native);
    } finally {
      release(shared);
    }
  }

  close(): void {
    const shared = this.shared;
    if (!shared) return;
    this.shared = undefined;
    abandoned.unregister(this);
    release(shared);
  }
}

/** Sandbox handles can share a client and mint lazy proxies from its pool. */
export class LifecycleOwner extends NativeClientOwner<NativeSandboxClient> {
  acquire(): LifecycleOwner {
    return new LifecycleOwner(this);
  }

  selectSandboxProxyUrl(
    ...args: Parameters<NativeSandboxClient["selectSandboxProxyUrl"]>
  ) {
    return this.request(async (native) => native.selectSandboxProxyUrl(...args));
  }

  // This only creates a lazy descriptor in the calling isolate.
  connectProxy(...args: Parameters<NativeSandboxClient["connectProxy"]>) {
    return this.requireOpen().native.connectProxy(...args);
  }
}

/** Buffered requests pin their proxy. Live output streams end on close. */
export class ProxyOwner extends NativeClientOwner<NativeSandboxProxyClient> {
  private streams?: Set<NativeCall<string>>;

  /** Preserve the original PTY route without keeping its HTTP pool alive. */
  reconnectFactory(): () => ProxyOwner {
    const reopen = nativeProxyFactory(this.requireOpen().native);
    return () => new ProxyOwner(reopen());
  }

  stream(
    start: (proxy: NativeSandboxProxyClient) => NativeCall<string>,
  ): NativeCall<string> {
    // Preserve the original promise's cancellation hook for nativeEventStream.
    const call = start(this.requireOpen().native);
    const streams = (this.streams ??= new Set());
    streams.add(call);
    const forget = () => streams.delete(call);
    void call.then(forget, forget);
    return call;
  }

  override close(): void {
    // Worker release normally cancels streams. If buffered requests defer
    // release, cancel the streams now, even if a write is stalled.
    if (this.streams && this.requireOpen().references > 1) {
      for (const stream of this.streams) stream[cancelNativeCall]?.();
    }
    this.streams = undefined;
    super.close();
  }
}
