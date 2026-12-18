import { SandboxError } from "./errors.js";
import {
  callNative,
  type NativeErrorContext,
  type NativeSandboxClient,
} from "./native-sandbox.js";
import { releaseNativeHandle } from "./native-worker-client.js";

interface SharedClient {
  native: NativeSandboxClient;
  references: number;
}

function release(shared: SharedClient): void {
  if (--shared.references === 0) releaseNativeHandle(shared.native);
}

// Backstop for abandoned handles, including pending sandboxes. Explicit close
// unregisters immediately. The held value must never point back to the owner.
const abandoned = new FinalizationRegistry<SharedClient>(release);

/** One independently closeable reference to a lazy worker descriptor. */
export class LifecycleOwner {
  private shared?: SharedClient;

  private constructor(shared: SharedClient) {
    this.shared = shared;
    shared.references++;
    abandoned.register(this, shared, this);
  }

  static create(native: NativeSandboxClient): LifecycleOwner {
    return new LifecycleOwner({ native, references: 0 });
  }

  private requireOpen(): SharedClient {
    if (!this.shared) throw new SandboxError("Tensorlake native client is closed");
    return this.shared;
  }

  /**
   * Rust may first poll the N-API future after the worker processes close.
   * Retain the descriptor before dispatch, even for a single HTTP request.
   */
  async request<T>(
    dispatch: (native: NativeSandboxClient) => Promise<T>,
    context?: NativeErrorContext,
  ): Promise<T> {
    const shared = this.requireOpen();
    shared.references++;
    try {
      return await callNative(() => dispatch(shared.native), context);
    } finally {
      release(shared);
    }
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

  acquire(): LifecycleOwner {
    return new LifecycleOwner(this.requireOpen());
  }

  close(): void {
    const shared = this.shared;
    if (!shared) return;
    this.shared = undefined;
    abandoned.unregister(this);
    release(shared);
  }
}
