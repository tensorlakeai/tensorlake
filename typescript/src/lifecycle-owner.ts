import { SandboxError } from "./errors.js";
import type { NativeSandboxClient } from "./native-sandbox.js";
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

  get native(): NativeSandboxClient {
    return this.requireOpen().native;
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
