"""Local client lifetime shared by Sandbox and AsyncSandbox."""

from __future__ import annotations

import warnings
from collections.abc import Callable
from functools import partial
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from .exceptions import SandboxError

if TYPE_CHECKING:
    from .async_client import AsyncSandboxClient
    from .client import SandboxClient

_Client = TypeVar("_Client", "SandboxClient", "AsyncSandboxClient")


class _SandboxHandle(Generic[_Client]):
    _rust_client: Any
    _lifecycle_client: _Client | None = None
    _reopen_lifecycle: Callable[[], _Client] | None = None
    _closed = False
    # Context-manager deletion and ownership of a transport are independent.
    # A caller or a PendingSandbox can still need the same lifecycle client.
    _owns_sandbox = False
    _owns_lifecycle_client = False

    def _require_open_proxy(self) -> None:
        if self._closed:
            raise SandboxError("Sandbox connection is closed")

    def _close_proxy(self) -> None:
        if not self._closed:
            self._closed = True
            self._rust_client.close()

    def close(self) -> None:
        """Release this handle's local clients. The remote sandbox keeps running.

        Calling close() again is safe. Proxy and lifecycle operations are
        unsupported after close(). Use connect() for a new handle. For backward
        compatibility, lifecycle calls currently recreate a client and issue
        a warning. This behavior is deprecated.
        """
        self._close_proxy()
        client = self._lifecycle_client
        if client is None:
            return
        # Keep only constructor arguments, never the transport or a bound method.
        self._reopen_lifecycle = partial(type(client), **client._client_options)
        self._lifecycle_client = None
        if self._owns_lifecycle_client:
            # AsyncSandbox.close() is synchronous too. Both SDKs own the
            # same kind of native client, whose close() requires no I/O.
            client._rust_client.close()

    def _get_lifecycle_client(self) -> _Client | None:
        if self._reopen_lifecycle is not None:
            warnings.warn(
                f"Calling lifecycle methods after {type(self).__name__}.close() "
                "is deprecated and will fail in a future release. "
                f"Use {type(self).__name__}.connect() to get a new handle.",
                FutureWarning,
                stacklevel=4,
            )
            self._lifecycle_client = self._reopen_lifecycle()
            self._owns_lifecycle_client = True
            self._reopen_lifecycle = None
        return self._lifecycle_client

    def _require_lifecycle_client(self, operation: str) -> None:
        if self._get_lifecycle_client() is None:
            name = type(self).__name__
            raise SandboxError(
                f"Cannot {operation}: no lifecycle client available. "
                f"Use {name}.create() or {name}.connect() to get a lifecycle-aware handle."
            )

    def _take_client_for_termination(self) -> _Client | None:
        client = self._get_lifecycle_client()
        self._owns_sandbox = False
        self._lifecycle_client = None
        self._close_proxy()
        return client
