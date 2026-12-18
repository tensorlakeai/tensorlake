"""Local client lifetime shared by Sandbox and AsyncSandbox."""

from __future__ import annotations

import warnings
from collections.abc import Callable
from copy import copy
from functools import partial
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from .exceptions import SandboxError

if TYPE_CHECKING:
    from .async_client import AsyncSandboxClient
    from .client import SandboxClient

_Client = TypeVar("_Client", "SandboxClient", "AsyncSandboxClient")


def _fork_lifecycle_client(client: _Client) -> _Client:
    """Give each returned handle its own close state, sharing the native HTTP pool."""
    child = copy(client)
    child._rust_client = copy(client._rust_client)
    return child


class _SandboxHandle(Generic[_Client]):
    _rust_client: Any
    _lifecycle_client: _Client | None = None
    _reopen_lifecycle: Callable[[], _Client] | None = None
    _closed = False
    # Only controls automatic deletion on context exit.
    _owns_sandbox = False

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
        # AsyncSandbox.close() is synchronous too. Native close requires no I/O.
        client._rust_client.close()

    def _get_lifecycle_client(self, *, warn: bool = True) -> _Client | None:
        if self._reopen_lifecycle is not None:
            if warn:
                warnings.warn(
                    f"Calling lifecycle methods after {type(self).__name__}.close() "
                    "is deprecated and will fail in a future release. "
                    f"Use {type(self).__name__}.connect() to get a new handle.",
                    FutureWarning,
                    stacklevel=4,
                )
            self._lifecycle_client = self._reopen_lifecycle()
            self._reopen_lifecycle = None
        return self._lifecycle_client

    def _require_lifecycle_client(self, operation: str) -> _Client:
        client = self._get_lifecycle_client()
        if client is None:
            name = type(self).__name__
            raise SandboxError(
                f"Cannot {operation}: no lifecycle client available. "
                f"Use {name}.create() or {name}.connect() to get a lifecycle-aware handle."
            )
        return client

    def _take_client_for_termination(self, *, automatic: bool) -> _Client | None:
        # Internal cleanup must still delete owned sandboxes under -Werror.
        client = self._get_lifecycle_client(warn=not automatic)
        self._owns_sandbox = False
        self._lifecycle_client = None
        self._close_proxy()
        return client
