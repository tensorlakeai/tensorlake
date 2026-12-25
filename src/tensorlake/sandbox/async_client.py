"""Async client SDK for managing Tensorlake sandboxes.

Mirrors :class:`SandboxClient` but exposes coroutine methods backed by the
Rust pyo3 ``*_async`` bindings (``future_into_py``) so each call is a true
non-blocking awaitable in the active asyncio event loop.
"""

from __future__ import annotations

import asyncio
import json
import os
import warnings
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any, Literal, overload
from urllib.parse import urlparse

from tensorlake._tracing import USER_AGENT, Traced, TracedIterator

from ._handle import _fork_lifecycle_client, _lifecycle_operation
from ._resize import resize_resources, validate_resize_wait

if TYPE_CHECKING:
    from .async_sandbox import AsyncSandbox

from . import _defaults
from .client import (
    _RUST_SANDBOX_CLIENT_AVAILABLE,
    DEFAULT_WAIT_POLL_INTERVAL_SEC,
    RustCloudSandboxClient,
    _build_create_request,
    _build_gpu_resources,
    _explicit_proxy_url_override,
    _normalize_log_levels,
    _normalize_user_ports,
    _parse_rust_client_error_fields,
    _raise_as_sandbox_error,
    _resolve_sandbox_identifier,
    _rust_status_code,
    _startup_failure,
    _unsupported_request_timeout_kwarg,
)
from .exceptions import (
    PoolInUseError,
    PoolNotFoundError,
    SandboxConnectionError,
    SandboxError,
    SandboxNotFoundError,
    SandboxNotRoutableError,
    SandboxPending,
)
from .models import (
    CLEAR_NETWORK_POLICY,
    ArchivedSandboxInfo,
    AsyncPendingSandbox,
    ClaimSandboxRequest,
    ClearNetworkPolicy,
    CopySandboxResponse,
    CreateNetworkRequest,
    CreateSandboxPoolResponse,
    CreateSandboxResources,
    CreateSandboxResponse,
    CreateSnapshotResponse,
    FileSystemMount,
    GpuModel,
    GpuRequest,
    ListArchivedSandboxesResponse,
    ListNetworksResponse,
    ListSandboxesResponse,
    ListSandboxPoolsResponse,
    ListSnapshotsResponse,
    NetworkConfig,
    NetworkDetails,
    NetworkInfo,
    NetworkMembership,
    SandboxCapability,
    SandboxInfo,
    SandboxLogLevel,
    SandboxLogsResponse,
    SandboxPoolInfo,
    SandboxPoolRequest,
    SandboxPortAccess,
    SandboxProcessLogFiltersResponse,
    SandboxStatus,
    SnapshotInfo,
    SnapshotStatus,
    SnapshotType,
    SnapshotWaitCondition,
    UpdateSandboxRequest,
    _validate_mount_owners,
    _validate_mount_snapshot_pins,
    snapshot_satisfies_wait_condition,
)


def _pool_update_request_json(
    request_model: SandboxPoolRequest,
    network: NetworkConfig | ClearNetworkPolicy | None,
) -> str:
    """Serialize a pool update, preserving the tri-state ``network`` contract.

    ``exclude_none`` drops an unset policy so the service keeps the pool's
    current one, while :data:`CLEAR_NETWORK_POLICY` has to reach the wire as an
    explicit JSON ``null`` to remove it.
    """
    payload = json.loads(request_model.model_dump_json(exclude_none=True))
    if network is CLEAR_NETWORK_POLICY:
        payload["network"] = None
    return json.dumps(payload)


class AsyncSandboxClient:
    """Async client for managing Tensorlake sandboxes and pools.

    Use :meth:`for_cloud` or :meth:`for_localhost` for clearer construction.
    Every method is a coroutine that awaits the Rust async binding directly.
    """

    def __init__(
        self,
        api_url: str = _defaults.API_URL,
        api_key: str | None = _defaults.API_KEY,
        organization_id: str | None = None,
        project_id: str | None = None,
        namespace: str | None = _defaults.NAMESPACE,
        max_retries: int = _defaults.MAX_RETRIES,
        retry_backoff_sec: float = _defaults.RETRY_BACKOFF_SEC,
        request_timeout: float = _defaults.DEFAULT_HTTP_TIMEOUT_SEC,
        oidc_token: str | None = None,
        oidc_policy_id: str | None = None,
        oidc_audience: str | None = None,
        _internal: bool = False,
    ) -> None:
        if not _internal:
            warnings.warn(
                "AsyncSandboxClient is in preview; the surface may change.",
                FutureWarning,
                stacklevel=2,
            )
        normalized_api_key = (
            api_key.strip() or None if isinstance(api_key, str) else None
        )
        self._api_url = api_url
        self._api_key = normalized_api_key
        self._organization_id = organization_id
        self._project_id = project_id
        self._namespace = namespace
        self._max_retries = max_retries
        self._retry_backoff_sec = retry_backoff_sec
        self._request_timeout = request_timeout
        self._client_options = dict(
            api_url=api_url,
            api_key=normalized_api_key,
            organization_id=organization_id,
            project_id=project_id,
            namespace=namespace,
            max_retries=max_retries,
            retry_backoff_sec=retry_backoff_sec,
            request_timeout=request_timeout,
            oidc_token=oidc_token,
            oidc_policy_id=oidc_policy_id,
            oidc_audience=oidc_audience,
            _internal=True,
        )
        if not _RUST_SANDBOX_CLIENT_AVAILABLE:
            raise SandboxError(
                "Rust Cloud SDK sandbox client is required but unavailable. "
                "Build/install it with `make build_rust_py_client`."
            )
        kwargs: dict[str, Any] = {
            "api_url": api_url,
            "api_key": normalized_api_key,
            "organization_id": organization_id,
            "project_id": project_id,
            "namespace": namespace,
            "user_agent": USER_AGENT,
            "request_timeout_sec": self._request_timeout,
        }
        if oidc_token is not None:
            kwargs["oidc_token"] = oidc_token
        if oidc_policy_id is not None:
            kwargs["oidc_policy_id"] = oidc_policy_id
        if oidc_audience is not None:
            kwargs["oidc_audience"] = oidc_audience
        try:
            try:
                self._rust_client = RustCloudSandboxClient(**kwargs)
            except TypeError as e:
                if not _unsupported_request_timeout_kwarg(e):
                    raise
                kwargs.pop("request_timeout_sec")
                self._rust_client = RustCloudSandboxClient(**kwargs)
        except Exception as e:
            _raise_as_sandbox_error(e)

    @classmethod
    def for_cloud(
        cls,
        api_key: str | None = _defaults.API_KEY,
        organization_id: str | None = None,
        project_id: str | None = None,
        api_url: str = "https://api.tensorlake.ai",
        request_timeout: float = _defaults.DEFAULT_HTTP_TIMEOUT_SEC,
        oidc_token: str | None = None,
        oidc_policy_id: str | None = None,
        oidc_audience: str | None = None,
    ) -> "AsyncSandboxClient":
        return cls(
            api_url=api_url,
            api_key=api_key,
            organization_id=organization_id,
            project_id=project_id,
            request_timeout=request_timeout,
            oidc_token=oidc_token,
            oidc_policy_id=oidc_policy_id,
            oidc_audience=oidc_audience,
            _internal=True,
        )

    @classmethod
    def for_localhost(
        cls,
        api_url: str = "http://localhost:8900",
        namespace: str = "default",
        request_timeout: float = _defaults.DEFAULT_HTTP_TIMEOUT_SEC,
    ) -> "AsyncSandboxClient":
        return cls(
            api_url=api_url,
            namespace=namespace,
            request_timeout=request_timeout,
            _internal=True,
        )

    async def __aenter__(self) -> "AsyncSandboxClient":
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.close()

    async def close(self) -> None:
        self._rust_client.close()

    def _is_localhost(self) -> bool:
        parsed = urlparse(self._api_url)
        return parsed.hostname in ("localhost", "127.0.0.1")

    def _resolve_proxy_url(self) -> str:
        """Resolve the legacy default proxy URL for direct sandbox handles.

        Normal connect/create flows use the server-returned ``sandbox_url``.
        ``TENSORLAKE_SANDBOX_PROXY_URL`` remains an explicit override.
        """
        import os

        explicit = os.getenv("TENSORLAKE_SANDBOX_PROXY_URL")
        if explicit:
            return explicit
        if self._is_localhost():
            return "http://localhost:9443"
        parsed = urlparse(self._api_url)
        host = parsed.hostname or ""
        if host.startswith("api."):
            return f"{parsed.scheme}://sandbox.{host[4:]}"
        return _defaults.SANDBOX_PROXY_URL

    def _with_request_timeout(self, request_timeout: float) -> "AsyncSandboxClient":
        if request_timeout == self._request_timeout:
            return self
        return AsyncSandboxClient(
            **{**self._client_options, "request_timeout": request_timeout}
        )

    # --- Sandbox lifecycle ---

    @overload
    async def create(
        self,
        image: str | None = None,
        cpus: float | None = None,
        memory_mb: int | None = None,
        disk_mb: int | None = None,
        gpus: int | None = None,
        gpu_model: GpuModel | str | None = None,
        timeout_secs: int | None = None,
        entrypoint: list[str] | None = None,
        allow_internet_access: bool = True,
        allow_out: list[str] | None = None,
        deny_out: list[str] | None = None,
        snapshot_id: str | None = None,
        name: str | None = None,
        file_systems: list[FileSystemMount] | None = None,
        gpu: GpuRequest | None = None,
        max_pending_secs: int | None = None,
        capabilities: list[SandboxCapability] | None = None,
        wait: Literal[True] = True,
        auto_resume: bool | None = None,
        *,
        allow_unauthenticated_access: bool | None = None,
        exposed_ports: list[int] | None = None,
        network_membership: NetworkMembership | None = None,
        allow_in: list[str] | None = None,
        deny_in: list[str] | None = None,
    ) -> Traced[CreateSandboxResponse]: ...

    @overload
    async def create(
        self,
        image: str | None = None,
        cpus: float | None = None,
        memory_mb: int | None = None,
        disk_mb: int | None = None,
        gpus: int | None = None,
        gpu_model: GpuModel | str | None = None,
        timeout_secs: int | None = None,
        entrypoint: list[str] | None = None,
        allow_internet_access: bool = True,
        allow_out: list[str] | None = None,
        deny_out: list[str] | None = None,
        snapshot_id: str | None = None,
        name: str | None = None,
        file_systems: list[FileSystemMount] | None = None,
        gpu: GpuRequest | None = None,
        max_pending_secs: int | None = None,
        capabilities: list[SandboxCapability] | None = None,
        *,
        wait: Literal[False],
        auto_resume: bool | None = None,
        allow_unauthenticated_access: bool | None = None,
        exposed_ports: list[int] | None = None,
        network_membership: NetworkMembership | None = None,
        allow_in: list[str] | None = None,
        deny_in: list[str] | None = None,
    ) -> AsyncPendingSandbox: ...

    async def create(
        self,
        image: str | None = None,
        cpus: float | None = None,
        memory_mb: int | None = None,
        disk_mb: int | None = None,
        gpus: int | None = None,
        gpu_model: GpuModel | str | None = None,
        timeout_secs: int | None = None,
        entrypoint: list[str] | None = None,
        allow_internet_access: bool = True,
        allow_out: list[str] | None = None,
        deny_out: list[str] | None = None,
        snapshot_id: str | None = None,
        name: str | None = None,
        file_systems: list[FileSystemMount] | None = None,
        gpu: GpuRequest | None = None,
        max_pending_secs: int | None = None,
        capabilities: list[SandboxCapability] | None = None,
        wait: bool = True,
        auto_resume: bool | None = None,
        *,
        allow_unauthenticated_access: bool | None = None,
        exposed_ports: list[int] | None = None,
        network_membership: NetworkMembership | None = None,
        allow_in: list[str] | None = None,
        deny_in: list[str] | None = None,
    ) -> "Traced[CreateSandboxResponse] | AsyncPendingSandbox":
        """Create a new standalone sandbox.

        Async mirror of :meth:`SandboxClient.create`. With ``wait=True`` (the
        default) the server waits for readiness for at most the request
        timeout and answers the blocking create's record; with
        ``wait=False`` it answers as soon as the sandbox is durable and this
        returns an :class:`AsyncPendingSandbox` at once: ``await pending.ready()`` waits
        for it, ``await pending.status()`` looks at it. Give it a ``name``
        when a retry must not create a second sandbox.
        """
        if not wait:
            return await self._request_pending(
                image=image,
                cpus=cpus,
                memory_mb=memory_mb,
                disk_mb=disk_mb,
                gpus=gpus,
                gpu_model=gpu_model,
                timeout_secs=timeout_secs,
                entrypoint=entrypoint,
                allow_internet_access=allow_internet_access,
                allow_out=allow_out,
                deny_out=deny_out,
                allow_in=allow_in,
                deny_in=deny_in,
                network_membership=network_membership,
                snapshot_id=snapshot_id,
                allow_unauthenticated_access=allow_unauthenticated_access,
                exposed_ports=exposed_ports,
                name=name,
                file_systems=file_systems,
                gpu=gpu,
                max_pending_secs=max_pending_secs,
                capabilities=capabilities,
                auto_resume=auto_resume,
            )
        request_model = _build_create_request(
            image=image,
            cpus=cpus,
            memory_mb=memory_mb,
            disk_mb=disk_mb,
            gpus=gpus,
            gpu_model=gpu_model,
            timeout_secs=timeout_secs,
            entrypoint=entrypoint,
            allow_internet_access=allow_internet_access,
            allow_out=allow_out,
            deny_out=deny_out,
            allow_in=allow_in,
            deny_in=deny_in,
            network_membership=network_membership,
            snapshot_id=snapshot_id,
            allow_unauthenticated_access=allow_unauthenticated_access,
            exposed_ports=exposed_ports,
            name=name,
            file_systems=file_systems,
            gpu=gpu,
            max_pending_secs=max_pending_secs,
            capabilities=capabilities,
            auto_resume=auto_resume,
        )
        try:
            trace_id, response_json = await self._rust_client.create_sandbox_async(
                request_json=request_model.model_dump_json(
                    by_alias=True, exclude_none=True
                )
            )
            return Traced(
                trace_id, CreateSandboxResponse.model_validate_json(response_json)
            )
        except Exception as e:
            _raise_as_sandbox_error(e)

    async def _create_and_wait(
        self, **create_args: Any
    ) -> Traced[CreateSandboxResponse]:
        """Async mirror of :meth:`SandboxClient._create_and_wait`."""
        request_model = _build_create_request(**create_args)
        try:
            trace_id, response_json = (
                await self._rust_client.create_sandbox_and_wait_async(
                    request_json=request_model.model_dump_json(
                        by_alias=True, exclude_none=True
                    )
                )
            )
        except Exception as e:
            _raise_as_sandbox_error(e)
        return Traced(
            trace_id, CreateSandboxResponse.model_validate_json(response_json)
        )

    @_lifecycle_operation
    async def _request_pending(
        self,
        image: str | None = None,
        cpus: float | None = None,
        memory_mb: int | None = None,
        disk_mb: int | None = None,
        gpus: int | None = None,
        gpu_model: GpuModel | str | None = None,
        timeout_secs: int | None = None,
        entrypoint: list[str] | None = None,
        allow_internet_access: bool = True,
        allow_out: list[str] | None = None,
        deny_out: list[str] | None = None,
        snapshot_id: str | None = None,
        name: str | None = None,
        file_systems: list[FileSystemMount] | None = None,
        gpu: GpuRequest | None = None,
        max_pending_secs: int | None = None,
        capabilities: list[SandboxCapability] | None = None,
        proxy_url: str | None = None,
        request_timeout: float | None = None,
        owns_sandbox: bool = False,
        auto_resume: bool | None = None,
        *,
        allow_unauthenticated_access: bool | None = None,
        exposed_ports: list[int] | None = None,
        network_membership: NetworkMembership | None = None,
        allow_in: list[str] | None = None,
        deny_in: list[str] | None = None,
    ) -> AsyncPendingSandbox:
        """Send the create with ``wait=False`` and return the pending handle,
        bound to this client so ``ready()`` / ``status()`` work."""
        request_model = _build_create_request(
            image=image,
            cpus=cpus,
            memory_mb=memory_mb,
            disk_mb=disk_mb,
            gpus=gpus,
            gpu_model=gpu_model,
            timeout_secs=timeout_secs,
            entrypoint=entrypoint,
            allow_internet_access=allow_internet_access,
            allow_out=allow_out,
            deny_out=deny_out,
            allow_in=allow_in,
            deny_in=deny_in,
            network_membership=network_membership,
            snapshot_id=snapshot_id,
            allow_unauthenticated_access=allow_unauthenticated_access,
            exposed_ports=exposed_ports,
            name=name,
            file_systems=file_systems,
            gpu=gpu,
            max_pending_secs=max_pending_secs,
            capabilities=capabilities,
            auto_resume=auto_resume,
            wait=False,
        )
        try:
            trace_id, response_json = (
                await self._rust_client.create_sandbox_no_wait_async(
                    request_json=request_model.model_dump_json(
                        by_alias=True, exclude_none=True
                    )
                )
            )
        except Exception as e:
            _raise_as_sandbox_error(e)
        pending = AsyncPendingSandbox.model_validate_json(response_json)
        pending.trace_id = trace_id
        return pending._bind(
            _fork_lifecycle_client(self),
            proxy_url=proxy_url,
            request_timeout=request_timeout,
            requested_name=name,
            owns_sandbox=owns_sandbox,
        )

    async def _wait_for_sandbox(
        self,
        sandbox_id: str,
        timeout: float,
        poll_interval: float,
    ) -> Traced[SandboxInfo]:
        """Poll ``get`` every ``poll_interval`` seconds until the sandbox
        leaves ``pending`` or ``timeout`` elapses, returning the last
        observation. Never raises for a timeout and never deletes."""
        if timeout < 0:
            raise SandboxError("timeout must be non-negative")
        if poll_interval <= 0:
            raise SandboxError("poll_interval must be positive")
        try:
            trace_id, response_json = await self._rust_client.wait_for_sandbox_async(
                sandbox_id=sandbox_id,
                timeout_sec=float(timeout),
                poll_interval_sec=float(poll_interval),
            )
            return Traced(trace_id, SandboxInfo.model_validate_json(response_json))
        except Exception as e:
            if _rust_status_code(e) == 404:
                raise SandboxNotFoundError(sandbox_id) from None
            _raise_as_sandbox_error(e)

    async def _settle_wait(
        self,
        observed: Traced[SandboxInfo],
        *,
        budget: float,
        proxy_url: str | None,
        request_timeout: float | None,
        cancel_on_timeout: bool,
        requested_name: str | None = None,
        owns_sandbox: bool = False,
        trace_id: str | None = None,
    ) -> "AsyncSandbox":
        """Turn the last observed sandbox state into a handle or an error."""
        status = observed.status
        sandbox_id = observed.sandbox_id
        if status == SandboxStatus.PENDING:
            if cancel_on_timeout:
                try:
                    await self.delete(sandbox_id)
                except Exception:
                    pass
                raise SandboxError(
                    f"Sandbox {sandbox_id} did not start within {budget:g}s",
                    reason=observed.pending_reason,
                    sandbox_id=sandbox_id,
                )
            raise SandboxPending(
                sandbox_id,
                pending_reason=observed.pending_reason,
                timeout=budget,
            )
        if status == SandboxStatus.RUNNING:
            sandbox = await self.connect(
                sandbox_id,
                proxy_url=proxy_url,
                routing_hint=observed.routing_hint,
                request_timeout=request_timeout,
                _routing_info=observed.value,
            )
            sandbox._sandbox_id = sandbox_id
            sandbox._owns_sandbox = owns_sandbox
            sandbox._trace_id = trace_id or observed.trace_id
            sandbox._cached_info = observed.value
            if observed.name is None and requested_name is not None:
                sandbox._cached_info = observed.value.model_copy(
                    update={"name": requested_name}
                )
            return sandbox
        if status in (SandboxStatus.TERMINATED, SandboxStatus.FAILED):
            raise _startup_failure(
                sandbox_id,
                status,
                error_details=observed.error_details,
                termination_reason=observed.termination_reason,
            )
        raise SandboxError(
            f"Sandbox {sandbox_id} is {status.value}, not running; "
            + (
                "resume it to run it again"
                if status == SandboxStatus.SUSPENDED
                else "wait for it to settle"
            ),
            reason=status.value,
            sandbox_id=sandbox_id,
        )

    async def claim(
        self,
        pool_id: str,
        *,
        file_systems: list[FileSystemMount] | None = None,
    ) -> Traced[CreateSandboxResponse]:
        _validate_mount_snapshot_pins(file_systems)
        _validate_mount_owners(file_systems)
        try:
            claim_kwargs: dict[str, str] = {"pool_id": pool_id}
            if file_systems:
                request = ClaimSandboxRequest(file_systems=file_systems)
                claim_kwargs["request_json"] = request.model_dump_json(
                    by_alias=True, exclude_none=True
                )
            trace_id, response_json = await self._rust_client.claim_sandbox_async(
                **claim_kwargs
            )
            return Traced(
                trace_id, CreateSandboxResponse.model_validate_json(response_json)
            )
        except Exception as e:
            _raise_as_sandbox_error(e)

    @_lifecycle_operation
    async def copy(
        self,
        sandbox_id: str,
        *,
        times: int = 1,
        request_timeout: float | None = None,
    ) -> Traced[CopySandboxResponse]:
        """Live-copy a running sandbox.

        The server creates ``times`` running copies from the source sandbox. A
        partial response can include failed copies; inspect each returned
        sandbox's ``status`` and ``reason``.
        """
        if isinstance(times, bool) or not isinstance(times, int) or times < 1:
            raise SandboxError("times must be a positive integer")
        client = (
            self._with_request_timeout(request_timeout)
            if request_timeout is not None
            else self
        )
        try:
            trace_id, response_json = await client._rust_client.copy_sandbox_async(
                sandbox_id=sandbox_id,
                times=times,
            )
            return Traced(
                trace_id, CopySandboxResponse.model_validate_json(response_json)
            )
        except Exception as e:
            if _rust_status_code(e) == 404:
                raise SandboxNotFoundError(sandbox_id) from None
            _raise_as_sandbox_error(e)
        finally:
            if client is not self:
                await client.close()

    async def get(self, sandbox_id: str) -> Traced[SandboxInfo]:
        try:
            trace_id, response_json = await self._rust_client.get_sandbox_json_async(
                sandbox_id=sandbox_id
            )
            return Traced(trace_id, SandboxInfo.model_validate_json(response_json))
        except Exception as e:
            if _rust_status_code(e) == 404:
                raise SandboxNotFoundError(sandbox_id) from None
            _raise_as_sandbox_error(e)

    async def list(self) -> TracedIterator[SandboxInfo]:
        try:
            trace_id, response_json = (
                await self._rust_client.list_sandboxes_json_async()
            )
            data = ListSandboxesResponse.model_validate(json.loads(response_json))
            return TracedIterator(trace_id, data.sandboxes)
        except Exception as e:
            _raise_as_sandbox_error(e)

    async def list_archived(
        self,
        *,
        limit: int | None = None,
        cursor: str | None = None,
        direction: str | None = None,
    ) -> Traced[ListArchivedSandboxesResponse]:
        try:
            trace_id, response_json = (
                await self._rust_client.list_archived_sandboxes_json_async(
                    limit=limit,
                    cursor=cursor,
                    direction=direction,
                )
            )
            return Traced(
                trace_id,
                ListArchivedSandboxesResponse.model_validate_json(response_json),
            )
        except Exception as e:
            _raise_as_sandbox_error(e)

    async def get_archived(self, sandbox_id: str) -> Traced[ArchivedSandboxInfo]:
        try:
            trace_id, response_json = (
                await self._rust_client.get_archived_sandbox_json_async(
                    sandbox_id=sandbox_id
                )
            )
            return Traced(
                trace_id, ArchivedSandboxInfo.model_validate_json(response_json)
            )
        except Exception as e:
            if _rust_status_code(e) == 404:
                raise SandboxNotFoundError(sandbox_id) from None
            _raise_as_sandbox_error(e)

    async def update_sandbox(
        self,
        sandbox_id: str,
        name: str | None = None,
        *,
        cpus: float | None = None,
        memory_mb: int | None = None,
        disk_mb: int | None = None,
        wait: bool = True,
        timeout: float = 300,
        poll_interval: float = 1.0,
        allow_unauthenticated_access: bool | None = None,
        exposed_ports: list[int] | None = None,
        auto_resume: bool | None = None,
        network: NetworkConfig | ClearNetworkPolicy | None = None,
    ) -> Traced[SandboxInfo]:
        """Update sandbox properties, including auto_resume while suspended.

        Resource names and units match create. Which runtimes and dimensions
        support a live resize is decided by the server, whose policy error is
        raised unchanged. Resize requires a running sandbox and cannot be mixed
        with name, proxy, or network changes. Omitted dimensions retain their
        confirmed allocation.
        Integer-valued floats such as 2048.0 are accepted for memory and disk;
        fractional values and booleans are rejected without rounding.

        If all targets already match, no update is sent. The returned resources
        are current, but resource_resize can be None or describe an earlier
        operation, including a failed one. Wait options are ignored when no
        resource targets are supplied.

        Args:
            sandbox_id: ID or name of the sandbox to update.
            name: New sandbox name. Naming an ephemeral sandbox makes it
                non-ephemeral and enables suspend/resume.
            cpus: Finite positive whole-vCPU target, using create's CPU units.
            memory_mb: Positive integer memory target in MiB.
            disk_mb: Positive integer root disk target in MiB; cannot shrink
                below the current confirmed disk size.
            wait: Wait for resize completion (default True). False returns
                admission; use wait_for_resource_resize() to continue later.
            timeout: Maximum seconds to wait for resize completion (default
                300). Does not change sandbox lifetime or cancel the resize.
                Zero checks once. Ignored when wait is False.
            poll_interval: Seconds between resize polls (default 1.0); must
                be positive. Ignored when wait is False.
            allow_unauthenticated_access: Whether exposed user ports should be
                reachable without Tensorlake auth.
            auto_resume: Omit to keep the current flag. False requires a named
                sandbox. May be changed while suspended without waking it;
                cannot be combined with resource resizing.
            exposed_ports: User ports routable through the sandbox proxy.
                Port 9501 is reserved for sandbox management.
            network: Ingress and egress firewall policy. Omit to leave it unchanged, pass a
                NetworkConfig to replace it atomically, or CLEAR_NETWORK_POLICY
                to restore unrestricted egress. Unresolvable destinations
                reject the update and leave the previous policy enforced.

        Returns:
            Traced[SandboxInfo] with confirmed resources and the latest resize
            metadata, which may belong to an earlier operation for a no-op.

        Raises:
            SandboxResizeError: The resize failed, timed out, was interrupted,
                was superseded, or returned incompatible completion metadata.
                Carries generation, reason, and confirmed_resources.
            SandboxError: Invalid targets, wait options, or mixed update fields.
            SandboxNotFoundError: The sandbox does not exist.
            RemoteAPIError: The API rejected the request.
            SandboxConnectionError: The server is unreachable.
        """
        resources = resize_resources(cpus, memory_mb, disk_mb)
        if resources is not None:
            validate_resize_wait(timeout, poll_interval)
            if (
                name is not None
                or allow_unauthenticated_access is not None
                or exposed_ports is not None
                or auto_resume is not None
                or network is not None
            ):
                raise SandboxError(
                    "resources cannot be combined with other sandbox update fields"
                )
        normalized_ports = (
            _normalize_user_ports(exposed_ports) if exposed_ports is not None else None
        )
        clearing_network = network is CLEAR_NETWORK_POLICY
        network_config = network if isinstance(network, NetworkConfig) else None
        if (
            name is None
            and allow_unauthenticated_access is None
            and normalized_ports is None
            and auto_resume is None
            and network_config is None
            and not clearing_network
            and resources is None
        ):
            raise SandboxError("At least one sandbox update field must be provided.")
        request = UpdateSandboxRequest(
            resources=resources,
            name=name,
            allow_unauthenticated_access=allow_unauthenticated_access,
            exposed_ports=normalized_ports,
            auto_resume=auto_resume,
            network=network_config,
        )
        # exclude_none omits an unset policy (keep); CLEAR must reach the wire
        # as an explicit null so the service clears it.
        payload = json.loads(request.model_dump_json(exclude_none=True))
        if clearing_network:
            payload["network"] = None
        wait_options = (
            dict(wait=wait, timeout_sec=timeout, poll_interval_sec=poll_interval)
            if resources is not None
            else {}
        )
        try:
            trace_id, response_json = await self._rust_client.update_sandbox_async(
                sandbox_id=sandbox_id,
                request_json=json.dumps(payload),
                **wait_options,
            )
            return Traced(trace_id, SandboxInfo.model_validate_json(response_json))
        except Exception as e:
            if _rust_status_code(e) == 404:
                raise SandboxNotFoundError(sandbox_id) from None
            _raise_as_sandbox_error(e)

    async def wait_for_resource_resize(
        self,
        sandbox_id: str,
        generation: int,
        *,
        timeout: float = 300,
        poll_interval: float = 1.0,
    ) -> Traced[SandboxInfo]:
        """Wait for an exact resize generation without submitting another update.

        Args:
            sandbox_id: ID or name of the sandbox to observe.
            generation: Positive generation returned by the update or timeout error.
            timeout: Maximum wait in seconds (default 300). Timeout never
                cancels the resize; call this method again to keep waiting.
                Zero checks once.
            poll_interval: Positive seconds between polls (default 1.0).

        Returns:
            Traced[SandboxInfo] with the completed generation's confirmed resources.

        Raises:
            SandboxResizeError: Failure, timeout, interruption, superseding, or
                incompatible metadata; includes the last confirmed_resources.
            SandboxError: Invalid generation or wait options.
            SandboxNotFoundError: The sandbox does not exist.
            RemoteAPIError: The API rejected the request.
            SandboxConnectionError: The server is unreachable.
        """
        validate_resize_wait(timeout, poll_interval, generation)
        try:
            trace_id, response_json = (
                await self._rust_client.wait_for_resource_resize_async(
                    sandbox_id=sandbox_id,
                    generation=generation,
                    timeout_sec=timeout,
                    poll_interval_sec=poll_interval,
                )
            )
            return Traced(trace_id, SandboxInfo.model_validate_json(response_json))
        except Exception as e:
            if _rust_status_code(e) == 404:
                raise SandboxNotFoundError(sandbox_id) from None
            _raise_as_sandbox_error(e)

    async def attach_file_system(
        self,
        sandbox_id: str,
        file_system_id: str,
        mount_path: str,
        *,
        read_only: bool = False,
        prefetch: bool = False,
        snapshot_id: str | None = None,
        owner: str | None = None,
    ) -> Traced[SandboxInfo]:
        """Attach a registered file system to a running sandbox.

        The returned ``SandboxInfo`` already reflects the new
        ``file_systems`` entry; the mount completes asynchronously on the
        dataplane. ``read_only`` mounts the file system read-only;
        ``prefetch`` eagerly downloads its contents; ``snapshot_id`` pins
        the mount to a specific filesystem snapshot and requires
        ``read_only=True``; ``owner`` presents the mounted files as owned by
        a guest user spec (``NAME``, ``UID``, ``NAME:GROUP``, or ``UID:GID``),
        resolved against the sandbox image's own user database at attach time.
        """
        _attach_mounts = [
            FileSystemMount(
                file_system_id=file_system_id,
                mount_path=mount_path,
                read_only=read_only,
                prefetch=prefetch,
                snapshot_id=snapshot_id,
                owner=owner,
            )
        ]
        _validate_mount_snapshot_pins(_attach_mounts)
        _validate_mount_owners(_attach_mounts)
        try:
            trace_id, response_json = await self._rust_client.attach_file_system_async(
                sandbox_id=sandbox_id,
                file_system_id=file_system_id,
                mount_path=mount_path,
                read_only=read_only,
                prefetch=prefetch,
                snapshot_id=snapshot_id,
                owner=owner,
            )
            return Traced(trace_id, SandboxInfo.model_validate_json(response_json))
        except Exception as e:
            if _rust_status_code(e) == 404:
                raise SandboxNotFoundError(sandbox_id) from None
            _raise_as_sandbox_error(e)

    async def detach_file_system(
        self,
        sandbox_id: str,
        mount_path: str,
    ) -> Traced[SandboxInfo]:
        """Detach the file system mounted at ``mount_path`` from a sandbox.

        The returned ``SandboxInfo`` already reflects the removed
        ``file_systems`` entry; the unmount completes asynchronously.
        """
        try:
            trace_id, response_json = await self._rust_client.detach_file_system_async(
                sandbox_id=sandbox_id,
                mount_path=mount_path,
            )
            return Traced(trace_id, SandboxInfo.model_validate_json(response_json))
        except Exception as e:
            if _rust_status_code(e) == 404:
                raise SandboxNotFoundError(sandbox_id) from None
            _raise_as_sandbox_error(e)

    async def get_port_access(self, sandbox_id: str) -> Traced[SandboxPortAccess]:
        traced = await self.get(sandbox_id)
        port_access = SandboxPortAccess(
            allow_unauthenticated_access=traced.allow_unauthenticated_access,
            exposed_ports=sorted(set(traced.exposed_ports or [])),
            ingress_endpoint=traced.ingress_endpoint,
            sandbox_url=traced.sandbox_url,
        )
        return Traced(traced.trace_id, port_access)

    @_lifecycle_operation
    async def expose_ports(
        self,
        sandbox_id: str,
        ports: list[int],
        *,
        allow_unauthenticated_access: bool | None = None,
    ) -> Traced[SandboxInfo]:
        current = await self.get_port_access(sandbox_id)
        desired_ports = sorted(
            set(current.exposed_ports + _normalize_user_ports(ports))
        )
        return await self.update_sandbox(
            sandbox_id,
            allow_unauthenticated_access=(
                current.allow_unauthenticated_access
                if allow_unauthenticated_access is None
                else allow_unauthenticated_access
            ),
            exposed_ports=desired_ports,
        )

    @_lifecycle_operation
    async def unexpose_ports(
        self, sandbox_id: str, ports: list[int]
    ) -> Traced[SandboxInfo]:
        current = await self.get_port_access(sandbox_id)
        ports_to_remove = set(_normalize_user_ports(ports))
        desired_ports = [
            port for port in current.exposed_ports if port not in ports_to_remove
        ]
        return await self.update_sandbox(
            sandbox_id,
            allow_unauthenticated_access=(
                current.allow_unauthenticated_access if desired_ports else False
            ),
            exposed_ports=desired_ports,
        )

    async def delete(self, sandbox_id: str) -> Traced[None]:
        try:
            trace_id = await self._rust_client.delete_sandbox_async(
                sandbox_id=sandbox_id
            )
            return Traced(trace_id, None)
        except Exception as e:
            if _rust_status_code(e) == 404:
                raise SandboxNotFoundError(sandbox_id) from None
            _raise_as_sandbox_error(e)

    async def get_logs(
        self,
        sandbox_id: str,
        *,
        levels: list[SandboxLogLevel | str] | None = None,
        process_ids: list[str] | None = None,
        next_token: str | None = None,
        head: int | None = None,
        tail: int | None = None,
        body: str | None = None,
    ) -> Traced[SandboxLogsResponse]:
        payload = {
            "sandbox_id": sandbox_id,
            "levels": _normalize_log_levels(levels),
            "process_ids": process_ids or [],
            "next_token": next_token,
            "head": head,
            "tail": tail,
            "body": body,
        }
        try:
            trace_id, response_json = (
                await self._rust_client.get_sandbox_logs_json_async(json.dumps(payload))
            )
            return Traced(
                trace_id, SandboxLogsResponse.model_validate_json(response_json)
            )
        except Exception as e:
            if _rust_status_code(e) == 404:
                raise SandboxNotFoundError(sandbox_id) from None
            _raise_as_sandbox_error(e)

    async def list_log_processes(
        self, sandbox_id: str
    ) -> Traced[SandboxProcessLogFiltersResponse]:
        try:
            (
                trace_id,
                response_json,
            ) = await self._rust_client.list_sandbox_log_processes_json_async(
                sandbox_id
            )
            return Traced(
                trace_id,
                SandboxProcessLogFiltersResponse.model_validate_json(response_json),
            )
        except Exception as e:
            if _rust_status_code(e) == 404:
                raise SandboxNotFoundError(sandbox_id) from None
            _raise_as_sandbox_error(e)

    @_lifecycle_operation
    async def suspend(
        self,
        sandbox_id: str,
        wait: bool = True,
        timeout: float = 300,
        poll_interval: float = 1.0,
    ) -> Traced[None]:
        return await self._change_lifecycle(
            sandbox_id,
            "suspend",
            SandboxStatus.SUSPENDED,
            lambda: self._rust_client.suspend_sandbox_async(sandbox_id=sandbox_id),
            lambda wait_sec: self._rust_client.suspend_sandbox_and_wait_async(
                sandbox_id=sandbox_id, wait_sec=wait_sec
            ),
            wait,
            timeout,
            poll_interval,
        )

    @_lifecycle_operation
    async def resume(
        self,
        sandbox_id: str,
        wait: bool = True,
        timeout: float = 300,
        poll_interval: float = 1.0,
    ) -> Traced[None]:
        return await self._change_lifecycle(
            sandbox_id,
            "resume",
            SandboxStatus.RUNNING,
            lambda: self._rust_client.resume_sandbox_async(sandbox_id=sandbox_id),
            lambda wait_sec: self._rust_client.resume_sandbox_and_wait_async(
                sandbox_id=sandbox_id, wait_sec=wait_sec
            ),
            wait,
            timeout,
            poll_interval,
        )

    async def _change_lifecycle(
        self,
        sandbox_id: str,
        action: str,
        target: SandboxStatus,
        send: Callable[[], Awaitable[str]],
        send_and_wait: Callable[[float], Awaitable[tuple[str, bool]]],
        wait: bool,
        timeout: float,
        poll_interval: float,
    ) -> Traced[None]:
        """Async mirror of :meth:`SandboxClient._change_lifecycle`."""
        deadline = asyncio.get_running_loop().time() + timeout
        try:
            if not wait:
                return Traced(await send(), None)
            trace_id, settled = await send_and_wait(timeout)
        except Exception as e:
            status_code = _rust_status_code(e)
            if status_code == 404:
                raise SandboxNotFoundError(sandbox_id) from None
            if status_code != 409:
                _raise_as_sandbox_error(e)
            # The request failed or another one superseded it. A concurrent
            # request may still have reached the target.
            info = await self.get(sandbox_id)
            if info.value.status == target:
                return Traced(info.trace_id, None)
            _raise_as_sandbox_error(e)
        if settled:
            return Traced(trace_id, None)
        while asyncio.get_running_loop().time() < deadline:
            info = (await self.get(sandbox_id)).value
            if info.status == target:
                return Traced(trace_id, None)
            if info.status == SandboxStatus.TERMINATED:
                raise SandboxError(
                    f"Sandbox {sandbox_id!r} terminated while waiting for {action}"
                )
            await asyncio.sleep(poll_interval)
        raise SandboxError(f"Sandbox {sandbox_id!r} did not {action} within {timeout}s")

    # --- Snapshots ---

    async def snapshot(
        self,
        sandbox_id: str,
        snapshot_type: SnapshotType | None = None,
    ) -> Traced[CreateSnapshotResponse]:
        try:
            trace_id, response_json = await self._rust_client.create_snapshot_async(
                sandbox_id=sandbox_id,
                snapshot_type=(
                    snapshot_type.value if snapshot_type is not None else None
                ),
            )
            return Traced(trace_id, CreateSnapshotResponse.from_response(response_json))
        except Exception as e:
            if _rust_status_code(e) == 404:
                raise SandboxNotFoundError(sandbox_id) from None
            _raise_as_sandbox_error(e)

    async def create_network(
        self, id: str | None = None, *, cidr: str | None = None
    ) -> Traced[NetworkInfo]:
        """Create a private network. Omit the ID or range to let Tensorlake assign it."""
        request = CreateNetworkRequest(id=id, cidr=cidr)
        try:
            trace_id, response = await self._rust_client.create_network_async(
                request.model_dump_json(exclude_none=True)
            )
            return Traced(trace_id, NetworkInfo.model_validate_json(response))
        except Exception as e:
            _raise_as_sandbox_error(e)

    async def list_networks(self) -> TracedIterator[NetworkInfo]:
        """List the default network and all custom networks in the project."""
        try:
            trace_id, response = await self._rust_client.list_networks_json_async()
            data = ListNetworksResponse.model_validate_json(response)
            return TracedIterator(trace_id, data.networks)
        except Exception as e:
            _raise_as_sandbox_error(e)

    async def get_network(self, network_id: str) -> Traced[NetworkDetails]:
        """Get the network and the private address of each member."""
        try:
            trace_id, response = await self._rust_client.get_network_json_async(
                network_id
            )
            return Traced(trace_id, NetworkDetails.model_validate_json(response))
        except Exception as e:
            _raise_as_sandbox_error(e)

    async def delete_network(self, network_id: str) -> Traced[None]:
        """Delete an empty private network."""
        try:
            trace_id = await self._rust_client.delete_network_async(network_id)
            return Traced(trace_id, None)
        except Exception as e:
            _raise_as_sandbox_error(e)

    async def get_snapshot(self, snapshot_id: str) -> Traced[SnapshotInfo]:
        try:
            trace_id, response_json = await self._rust_client.get_snapshot_json_async(
                snapshot_id=snapshot_id
            )
            return Traced(trace_id, SnapshotInfo.from_response(response_json))
        except Exception as e:
            _raise_as_sandbox_error(e)

    async def list_snapshots(self) -> TracedIterator[SnapshotInfo]:
        try:
            trace_id, response_json = (
                await self._rust_client.list_snapshots_json_async()
            )
            data = ListSnapshotsResponse.from_response(response_json)
            return TracedIterator(trace_id, data.snapshots)
        except Exception as e:
            _raise_as_sandbox_error(e)

    async def list_sandbox_snapshots(
        self, sandbox_id: str
    ) -> TracedIterator[SnapshotInfo]:
        """List snapshots taken from one sandbox (its ID or name)."""
        try:
            trace_id, response_json = (
                await self._rust_client.list_sandbox_snapshots_json_async(sandbox_id)
            )
            data = ListSnapshotsResponse.from_response(response_json)
            return TracedIterator(trace_id, data.snapshots)
        except Exception as e:
            _raise_as_sandbox_error(e)

    async def delete_snapshot(self, snapshot_id: str) -> Traced[None]:
        try:
            trace_id = await self._rust_client.delete_snapshot_async(
                snapshot_id=snapshot_id
            )
            return Traced(trace_id, None)
        except Exception as e:
            _raise_as_sandbox_error(e)

    @_lifecycle_operation
    async def snapshot_and_wait(
        self,
        sandbox_id: str,
        timeout: float = 300,
        poll_interval: float = 1.0,
        snapshot_type: SnapshotType | None = None,
        wait_until: SnapshotWaitCondition | str = SnapshotWaitCondition.LOCAL_READY,
    ) -> Traced[SnapshotInfo]:
        try:
            wait_condition = SnapshotWaitCondition(wait_until)
        except ValueError as e:
            raise SandboxError("wait_until must be 'local_ready' or 'completed'") from e

        traced_create = await self.snapshot(sandbox_id, snapshot_type=snapshot_type)
        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            traced_info = await self.get_snapshot(traced_create.snapshot_id)
            if snapshot_satisfies_wait_condition(traced_info.status, wait_condition):
                return traced_info
            if traced_info.status == SnapshotStatus.FAILED:
                raise SandboxError(
                    f"Snapshot {traced_create.snapshot_id} failed: {traced_info.error}"
                )
            if traced_info.status == SnapshotStatus.DELETING:
                raise SandboxError(
                    f"Snapshot {traced_create.snapshot_id} is being deleted"
                )
            await asyncio.sleep(poll_interval)
        raise SandboxError(
            f"Snapshot {traced_create.snapshot_id} did not reach {wait_condition.value} within {timeout}s"
        )

    # --- Pools ---

    async def create_pool(
        self,
        image: str | None = None,
        cpus: float = 1.0,
        memory_mb: int = 1024,
        disk_mb: int | None = None,
        timeout_secs: int = 0,
        entrypoint: list[str] | None = None,
        max_containers: int | None = None,
        warm_containers: int | None = None,
        network: NetworkConfig | ClearNetworkPolicy | None = None,
        gpus: int | None = None,
        gpu_model: GpuModel | str | None = None,
        gpu: GpuRequest | None = None,
        capabilities: list[SandboxCapability] | None = None,
    ) -> Traced[CreateSandboxPoolResponse]:
        """Create a sandbox pool.

        Set ``network`` to apply a network policy to each pool container. The
        policy can be replaced later with ``update_pool``. Omit ``disk_mb`` to
        use the registered image's root disk size, or set it to grow a
        filesystem-only image.

        Set ``gpus`` (with optional ``gpu_model``, default A10) or a typed
        ``gpu`` request to allocate GPUs per container. GPU CAS pools require
        a CAS image; ``gpu`` cannot be combined with ``gpus``/``gpu_model``.
        A ``gpu_model`` without ``gpus`` allocates one GPU per container.
        """
        if network is CLEAR_NETWORK_POLICY:
            raise ValueError(
                "CLEAR_NETWORK_POLICY only applies to update_pool; omit network "
                "to create a pool without a policy."
            )

        request_model = SandboxPoolRequest(
            capabilities=capabilities,
            image=image,
            resources=CreateSandboxResources(
                cpus=cpus,
                memory_mb=memory_mb,
                disk_mb=disk_mb,
                gpus=_build_gpu_resources(gpus, gpu_model, gpu),
            ),
            timeout_secs=timeout_secs,
            entrypoint=entrypoint,
            max_containers=max_containers,
            warm_containers=warm_containers,
            network=network,
        )
        try:
            trace_id, response_json = await self._rust_client.create_pool_async(
                request_json=request_model.model_dump_json(exclude_none=True)
            )
            return Traced(
                trace_id, CreateSandboxPoolResponse.model_validate_json(response_json)
            )
        except Exception as e:
            _raise_as_sandbox_error(e)

    async def get_pool(self, pool_id: str) -> Traced[SandboxPoolInfo]:
        try:
            trace_id, response_json = await self._rust_client.get_pool_json_async(
                pool_id=pool_id
            )
            return Traced(trace_id, SandboxPoolInfo.model_validate_json(response_json))
        except Exception as e:
            if _rust_status_code(e) == 404:
                raise PoolNotFoundError(pool_id) from None
            _raise_as_sandbox_error(e)

    async def list_pools(self) -> TracedIterator[SandboxPoolInfo]:
        try:
            trace_id, response_json = await self._rust_client.list_pools_json_async()
            data = ListSandboxPoolsResponse.model_validate(json.loads(response_json))
            return TracedIterator(trace_id, data.pools)
        except Exception as e:
            _raise_as_sandbox_error(e)

    async def update_pool(
        self,
        pool_id: str,
        image: str,
        cpus: float = 1.0,
        memory_mb: int = 1024,
        disk_mb: int | None = None,
        timeout_secs: int = 0,
        entrypoint: list[str] | None = None,
        max_containers: int | None = None,
        warm_containers: int | None = None,
        network: NetworkConfig | ClearNetworkPolicy | None = None,
        gpus: int | None = None,
        gpu_model: GpuModel | str | None = None,
        gpu: GpuRequest | None = None,
    ) -> Traced[SandboxPoolInfo]:
        """Update a sandbox pool configuration.

        Omit ``network`` to keep the pool's current network policy, set it to
        replace the policy, or pass :data:`CLEAR_NETWORK_POLICY` to remove the
        policy entirely. On a change the service recycles the pool's unclaimed
        warm containers onto the new policy, while containers already claimed
        by sandboxes keep the policy they booted with. CPU, memory, disk, GPU
        allocation, image, and entrypoint changes likewise recycle unclaimed
        warm containers asynchronously; stale containers are not used when
        suitable capacity is unavailable. Omit ``disk_mb`` to use the registered
        image's root disk size.

        Include ``gpus``/``gpu_model`` or a typed ``gpu`` request on each
        update to keep a GPU CAS pool. Omitting the allocation configures a
        CPU-only CAS pool. ``gpu`` is exclusive with ``gpus``/``gpu_model``.
        A ``gpu_model`` without ``gpus`` allocates one GPU per container.
        """
        request_model = SandboxPoolRequest(
            image=image,
            resources=CreateSandboxResources(
                cpus=cpus,
                memory_mb=memory_mb,
                disk_mb=disk_mb,
                gpus=_build_gpu_resources(gpus, gpu_model, gpu),
            ),
            timeout_secs=timeout_secs,
            entrypoint=entrypoint,
            max_containers=max_containers,
            warm_containers=warm_containers,
            network=None if network is CLEAR_NETWORK_POLICY else network,
        )
        try:
            trace_id, response_json = await self._rust_client.update_pool_async(
                pool_id=pool_id,
                request_json=_pool_update_request_json(request_model, network),
            )
            return Traced(trace_id, SandboxPoolInfo.model_validate_json(response_json))
        except Exception as e:
            if _rust_status_code(e) == 404:
                raise PoolNotFoundError(pool_id) from None
            _raise_as_sandbox_error(e)

    async def delete_pool(self, pool_id: str) -> Traced[None]:
        try:
            trace_id = await self._rust_client.delete_pool_async(pool_id=pool_id)
            return Traced(trace_id, None)
        except Exception as e:
            kind, status_code, message = _parse_rust_client_error_fields(e)
            if status_code == 404:
                raise PoolNotFoundError(pool_id) from None
            if status_code == 409:
                raise PoolInUseError(pool_id, message) from None
            if kind == "connection":
                raise SandboxConnectionError(message) from None
            _raise_as_sandbox_error(e)

    # --- Connect ---

    @_lifecycle_operation
    async def connect(
        self,
        identifier: str | None = None,
        *,
        proxy_url: str | None = None,
        sandbox_id: str | None = None,
        routing_hint: str | None = None,
        request_timeout: float | None = None,
        _routing_info: object | None = None,
    ) -> "AsyncSandbox":
        """Connect to a running sandbox for process and file operations.

        When ``proxy_url`` is omitted, the client resolves the sandbox and
        uses the server-returned ``sandbox_url``. ``proxy_url`` and
        ``TENSORLAKE_SANDBOX_PROXY_URL`` are explicit overrides.
        """
        from .async_sandbox import AsyncSandbox

        sandbox_identifier = _resolve_sandbox_identifier(
            identifier, sandbox_id, parameter_name="identifier"
        )
        info: Traced[SandboxInfo] | None = None
        routing_info = _routing_info
        cached_info: SandboxInfo | None = None
        proxy_sandbox_id = sandbox_identifier
        explicit_proxy_url = (
            proxy_url if proxy_url is not None else _explicit_proxy_url_override()
        )
        selected_proxy_url = explicit_proxy_url
        if routing_info is None and proxy_url is None:
            info = await self.get(sandbox_identifier)
            routing_info = info.value
            cached_info = info.value
            if info.status == SandboxStatus.PENDING:
                # The sandbox is queued for capacity. Wait for it here rather
                # than failing: readiness is a property of the sandbox, not
                # of the create call that requested it.
                budget = (
                    request_timeout
                    if request_timeout is not None
                    else self._request_timeout
                )
                observed = await self._wait_for_sandbox(
                    info.sandbox_id, budget, DEFAULT_WAIT_POLL_INTERVAL_SEC
                )
                if observed.status == SandboxStatus.PENDING:
                    raise SandboxPending(
                        observed.sandbox_id,
                        pending_reason=observed.pending_reason,
                        timeout=budget,
                    )
                if observed.status in (SandboxStatus.TERMINATED, SandboxStatus.FAILED):
                    raise _startup_failure(
                        observed.sandbox_id,
                        observed.status,
                        error_details=observed.error_details,
                        termination_reason=observed.termination_reason,
                    )
                routing_info = observed.value
                cached_info = observed.value
        if routing_info is not None:
            proxy_sandbox_id = routing_info.sandbox_id
            routing_hint = routing_hint or routing_info.routing_hint
            if isinstance(routing_info, SandboxInfo):
                cached_info = routing_info
            if not routing_info.sandbox_url and not explicit_proxy_url:
                # A sandbox that is not Running yet has no sandbox_url, so
                # a proxy-backed handle cannot be built for it.
                raise SandboxNotRoutableError(
                    proxy_sandbox_id,
                    getattr(routing_info, "status", None),
                )
            selected_proxy_url = self._rust_client.select_sandbox_proxy_url(
                sandbox_id=proxy_sandbox_id,
                sandbox_url=routing_info.sandbox_url,
                ingress_endpoint=routing_info.ingress_endpoint,
                explicit_proxy_url=explicit_proxy_url,
            )
        if selected_proxy_url is None:
            raise SandboxError(
                "server response did not include sandbox_url; refusing to derive a proxy URL"
            )
        connect_proxy_kwargs = {
            "proxy_url": selected_proxy_url,
            "sandbox_id": proxy_sandbox_id,
            "routing_hint": routing_hint,
        }
        if request_timeout is not None:
            connect_proxy_kwargs["request_timeout_sec"] = request_timeout
        proxy_rust_client = self._rust_client.connect_proxy(**connect_proxy_kwargs)
        sandbox = AsyncSandbox(
            identifier=proxy_sandbox_id,
            proxy_url=selected_proxy_url,
            api_key=self._api_key,
            organization_id=self._organization_id,
            project_id=self._project_id,
            routing_hint=routing_hint,
            request_timeout=request_timeout,
            _proxy_rust_client=proxy_rust_client,
            _explicit_proxy_url=explicit_proxy_url,
        )
        sandbox._lifecycle_client = _fork_lifecycle_client(self)
        if info is not None:
            sandbox._sandbox_id = info.sandbox_id
            sandbox._trace_id = info.trace_id
        if cached_info is not None:
            sandbox._sandbox_id = cached_info.sandbox_id
            sandbox._cached_info = cached_info
        return sandbox

    @_lifecycle_operation
    async def create_and_connect(
        self,
        image: str | None = None,
        cpus: float | None = None,
        memory_mb: int | None = None,
        disk_mb: int | None = None,
        gpus: int | None = None,
        gpu_model: GpuModel | str | None = None,
        timeout_secs: int | None = None,
        entrypoint: list[str] | None = None,
        allow_internet_access: bool = True,
        allow_out: list[str] | None = None,
        deny_out: list[str] | None = None,
        pool_id: str | None = None,
        snapshot_id: str | None = None,
        proxy_url: str | None = None,
        request_timeout: float | None = None,
        startup_timeout: float | None = None,
        name: str | None = None,
        file_systems: list[FileSystemMount] | None = None,
        gpu: GpuRequest | None = None,
        max_pending_secs: int | None = None,
        capabilities: list[SandboxCapability] | None = None,
        cancel_on_timeout: bool = False,
        poll_interval: float = DEFAULT_WAIT_POLL_INTERVAL_SEC,
        auto_resume: bool | None = None,
        *,
        allow_unauthenticated_access: bool | None = None,
        exposed_ports: list[int] | None = None,
        network_membership: NetworkMembership | None = None,
        allow_in: list[str] | None = None,
        deny_in: list[str] | None = None,
    ) -> "AsyncSandbox":
        """Create a sandbox, wait for it to start, and return a connection.

        Async mirror of :meth:`SandboxClient.create_and_connect`:
        a create that waits on the server, which answers as soon as the
        sandbox runs. **When the wait runs out the sandbox is not deleted**;
        ``SandboxPending`` is raised with its id and it keeps its place in the
        queue. Pass
        ``cancel_on_timeout=True`` for the previous delete-then-raise
        behaviour, or ``max_pending_secs`` for a server-side bound.
        """
        if pool_id is not None and (
            network_membership is not None
            or allow_in is not None
            or deny_in is not None
        ):
            raise SandboxError(
                "Network membership and inbound rules cannot be set when claiming a pool sandbox"
            )
        if pool_id is not None and (
            allow_unauthenticated_access is not None or exposed_ports is not None
        ):
            raise SandboxError(
                "allow_unauthenticated_access and exposed_ports cannot be combined "
                "with pool_id: pool claims inherit access settings from the pool."
            )
        wait_timeout = (
            request_timeout
            if request_timeout is not None
            else (
                startup_timeout
                if startup_timeout is not None
                else self._request_timeout
            )
        )
        request_client = self._with_request_timeout(wait_timeout)
        try:
            deadline = asyncio.get_running_loop().time() + wait_timeout

            if pool_id is not None and capabilities is not None:
                raise SandboxError(
                    "capabilities cannot be set when claiming from a pool"
                )
            if pool_id is not None and auto_resume is not None:
                raise SandboxError(
                    "auto_resume cannot be set when claiming from a pool"
                )
            requested_name = None if pool_id is not None else name
            if pool_id is not None:
                result = await request_client.claim(pool_id, file_systems=file_systems)
            else:
                # The server waits on its own state changes and answers as soon
                # as the sandbox runs, fails, or the request timeout (less a
                # response grace) runs out. A timed-out sandbox stays queued.
                result = await request_client._create_and_wait(
                    image=image,
                    cpus=cpus,
                    memory_mb=memory_mb,
                    disk_mb=disk_mb,
                    gpus=gpus,
                    gpu_model=gpu_model,
                    timeout_secs=timeout_secs,
                    entrypoint=entrypoint,
                    allow_internet_access=allow_internet_access,
                    allow_out=allow_out,
                    deny_out=deny_out,
                    allow_in=allow_in,
                    deny_in=deny_in,
                    network_membership=network_membership,
                    snapshot_id=snapshot_id,
                    allow_unauthenticated_access=allow_unauthenticated_access,
                    exposed_ports=exposed_ports,
                    name=name,
                    file_systems=file_systems,
                    gpu=gpu,
                    max_pending_secs=max_pending_secs,
                    capabilities=capabilities,
                    auto_resume=auto_resume,
                )
            if result.status == SandboxStatus.RUNNING:
                sandbox = await request_client.connect(
                    result.sandbox_id,
                    proxy_url=proxy_url,
                    routing_hint=result.routing_hint,
                    request_timeout=wait_timeout,
                    _routing_info=result,
                )
                sandbox._sandbox_id = result.sandbox_id
                sandbox._owns_sandbox = True
                sandbox._trace_id = result.trace_id
                sandbox._cached_info = SandboxInfo.model_construct(
                    sandbox_id=result.sandbox_id,
                    status=result.status,
                    ingress_endpoint=result.ingress_endpoint,
                    sandbox_url=result.sandbox_url,
                    name=result.name or requested_name,
                )
                return sandbox
            if result.status in (
                SandboxStatus.SUSPENDED,
                SandboxStatus.TERMINATED,
                SandboxStatus.FAILED,
            ):
                raise _startup_failure(
                    result.sandbox_id,
                    result.status,
                    error_details=result.error_details,
                    termination_reason=result.termination_reason or result.reason,
                )
            sandbox_id = result.sandbox_id
            trace_id = result.trace_id

            # A `timeout` answer: the sandbox exists and keeps its place in the
            # queue. Poll it with whatever budget is left (a zero budget observes
            # its state once without sleeping).
            remaining = max(0.0, deadline - asyncio.get_running_loop().time())
            observed = await request_client._wait_for_sandbox(
                sandbox_id, remaining, poll_interval
            )
            return await request_client._settle_wait(
                observed,
                budget=wait_timeout,
                proxy_url=proxy_url,
                request_timeout=wait_timeout,
                cancel_on_timeout=cancel_on_timeout,
                requested_name=requested_name,
                owns_sandbox=True,
                trace_id=trace_id,
            )
        finally:
            if request_client is not self:
                await request_client.close()
