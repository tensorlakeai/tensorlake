"""Unit tests for ``Sandbox.get_or_create`` / ``AsyncSandbox.get_or_create``.

These tests mock the ``connect``/``create`` classmethods or use fake Rust
clients, so they run without a server or the compiled cloud SDK.
"""

import json
import unittest
from unittest.mock import AsyncMock, MagicMock, PropertyMock, patch

from tensorlake.sandbox import (
    AsyncSandbox,
    RemoteAPIError,
    Sandbox,
    SandboxError,
    SandboxInfo,
    SandboxNotFoundError,
    SandboxNotRoutableError,
    SandboxStatus,
)
from tests.sandbox.test_client_rust_backend import (
    _FakeRustClient,
    _FakeRustProxyClient,
)
from tests.sandbox.test_client_rust_backend_async import (
    _FakeAsyncRustClient,
    _FakeAsyncRustProxyClient,
)

_NAME = "agent-session-123"


def _make_info(status: SandboxStatus, **overrides) -> SandboxInfo:
    payload = {
        "id": "sbx-uuid-1",
        "namespace": "default",
        "status": status.value,
        "image": "my-agent:v1",
        "resources": {"cpus": 1.0, "memory_mb": 1024, "disk_mb": 1024},
        "name": _NAME,
        "sandbox_url": "https://sbx-uuid-1.sandbox.tensorlake.ai",
        "routing_hint": "hint-running" if status == SandboxStatus.RUNNING else None,
    }
    payload.update(overrides)
    return SandboxInfo.model_validate(payload)


def _sandbox_mock(status: SandboxStatus) -> MagicMock:
    sandbox = MagicMock(spec=Sandbox)
    initial_info = _make_info(status)
    running_info = _make_info(SandboxStatus.RUNNING, routing_hint="hint-after-running")
    sandbox._cached_info = initial_info
    sandbox.info.return_value = initial_info
    sandbox._resume_and_rebind.return_value = running_info
    sandbox._fresh_running_info_for_rebind.return_value = running_info
    sandbox._initial_info = initial_info
    sandbox._running_info = running_info
    return sandbox


def _async_sandbox_mock(status: SandboxStatus) -> MagicMock:
    sandbox = MagicMock(spec=AsyncSandbox)
    initial_info = _make_info(status)
    running_info = _make_info(SandboxStatus.RUNNING, routing_hint="hint-after-running")
    sandbox._cached_info = initial_info
    sandbox.info = AsyncMock(return_value=initial_info)
    sandbox._resume_and_rebind = AsyncMock(return_value=running_info)
    sandbox._fresh_running_info_for_rebind = AsyncMock(return_value=running_info)
    sandbox._initial_info = initial_info
    sandbox._running_info = running_info
    return sandbox


class _CountingProxyClient(_FakeRustProxyClient):
    def health_json(self):
        return "trace-health", '{"healthy": true}'


class _CountingRustClient(_FakeRustClient):
    def __init__(self, payload: dict):
        super().__init__()
        self._payload = payload
        self.get_calls = 0

    def get_sandbox_json(self, sandbox_id):
        self.get_calls += 1
        self.last_get_sandbox_id = sandbox_id
        return "trace-get-sandbox", json.dumps(self._payload)

    def create_sandbox(self, request_json):
        self.create_request_json = request_json
        return (
            "trace-create-sandbox",
            json.dumps(
                {
                    "sandbox_id": "sbx-created",
                    "status": "running",
                    "sandbox_url": "https://sbx-created.sandbox.tensorlake.ai",
                    "routing_hint": "hint-created",
                }
            ),
        )

    def connect_proxy(
        self, *, proxy_url, sandbox_id, routing_hint=None, request_timeout_sec=None
    ):
        super().connect_proxy(
            proxy_url=proxy_url,
            sandbox_id=sandbox_id,
            routing_hint=routing_hint,
            request_timeout_sec=request_timeout_sec,
        )
        return _CountingProxyClient(proxy_url)


class _CountingAsyncProxyClient(_FakeAsyncRustProxyClient):
    async def health_json_async(self):
        return "trace-health", '{"healthy": true}'


class _CountingAsyncRustClient(_FakeAsyncRustClient):
    def __init__(self, payload: dict):
        super().__init__()
        self._payload = payload
        self.get_calls = 0

    async def get_sandbox_json_async(self, *, sandbox_id) -> tuple[str, str]:
        self.get_calls += 1
        self.last_get_sandbox_id = sandbox_id
        return "trace-get-sandbox", json.dumps(self._payload)

    async def create_sandbox_async(self, *, request_json):
        self.create_request_json = request_json
        return (
            "trace-create-sandbox",
            json.dumps(
                {
                    "sandbox_id": "sbx-created",
                    "status": "running",
                    "sandbox_url": "https://sbx-created.sandbox.tensorlake.ai",
                    "routing_hint": "hint-created",
                }
            ),
        )

    def connect_proxy(
        self, *, proxy_url, sandbox_id, routing_hint=None, request_timeout_sec=None
    ):
        super().connect_proxy(
            proxy_url=proxy_url,
            sandbox_id=sandbox_id,
            routing_hint=routing_hint,
            request_timeout_sec=request_timeout_sec,
        )
        return _CountingAsyncProxyClient(proxy_url)


class TestGetOrCreate(unittest.TestCase):
    def test_existing_running_sandbox_is_returned(self):
        existing = _sandbox_mock(SandboxStatus.RUNNING)
        with (
            patch.object(Sandbox, "connect", return_value=existing) as connect,
            patch.object(Sandbox, "create") as create,
        ):
            result = Sandbox.get_or_create(
                _NAME, allow_unauthenticated_access=False, exposed_ports=[]
            )
        self.assertIs(result, existing)
        self.assertEqual(existing._bind_outcome, "attached")
        self.assertIs(existing._bind_info, existing._initial_info)
        self.assertEqual(connect.call_count, 1)
        self.assertEqual(connect.call_args.args, (_NAME,))
        existing.info.assert_not_called()
        create.assert_not_called()
        existing._resume_and_rebind.assert_not_called()

    def test_existing_suspended_sandbox_is_resumed(self):
        existing = _sandbox_mock(SandboxStatus.SUSPENDED)
        with (
            patch.object(Sandbox, "connect", return_value=existing),
            patch.object(Sandbox, "create") as create,
        ):
            result = Sandbox.get_or_create(_NAME)
        self.assertIs(result, existing)
        self.assertEqual(existing._bind_outcome, "resumed")
        self.assertIs(existing._bind_info, existing._running_info)
        existing._resume_and_rebind.assert_called_once_with(timeout=300.0)
        existing.info.assert_not_called()
        create.assert_not_called()

    def test_request_timeout_is_passed_to_resume(self):
        # get_or_create(name, request_timeout=5) must not fall back to
        # resume()'s independent 300-second default.
        existing = _sandbox_mock(SandboxStatus.SUSPENDED)
        with (
            patch.object(Sandbox, "connect", return_value=existing),
            patch.object(Sandbox, "create"),
        ):
            Sandbox.get_or_create(_NAME, request_timeout=17.0)
        existing._resume_and_rebind.assert_called_once_with(timeout=17.0)

    def test_resume_false_skips_resume(self):
        existing = _sandbox_mock(SandboxStatus.SUSPENDED)
        with (
            patch.object(Sandbox, "connect", return_value=existing),
            patch.object(Sandbox, "create"),
        ):
            result = Sandbox.get_or_create(_NAME, resume=False)
        self.assertIs(result, existing)
        # No resume happened, so the outcome is a plain attach even though
        # the sandbox is suspended.
        self.assertEqual(existing._bind_outcome, "attached")
        self.assertIs(existing._bind_info, existing._initial_info)
        self.assertEqual(existing._bind_info.status, SandboxStatus.SUSPENDED)
        existing._resume_and_rebind.assert_not_called()
        existing.info.assert_not_called()

    def test_unverified_connect_handle_missing_sandbox_is_created(self):
        # With an explicit proxy_url, connect skips resolution and returns a
        # handle for a name that may not exist. The 404 then surfaces from
        # info(); get_or_create must treat it as "name is free" and create.
        dead = MagicMock(spec=Sandbox)
        dead._cached_info = None
        dead.info.side_effect = SandboxNotFoundError(_NAME)
        created = _sandbox_mock(SandboxStatus.RUNNING)
        with (
            patch.object(Sandbox, "connect", return_value=dead),
            patch.object(Sandbox, "create", return_value=created) as create,
        ):
            result = Sandbox.get_or_create(_NAME, proxy_url="http://proxy.example.test")
        self.assertIs(result, created)
        self.assertEqual(created._bind_outcome, "created")
        self.assertIsNone(created._bind_info)
        create.assert_called_once()
        self.assertEqual(create.call_args.kwargs["name"], _NAME)
        dead._resume_and_rebind.assert_not_called()

    def test_missing_sandbox_is_created(self):
        created = _sandbox_mock(SandboxStatus.RUNNING)
        with (
            patch.object(
                Sandbox, "connect", side_effect=SandboxNotFoundError(_NAME)
            ) as connect,
            patch.object(Sandbox, "create", return_value=created) as create,
        ):
            result = Sandbox.get_or_create(
                _NAME,
                image="my-agent",
                allow_unauthenticated_access=False,
                exposed_ports=[],
            )
        self.assertIs(result, created)
        self.assertEqual(created._bind_outcome, "created")
        self.assertIsNone(created._bind_info)
        self.assertEqual(connect.call_count, 1)
        create.assert_called_once()
        self.assertEqual(create.call_args.kwargs["name"], _NAME)
        self.assertEqual(create.call_args.kwargs["image"], "my-agent")
        self.assertIs(create.call_args.kwargs["allow_unauthenticated_access"], False)
        self.assertEqual(create.call_args.kwargs["exposed_ports"], [])
        # A fresh create is already running; no info/resume round-trip.
        created.info.assert_not_called()
        created._resume_and_rebind.assert_not_called()

    def test_lost_create_race_attaches_to_winner(self):
        winner = _sandbox_mock(SandboxStatus.RUNNING)
        with (
            patch.object(
                Sandbox,
                "connect",
                side_effect=[SandboxNotFoundError(_NAME), winner],
            ) as connect,
            patch.object(
                Sandbox,
                "create",
                side_effect=RemoteAPIError(409, "name is currently claimed"),
            ) as create,
            patch("tensorlake.sandbox.sandbox.time.sleep") as sleep,
        ):
            result = Sandbox.get_or_create(_NAME)
        self.assertIs(result, winner)
        self.assertEqual(winner._bind_outcome, "attached")
        self.assertIs(winner._bind_info, winner._initial_info)
        self.assertEqual(connect.call_count, 2)
        self.assertEqual(create.call_count, 1)
        self.assertEqual(sleep.call_count, 1)

    def test_lost_race_winner_suspended_is_resumed(self):
        winner = _sandbox_mock(SandboxStatus.SUSPENDED)
        with (
            patch.object(
                Sandbox,
                "connect",
                side_effect=[SandboxNotFoundError(_NAME), winner],
            ),
            patch.object(
                Sandbox,
                "create",
                side_effect=RemoteAPIError(409, "name is currently claimed"),
            ),
            patch("tensorlake.sandbox.sandbox.time.sleep"),
        ):
            result = Sandbox.get_or_create(_NAME)
        self.assertIs(result, winner)
        self.assertEqual(winner._bind_outcome, "resumed")
        self.assertIs(winner._bind_info, winner._running_info)
        winner._resume_and_rebind.assert_called_once_with(timeout=300.0)

    def test_suspending_sandbox_settles_before_resume(self):
        # The server rejects resume while a suspend is still in progress,
        # so get_or_create must wait until the sandbox is Suspended before
        # it calls resume.
        winner = _sandbox_mock(SandboxStatus.SUSPENDING)
        # The wait loop polls the status property from the server.
        type(winner).status = PropertyMock(
            side_effect=[
                SandboxStatus.SUSPENDING,
                SandboxStatus.SUSPENDING,
                SandboxStatus.SUSPENDED,
            ]
        )
        with (
            patch.object(Sandbox, "connect", return_value=winner),
            patch.object(Sandbox, "create") as create,
            patch("tensorlake.sandbox.sandbox.time.sleep"),
        ):
            result = Sandbox.get_or_create(_NAME)
        self.assertIs(result, winner)
        self.assertEqual(winner._bind_outcome, "resumed")
        self.assertIs(winner._bind_info, winner._running_info)
        winner._resume_and_rebind.assert_called_once_with(timeout=300.0)
        create.assert_not_called()

    def test_suspending_sandbox_resumed_elsewhere_refreshes_routing(self):
        # Another caller resumes the sandbox while this one waits for the
        # suspend to settle: skip resume and refresh proxy routing instead.
        winner = _sandbox_mock(SandboxStatus.SUSPENDING)
        type(winner).status = PropertyMock(
            side_effect=[
                SandboxStatus.SUSPENDING,
                SandboxStatus.RUNNING,
            ]
        )
        running_info = _make_info(SandboxStatus.RUNNING, routing_hint="hint-elsewhere")
        winner._fresh_running_info_for_rebind.return_value = running_info
        with (
            patch.object(Sandbox, "connect", return_value=winner),
            patch.object(Sandbox, "create"),
            patch("tensorlake.sandbox.sandbox.time.sleep"),
        ):
            result = Sandbox.get_or_create(_NAME)
        self.assertIs(result, winner)
        # The sandbox was suspended when found and is running on return; the
        # outcome describes what happened to the sandbox, not who sent the
        # resume request.
        self.assertEqual(winner._bind_outcome, "resumed")
        self.assertIs(winner._bind_info, running_info)
        winner._resume_and_rebind.assert_not_called()
        winner._fresh_running_info_for_rebind.assert_called_once()
        winner._rebind_proxy.assert_called_once_with(running_info)

    def test_suspending_sandbox_terminates_then_name_is_recreated(self):
        # The sandbox dies while suspending: the name may be free again, so
        # the loop must retry and create.
        dying = _sandbox_mock(SandboxStatus.SUSPENDING)
        type(dying).status = PropertyMock(
            side_effect=[
                SandboxStatus.SUSPENDING,
                SandboxStatus.TERMINATED,
            ]
        )
        created = _sandbox_mock(SandboxStatus.RUNNING)
        with (
            patch.object(
                Sandbox,
                "connect",
                side_effect=[dying, SandboxNotFoundError(_NAME)],
            ),
            patch.object(Sandbox, "create", return_value=created) as create,
            patch("tensorlake.sandbox.sandbox.time.sleep"),
        ):
            result = Sandbox.get_or_create(_NAME)
        self.assertIs(result, created)
        self.assertEqual(created._bind_outcome, "created")
        self.assertIsNone(created._bind_info)
        dying._resume_and_rebind.assert_not_called()
        create.assert_called_once()
        self.assertEqual(create.call_args.kwargs["name"], _NAME)

    def test_pending_sandbox_is_waited_on(self):
        # Another caller claimed the name but its create is still starting:
        # get_or_create must block until Running and refresh proxy routing
        # instead of returning an unusable pending handle.
        pending = _sandbox_mock(SandboxStatus.PENDING)
        running_info = _make_info(SandboxStatus.RUNNING, routing_hint="hint-pending")
        pending._fresh_running_info_for_rebind.return_value = running_info
        with (
            patch.object(Sandbox, "connect", return_value=pending),
            patch.object(Sandbox, "create") as create,
        ):
            result = Sandbox.get_or_create(_NAME)
        self.assertIs(result, pending)
        self.assertEqual(pending._bind_outcome, "attached")
        self.assertIs(pending._bind_info, running_info)
        create.assert_not_called()
        pending._fresh_running_info_for_rebind.assert_called_once()
        pending._rebind_proxy.assert_called_once_with(running_info)
        pending._resume_and_rebind.assert_not_called()

    def test_unroutable_pending_winner_is_waited_on(self):
        # The name's sandbox is still starting and has no sandbox_url, so
        # connect cannot build a proxy-backed handle. get_or_create must
        # poll until connect succeeds instead of leaking the routing error.
        running = _sandbox_mock(SandboxStatus.RUNNING)
        with (
            patch.object(
                Sandbox,
                "connect",
                side_effect=[
                    SandboxNotRoutableError("sb-1", SandboxStatus.PENDING),
                    running,
                ],
            ) as connect,
            patch.object(Sandbox, "create") as create,
            patch("tensorlake.sandbox.sandbox.time.sleep"),
        ):
            result = Sandbox.get_or_create(_NAME)
        self.assertIs(result, running)
        self.assertEqual(running._bind_outcome, "attached")
        self.assertIs(running._bind_info, running._initial_info)
        self.assertEqual(connect.call_count, 2)
        create.assert_not_called()
        running._resume_and_rebind.assert_not_called()

    def test_unroutable_winner_terminates_then_name_is_recreated(self):
        # The starting sandbox terminates before it becomes routable: the
        # name may be free again, so the loop must retry and create.
        created = _sandbox_mock(SandboxStatus.RUNNING)
        with (
            patch.object(
                Sandbox,
                "connect",
                side_effect=[
                    SandboxNotRoutableError("sb-1", SandboxStatus.PENDING),
                    SandboxNotRoutableError("sb-1", SandboxStatus.TERMINATED),
                    SandboxNotFoundError(_NAME),
                ],
            ),
            patch.object(Sandbox, "create", return_value=created) as create,
            patch("tensorlake.sandbox.sandbox.time.sleep"),
        ):
            result = Sandbox.get_or_create(_NAME)
        self.assertIs(result, created)
        create.assert_called_once()
        self.assertEqual(create.call_args.kwargs["name"], _NAME)

    def test_never_routable_winner_times_out(self):
        with (
            patch.object(
                Sandbox,
                "connect",
                side_effect=SandboxNotRoutableError("sb-1", SandboxStatus.PENDING),
            ),
            patch.object(Sandbox, "create") as create,
            patch("tensorlake.sandbox.sandbox.time.sleep"),
        ):
            with self.assertRaises(SandboxError) as ctx:
                Sandbox.get_or_create(_NAME, request_timeout=0.01)
        self.assertIn("connectable", str(ctx.exception))
        create.assert_not_called()

    def test_non_409_create_error_is_raised(self):
        with (
            patch.object(Sandbox, "connect", side_effect=SandboxNotFoundError(_NAME)),
            patch.object(
                Sandbox,
                "create",
                side_effect=RemoteAPIError(400, "Image 'nope' is not registered"),
            ),
        ):
            with self.assertRaises(RemoteAPIError) as ctx:
                Sandbox.get_or_create(_NAME, image="nope")
        self.assertEqual(ctx.exception.status_code, 400)

    def test_gives_up_when_name_stays_unattachable(self):
        # Every connect says "not found", every create says "name claimed":
        # the previous holder is stuck terminating. The loop must end with
        # a SandboxError instead of spinning forever.
        conflict = RemoteAPIError(409, "name is currently claimed")
        with (
            patch.object(
                Sandbox, "connect", side_effect=SandboxNotFoundError(_NAME)
            ) as connect,
            patch.object(Sandbox, "create", side_effect=conflict) as create,
            patch("tensorlake.sandbox.sandbox.time.sleep"),
        ):
            with self.assertRaises(SandboxError) as ctx:
                Sandbox.get_or_create(_NAME)
        self.assertIn(_NAME, str(ctx.exception))
        self.assertIs(ctx.exception.__cause__, conflict)
        self.assertEqual(connect.call_count, create.call_count)
        self.assertGreater(connect.call_count, 1)

    def test_pool_id_is_rejected(self):
        # A pool claim cannot carry a name on the wire, so a claimed sandbox
        # would be unnamed and every later get_or_create would claim another
        # one. The parameter must not exist.
        with (
            patch.object(Sandbox, "connect") as connect,
            patch.object(Sandbox, "create") as create,
        ):
            with self.assertRaises(TypeError):
                Sandbox.get_or_create(_NAME, pool_id="pool-1")
        connect.assert_not_called()
        create.assert_not_called()

    def test_connection_kwargs_are_forwarded(self):
        existing = _sandbox_mock(SandboxStatus.RUNNING)
        with patch.object(Sandbox, "connect", return_value=existing) as connect:
            Sandbox.get_or_create(
                _NAME,
                api_url="https://api.example.test",
                namespace="ns-1",
                request_timeout=17.0,
            )
        kwargs = connect.call_args.kwargs
        self.assertEqual(kwargs["api_url"], "https://api.example.test")
        self.assertEqual(kwargs["namespace"], "ns-1")
        self.assertEqual(kwargs["request_timeout"], 17.0)

    def test_running_sandbox_uses_one_get_across_bind_info_and_proxy_op(self):
        fake = _CountingRustClient(
            {
                "id": "sbx-1",
                "name": _NAME,
                "namespace": "default",
                "status": "running",
                "image": "agent:v2",
                "resources": {"cpus": 1.0, "memory_mb": 512, "disk_mb": 1024},
                "sandbox_url": "https://sbx-1.sandbox.tensorlake.ai",
                "routing_hint": "hint-running",
            }
        )
        with (
            patch("tensorlake.sandbox.client._RUST_SANDBOX_CLIENT_AVAILABLE", True),
            patch(
                "tensorlake.sandbox.client.RustCloudSandboxClient", return_value=fake
            ),
        ):
            sandbox = Sandbox.get_or_create(
                _NAME, api_url="http://localhost:8900", api_key="k"
            )
            image = sandbox.bind_info.image if sandbox.bind_info else None
            health = sandbox.health()
            sandbox.close()
        self.assertEqual(sandbox.bind_outcome, "attached")
        self.assertEqual(image, "agent:v2")
        self.assertEqual(sandbox.bind_info.status, SandboxStatus.RUNNING)
        self.assertTrue(health.healthy)
        self.assertEqual(fake.get_calls, 1)
        self.assertEqual(len(fake.connect_proxy_calls), 1)
        self.assertEqual(fake.connect_proxy_calls[0]["routing_hint"], "hint-running")

    def test_suspended_resume_false_uses_one_get_across_bind_info_and_proxy_op(self):
        fake = _CountingRustClient(
            {
                "id": "sbx-2",
                "name": _NAME,
                "namespace": "default",
                "status": "suspended",
                "image": "agent:v1",
                "resources": {"cpus": 1.0, "memory_mb": 512, "disk_mb": 1024},
                "sandbox_url": "https://sbx-2.sandbox.tensorlake.ai",
            }
        )
        with (
            patch("tensorlake.sandbox.client._RUST_SANDBOX_CLIENT_AVAILABLE", True),
            patch(
                "tensorlake.sandbox.client.RustCloudSandboxClient", return_value=fake
            ),
        ):
            sandbox = Sandbox.get_or_create(
                _NAME, resume=False, api_url="http://localhost:8900", api_key="k"
            )
            status = sandbox.bind_info.status if sandbox.bind_info else None
            health = sandbox.health()
            sandbox.close()
        self.assertEqual(sandbox.bind_outcome, "attached")
        self.assertEqual(status, SandboxStatus.SUSPENDED)
        self.assertTrue(health.healthy)
        self.assertEqual(fake.get_calls, 1)
        self.assertEqual(len(fake.connect_proxy_calls), 1)
        self.assertIsNone(fake.connect_proxy_calls[0]["routing_hint"])

    def test_explicit_proxy_url_fetches_info_once_and_keeps_caller_proxy(self):
        fake = _CountingRustClient(
            {
                "id": "sbx-3",
                "name": _NAME,
                "namespace": "default",
                "status": "running",
                "image": "agent:v2",
                "resources": {"cpus": 1.0, "memory_mb": 512, "disk_mb": 1024},
                "sandbox_url": "https://server.sandbox.tensorlake.ai",
            }
        )
        with (
            patch("tensorlake.sandbox.client._RUST_SANDBOX_CLIENT_AVAILABLE", True),
            patch(
                "tensorlake.sandbox.client.RustCloudSandboxClient", return_value=fake
            ),
        ):
            sandbox = Sandbox.get_or_create(
                _NAME,
                proxy_url="https://caller-proxy.example.com",
                api_url="http://localhost:8900",
                api_key="k",
            )
            sandbox.health()
            sandbox.close()
        self.assertEqual(sandbox.bind_outcome, "attached")
        self.assertEqual(sandbox.bind_info.sandbox_id, "sbx-3")
        self.assertEqual(fake.get_calls, 1)
        self.assertEqual(len(fake.connect_proxy_calls), 1)
        self.assertEqual(
            fake.connect_proxy_calls[0]["proxy_url"],
            "https://caller-proxy.example.com",
        )

    def test_connect_and_create_leave_bind_info_none(self):
        fake = _CountingRustClient(
            {
                "id": "sbx-1",
                "name": _NAME,
                "namespace": "default",
                "status": "running",
                "resources": {"cpus": 1.0, "memory_mb": 512, "disk_mb": 1024},
                "sandbox_url": "https://sbx-1.sandbox.tensorlake.ai",
            }
        )
        with (
            patch("tensorlake.sandbox.client._RUST_SANDBOX_CLIENT_AVAILABLE", True),
            patch(
                "tensorlake.sandbox.client.RustCloudSandboxClient", return_value=fake
            ),
        ):
            connected = Sandbox.connect(
                _NAME, api_url="http://localhost:8900", api_key="k"
            )
            created = Sandbox.create(api_url="http://localhost:8900", api_key="k")
            connected.close()
            created.close()
        self.assertIsNone(connected.bind_outcome)
        self.assertIsNone(connected.bind_info)
        self.assertIsNone(created.bind_outcome)
        self.assertIsNone(created.bind_info)


class TestAsyncGetOrCreate(unittest.IsolatedAsyncioTestCase):
    async def test_existing_running_sandbox_is_returned(self):
        existing = _async_sandbox_mock(SandboxStatus.RUNNING)
        with (
            patch.object(
                AsyncSandbox, "connect", AsyncMock(return_value=existing)
            ) as connect,
            patch.object(AsyncSandbox, "create", AsyncMock()) as create,
        ):
            result = await AsyncSandbox.get_or_create(_NAME)
        self.assertIs(result, existing)
        self.assertEqual(existing._bind_outcome, "attached")
        self.assertIs(existing._bind_info, existing._initial_info)
        self.assertEqual(connect.await_count, 1)
        existing.info.assert_not_awaited()
        existing._resume_and_rebind.assert_not_awaited()
        create.assert_not_awaited()

    async def test_resume_false_skips_resume(self):
        existing = _async_sandbox_mock(SandboxStatus.SUSPENDED)
        with (
            patch.object(AsyncSandbox, "connect", AsyncMock(return_value=existing)),
            patch.object(AsyncSandbox, "create", AsyncMock()),
        ):
            result = await AsyncSandbox.get_or_create(_NAME, resume=False)
        self.assertIs(result, existing)
        self.assertEqual(existing._bind_outcome, "attached")
        self.assertIs(existing._bind_info, existing._initial_info)
        self.assertEqual(existing._bind_info.status, SandboxStatus.SUSPENDED)
        existing.info.assert_not_awaited()
        existing._resume_and_rebind.assert_not_awaited()

    async def test_existing_suspended_sandbox_is_resumed(self):
        existing = _async_sandbox_mock(SandboxStatus.SUSPENDED)
        with (
            patch.object(AsyncSandbox, "connect", AsyncMock(return_value=existing)),
            patch.object(AsyncSandbox, "create", AsyncMock()) as create,
        ):
            result = await AsyncSandbox.get_or_create(
                _NAME, allow_unauthenticated_access=False, exposed_ports=[]
            )
        self.assertIs(result, existing)
        self.assertEqual(existing._bind_outcome, "resumed")
        self.assertIs(existing._bind_info, existing._running_info)
        existing._resume_and_rebind.assert_awaited_once_with(timeout=300.0)
        existing.info.assert_not_awaited()
        create.assert_not_awaited()

    async def test_request_timeout_is_passed_to_resume(self):
        # Async mirror: the configured timeout must reach resume.
        existing = _async_sandbox_mock(SandboxStatus.SUSPENDED)
        with (
            patch.object(AsyncSandbox, "connect", AsyncMock(return_value=existing)),
            patch.object(AsyncSandbox, "create", AsyncMock()),
        ):
            await AsyncSandbox.get_or_create(_NAME, request_timeout=17.0)
        existing._resume_and_rebind.assert_awaited_once_with(timeout=17.0)

    async def test_suspending_sandbox_settles_before_resume(self):
        # Async mirror: wait until the suspend settles before resume.
        existing = _async_sandbox_mock(SandboxStatus.SUSPENDING)
        # The wait loop awaits the status() method from the server.
        existing.status = AsyncMock(
            side_effect=[
                SandboxStatus.SUSPENDING,
                SandboxStatus.SUSPENDING,
                SandboxStatus.SUSPENDED,
            ]
        )
        with (
            patch.object(AsyncSandbox, "connect", AsyncMock(return_value=existing)),
            patch.object(AsyncSandbox, "create", AsyncMock()) as create,
            patch("tensorlake.sandbox.async_sandbox.asyncio.sleep", AsyncMock()),
        ):
            result = await AsyncSandbox.get_or_create(_NAME)
        self.assertIs(result, existing)
        self.assertEqual(existing._bind_outcome, "resumed")
        self.assertIs(existing._bind_info, existing._running_info)
        existing._resume_and_rebind.assert_awaited_once_with(timeout=300.0)
        create.assert_not_awaited()

    async def test_suspending_sandbox_resumed_elsewhere_refreshes_routing(self):
        existing = _async_sandbox_mock(SandboxStatus.SUSPENDING)
        existing.status = AsyncMock(
            side_effect=[
                SandboxStatus.SUSPENDING,
                SandboxStatus.RUNNING,
            ]
        )
        running_info = _make_info(SandboxStatus.RUNNING, routing_hint="hint-elsewhere")
        existing._fresh_running_info_for_rebind = AsyncMock(return_value=running_info)
        with (
            patch.object(AsyncSandbox, "connect", AsyncMock(return_value=existing)),
            patch.object(AsyncSandbox, "create", AsyncMock()),
            patch("tensorlake.sandbox.async_sandbox.asyncio.sleep", AsyncMock()),
        ):
            result = await AsyncSandbox.get_or_create(_NAME)
        self.assertIs(result, existing)
        self.assertEqual(existing._bind_outcome, "resumed")
        self.assertIs(existing._bind_info, running_info)
        existing._resume_and_rebind.assert_not_awaited()
        existing._fresh_running_info_for_rebind.assert_awaited_once()
        existing._rebind_proxy.assert_called_once_with(running_info)

    async def test_missing_sandbox_is_created(self):
        created = _async_sandbox_mock(SandboxStatus.RUNNING)
        with (
            patch.object(
                AsyncSandbox,
                "connect",
                AsyncMock(side_effect=SandboxNotFoundError(_NAME)),
            ),
            patch.object(
                AsyncSandbox, "create", AsyncMock(return_value=created)
            ) as create,
        ):
            result = await AsyncSandbox.get_or_create(
                _NAME,
                image="my-agent",
                allow_unauthenticated_access=False,
                exposed_ports=[],
            )
        self.assertIs(result, created)
        self.assertEqual(created._bind_outcome, "created")
        self.assertIsNone(created._bind_info)
        self.assertEqual(create.await_args.kwargs["name"], _NAME)
        self.assertIs(create.await_args.kwargs["allow_unauthenticated_access"], False)
        self.assertEqual(create.await_args.kwargs["exposed_ports"], [])

    async def test_unverified_connect_handle_missing_sandbox_is_created(self):
        dead = MagicMock(spec=AsyncSandbox)
        dead._cached_info = None
        dead.info = AsyncMock(side_effect=SandboxNotFoundError(_NAME))
        dead._resume_and_rebind = AsyncMock()
        created = _async_sandbox_mock(SandboxStatus.RUNNING)
        with (
            patch.object(AsyncSandbox, "connect", AsyncMock(return_value=dead)),
            patch.object(
                AsyncSandbox, "create", AsyncMock(return_value=created)
            ) as create,
        ):
            result = await AsyncSandbox.get_or_create(
                _NAME, proxy_url="http://proxy.example.test"
            )
        self.assertIs(result, created)
        self.assertEqual(created._bind_outcome, "created")
        self.assertIsNone(created._bind_info)
        self.assertEqual(create.await_args.kwargs["name"], _NAME)
        dead._resume_and_rebind.assert_not_awaited()

    async def test_pending_sandbox_is_waited_on(self):
        pending = _async_sandbox_mock(SandboxStatus.PENDING)
        running_info = _make_info(SandboxStatus.RUNNING, routing_hint="hint-pending")
        pending._fresh_running_info_for_rebind = AsyncMock(return_value=running_info)
        with (
            patch.object(AsyncSandbox, "connect", AsyncMock(return_value=pending)),
            patch.object(AsyncSandbox, "create", AsyncMock()) as create,
        ):
            result = await AsyncSandbox.get_or_create(_NAME)
        self.assertIs(result, pending)
        self.assertEqual(pending._bind_outcome, "attached")
        self.assertIs(pending._bind_info, running_info)
        create.assert_not_awaited()
        pending._fresh_running_info_for_rebind.assert_awaited_once()
        pending._rebind_proxy.assert_called_once_with(running_info)
        pending._resume_and_rebind.assert_not_awaited()

    async def test_unroutable_pending_winner_is_waited_on(self):
        running = _async_sandbox_mock(SandboxStatus.RUNNING)
        with (
            patch.object(
                AsyncSandbox,
                "connect",
                AsyncMock(
                    side_effect=[
                        SandboxNotRoutableError("sb-1", SandboxStatus.PENDING),
                        running,
                    ]
                ),
            ) as connect,
            patch.object(AsyncSandbox, "create", AsyncMock()) as create,
            patch("tensorlake.sandbox.async_sandbox.asyncio.sleep", AsyncMock()),
        ):
            result = await AsyncSandbox.get_or_create(_NAME)
        self.assertIs(result, running)
        self.assertEqual(running._bind_outcome, "attached")
        self.assertIs(running._bind_info, running._initial_info)
        self.assertEqual(connect.await_count, 2)
        create.assert_not_awaited()
        running._resume_and_rebind.assert_not_awaited()

    async def test_unroutable_winner_terminates_then_name_is_recreated(self):
        created = _async_sandbox_mock(SandboxStatus.RUNNING)
        with (
            patch.object(
                AsyncSandbox,
                "connect",
                AsyncMock(
                    side_effect=[
                        SandboxNotRoutableError("sb-1", SandboxStatus.PENDING),
                        SandboxNotRoutableError("sb-1", SandboxStatus.TERMINATED),
                        SandboxNotFoundError(_NAME),
                    ]
                ),
            ),
            patch.object(
                AsyncSandbox, "create", AsyncMock(return_value=created)
            ) as create,
            patch("tensorlake.sandbox.async_sandbox.asyncio.sleep", AsyncMock()),
        ):
            result = await AsyncSandbox.get_or_create(_NAME)
        self.assertIs(result, created)
        self.assertEqual(create.await_args.kwargs["name"], _NAME)

    async def test_never_routable_winner_times_out(self):
        with (
            patch.object(
                AsyncSandbox,
                "connect",
                AsyncMock(
                    side_effect=SandboxNotRoutableError("sb-1", SandboxStatus.PENDING)
                ),
            ),
            patch.object(AsyncSandbox, "create", AsyncMock()) as create,
            patch("tensorlake.sandbox.async_sandbox.asyncio.sleep", AsyncMock()),
        ):
            with self.assertRaises(SandboxError) as ctx:
                await AsyncSandbox.get_or_create(_NAME, request_timeout=0.01)
        self.assertIn("connectable", str(ctx.exception))
        create.assert_not_awaited()

    async def test_pool_id_is_rejected(self):
        with (
            patch.object(AsyncSandbox, "connect", AsyncMock()) as connect,
            patch.object(AsyncSandbox, "create", AsyncMock()) as create,
        ):
            with self.assertRaises(TypeError):
                await AsyncSandbox.get_or_create(_NAME, pool_id="pool-1")
        connect.assert_not_awaited()
        create.assert_not_awaited()

    async def test_lost_create_race_attaches_to_winner(self):
        winner = _async_sandbox_mock(SandboxStatus.RUNNING)
        with (
            patch.object(
                AsyncSandbox,
                "connect",
                AsyncMock(side_effect=[SandboxNotFoundError(_NAME), winner]),
            ) as connect,
            patch.object(
                AsyncSandbox,
                "create",
                AsyncMock(side_effect=RemoteAPIError(409, "name is currently claimed")),
            ),
            patch(
                "tensorlake.sandbox.async_sandbox.asyncio.sleep", AsyncMock()
            ) as sleep,
        ):
            result = await AsyncSandbox.get_or_create(_NAME)
        self.assertIs(result, winner)
        self.assertEqual(winner._bind_outcome, "attached")
        self.assertIs(winner._bind_info, winner._initial_info)
        self.assertEqual(connect.await_count, 2)
        self.assertEqual(sleep.await_count, 1)

    async def test_running_sandbox_uses_one_get_across_bind_info_and_proxy_op(self):
        fake = _CountingAsyncRustClient(
            {
                "id": "sbx-1",
                "name": _NAME,
                "namespace": "default",
                "status": "running",
                "image": "agent:v2",
                "resources": {"cpus": 1.0, "memory_mb": 512, "disk_mb": 1024},
                "sandbox_url": "https://sbx-1.sandbox.tensorlake.ai",
                "routing_hint": "hint-running",
            }
        )
        with (
            patch(
                "tensorlake.sandbox.async_client._RUST_SANDBOX_CLIENT_AVAILABLE", True
            ),
            patch(
                "tensorlake.sandbox.async_client.RustCloudSandboxClient",
                return_value=fake,
            ),
        ):
            sandbox = await AsyncSandbox.get_or_create(
                _NAME, api_url="http://localhost:8900", api_key="k"
            )
            image = sandbox.bind_info.image if sandbox.bind_info else None
            health = await sandbox.health()
            sandbox.close()
        self.assertEqual(sandbox.bind_outcome, "attached")
        self.assertEqual(image, "agent:v2")
        self.assertEqual(sandbox.bind_info.status, SandboxStatus.RUNNING)
        self.assertTrue(health.healthy)
        self.assertEqual(fake.get_calls, 1)
        self.assertEqual(len(fake.connect_proxy_calls), 1)
        self.assertEqual(fake.connect_proxy_calls[0]["routing_hint"], "hint-running")

    async def test_suspended_resume_false_uses_one_get_across_bind_info_and_proxy_op(
        self,
    ):
        fake = _CountingAsyncRustClient(
            {
                "id": "sbx-2",
                "name": _NAME,
                "namespace": "default",
                "status": "suspended",
                "image": "agent:v1",
                "resources": {"cpus": 1.0, "memory_mb": 512, "disk_mb": 1024},
                "sandbox_url": "https://sbx-2.sandbox.tensorlake.ai",
            }
        )
        with (
            patch(
                "tensorlake.sandbox.async_client._RUST_SANDBOX_CLIENT_AVAILABLE", True
            ),
            patch(
                "tensorlake.sandbox.async_client.RustCloudSandboxClient",
                return_value=fake,
            ),
        ):
            sandbox = await AsyncSandbox.get_or_create(
                _NAME, resume=False, api_url="http://localhost:8900", api_key="k"
            )
            status = sandbox.bind_info.status if sandbox.bind_info else None
            health = await sandbox.health()
            sandbox.close()
        self.assertEqual(sandbox.bind_outcome, "attached")
        self.assertEqual(status, SandboxStatus.SUSPENDED)
        self.assertTrue(health.healthy)
        self.assertEqual(fake.get_calls, 1)
        self.assertEqual(len(fake.connect_proxy_calls), 1)
        self.assertIsNone(fake.connect_proxy_calls[0]["routing_hint"])

    async def test_explicit_proxy_url_fetches_info_once_and_keeps_caller_proxy(self):
        fake = _CountingAsyncRustClient(
            {
                "id": "sbx-3",
                "name": _NAME,
                "namespace": "default",
                "status": "running",
                "image": "agent:v2",
                "resources": {"cpus": 1.0, "memory_mb": 512, "disk_mb": 1024},
                "sandbox_url": "https://server.sandbox.tensorlake.ai",
            }
        )
        with (
            patch(
                "tensorlake.sandbox.async_client._RUST_SANDBOX_CLIENT_AVAILABLE", True
            ),
            patch(
                "tensorlake.sandbox.async_client.RustCloudSandboxClient",
                return_value=fake,
            ),
        ):
            sandbox = await AsyncSandbox.get_or_create(
                _NAME,
                proxy_url="https://caller-proxy.example.com",
                api_url="http://localhost:8900",
                api_key="k",
            )
            await sandbox.health()
            sandbox.close()
        self.assertEqual(sandbox.bind_outcome, "attached")
        self.assertEqual(sandbox.bind_info.sandbox_id, "sbx-3")
        self.assertEqual(fake.get_calls, 1)
        self.assertEqual(len(fake.connect_proxy_calls), 1)
        self.assertEqual(
            fake.connect_proxy_calls[0]["proxy_url"],
            "https://caller-proxy.example.com",
        )

    async def test_connect_and_create_leave_bind_info_none(self):
        fake = _CountingAsyncRustClient(
            {
                "id": "sbx-1",
                "name": _NAME,
                "namespace": "default",
                "status": "running",
                "resources": {"cpus": 1.0, "memory_mb": 512, "disk_mb": 1024},
                "sandbox_url": "https://sbx-1.sandbox.tensorlake.ai",
            }
        )
        with (
            patch(
                "tensorlake.sandbox.async_client._RUST_SANDBOX_CLIENT_AVAILABLE", True
            ),
            patch(
                "tensorlake.sandbox.async_client.RustCloudSandboxClient",
                return_value=fake,
            ),
        ):
            connected = await AsyncSandbox.connect(
                _NAME, api_url="http://localhost:8900", api_key="k"
            )
            created = await AsyncSandbox.create(
                api_url="http://localhost:8900", api_key="k"
            )
            connected.close()
            created.close()
        self.assertIsNone(connected.bind_outcome)
        self.assertIsNone(connected.bind_info)
        self.assertIsNone(created.bind_outcome)
        self.assertIsNone(created.bind_info)


if __name__ == "__main__":
    unittest.main()
