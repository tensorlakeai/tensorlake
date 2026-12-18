import asyncio
import json
import unittest
from functools import partial
from unittest.mock import patch

from tensorlake.sandbox import (
    CLEAR_NETWORK_POLICY,
    AsyncPendingSandbox,
    AsyncSandbox,
    NetworkConfig,
    PoolInUseError,
    SandboxNotFoundError,
    SandboxNotRoutableError,
    SandboxPending,
    SandboxStatus,
    SnapshotStatus,
    SnapshotType,
    SnapshotWaitCondition,
    _defaults,
)
from tensorlake.sandbox.async_client import AsyncSandboxClient
from tensorlake.sandbox.exceptions import RemoteAPIError, SandboxError


def _pending_from_create(create_json: str) -> str:
    payload = json.loads(create_json)
    payload["state"] = payload.pop("status", "pending")
    return json.dumps(payload)


async def _emulate_wait(fake, sandbox_id: str, *, max_polls: int = 5) -> str:
    """Emulate the Rust polling loop in an async fake; see the sync module."""
    last = None
    for _ in range(max_polls):
        _, info_json = await fake.get_sandbox_json_async(sandbox_id=sandbox_id)
        last = info_json
        if json.loads(info_json).get("status", "pending") != "pending":
            return info_json
    return last


class _FakeAsyncRustProxyClient:
    def __init__(self, base_url: str):
        self._base_url = base_url

    def base_url(self):
        return self._base_url

    def close(self):
        pass


class _FakeAsyncRustClient:
    def __init__(self):
        self.create_request_json: str = ""
        self.update_request_json: str = ""
        self.last_get_sandbox_id: str = ""
        self.create_snapshot_calls: list[tuple[str, str | None]] = []
        self.copy_calls: list[tuple[str, int]] = []
        self.suspend_calls: list[str] = []
        self.resume_calls: list[str] = []
        self.connect_proxy_calls: list[dict] = []
        self.wait_calls: list[dict] = []
        self.delete_calls: list[str] = []
        # Whether a waiting suspend or resume answers that it completed.
        self.lifecycle_settled = True

    def __copy__(self):
        # This spy has no close state. Copies record calls on the same backend.
        return self

    def close(self):
        return None

    async def create_sandbox_and_wait_async(self, *, request_json):
        return await self.create_sandbox_async(request_json=request_json)

    async def create_sandbox_no_wait_async(self, *, request_json):
        trace_id, response_json = await self.create_sandbox_async(
            request_json=request_json
        )
        return trace_id, _pending_from_create(response_json)

    async def wait_for_sandbox_async(
        self, *, sandbox_id, timeout_sec, poll_interval_sec=None
    ):
        self.wait_calls.append(
            {
                "sandbox_id": sandbox_id,
                "timeout_sec": timeout_sec,
                "poll_interval_sec": poll_interval_sec,
            }
        )
        return "trace-wait", await _emulate_wait(self, sandbox_id)

    async def delete_sandbox_async(self, *, sandbox_id):
        self.delete_calls.append(sandbox_id)
        return "trace-delete"

    def connect_proxy(
        self, *, proxy_url, sandbox_id, routing_hint=None, request_timeout_sec=None
    ):
        call = {
            "proxy_url": proxy_url,
            "sandbox_id": sandbox_id,
            "routing_hint": routing_hint,
        }
        if request_timeout_sec is not None:
            call["request_timeout_sec"] = request_timeout_sec
        self.connect_proxy_calls.append(call)
        return _FakeAsyncRustProxyClient(proxy_url)

    def select_sandbox_proxy_url(
        self,
        *,
        sandbox_id,
        sandbox_url=None,
        ingress_endpoint=None,
        explicit_proxy_url=None,
    ):
        if sandbox_url:
            return sandbox_url
        if explicit_proxy_url:
            return explicit_proxy_url
        raise RuntimeError(
            "server response did not include sandbox_url; refusing to derive a proxy URL"
        )

    async def suspend_sandbox_async(self, *, sandbox_id):
        self.suspend_calls.append(sandbox_id)
        return "trace-suspend"

    async def resume_sandbox_async(self, *, sandbox_id):
        self.resume_calls.append(sandbox_id)
        return "trace-resume"

    async def suspend_sandbox_and_wait_async(self, *, sandbox_id, wait_sec):
        self.suspend_calls.append(sandbox_id)
        return "trace-suspend", self.lifecycle_settled

    async def resume_sandbox_and_wait_async(self, *, sandbox_id, wait_sec):
        self.resume_calls.append(sandbox_id)
        return "trace-resume", self.lifecycle_settled

    async def create_snapshot_async(self, *, sandbox_id, snapshot_type=None):
        self.create_snapshot_calls.append((sandbox_id, snapshot_type))
        return (
            "trace-create",
            '{"snapshot_id":"snap-1","status":"in_progress"}',
        )

    async def get_snapshot_json_async(self, *, snapshot_id):
        return (
            "trace-get",
            '{"id":"snap-1","namespace":"default","sandbox_id":"sbx-1",'
            '"base_image":"python:3.12","status":"completed",'
            '"snapshot_type":"filesystem",'
            '"snapshot_uri":"s3://snap-1.tar.zst"}',
        )

    async def create_sandbox_async(self, *, request_json):
        self.create_request_json = request_json
        return (
            "trace-create-sandbox",
            '{"sandbox_id":"sbx-1","status":"pending"}',
        )

    async def copy_sandbox_async(self, *, sandbox_id, times):
        self.copy_calls.append((sandbox_id, times))
        return (
            "trace-copy-sandbox",
            json.dumps(
                {
                    "source_sandbox_id": sandbox_id,
                    "sandboxes": [
                        {"sandbox_id": "copy-1", "status": "running"},
                        {
                            "sandbox_id": "copy-2",
                            "status": "failed",
                            "reason": "ConfigurationError",
                            "error_details": "Cannot mount /tools: conflicting registration",
                        },
                    ],
                }
            ),
        )

    async def list_sandboxes_json_async(self):
        return (
            "trace-list-sandboxes",
            """
{
  "sandboxes": [
    {
      "id": "sbx-1",
      "namespace": "default",
      "status": "running",
      "resources": {
        "cpus": 1.0,
        "memory_mb": 512,
        "disk_mb": 1024
      }
    }
  ]
}
""",
        )

    async def get_sandbox_json_async(self, *, sandbox_id) -> tuple[str, str]:
        self.last_get_sandbox_id = sandbox_id
        return (
            "trace-get-sandbox",
            """
{
  "id": "sbx-1",
  "namespace": "default",
  "status": "running",
  "resources": {
    "cpus": 1.0,
    "memory_mb": 512,
    "disk_mb": 1024
  },
  "allow_unauthenticated_access": false,
  "exposed_ports": [8080],
  "ingress_endpoint": "https://sandbox.us-east-1.aws.tensorlake.ai",
  "sandbox_url": "https://sbx-1.sandbox.tensorlake.ai"
}
""",
        )

    async def update_sandbox_async(self, *, sandbox_id, request_json):
        self.last_get_sandbox_id = sandbox_id
        self.update_request_json = request_json
        payload = json.loads(request_json)
        response = {
            "id": sandbox_id,
            "namespace": "default",
            "status": "running",
            "resources": {
                "cpus": 1.0,
                "memory_mb": 512,
                "disk_mb": 1024,
            },
            "name": payload.get("name"),
            "allow_unauthenticated_access": payload.get(
                "allow_unauthenticated_access", False
            ),
            "exposed_ports": payload.get("exposed_ports", []),
            "ingress_endpoint": "https://sandbox.us-east-1.aws.tensorlake.ai",
            "sandbox_url": f"https://{sandbox_id}.sandbox.tensorlake.ai",
        }
        return ("trace-update-sandbox", json.dumps(response))


class _FakeProxyClient:
    def base_url(self):
        return "https://sandbox.tensorlake.ai"

    def close(self):
        return None


class _RecordingCreateRustClient:
    instances = []

    def __copy__(self):
        # Like the native pool, the request history is shared by all owners.
        return self

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.create_calls = 0
        self.delete_calls: list[str] = []
        self.wait_calls: list[dict] = []
        type(self).instances.append(self)

    def close(self):
        return None

    async def create_sandbox_async(self, *, request_json):
        self.create_calls += 1
        return (
            "trace-create-sandbox",
            '{"sandbox_id":"sbx-1","status":"running",'
            '"sandbox_url":"https://sbx-1.sandbox.tensorlake.ai"}',
        )

    async def create_sandbox_and_wait_async(self, *, request_json):
        return await self.create_sandbox_async(request_json=request_json)

    async def create_sandbox_no_wait_async(self, *, request_json):
        trace_id, response_json = await self.create_sandbox_async(
            request_json=request_json
        )
        return trace_id, _pending_from_create(response_json)

    async def wait_for_sandbox_async(
        self, *, sandbox_id, timeout_sec, poll_interval_sec=None
    ):
        self.wait_calls.append({"sandbox_id": sandbox_id, "timeout_sec": timeout_sec})
        return "trace-wait", json.dumps(
            _sandbox_info_payload(sandbox_id, status="pending")
            | {"pending_reason": "no_resources_available"}
        )

    def select_sandbox_proxy_url(
        self,
        *,
        sandbox_id,
        sandbox_url=None,
        ingress_endpoint=None,
        explicit_proxy_url=None,
    ):
        if sandbox_url:
            return sandbox_url
        if explicit_proxy_url:
            return explicit_proxy_url
        raise RuntimeError(
            "server response did not include sandbox_url; refusing to derive a proxy URL"
        )

    def connect_proxy(
        self, *, proxy_url, sandbox_id, routing_hint=None, request_timeout_sec=None
    ):
        return _FakeProxyClient()

    async def delete_sandbox_async(self, *, sandbox_id):
        self.delete_calls.append(sandbox_id)
        return "trace-delete"


def _sandbox_info_payload(
    sandbox_id: str,
    *,
    status: str = "running",
    sandbox_url: str | None = None,
    routing_hint: str | None = None,
    network_policy: dict | None = None,
) -> dict:
    payload = {
        "id": sandbox_id,
        "namespace": "default",
        "status": status,
        "resources": {
            "cpus": 1.0,
            "memory_mb": 512,
            "disk_mb": 1024,
        },
        "allow_unauthenticated_access": False,
        "exposed_ports": [],
    }
    if sandbox_url is not None:
        payload["sandbox_url"] = sandbox_url
    if routing_hint is not None:
        payload["routing_hint"] = routing_hint
    if network_policy is not None:
        payload["network_policy"] = network_policy
    return payload


def _sandbox_info_json(sandbox_id: str, **kwargs) -> str:
    return json.dumps(_sandbox_info_payload(sandbox_id, **kwargs))


def _make_client(fake: object | None = None) -> AsyncSandboxClient:
    client = AsyncSandboxClient(
        api_url="http://localhost:8900", api_key="k", _internal=True
    )
    client._rust_client = fake if fake is not None else _FakeAsyncRustClient()
    return client


class _StatusSequenceRustClient(_FakeAsyncRustClient):
    """Returns each status from `statuses` on successive get calls; the last
    status repeats once exhausted."""

    def __init__(self, statuses: list[str], returned_sandbox_id: str | None = None):
        super().__init__()
        self._statuses = statuses
        self._returned_sandbox_id = returned_sandbox_id
        self.get_calls = 0

    async def get_sandbox_json_async(self, *, sandbox_id) -> tuple[str, str]:
        self.last_get_sandbox_id = sandbox_id
        idx = min(self.get_calls, len(self._statuses) - 1)
        self.get_calls += 1
        returned_sandbox_id = self._returned_sandbox_id or sandbox_id
        return (
            "trace-get-sandbox",
            json.dumps(
                {
                    "id": returned_sandbox_id,
                    "namespace": "default",
                    "status": self._statuses[idx],
                    "resources": {
                        "cpus": 1.0,
                        "memory_mb": 512,
                        "disk_mb": 1024,
                    },
                    "routing_hint": "hint-2",
                    "sandbox_url": f"https://{returned_sandbox_id}.sandbox.tensorlake.ai",
                }
            ),
        )


class TestAsyncSandboxClientRustBackend(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        _RecordingCreateRustClient.instances = []

    async def test_create_configuration_failure_preserves_diagnostic_fields(self):
        class FakeRustError(Exception):
            pass

        diagnosis = "Cannot mount /tools: overlaps the registered mount /tools. Remove the conflicting registration."
        body = json.dumps(
            {
                "sandbox_id": "sbx-config",
                "status": "failed",
                "reason": "ConfigurationError",
                "error_details": diagnosis,
            }
        )

        class FailedClient(_FakeAsyncRustClient):
            async def create_sandbox_async(self, request_json):
                raise FakeRustError(("remote_api", 422, body))

        client = AsyncSandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = FailedClient()
        with patch(
            "tensorlake.sandbox.client.RustCloudSandboxClientError", FakeRustError
        ):
            with self.assertRaises(RemoteAPIError) as caught:
                await client.create()
        error = caught.exception
        self.assertEqual(error.status_code, 422)
        self.assertEqual(error.sandbox_id, "sbx-config")
        self.assertEqual(error.reason, "ConfigurationError")
        self.assertEqual(error.error_details, diagnosis)
        self.assertEqual(error.message, body)
        self.assertIn(
            f"Sandbox sbx-config failed (ConfigurationError): {diagnosis}", str(error)
        )

    async def test_create_and_connect_reports_immediate_failure_without_polling(self):
        class FailedClient(_FakeAsyncRustClient):
            async def create_sandbox_async(self, request_json):
                return "trace-failed", json.dumps(
                    {
                        "sandbox_id": "sbx-config",
                        "status": "failed",
                        "reason": "ConfigurationError",
                        "error_details": "Cannot shrink rootfs from 20 GiB to 10 GiB",
                    }
                )

            async def get_sandbox_json_async(self, sandbox_id):
                raise AssertionError("An explicit failure must not be polled")

        client = AsyncSandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = FailedClient()
        with self.assertRaisesRegex(
            SandboxError, "ConfigurationError.*Cannot shrink rootfs"
        ):
            await client.create_and_connect()

    async def test_constructor_passes_default_request_timeout_to_rust_backend(self):
        class _RecordingRustClient:
            kwargs = None

            def __init__(self, **kwargs):
                type(self).kwargs = kwargs

            def close(self):
                return None

        with patch(
            "tensorlake.sandbox.async_client.RustCloudSandboxClient",
            _RecordingRustClient,
        ):
            AsyncSandboxClient(
                api_url="http://localhost:8900", api_key="k", _internal=True
            )

        self.assertEqual(
            _RecordingRustClient.kwargs["request_timeout_sec"],
            _defaults.DEFAULT_HTTP_TIMEOUT_SEC,
        )

    async def test_constructor_passes_custom_request_timeout_to_rust_backend(self):
        class _RecordingRustClient:
            kwargs = None

            def __init__(self, **kwargs):
                type(self).kwargs = kwargs

            def close(self):
                return None

        with patch(
            "tensorlake.sandbox.async_client.RustCloudSandboxClient",
            _RecordingRustClient,
        ):
            AsyncSandboxClient(
                api_url="http://localhost:8900",
                api_key="k",
                request_timeout=123.0,
                _internal=True,
            )

        self.assertEqual(_RecordingRustClient.kwargs["request_timeout_sec"], 123.0)

    async def test_create_and_connect_uses_per_call_request_timeout_for_initial_create(
        self,
    ):
        with patch(
            "tensorlake.sandbox.async_client.RustCloudSandboxClient",
            _RecordingCreateRustClient,
        ):
            client = AsyncSandboxClient(
                api_url="http://localhost:8900",
                api_key="k",
                request_timeout=300.0,
                _internal=True,
            )
            await client.create_and_connect(image="python:3.11", request_timeout=10.0)

        self.assertEqual(len(_RecordingCreateRustClient.instances), 2)
        self.assertEqual(
            _RecordingCreateRustClient.instances[0].kwargs["request_timeout_sec"],
            300.0,
        )
        self.assertEqual(
            _RecordingCreateRustClient.instances[1].kwargs["request_timeout_sec"],
            10.0,
        )
        self.assertEqual(_RecordingCreateRustClient.instances[1].create_calls, 1)

    async def test_sandbox_create_uses_startup_timeout_for_initial_create(self):
        from tensorlake.sandbox.async_sandbox import AsyncSandbox

        with patch(
            "tensorlake.sandbox.async_client.RustCloudSandboxClient",
            _RecordingCreateRustClient,
        ):
            await AsyncSandbox.create(
                image="python:3.11",
                api_url="http://localhost:8900",
                api_key="k",
                startup_timeout=10.0,
            )

        self.assertEqual(len(_RecordingCreateRustClient.instances), 1)
        self.assertEqual(
            _RecordingCreateRustClient.instances[0].kwargs["request_timeout_sec"],
            10.0,
        )
        self.assertEqual(_RecordingCreateRustClient.instances[0].create_calls, 1)

    async def test_sandbox_create_uses_default_request_timeout_when_unspecified(self):
        from tensorlake.sandbox.async_sandbox import AsyncSandbox

        with patch(
            "tensorlake.sandbox.async_client.RustCloudSandboxClient",
            _RecordingCreateRustClient,
        ):
            await AsyncSandbox.create(
                image="python:3.11",
                api_url="http://localhost:8900",
                api_key="k",
            )

        self.assertEqual(len(_RecordingCreateRustClient.instances), 1)
        self.assertEqual(
            _RecordingCreateRustClient.instances[0].kwargs["request_timeout_sec"],
            _defaults.DEFAULT_HTTP_TIMEOUT_SEC,
        )
        self.assertEqual(_RecordingCreateRustClient.instances[0].create_calls, 1)

    async def test_sandbox_proxy_client_does_not_receive_default_request_timeout(self):
        from tensorlake.sandbox.async_sandbox import AsyncSandbox

        class _RecordingProxyRustClient:
            kwargs = None

            def __init__(self, **kwargs):
                type(self).kwargs = kwargs

            def base_url(self):
                return "https://sbx-1.sandbox.tensorlake.ai"

        with patch(
            "tensorlake.sandbox.async_sandbox.RustCloudSandboxProxyClient",
            _RecordingProxyRustClient,
        ):
            AsyncSandbox(
                identifier="sbx-1",
                proxy_url="https://sandbox.tensorlake.ai",
                api_key="k",
            )

        self.assertNotIn("request_timeout_sec", _RecordingProxyRustClient.kwargs)

    async def test_sandbox_proxy_client_receives_explicit_request_timeout(self):
        from tensorlake.sandbox.async_sandbox import AsyncSandbox

        class _RecordingProxyRustClient:
            kwargs = None

            def __init__(self, **kwargs):
                type(self).kwargs = kwargs

            def base_url(self):
                return "https://sbx-1.sandbox.tensorlake.ai"

        with patch(
            "tensorlake.sandbox.async_sandbox.RustCloudSandboxProxyClient",
            _RecordingProxyRustClient,
        ):
            AsyncSandbox(
                identifier="sbx-1",
                proxy_url="https://sandbox.tensorlake.ai",
                api_key="k",
                request_timeout=10.0,
            )

        self.assertEqual(
            _RecordingProxyRustClient.kwargs["request_timeout_sec"],
            10.0,
        )

    async def test_sandbox_connect_forwards_explicit_proxy_request_timeout(self):
        from tensorlake.sandbox.async_sandbox import AsyncSandbox

        class _RecordingRustClient:
            connect_proxy_kwargs = None

            def __init__(self, **kwargs):
                self.kwargs = kwargs

            def close(self):
                return None

            def connect_proxy(self, **kwargs):
                type(self).connect_proxy_kwargs = kwargs
                return _FakeProxyClient()

        with patch(
            "tensorlake.sandbox.async_client.RustCloudSandboxClient",
            _RecordingRustClient,
        ):
            sandbox = await AsyncSandbox.connect(
                "sbx-1",
                api_url="http://localhost:8900",
                api_key="k",
                proxy_url="https://sandbox.tensorlake.ai",
                request_timeout=10.0,
            )
            sandbox.close()

        self.assertEqual(
            _RecordingRustClient.connect_proxy_kwargs["request_timeout_sec"],
            10.0,
        )

    async def test_sandbox_connect_does_not_forward_default_proxy_request_timeout(self):
        from tensorlake.sandbox.async_sandbox import AsyncSandbox

        class _RecordingRustClient:
            connect_proxy_kwargs = None

            def __init__(self, **kwargs):
                self.kwargs = kwargs

            def close(self):
                return None

            def connect_proxy(self, **kwargs):
                type(self).connect_proxy_kwargs = kwargs
                return _FakeProxyClient()

        with patch(
            "tensorlake.sandbox.async_client.RustCloudSandboxClient",
            _RecordingRustClient,
        ):
            sandbox = await AsyncSandbox.connect(
                "sbx-1",
                api_url="http://localhost:8900",
                api_key="k",
                proxy_url="https://sandbox.tensorlake.ai",
            )
            sandbox.close()

        self.assertNotIn(
            "request_timeout_sec",
            _RecordingRustClient.connect_proxy_kwargs,
        )

    async def test_create_and_connect_leaves_a_pending_sandbox_queued_on_timeout(self):
        # ADR 0086: a wait that runs out raises SandboxPending with the id and
        # never deletes the sandbox, which keeps its place in the queue.
        class _TimeoutCreateRustClient(_RecordingCreateRustClient):
            async def create_sandbox_and_wait_async(self, *, request_json):
                self.create_calls += 1
                self.request_json = request_json
                # The server's own wait ran out: a 504 `timeout` record.
                return (
                    "trace-create-sandbox",
                    '{"sandbox_id":"sbx-timeout","status":"timeout"}',
                )

        with patch(
            "tensorlake.sandbox.async_client.RustCloudSandboxClient",
            _TimeoutCreateRustClient,
        ):
            client = AsyncSandboxClient(
                api_url="http://localhost:8900",
                api_key="k",
                request_timeout=300.0,
                _internal=True,
            )
            with self.assertRaises(SandboxPending) as caught:
                await client.create_and_connect(
                    image="python:3.11",
                    request_timeout=10.0,
                )

        self.assertEqual(caught.exception.sandbox_id, "sbx-timeout")
        self.assertEqual(caught.exception.pending_reason, "no_resources_available")
        self.assertEqual(len(_TimeoutCreateRustClient.instances), 2)
        self.assertEqual(_TimeoutCreateRustClient.instances[1].delete_calls, [])
        # The server waited: the create never asks for `wait: false`.
        self.assertNotIn(
            "wait", json.loads(_TimeoutCreateRustClient.instances[1].request_json)
        )

    async def test_create_and_connect_cancel_on_timeout_restores_delete_then_raise(
        self,
    ):
        class _TimeoutCreateRustClient(_RecordingCreateRustClient):
            async def create_sandbox_async(self, *, request_json):
                self.create_calls += 1
                return (
                    "trace-create-sandbox",
                    '{"sandbox_id":"sbx-timeout","status":"timeout"}',
                )

        with patch(
            "tensorlake.sandbox.async_client.RustCloudSandboxClient",
            _TimeoutCreateRustClient,
        ):
            client = AsyncSandboxClient(
                api_url="http://localhost:8900",
                api_key="k",
                request_timeout=300.0,
                _internal=True,
            )
            with self.assertRaisesRegex(SandboxError, "did not start within 10s"):
                await client.create_and_connect(
                    image="python:3.11",
                    request_timeout=10.0,
                    cancel_on_timeout=True,
                )

        self.assertEqual(
            _TimeoutCreateRustClient.instances[1].delete_calls,
            ["sbx-timeout"],
        )

    async def test_create_sends_wait_false_only_for_a_pending_handle(self):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)

        response = await client.create(image="python:3.11", max_pending_secs=2700)

        body = json.loads(fake.create_request_json)
        self.assertNotIn("wait", body)
        self.assertEqual(body["max_pending_secs"], 2700)
        self.assertEqual(response.status, SandboxStatus.PENDING)

        pending = await client.create(image="python:3.11", wait=False)
        self.assertIsInstance(pending, AsyncPendingSandbox)
        self.assertIs(json.loads(fake.create_request_json)["wait"], False)

    async def test_create_wait_false_returns_the_pending_handle(self):
        class _AcceptedRustClient(_FakeAsyncRustClient):
            async def create_sandbox_no_wait_async(self, *, request_json):
                self.create_request_json = request_json
                return "trace-accepted", json.dumps(
                    {
                        "sandbox_id": "sbx-queued",
                        "name": "coreauto-run-17",
                        "state": "pending",
                        "pending_reason": "scheduling",
                    }
                )

        fake = _AcceptedRustClient()
        client = _make_client(fake)

        # The Appendix call shape: name + max_pending_secs + spec.
        pending = await client.create(
            name="coreauto-run-17",
            max_pending_secs=45 * 60,
            image="python:3.11",
            cpus=4,
            wait=False,
        )

        self.assertIsInstance(pending, AsyncPendingSandbox)
        self.assertEqual(pending.sandbox_id, "sbx-queued")
        self.assertEqual(pending.name, "coreauto-run-17")
        self.assertEqual(pending.state, SandboxStatus.PENDING)
        self.assertEqual(pending.pending_reason, "scheduling")
        body = json.loads(fake.create_request_json)
        self.assertEqual(body["max_pending_secs"], 2700)
        self.assertEqual(body["resources"]["cpus"], 4)
        self.assertEqual(fake.wait_calls, [])
        self.assertEqual((await pending.status()).status, SandboxStatus.RUNNING)

    async def test_ready_returns_a_connected_sandbox(self):
        class _ReadyRustClient(_FakeAsyncRustClient):
            async def wait_for_sandbox_async(
                self, *, sandbox_id, timeout_sec, poll_interval_sec=None
            ):
                self.wait_calls.append(
                    {"timeout_sec": timeout_sec, "poll_interval_sec": poll_interval_sec}
                )
                return "trace-wait", json.dumps(
                    _sandbox_info_payload(
                        "sbx-ready",
                        sandbox_url="https://sbx-ready.sandbox.tensorlake.ai",
                        routing_hint="hint-ready",
                    )
                )

        fake = _ReadyRustClient()
        client = _make_client(fake)

        pending = await client.create(image="python:3.11", wait=False)
        pending.sandbox_id = "sbx-ready"
        sandbox = await pending.ready(timeout=45.0)

        self.assertEqual(
            fake.wait_calls, [{"timeout_sec": 45.0, "poll_interval_sec": 2.0}]
        )
        self.assertEqual(sandbox.sandbox_id, "sbx-ready")
        self.assertEqual(
            fake.connect_proxy_calls,
            [
                {
                    "proxy_url": "https://sbx-ready.sandbox.tensorlake.ai",
                    "sandbox_id": "sbx-ready",
                    "routing_hint": "hint-ready",
                }
            ],
        )
        self.assertFalse(sandbox._owns_sandbox)

    async def test_ready_raises_pending_without_deleting(self):
        class _StillPendingRustClient(_FakeAsyncRustClient):
            async def wait_for_sandbox_async(
                self, *, sandbox_id, timeout_sec, poll_interval_sec=None
            ):
                return "trace-wait", json.dumps(
                    _sandbox_info_payload(sandbox_id, status="pending")
                    | {"pending_reason": "pool_at_capacity"}
                )

        fake = _StillPendingRustClient()
        client = _make_client(fake)

        pending = await client.create(image="python:3.11", wait=False)
        with self.assertRaises(SandboxPending) as caught:
            await pending.ready(timeout=30.0)
        self.assertEqual(caught.exception.sandbox_id, "sbx-1")
        self.assertEqual(caught.exception.pending_reason, "pool_at_capacity")
        self.assertEqual(fake.delete_calls, [])

        with self.assertRaisesRegex(SandboxError, "did not start within 30s"):
            await pending.ready(timeout=30.0, cancel_on_timeout=True)
        self.assertEqual(fake.delete_calls, ["sbx-1"])

    async def test_ready_surfaces_no_capacity_with_the_reason(self):
        class _NoCapacityRustClient(_FakeAsyncRustClient):
            async def wait_for_sandbox_async(
                self, *, sandbox_id, timeout_sec, poll_interval_sec=None
            ):
                return "trace-wait", json.dumps(
                    _sandbox_info_payload(sandbox_id, status="terminated")
                    | {
                        "termination_reason": "no_capacity",
                        "pending_reason": "no_executors_available",
                    }
                )

        client = _make_client(_NoCapacityRustClient())
        with self.assertRaises(SandboxError) as caught:
            await (await client.create(image="python:3.11", wait=False)).ready(
                timeout=5.0
            )
        self.assertNotIsInstance(caught.exception, SandboxPending)
        self.assertEqual(caught.exception.reason, "no_capacity")

    async def test_async_sandbox_create_wait_false_then_ready(self):
        from tensorlake.sandbox.async_sandbox import AsyncSandbox

        class _QueuedRustClient(_RecordingCreateRustClient):
            async def create_sandbox_no_wait_async(self, *, request_json):
                self.create_calls += 1
                return "trace-accepted", json.dumps(
                    {"sandbox_id": "sbx-q", "state": "pending"}
                )

            async def wait_for_sandbox_async(
                self, *, sandbox_id, timeout_sec, poll_interval_sec=None
            ):
                self.wait_calls.append(
                    {"sandbox_id": sandbox_id, "timeout_sec": timeout_sec}
                )
                return "trace-wait", json.dumps(
                    _sandbox_info_payload(
                        sandbox_id, sandbox_url="https://sbx-q.sandbox.tensorlake.ai"
                    )
                )

            def connect_proxy(self, **kwargs):
                return _FakeProxyClient()

        with patch(
            "tensorlake.sandbox.async_client.RustCloudSandboxClient", _QueuedRustClient
        ):
            pending = await AsyncSandbox.create(
                image="python:3.11",
                api_url="http://localhost:8900",
                api_key="k",
                wait=False,
            )
            self.assertIsInstance(pending, AsyncPendingSandbox)
            self.assertEqual(pending.sandbox_id, "sbx-q")
            sandbox = await pending.ready(timeout=30)

        self.assertEqual(sandbox.sandbox_id, "sbx-q")
        self.assertTrue(sandbox._owns_sandbox)
        self.assertEqual(
            _QueuedRustClient.instances[0].wait_calls,
            [{"sandbox_id": "sbx-q", "timeout_sec": 30.0}],
        )

    async def test_connect_waits_for_a_pending_sandbox(self):
        fake = _StatusSequenceRustClient(["pending", "running"])
        client = _make_client(fake)

        sandbox = await client.connect("sbx-1")

        self.assertEqual(sandbox.sandbox_id, "sbx-1")
        self.assertEqual(len(fake.wait_calls), 1)
        self.assertEqual(len(fake.connect_proxy_calls), 1)

    async def test_connect_accepts_sandbox_name(self):
        client = _make_client()

        with patch(
            "tensorlake.sandbox.async_sandbox.AsyncSandbox"
        ) as async_sandbox_cls:
            async_sandbox_cls.return_value.sandbox_id = "stable-name"

            sandbox = await client.connect(
                "stable-name", proxy_url="https://sandbox.tensorlake.ai"
            )

            self.assertEqual(sandbox.sandbox_id, "stable-name")

    async def test_connect_rejects_conflicting_identifier_aliases(self):
        client = _make_client()

        with self.assertRaisesRegex(SandboxError, "Provide only one of"):
            await client.connect("stable-name", sandbox_id="sbx-123")

    async def test_connect_prefers_server_sandbox_url_when_proxy_url_omitted(self):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)

        sandbox = await client.connect("stable-name")

        self.assertEqual(fake.last_get_sandbox_id, "stable-name")
        self.assertEqual(
            fake.connect_proxy_calls,
            [
                {
                    "proxy_url": "https://sbx-1.sandbox.tensorlake.ai",
                    "sandbox_id": "sbx-1",
                    "routing_hint": None,
                }
            ],
        )
        self.assertEqual(sandbox.sandbox_id, "sbx-1")

    async def test_connect_uses_env_proxy_override_when_server_url_missing(self):
        class _NoSandboxUrlRustClient(_FakeAsyncRustClient):
            async def get_sandbox_json_async(self, *, sandbox_id):
                self.last_get_sandbox_id = sandbox_id
                return (
                    "trace-get-sandbox",
                    json.dumps(
                        {
                            "id": "sbx-1",
                            "namespace": "default",
                            "status": "running",
                            "resources": {
                                "cpus": 1.0,
                                "memory_mb": 512,
                                "disk_mb": 1024,
                            },
                        }
                    ),
                )

        fake = _NoSandboxUrlRustClient()
        client = _make_client(fake)

        with patch.dict(
            "os.environ",
            {"TENSORLAKE_SANDBOX_PROXY_URL": "https://override.example.com"},
        ):
            sandbox = await client.connect("stable-name")

        self.assertEqual(fake.last_get_sandbox_id, "stable-name")
        self.assertEqual(sandbox.sandbox_id, "sbx-1")
        self.assertEqual(
            fake.connect_proxy_calls,
            [
                {
                    "proxy_url": "https://override.example.com",
                    "sandbox_id": "sbx-1",
                    "routing_hint": None,
                }
            ],
        )

    async def test_connect_raises_pending_when_the_sandbox_stays_queued(self):
        # A sandbox that is not Running yet has no sandbox_url. Without an
        # explicit proxy override, connect must raise SandboxNotRoutableError
        # (which get_or_create handles) instead of a generic proxy error.
        class _PendingRustClient(_FakeAsyncRustClient):
            async def get_sandbox_json_async(self, *, sandbox_id):
                self.last_get_sandbox_id = sandbox_id
                return (
                    "trace-get-sandbox",
                    json.dumps(
                        {
                            "id": "sbx-1",
                            "namespace": "default",
                            "status": "pending",
                            "resources": {
                                "cpus": 1.0,
                                "memory_mb": 512,
                                "disk_mb": 1024,
                            },
                        }
                    ),
                )

        fake = _PendingRustClient()
        client = _make_client(fake)

        with self.assertRaises(SandboxPending) as ctx:
            await client.connect("stable-name", request_timeout=3.0)

        self.assertEqual(ctx.exception.sandbox_id, "sbx-1")
        self.assertEqual(fake.wait_calls[-1]["timeout_sec"], 3.0)
        self.assertEqual(fake.connect_proxy_calls, [])
        self.assertEqual(fake.delete_calls, [])

    async def test_connect_raises_not_routable_for_a_settled_sandbox_without_routing(
        self,
    ):
        class _UnroutableRustClient(_FakeAsyncRustClient):
            async def get_sandbox_json_async(self, *, sandbox_id):
                return "trace-get-sandbox", _sandbox_info_json(
                    "sbx-1", status="suspending"
                )

        fake = _UnroutableRustClient()
        client = _make_client(fake)

        with self.assertRaises(SandboxNotRoutableError) as ctx:
            await client.connect("stable-name")

        self.assertEqual(ctx.exception.sandbox_id, "sbx-1")
        self.assertEqual(ctx.exception.status, SandboxStatus.SUSPENDING)
        self.assertEqual(fake.connect_proxy_calls, [])

    async def test_create_uses_rust_backend(self):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)

        response = await client.create(image="python:3.11", cpus=2.0)

        self.assertEqual(response.sandbox_id, "sbx-1")
        request_json = json.loads(fake.create_request_json)
        self.assertEqual(request_json["image"], "python:3.11")
        self.assertEqual(request_json["resources"]["cpus"], 2.0)
        self.assertEqual(request_json["resources"]["memory_mb"], 1024)

    async def test_creation_access_settings_reach_rust(self):
        class RunningClient(_FakeAsyncRustClient):
            async def create_sandbox_async(self, *, request_json):
                self.create_request_json = request_json
                return (
                    "trace-create",
                    '{"sandbox_id":"sbx-1","status":"running",'
                    '"sandbox_url":"https://sbx-1.example.test"}',
                )

        fake = RunningClient()
        with (
            patch(
                "tensorlake.sandbox.async_client._RUST_SANDBOX_CLIENT_AVAILABLE", True
            ),
            patch(
                "tensorlake.sandbox.async_client.RustCloudSandboxClient",
                return_value=fake,
            ),
        ):
            client = AsyncSandboxClient(api_key="k", api_url="http://localhost:8900")
            create_calls = (
                client.create,
                partial(client.create, wait=False),
                client.create_and_connect,
                partial(
                    AsyncSandbox.create, api_key="k", api_url="http://localhost:8900"
                ),
                partial(
                    AsyncSandbox.create,
                    api_key="k",
                    api_url="http://localhost:8900",
                    wait=False,
                ),
            )
            access_cases = (
                (
                    {
                        "allow_unauthenticated_access": True,
                        "exposed_ports": [8080, 1, 3000, 8080, 65535],
                    },
                    {
                        "allow_unauthenticated_access": True,
                        "exposed_ports": [1, 3000, 8080, 65535],
                    },
                ),
                (
                    {"allow_unauthenticated_access": False, "exposed_ports": []},
                    {"allow_unauthenticated_access": False, "exposed_ports": []},
                ),
                (
                    {"allow_unauthenticated_access": False},
                    {"allow_unauthenticated_access": False},
                ),
                ({"exposed_ports": []}, {"exposed_ports": []}),
                ({}, {}),
                ({"allow_unauthenticated_access": None, "exposed_ports": None}, {}),
            )
            for create in create_calls:
                for snapshot_id in (None, "snap-1"):
                    for options, expected in access_cases:
                        with self.subTest(
                            create=create, snapshot_id=snapshot_id, options=options
                        ):
                            original = json.dumps(options)
                            fake.create_request_json = None
                            await create(snapshot_id=snapshot_id, **options)
                            request = json.loads(fake.create_request_json)
                            actual = {
                                field: request[field]
                                for field in (
                                    "allow_unauthenticated_access",
                                    "exposed_ports",
                                )
                                if field in request
                            }
                            self.assertEqual(actual, expected)
                            self.assertEqual(json.dumps(options), original)

    async def test_create_rejects_invalid_exposed_ports_before_sending(self):
        fake = _FakeAsyncRustClient()
        with (
            patch(
                "tensorlake.sandbox.async_client._RUST_SANDBOX_CLIENT_AVAILABLE", True
            ),
            patch(
                "tensorlake.sandbox.async_client.RustCloudSandboxClient",
                return_value=fake,
            ),
        ):
            client = AsyncSandboxClient(api_key="k", api_url="http://localhost:8900")
            for wait in (True, False):
                for port in (0, -1, 65536, 9501, True, False, 8080.5, "8080"):
                    with self.subTest(wait=wait, port=port):
                        with self.assertRaises(SandboxError):
                            await client.create(wait=wait, exposed_ports=[port])
            self.assertFalse(fake.create_request_json)

    async def test_pool_creation_rejects_access_overrides_before_claiming(self):
        fake = _FakeAsyncRustClient()
        with (
            patch(
                "tensorlake.sandbox.async_client._RUST_SANDBOX_CLIENT_AVAILABLE", True
            ),
            patch(
                "tensorlake.sandbox.async_client.RustCloudSandboxClient",
                return_value=fake,
            ),
            patch.object(AsyncSandboxClient, "claim") as claim,
        ):
            client = AsyncSandboxClient(api_key="k", api_url="http://localhost:8900")
            for create in (
                client.create_and_connect,
                partial(
                    AsyncSandbox.create, api_key="k", api_url="http://localhost:8900"
                ),
            ):
                for options in (
                    {"allow_unauthenticated_access": False},
                    {"allow_unauthenticated_access": True},
                    {"exposed_ports": []},
                    {"exposed_ports": [3000]},
                    {"allow_unauthenticated_access": False, "exposed_ports": []},
                ):
                    with self.subTest(create=create, options=options):
                        with self.assertRaisesRegex(
                            SandboxError, "cannot be combined with pool_id"
                        ):
                            await create(pool_id="pool-1", **options)
            claim.assert_not_called()
            self.assertFalse(fake.create_request_json)
            self.assertEqual(fake.connect_proxy_calls, [])

    async def test_create_snapshot_restore_inherits_resources_when_omitted(self):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)

        await client.create(snapshot_id="snap-memory")

        request_json = json.loads(fake.create_request_json)
        self.assertEqual(request_json["snapshot_id"], "snap-memory")
        self.assertNotIn("resources", request_json)

    async def test_create_snapshot_restore_sends_only_explicit_resource_overrides(self):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)

        await client.create(snapshot_id="snap-memory", cpus=2.0)

        request_json = json.loads(fake.create_request_json)
        self.assertEqual(request_json["resources"], {"cpus": 2.0})

    async def test_create_sends_disk_override_when_provided(self):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)

        await client.create(disk_mb=25 * 1024)

        request_json = json.loads(fake.create_request_json)
        self.assertEqual(request_json["resources"]["disk_mb"], 25 * 1024)
        self.assertNotIn("ephemeral_disk_mb", request_json["resources"])

    async def test_create_and_connect_raises_error_details_from_startup_failure(self):
        class _StartupFailureRustClient(_FakeAsyncRustClient):
            async def get_sandbox_json_async(self, *, sandbox_id):
                self.last_get_sandbox_id = sandbox_id
                return (
                    "trace-get-sandbox",
                    """
{
  "id": "sbx-1",
  "namespace": "default",
  "status": "terminated",
  "resources": {
    "cpus": 1.0,
    "memory_mb": 512,
    "disk_mb": 1024
  },
  "error_details": {
    "message": "failed to pull image tensorlake/missing-image"
  }
}
""",
                )

            async def delete_sandbox_async(self, *, sandbox_id):
                return "trace-delete"

        client = _make_client(_StartupFailureRustClient())

        with self.assertRaisesRegex(
            SandboxError,
            "terminated during startup: failed to pull image tensorlake/missing-image",
        ):
            await client.create_and_connect(image="tensorlake/missing-image")

    async def test_create_and_connect_uses_sandbox_url_from_running_response(self):
        class _RunningRustClient(_FakeAsyncRustClient):
            async def create_sandbox_async(self, *, request_json):
                self.create_request_json = request_json
                return (
                    "trace-create-sandbox",
                    json.dumps(
                        {
                            "sandbox_id": "sbx-1",
                            "status": "running",
                            "routing_hint": "hint-1",
                            "ingress_endpoint": "https://sandbox.us-east-1.aws.tensorlake.ai",
                            "sandbox_url": "https://sbx-1.sandbox.gcp-use4.tensorlake.ai",
                        }
                    ),
                )

        fake = _RunningRustClient()
        client = _make_client(fake)

        sandbox = await client.create_and_connect(image="python:3.11")

        self.assertEqual(sandbox.sandbox_id, "sbx-1")
        self.assertEqual(
            fake.connect_proxy_calls,
            [
                {
                    "proxy_url": "https://sbx-1.sandbox.gcp-use4.tensorlake.ai",
                    "sandbox_id": "sbx-1",
                    "routing_hint": "hint-1",
                    "request_timeout_sec": 300.0,
                }
            ],
        )

    async def test_create_and_connect_uses_env_proxy_override_when_server_url_missing(
        self,
    ):
        class _RunningRustClient(_FakeAsyncRustClient):
            async def create_sandbox_async(self, *, request_json):
                self.create_request_json = request_json
                return (
                    "trace-create-sandbox",
                    json.dumps(
                        {
                            "sandbox_id": "sbx-1",
                            "status": "running",
                        }
                    ),
                )

        fake = _RunningRustClient()
        client = _make_client(fake)

        with patch.dict(
            "os.environ",
            {"TENSORLAKE_SANDBOX_PROXY_URL": "https://override.example.com"},
        ):
            sandbox = await client.create_and_connect(image="python:3.11")

        self.assertEqual(sandbox.sandbox_id, "sbx-1")
        self.assertEqual(
            fake.connect_proxy_calls,
            [
                {
                    "proxy_url": "https://override.example.com",
                    "sandbox_id": "sbx-1",
                    "routing_hint": None,
                    "request_timeout_sec": 300.0,
                }
            ],
        )

    async def test_create_and_connect_polls_until_running(self):
        fake = _StatusSequenceRustClient(["pending", "running"])
        client = _make_client(fake)

        with patch(
            "tensorlake.sandbox.async_sandbox.AsyncSandbox"
        ) as async_sandbox_cls:
            async_sandbox_cls.return_value.sandbox_id = "sbx-1"

            sandbox = await client.create_and_connect(image="python:3.11")

            self.assertEqual(sandbox.sandbox_id, "sbx-1")
            self.assertGreaterEqual(fake.get_calls, 2)
            self.assertEqual(len(fake.connect_proxy_calls), 1)

    async def test_create_and_connect_uses_canonical_id_from_polled_running_response(
        self,
    ):
        fake = _StatusSequenceRustClient(
            ["running"], returned_sandbox_id="sbx-canonical"
        )
        client = _make_client(fake)

        sandbox = await client.create_and_connect(image="python:3.11")

        self.assertEqual(fake.last_get_sandbox_id, "sbx-1")
        self.assertEqual(sandbox.sandbox_id, "sbx-canonical")
        self.assertEqual(
            fake.connect_proxy_calls,
            [
                {
                    "proxy_url": "https://sbx-canonical.sandbox.tensorlake.ai",
                    "sandbox_id": "sbx-canonical",
                    "routing_hint": "hint-2",
                    "request_timeout_sec": 300.0,
                }
            ],
        )

    async def test_list_uses_rust_backend(self):
        client = _make_client()

        sandboxes = await client.list()
        sandboxes_list = list(sandboxes)

        self.assertEqual(len(sandboxes_list), 1)
        self.assertEqual(sandboxes_list[0].sandbox_id, "sbx-1")
        self.assertEqual(sandboxes_list[0].status, "running")

    async def test_copy_uses_rust_backend_and_allows_partial_failures(self):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)

        response = await client.copy("sbx-1", times=2)

        self.assertEqual(response.trace_id, "trace-copy-sandbox")
        self.assertEqual(fake.copy_calls, [("sbx-1", 2)])
        self.assertEqual(response.source_sandbox_id, "sbx-1")
        self.assertEqual(response.sandboxes[0].sandbox_id, "copy-1")
        self.assertEqual(response.sandboxes[0].status, "running")
        self.assertEqual(response.sandboxes[1].status, "failed")
        self.assertEqual(response.sandboxes[1].reason, "ConfigurationError")
        self.assertEqual(
            response.sandboxes[1].error_details,
            "Cannot mount /tools: conflicting registration",
        )

    async def test_copy_rejects_invalid_times(self):
        client = _make_client()

        with self.assertRaisesRegex(SandboxError, "times must be a positive integer"):
            await client.copy("sbx-1", times=0)

    async def test_update_sandbox_sends_port_access_fields(self):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)

        info = await client.update_sandbox(
            "sbx-1",
            name="renamed",
            allow_unauthenticated_access=True,
            exposed_ports=[8081, 8080, 8081],
        )

        request_json = json.loads(fake.update_request_json)
        self.assertEqual(request_json["name"], "renamed")
        self.assertTrue(request_json["allow_unauthenticated_access"])
        self.assertEqual(request_json["exposed_ports"], [8080, 8081])
        self.assertTrue(info.allow_unauthenticated_access)
        self.assertEqual(info.exposed_ports, [8080, 8081])

    async def test_update_sandbox_sets_network_policy(self):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)

        await client.update_sandbox(
            "sbx-1",
            network=NetworkConfig(
                allow_internet_access=True, allow_out=["example.com"]
            ),
        )

        request_json = json.loads(fake.update_request_json)
        self.assertEqual(
            request_json["network"],
            {
                "allow_internet_access": True,
                "allow_out": ["example.com"],
                "deny_out": [],
            },
        )

    async def test_update_sandbox_clears_network_policy_with_explicit_null(self):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)

        await client.update_sandbox("sbx-1", network=CLEAR_NETWORK_POLICY)

        request_json = json.loads(fake.update_request_json)
        self.assertIn("network", request_json)
        self.assertIsNone(request_json["network"])

    async def test_update_sandbox_omits_network_when_unset(self):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)

        await client.update_sandbox("sbx-1", name="renamed")

        request_json = json.loads(fake.update_request_json)
        self.assertNotIn("network", request_json)

    async def test_update_sandbox_requires_at_least_one_field(self):
        client = _make_client(_FakeAsyncRustClient())

        with self.assertRaises(SandboxError):
            await client.update_sandbox("sbx-1")

    async def test_get_port_access_reads_current_settings(self):
        client = _make_client()

        access = await client.get_port_access("sbx-1")

        self.assertFalse(access.allow_unauthenticated_access)
        self.assertEqual(access.exposed_ports, [8080])
        self.assertEqual(
            access.ingress_endpoint,
            "https://sandbox.us-east-1.aws.tensorlake.ai",
        )
        self.assertEqual(access.sandbox_url, "https://sbx-1.sandbox.tensorlake.ai")

    async def test_expose_ports_merges_existing_ports(self):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)

        info = await client.expose_ports(
            "sbx-1",
            [8081, 8080],
            allow_unauthenticated_access=True,
        )

        request_json = json.loads(fake.update_request_json)
        self.assertEqual(request_json["exposed_ports"], [8080, 8081])
        self.assertTrue(request_json["allow_unauthenticated_access"])
        self.assertEqual(info.exposed_ports, [8080, 8081])

    async def test_unexpose_ports_removes_ports_and_disables_public_access_when_empty(
        self,
    ):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)

        info = await client.unexpose_ports("sbx-1", [8080])

        request_json = json.loads(fake.update_request_json)
        self.assertEqual(request_json["exposed_ports"], [])
        self.assertFalse(request_json["allow_unauthenticated_access"])
        self.assertEqual(info.exposed_ports, [])

    async def test_port_management_rejects_reserved_management_port(self):
        client = _make_client()

        with self.assertRaisesRegex(SandboxError, "reserved for sandbox management"):
            await client.expose_ports("sbx-1", [9501])

    async def test_suspend_calls_rust_backend(self):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)

        await client.suspend("my-env", wait=False)

        self.assertEqual(fake.suspend_calls, ["my-env"])
        self.assertEqual(fake.resume_calls, [])

    async def test_resume_calls_rust_backend(self):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)

        await client.resume("my-env", wait=False)

        self.assertEqual(fake.resume_calls, ["my-env"])
        self.assertEqual(fake.suspend_calls, [])

    async def test_handle_resume_wait_rebinds_proxy_from_fresh_info(self):
        class _ResumeRoutingRustClient(_FakeAsyncRustClient):
            def __init__(self):
                super().__init__()
                self._calls = 0

            async def get_sandbox_json_async(self, *, sandbox_id):
                self._calls += 1
                if self._calls == 1:
                    return (
                        "trace-get-sandbox",
                        _sandbox_info_json(
                            "sbx-1",
                            sandbox_url="https://old.sandbox.tensorlake.ai",
                            routing_hint="old-hint",
                        ),
                    )
                return (
                    "trace-get-sandbox",
                    _sandbox_info_json(
                        "sbx-1",
                        sandbox_url="https://new.sandbox.tensorlake.ai",
                        routing_hint="new-hint",
                    ),
                )

        fake = _ResumeRoutingRustClient()
        client = _make_client(fake)
        sandbox = await client.connect("stable-name", request_timeout=7.0)

        await sandbox.resume(wait=True, timeout=2.0, poll_interval=0.01)

        self.assertEqual(
            fake.connect_proxy_calls,
            [
                {
                    "proxy_url": "https://old.sandbox.tensorlake.ai",
                    "sandbox_id": "sbx-1",
                    "routing_hint": "old-hint",
                    "request_timeout_sec": 7.0,
                },
                {
                    "proxy_url": "https://new.sandbox.tensorlake.ai",
                    "sandbox_id": "sbx-1",
                    "routing_hint": "new-hint",
                    "request_timeout_sec": 7.0,
                },
            ],
        )
        self.assertEqual(sandbox._proxy_url, "https://new.sandbox.tensorlake.ai")
        self.assertEqual(sandbox._base_url, "https://new.sandbox.tensorlake.ai")
        self.assertEqual(sandbox._sandbox_id, "sbx-1")
        self.assertEqual(sandbox._cached_info.routing_hint, "new-hint")

    async def test_handle_resume_wait_false_does_not_rebind_proxy(self):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)
        sandbox = await client.connect("stable-name")

        await sandbox.resume(wait=False)

        self.assertEqual(len(fake.connect_proxy_calls), 1)
        self.assertEqual(fake.resume_calls, ["sbx-1"])

    async def test_handle_resume_requires_routing_info_without_explicit_proxy(self):
        class _MissingRoutingRustClient(_FakeAsyncRustClient):
            def __init__(self):
                super().__init__()
                self._calls = 0

            async def get_sandbox_json_async(self, *, sandbox_id):
                self._calls += 1
                if self._calls == 1:
                    return (
                        "trace-get-sandbox",
                        _sandbox_info_json(
                            "sbx-1",
                            sandbox_url="https://old.sandbox.tensorlake.ai",
                            routing_hint="old-hint",
                        ),
                    )
                return ("trace-get-sandbox", _sandbox_info_json("sbx-1"))

        fake = _MissingRoutingRustClient()
        client = _make_client(fake)
        sandbox = await client.connect("stable-name")

        with self.assertRaisesRegex(SandboxError, "refreshed proxy routing"):
            await sandbox.resume(wait=True, timeout=0.02, poll_interval=0.01)

        self.assertEqual(len(fake.connect_proxy_calls), 1)

    async def test_handle_resume_timeout_raises_sandbox_error(self):
        class _SlowRefreshRustClient(_FakeAsyncRustClient):
            def __init__(self):
                super().__init__()
                self._calls = 0

            async def get_sandbox_json_async(self, *, sandbox_id):
                self._calls += 1
                if self._calls == 1:
                    return (
                        "trace-get-sandbox",
                        _sandbox_info_json(
                            "sbx-1",
                            sandbox_url="https://old.sandbox.tensorlake.ai",
                            routing_hint="old-hint",
                        ),
                    )
                await asyncio.sleep(0.2)
                return (
                    "trace-get-sandbox",
                    _sandbox_info_json(
                        "sbx-1",
                        sandbox_url="https://new.sandbox.tensorlake.ai",
                        routing_hint="new-hint",
                    ),
                )

        fake = _SlowRefreshRustClient()
        client = _make_client(fake)
        sandbox = await client.connect("stable-name")

        with self.assertRaisesRegex(SandboxError, "refreshed proxy routing"):
            await sandbox.resume(wait=True, timeout=0.01, poll_interval=0.01)

        self.assertEqual(len(fake.connect_proxy_calls), 1)

    async def test_handle_resume_rebind_failure_leaves_existing_proxy_intact(self):
        class _FailingRebindRustClient(_FakeAsyncRustClient):
            def __init__(self):
                super().__init__()
                self._calls = 0

            async def get_sandbox_json_async(self, *, sandbox_id):
                self._calls += 1
                if self._calls == 1:
                    return (
                        "trace-get-sandbox",
                        _sandbox_info_json(
                            "sbx-1",
                            sandbox_url="https://old.sandbox.tensorlake.ai",
                            routing_hint="old-hint",
                        ),
                    )
                return (
                    "trace-get-sandbox",
                    _sandbox_info_json(
                        "sbx-1",
                        sandbox_url="https://new.sandbox.tensorlake.ai",
                        routing_hint="new-hint",
                    ),
                )

            def connect_proxy(self, **kwargs):
                if self.connect_proxy_calls:
                    raise RuntimeError("boom")
                return super().connect_proxy(**kwargs)

        fake = _FailingRebindRustClient()
        client = _make_client(fake)
        sandbox = await client.connect("stable-name")

        with self.assertRaisesRegex(SandboxError, "boom"):
            await sandbox.resume(wait=True, timeout=2.0, poll_interval=0.01)

        self.assertEqual(sandbox._proxy_url, "https://old.sandbox.tensorlake.ai")
        self.assertEqual(sandbox._base_url, "https://old.sandbox.tensorlake.ai")

    async def test_suspend_waits_on_the_server(self):
        fake = _StatusSequenceRustClient(["running"])
        client = _make_client(fake)

        result = await client.suspend("sbx-1", wait=True, timeout=2.0)

        self.assertEqual(result.trace_id, "trace-suspend")
        self.assertEqual(fake.suspend_calls, ["sbx-1"])
        self.assertEqual(fake.get_calls, 0)

    async def test_resume_waits_on_the_server(self):
        fake = _StatusSequenceRustClient(["suspended"])
        client = _make_client(fake)

        result = await client.resume("sbx-1", wait=True, timeout=2.0)

        self.assertEqual(result.trace_id, "trace-resume")
        self.assertEqual(fake.resume_calls, ["sbx-1"])
        self.assertEqual(fake.get_calls, 0)

    async def test_suspend_polls_until_suspended(self):
        fake = _StatusSequenceRustClient(["running", "suspended"])
        fake.lifecycle_settled = False
        client = _make_client(fake)

        await client.suspend("sbx-1", wait=True, timeout=2.0, poll_interval=0.01)

        self.assertEqual(fake.suspend_calls, ["sbx-1"])
        self.assertGreaterEqual(fake.get_calls, 2)

    async def test_resume_polls_until_running(self):
        fake = _StatusSequenceRustClient(["suspended", "running"])
        fake.lifecycle_settled = False
        client = _make_client(fake)

        await client.resume("sbx-1", wait=True, timeout=2.0, poll_interval=0.01)

        self.assertEqual(fake.resume_calls, ["sbx-1"])
        self.assertGreaterEqual(fake.get_calls, 2)

    async def test_resume_conflict_returns_when_already_running(self):
        class FakeRustError(Exception):
            pass

        class _ConflictRustClient(_StatusSequenceRustClient):
            async def resume_sandbox_and_wait_async(self, *, sandbox_id, wait_sec):
                raise FakeRustError(("remote_api", 409, "superseded"))

        import tensorlake.sandbox.client as sandbox_client_module

        previous = sandbox_client_module.RustCloudSandboxClientError
        try:
            sandbox_client_module.RustCloudSandboxClientError = FakeRustError
            # Another request resumed the sandbox: the resume succeeded.
            fake = _ConflictRustClient(["running"])
            await _make_client(fake).resume("sbx-1", timeout=2.0)
            self.assertEqual(fake.get_calls, 1)

            # The resume failed: the server's answer is raised.
            fake = _ConflictRustClient(["suspended"])
            with self.assertRaises(RemoteAPIError) as raised:
                await _make_client(fake).resume("sbx-1", timeout=2.0)
            self.assertEqual(raised.exception.status_code, 409)
            self.assertEqual(fake.get_calls, 1)
        finally:
            sandbox_client_module.RustCloudSandboxClientError = previous

    async def test_suspend_maps_404_to_sandbox_not_found(self):
        class FakeRustError(Exception):
            pass

        class _NotFoundRustClient:
            def close(self):
                return None

            async def suspend_sandbox_and_wait_async(self, *, sandbox_id, wait_sec):
                raise FakeRustError(
                    ("remote_api", 404, f"sandbox {sandbox_id} not found")
                )

        import tensorlake.sandbox.client as sandbox_client_module

        previous = sandbox_client_module.RustCloudSandboxClientError
        try:
            sandbox_client_module.RustCloudSandboxClientError = FakeRustError
            client = _make_client(_NotFoundRustClient())

            with self.assertRaises(SandboxNotFoundError):
                await client.suspend("missing")
        finally:
            sandbox_client_module.RustCloudSandboxClientError = previous

    async def test_resume_maps_404_to_sandbox_not_found(self):
        class FakeRustError(Exception):
            pass

        class _NotFoundRustClient:
            def close(self):
                return None

            async def resume_sandbox_and_wait_async(self, *, sandbox_id, wait_sec):
                raise FakeRustError(
                    ("remote_api", 404, f"sandbox {sandbox_id} not found")
                )

        import tensorlake.sandbox.client as sandbox_client_module

        previous = sandbox_client_module.RustCloudSandboxClientError
        try:
            sandbox_client_module.RustCloudSandboxClientError = FakeRustError
            client = _make_client(_NotFoundRustClient())

            with self.assertRaises(SandboxNotFoundError):
                await client.resume("missing")
        finally:
            sandbox_client_module.RustCloudSandboxClientError = previous

    async def test_get_maps_404_to_sandbox_not_found(self):
        class FakeRustError(Exception):
            pass

        class _NotFoundRustClient:
            def close(self):
                return None

            async def get_sandbox_json_async(self, *, sandbox_id):
                raise FakeRustError(
                    ("remote_api", 404, f"sandbox {sandbox_id} not found")
                )

        import tensorlake.sandbox.client as sandbox_client_module

        previous = sandbox_client_module.RustCloudSandboxClientError
        try:
            sandbox_client_module.RustCloudSandboxClientError = FakeRustError
            client = _make_client(_NotFoundRustClient())

            with self.assertRaises(SandboxNotFoundError):
                await client.get("missing")
        finally:
            sandbox_client_module.RustCloudSandboxClientError = previous

    async def test_delete_pool_maps_409_to_pool_in_use(self):
        class FakeRustError(Exception):
            pass

        class _PoolInUseRustClient:
            def close(self):
                return None

            async def delete_pool_async(self, *, pool_id):
                raise FakeRustError(("remote_api", 409, f"pool {pool_id} is in use"))

        import tensorlake.sandbox.client as sandbox_client_module

        previous = sandbox_client_module.RustCloudSandboxClientError
        try:
            sandbox_client_module.RustCloudSandboxClientError = FakeRustError
            client = _make_client(_PoolInUseRustClient())

            with self.assertRaises(PoolInUseError):
                await client.delete_pool("pool-1")
        finally:
            sandbox_client_module.RustCloudSandboxClientError = previous

    async def test_pool_network_policy_update_is_sent(self):
        captured: dict[str, str] = {}

        class _PoolRustClient:
            def close(self):
                return None

            async def update_pool_async(self, pool_id, request_json):
                captured["pool_id"] = pool_id
                captured["request_json"] = request_json
                return (
                    "trace-update",
                    json.dumps(
                        {
                            "pool_id": "pool-1",
                            "namespace": "default",
                            "image": "alpine",
                            "resources": {
                                "cpus": 1.0,
                                "memory_mb": 1024,
                                "disk_mb": 1024,
                            },
                        }
                    ),
                )

        client = AsyncSandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = _PoolRustClient()

        await client.update_pool(
            pool_id="pool-1",
            image="alpine",
            disk_mb=25 * 1024,
            network=NetworkConfig(
                allow_internet_access=False, allow_out=[], deny_out=[]
            ),
        )
        request = json.loads(captured["request_json"])
        self.assertEqual(captured["pool_id"], "pool-1")
        self.assertEqual(request["resources"]["disk_mb"], 25 * 1024)
        self.assertNotIn("ephemeral_disk_mb", request["resources"])
        self.assertEqual(request["network"]["allow_internet_access"], False)

        # Omitted keeps the current policy; the sentinel clears it.
        await client.update_pool(pool_id="pool-1", image="alpine")
        request = json.loads(captured["request_json"])
        self.assertNotIn("network", request)
        self.assertNotIn("disk_mb", request["resources"])
        self.assertNotIn("ephemeral_disk_mb", request["resources"])

        await client.update_pool(
            pool_id="pool-1", image="alpine", network=CLEAR_NETWORK_POLICY
        )
        request = json.loads(captured["request_json"])
        self.assertIn("network", request)
        self.assertIsNone(request["network"])

    async def test_pool_network_policy_is_sent_and_returned(self):
        captured: dict[str, str] = {}

        class _PoolRustClient:
            def close(self):
                return None

            async def create_pool_async(self, *, request_json):
                captured["request_json"] = request_json
                return (
                    "trace-create",
                    '{"pool_id":"pool-1","namespace":"default"}',
                )

            async def get_pool_json_async(self, *, pool_id):
                return (
                    "trace-get",
                    json.dumps(
                        {
                            "pool_id": pool_id,
                            "namespace": "default",
                            "image": "alpine",
                            "resources": {
                                "cpus": 1.0,
                                "memory_mb": 1024,
                                "disk_mb": 1024,
                            },
                            "network_policy": {
                                "allow_internet_access": False,
                                "allow_out": ["10.0.0.0/8"],
                                "deny_out": ["192.0.2.0/24"],
                            },
                        }
                    ),
                )

        client = _make_client(_PoolRustClient())
        policy = NetworkConfig(
            allow_internet_access=False,
            allow_out=["10.0.0.0/8"],
            deny_out=["192.0.2.0/24"],
        )

        await client.create_pool(image="alpine", disk_mb=25 * 1024, network=policy)
        request = json.loads(captured["request_json"])
        self.assertEqual(request["resources"]["disk_mb"], 25 * 1024)
        self.assertNotIn("ephemeral_disk_mb", request["resources"])
        self.assertEqual(
            request["network"],
            {
                "allow_internet_access": False,
                "allow_out": ["10.0.0.0/8"],
                "deny_out": ["192.0.2.0/24"],
            },
        )

        pool = await client.get_pool("pool-1")
        self.assertEqual(pool.network_policy, policy)
        self.assertEqual(pool.resources.disk_mb, 1024)

    async def test_snapshot_threads_snapshot_type_to_rust_backend(self):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)

        info = await client.snapshot_and_wait(
            "sbx-1",
            snapshot_type=SnapshotType.FILESYSTEM,
        )

        self.assertEqual(len(fake.create_snapshot_calls), 1)
        sandbox_id, snapshot_type = fake.create_snapshot_calls[0]
        self.assertEqual(sandbox_id, "sbx-1")
        self.assertEqual(snapshot_type, "filesystem")
        self.assertEqual(info.snapshot_id, "snap-1")
        self.assertEqual(info.snapshot_type, SnapshotType.FILESYSTEM)

    async def test_snapshot_and_wait_returns_on_local_ready_by_default(self):
        class _LocalReadyRustClient(_FakeAsyncRustClient):
            async def get_snapshot_json_async(self, *, snapshot_id):
                return (
                    "trace-get",
                    '{"id":"snap-1","namespace":"default","sandbox_id":"sbx-1",'
                    '"base_image":"python:3.12","status":"local_ready"}',
                )

        client = _make_client(_LocalReadyRustClient())

        info = await client.snapshot_and_wait("sbx-1")

        self.assertIs(info.status, SnapshotStatus.LOCAL_READY)
        self.assertIsNone(info.snapshot_uri)

    async def test_snapshot_and_wait_can_wait_for_completed(self):
        class _SnapshotSequenceRustClient(_FakeAsyncRustClient):
            def __init__(self):
                super().__init__()
                self.get_calls = 0

            async def get_snapshot_json_async(self, *, snapshot_id):
                self.get_calls += 1
                status = "local_ready" if self.get_calls == 1 else "completed"
                return (
                    "trace-get",
                    '{"id":"snap-1","namespace":"default","sandbox_id":"sbx-1",'
                    f'"base_image":"python:3.12","status":"{status}",'
                    '"snapshot_uri":"s3://snap-1.tar.zst"}',
                )

        fake = _SnapshotSequenceRustClient()
        client = _make_client(fake)

        info = await client.snapshot_and_wait(
            "sbx-1",
            poll_interval=0,
            wait_until=SnapshotWaitCondition.COMPLETED,
        )

        self.assertIs(info.status, SnapshotStatus.COMPLETED)
        self.assertEqual(fake.get_calls, 2)

    async def test_snapshot_omits_snapshot_type_when_none(self):
        fake = _FakeAsyncRustClient()
        client = _make_client(fake)

        await client.snapshot_and_wait("sbx-1")

        self.assertEqual(len(fake.create_snapshot_calls), 1)
        _, snapshot_type = fake.create_snapshot_calls[0]
        self.assertIsNone(snapshot_type)

    async def test_snapshot_wait_does_not_treat_future_status_as_ready(self):
        class _FutureStatusClient(_FakeAsyncRustClient):
            get_calls = 0

            async def get_snapshot_json_async(self, *, snapshot_id):
                self.get_calls += 1
                status = "future_status" if self.get_calls == 1 else "local_ready"
                return "trace-get", json.dumps(
                    {
                        "id": "snap-1",
                        "namespace": "default",
                        "sandbox_id": "sbx-1",
                        "status": status,
                    }
                )

        fake = _FutureStatusClient()
        info = await _make_client(fake).snapshot_and_wait("sbx-1", poll_interval=0)
        self.assertIs(info.status, SnapshotStatus.LOCAL_READY)
        self.assertEqual(fake.get_calls, 2)


if __name__ == "__main__":
    unittest.main()
