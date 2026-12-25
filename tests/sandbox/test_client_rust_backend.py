import json
import unittest
from functools import partial
from unittest.mock import patch

from tensorlake.sandbox import (
    CLEAR_NETWORK_POLICY,
    GpuModel,
    GpuRequest,
    NetworkConfig,
    PendingSandbox,
    PoolInUseError,
    Sandbox,
    SandboxCapability,
    SandboxInfo,
    SandboxNotFoundError,
    SandboxNotRoutableError,
    SandboxPending,
    SandboxPoolInfo,
    SandboxStatus,
    SnapshotStatus,
    SnapshotType,
    SnapshotWaitCondition,
    _defaults,
)
from tensorlake.sandbox.client import SandboxClient
from tensorlake.sandbox.exceptions import RemoteAPIError, SandboxError
from tensorlake.sandbox.models import (
    CreateSnapshotResponse,
    ListSnapshotsResponse,
    SnapshotInfo,
)


def _pending_from_create(create_json: str) -> str:
    """Render a scripted ``create_sandbox`` payload as a ``wait: false``
    acknowledgement (a legacy server answers the blocking shape verbatim)."""
    payload = json.loads(create_json)
    payload["state"] = payload.pop("status", "pending")
    return json.dumps(payload)


def _emulate_wait(fake, sandbox_id: str, *, max_polls: int = 5, async_: bool = False):
    """Emulate the Rust polling loop in a fake: poll ``get`` until the
    sandbox leaves ``pending`` or ``max_polls`` observations pass. The real
    loop (sleeps, transient retries, timeouts) is tested in Rust."""
    last = None
    for _ in range(max_polls):
        if async_:
            return None  # unreachable: async fakes use _emulate_wait_async
        _, info_json = fake.get_sandbox_json(sandbox_id)
        last = info_json
        if json.loads(info_json).get("status", "pending") != "pending":
            return info_json
    return last


class _FakeRustProxyClient:
    def __init__(self, base_url: str):
        self._base_url = base_url

    def base_url(self):
        return self._base_url

    def close(self):
        pass


class _FakeRustClient:
    def __init__(self):
        self.create_request_json = None
        self.update_request_json = None
        self.last_get_sandbox_id = None
        self.create_snapshot_calls: list[tuple[str, str | None]] = []
        self.copy_calls: list[tuple[str, int]] = []
        self.suspend_calls: list[str] = []
        self.resume_calls: list[str] = []
        self.connect_proxy_calls: list[dict] = []
        self.wait_calls: list[dict] = []
        self.delete_calls: list[str] = []

    def __copy__(self):
        # This spy has no close state. Copies record calls on the same backend.
        return self

    def close(self):
        return None

    def create_sandbox_and_wait(self, *, request_json):
        return self.create_sandbox(request_json)

    def create_sandbox_no_wait(self, *, request_json):
        trace_id, response_json = self.create_sandbox(request_json)
        return trace_id, _pending_from_create(response_json)

    def wait_for_sandbox(self, *, sandbox_id, timeout_sec, poll_interval_sec=None):
        self.wait_calls.append(
            {
                "sandbox_id": sandbox_id,
                "timeout_sec": timeout_sec,
                "poll_interval_sec": poll_interval_sec,
            }
        )
        return "trace-wait", _emulate_wait(self, sandbox_id)

    def delete_sandbox(self, *, sandbox_id):
        self.delete_calls.append(sandbox_id)
        return "trace-delete"

    def suspend_sandbox(self, sandbox_id):
        self.suspend_calls.append(sandbox_id)

    def resume_sandbox(self, sandbox_id):
        self.resume_calls.append(sandbox_id)

    def suspend_sandbox_and_wait(self, *, sandbox_id, wait_sec):
        self.suspend_calls.append(sandbox_id)
        return "trace-suspend", True

    def resume_sandbox_and_wait(self, *, sandbox_id, wait_sec):
        self.resume_calls.append(sandbox_id)
        return "trace-resume", True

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
        return _FakeRustProxyClient(proxy_url)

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

    def create_snapshot(self, sandbox_id, snapshot_type=None):
        self.create_snapshot_calls.append((sandbox_id, snapshot_type))
        return (
            "trace-create",
            '{"snapshot_id":"snap-1","status":"in_progress"}',
        )

    def get_snapshot_json(self, snapshot_id):
        return (
            "trace-get",
            '{"id":"snap-1","namespace":"default","sandbox_id":"sbx-1",'
            '"base_image":"python:3.12","status":"completed",'
            '"snapshot_type":"filesystem",'
            '"snapshot_uri":"s3://snap-1.tar.zst"}',
        )

    def create_sandbox(self, request_json):
        self.create_request_json = request_json
        return ("trace-create-sandbox", '{"sandbox_id":"sbx-1","status":"pending"}')

    def copy_sandbox(self, *, sandbox_id, times):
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

    def list_sandboxes_json(self):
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

    def get_sandbox_json(self, sandbox_id):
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

    def update_sandbox(self, sandbox_id, request_json):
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

    def create_sandbox(self, request_json):
        self.create_calls += 1
        return (
            "trace-create-sandbox",
            '{"sandbox_id":"sbx-1","status":"running",'
            '"sandbox_url":"https://sbx-1.sandbox.tensorlake.ai"}',
        )

    def create_sandbox_and_wait(self, *, request_json):
        return self.create_sandbox(request_json)

    def create_sandbox_no_wait(self, *, request_json):
        trace_id, response_json = self.create_sandbox(request_json)
        return trace_id, _pending_from_create(response_json)

    def wait_for_sandbox(self, *, sandbox_id, timeout_sec, poll_interval_sec=None):
        self.wait_calls.append({"sandbox_id": sandbox_id, "timeout_sec": timeout_sec})
        return "trace-wait", json.dumps(
            {
                "id": sandbox_id,
                "namespace": "default",
                "status": "pending",
                "pending_reason": "no_resources_available",
                "resources": {"cpus": 1.0, "memory_mb": 512, "disk_mb": 1024},
            }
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

    def delete_sandbox(self, *, sandbox_id):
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


class TestSandboxClientRustBackend(unittest.TestCase):
    def setUp(self):
        _RecordingCreateRustClient.instances = []

    def test_create_configuration_failure_preserves_diagnostic_fields(self):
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

        class FailedClient(_FakeRustClient):
            def create_sandbox(self, request_json):
                raise FakeRustError(("remote_api", 422, body))

        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = FailedClient()
        with patch(
            "tensorlake.sandbox.client.RustCloudSandboxClientError", FakeRustError
        ):
            with self.assertRaises(RemoteAPIError) as caught:
                client.create()
        error = caught.exception
        self.assertEqual(error.status_code, 422)
        self.assertEqual(error.sandbox_id, "sbx-config")
        self.assertEqual(error.reason, "ConfigurationError")
        self.assertEqual(error.error_details, diagnosis)
        self.assertEqual(error.message, body)
        self.assertIn(
            f"Sandbox sbx-config failed (ConfigurationError): {diagnosis}", str(error)
        )

    def test_create_and_connect_reports_immediate_failure_without_polling(self):
        class FailedClient(_FakeRustClient):
            def create_sandbox(self, request_json):
                return "trace-failed", json.dumps(
                    {
                        "sandbox_id": "sbx-config",
                        "status": "failed",
                        "reason": "ConfigurationError",
                        "error_details": "Cannot shrink rootfs from 20 GiB to 10 GiB",
                    }
                )

            def get_sandbox_json(self, sandbox_id):
                raise AssertionError("An explicit failure must not be polled")

        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = FailedClient()
        with self.assertRaisesRegex(
            SandboxError, "ConfigurationError.*Cannot shrink rootfs"
        ):
            client.create_and_connect()

    def test_constructor_passes_default_request_timeout_to_rust_backend(self):
        class _RecordingRustClient:
            kwargs = None

            def __init__(self, **kwargs):
                type(self).kwargs = kwargs

            def close(self):
                return None

        with patch(
            "tensorlake.sandbox.client.RustCloudSandboxClient",
            _RecordingRustClient,
        ):
            SandboxClient(api_url="http://localhost:8900", api_key="k", _internal=True)

        self.assertEqual(
            _RecordingRustClient.kwargs["request_timeout_sec"],
            _defaults.DEFAULT_HTTP_TIMEOUT_SEC,
        )

    def test_constructor_passes_custom_request_timeout_to_rust_backend(self):
        class _RecordingRustClient:
            kwargs = None

            def __init__(self, **kwargs):
                type(self).kwargs = kwargs

            def close(self):
                return None

        with patch(
            "tensorlake.sandbox.client.RustCloudSandboxClient",
            _RecordingRustClient,
        ):
            SandboxClient(
                api_url="http://localhost:8900",
                api_key="k",
                request_timeout=123.0,
                _internal=True,
            )

        self.assertEqual(_RecordingRustClient.kwargs["request_timeout_sec"], 123.0)

    def test_create_and_connect_uses_per_call_request_timeout_for_initial_create(self):
        with patch(
            "tensorlake.sandbox.client.RustCloudSandboxClient",
            _RecordingCreateRustClient,
        ):
            client = SandboxClient(
                api_url="http://localhost:8900",
                api_key="k",
                request_timeout=300.0,
                _internal=True,
            )
            client.create_and_connect(image="python:3.11", request_timeout=10.0)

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

    def test_sandbox_create_uses_startup_timeout_for_initial_create(self):
        from tensorlake.sandbox.sandbox import Sandbox

        with patch(
            "tensorlake.sandbox.client.RustCloudSandboxClient",
            _RecordingCreateRustClient,
        ):
            Sandbox.create(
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

    def test_sandbox_create_uses_default_request_timeout_when_unspecified(self):
        from tensorlake.sandbox.sandbox import Sandbox

        with patch(
            "tensorlake.sandbox.client.RustCloudSandboxClient",
            _RecordingCreateRustClient,
        ):
            Sandbox.create(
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

    def test_sandbox_proxy_client_does_not_receive_default_request_timeout(self):
        from tensorlake.sandbox.sandbox import Sandbox

        class _RecordingProxyRustClient:
            kwargs = None

            def __init__(self, **kwargs):
                type(self).kwargs = kwargs

            def base_url(self):
                return "https://sbx-1.sandbox.tensorlake.ai"

        with patch(
            "tensorlake.sandbox.sandbox.RustCloudSandboxProxyClient",
            _RecordingProxyRustClient,
        ):
            Sandbox(
                identifier="sbx-1",
                proxy_url="https://sandbox.tensorlake.ai",
                api_key="k",
            )

        self.assertNotIn("request_timeout_sec", _RecordingProxyRustClient.kwargs)

    def test_sandbox_proxy_client_receives_explicit_request_timeout(self):
        from tensorlake.sandbox.sandbox import Sandbox

        class _RecordingProxyRustClient:
            kwargs = None

            def __init__(self, **kwargs):
                type(self).kwargs = kwargs

            def base_url(self):
                return "https://sbx-1.sandbox.tensorlake.ai"

        with patch(
            "tensorlake.sandbox.sandbox.RustCloudSandboxProxyClient",
            _RecordingProxyRustClient,
        ):
            Sandbox(
                identifier="sbx-1",
                proxy_url="https://sandbox.tensorlake.ai",
                api_key="k",
                request_timeout=10.0,
            )

        self.assertEqual(
            _RecordingProxyRustClient.kwargs["request_timeout_sec"],
            10.0,
        )

    def test_sandbox_connect_forwards_explicit_proxy_request_timeout(self):
        from tensorlake.sandbox.sandbox import Sandbox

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
            "tensorlake.sandbox.client.RustCloudSandboxClient",
            _RecordingRustClient,
        ):
            sandbox = Sandbox.connect(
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

    def test_sandbox_connect_does_not_forward_default_proxy_request_timeout(self):
        from tensorlake.sandbox.sandbox import Sandbox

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
            "tensorlake.sandbox.client.RustCloudSandboxClient",
            _RecordingRustClient,
        ):
            sandbox = Sandbox.connect(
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

    def test_create_and_connect_leaves_a_pending_sandbox_queued_on_timeout(self):
        # ADR 0086: a wait that runs out raises SandboxPending with the id and
        # never deletes the sandbox, which keeps its place in the queue.
        class _TimeoutCreateRustClient(_RecordingCreateRustClient):
            def create_sandbox_and_wait(self, *, request_json):
                self.create_calls += 1
                self.request_json = request_json
                # The server's own wait ran out: a 504 `timeout` record.
                return (
                    "trace-create-sandbox",
                    '{"sandbox_id":"sbx-timeout","status":"timeout"}',
                )

        with patch(
            "tensorlake.sandbox.client.RustCloudSandboxClient",
            _TimeoutCreateRustClient,
        ):
            client = SandboxClient(
                api_url="http://localhost:8900",
                api_key="k",
                request_timeout=300.0,
                _internal=True,
            )
            with self.assertRaises(SandboxPending) as caught:
                client.create_and_connect(image="python:3.11", request_timeout=10.0)

        pending = caught.exception
        self.assertEqual(pending.sandbox_id, "sbx-timeout")
        self.assertEqual(pending.pending_reason, "no_resources_available")
        self.assertEqual(pending.reason, "no_resources_available")
        self.assertIn("sbx-timeout", str(pending))
        self.assertIn("keeps its place in the queue", str(pending))
        request_client = _TimeoutCreateRustClient.instances[1]
        self.assertEqual(request_client.delete_calls, [])
        # The server waited (no `wait: false`); the leftover poll used the
        # caller's budget.
        self.assertNotIn("wait", json.loads(request_client.request_json))
        self.assertEqual(request_client.wait_calls[0]["sandbox_id"], "sbx-timeout")
        self.assertLessEqual(request_client.wait_calls[0]["timeout_sec"], 10.0)

    def test_create_and_connect_cancel_on_timeout_restores_delete_then_raise(self):
        class _TimeoutCreateRustClient(_RecordingCreateRustClient):
            def create_sandbox(self, request_json):
                self.create_calls += 1
                return (
                    "trace-create-sandbox",
                    '{"sandbox_id":"sbx-timeout","status":"timeout"}',
                )

        with patch(
            "tensorlake.sandbox.client.RustCloudSandboxClient",
            _TimeoutCreateRustClient,
        ):
            client = SandboxClient(
                api_url="http://localhost:8900",
                api_key="k",
                request_timeout=300.0,
                _internal=True,
            )
            with self.assertRaisesRegex(SandboxError, "did not start within 10s"):
                client.create_and_connect(
                    image="python:3.11", request_timeout=10.0, cancel_on_timeout=True
                )

        self.assertEqual(
            _TimeoutCreateRustClient.instances[1].delete_calls,
            ["sbx-timeout"],
        )

    def test_create_sends_wait_false_only_for_a_pending_handle(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FakeRustClient()
        client._rust_client = fake

        response = client.create(
            image="python:3.11", max_pending_secs=2700, name="job-17"
        )

        # The blocking create keeps the wire unchanged: no `wait` key.
        body = json.loads(fake.create_request_json)
        self.assertNotIn("wait", body)
        self.assertEqual(body["max_pending_secs"], 2700)
        self.assertEqual(body["name"], "job-17")
        self.assertEqual(response.status, SandboxStatus.PENDING)

        pending = client.create(image="python:3.11", name="job-18", wait=False)
        self.assertIsInstance(pending, PendingSandbox)
        self.assertIs(json.loads(fake.create_request_json)["wait"], False)

    def test_create_omits_an_unset_bound(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FakeRustClient()
        client._rust_client = fake
        client.create(image="python:3.11")
        self.assertNotIn("max_pending_secs", json.loads(fake.create_request_json))

    def test_create_wait_false_returns_the_pending_handle(self):
        class _AcceptedRustClient(_FakeRustClient):
            def create_sandbox_no_wait(self, *, request_json):
                self.create_request_json = request_json
                return "trace-accepted", json.dumps(
                    {
                        "sandbox_id": "sbx-queued",
                        "name": "coreauto-run-17",
                        "state": "pending",
                        "pending_reason": "scheduling",
                    }
                )

        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _AcceptedRustClient()
        client._rust_client = fake

        pending = client.create(
            name="coreauto-run-17",
            max_pending_secs=45 * 60,
            image="python:3.11",
            wait=False,
        )

        self.assertIsInstance(pending, PendingSandbox)
        self.assertEqual(pending.trace_id, "trace-accepted")
        self.assertEqual(pending.sandbox_id, "sbx-queued")
        self.assertEqual(pending.name, "coreauto-run-17")
        self.assertEqual(pending.state, SandboxStatus.PENDING)
        self.assertEqual(pending.pending_reason, "scheduling")
        self.assertEqual(json.loads(fake.create_request_json)["max_pending_secs"], 2700)
        self.assertEqual(fake.wait_calls, [], "create(wait=False) never waits")
        # The handle looks at the sandbox with one GET.
        self.assertEqual(pending.status().status, SandboxStatus.RUNNING)
        self.assertEqual(fake.last_get_sandbox_id, "sbx-queued")

    def test_create_rejects_a_negative_pending_bound(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = _FakeRustClient()
        with self.assertRaisesRegex(SandboxError, "max_pending_secs"):
            client.create(max_pending_secs=-1, wait=False)

    def test_ready_returns_a_connected_sandbox(self):
        class _ReadyRustClient(_FakeRustClient):
            def wait_for_sandbox(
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
                    | {"name": "queued-name"}
                )

        client = SandboxClient(api_url="https://api.tensorlake.ai", api_key="k")
        fake = _ReadyRustClient()
        client._rust_client = fake

        pending = client.create(image="python:3.11", wait=False)
        pending.sandbox_id = "sbx-ready"
        sandbox = pending.ready(timeout=45.0, poll_interval=0.5)

        self.assertEqual(
            fake.wait_calls, [{"timeout_sec": 45.0, "poll_interval_sec": 0.5}]
        )
        self.assertEqual(sandbox.sandbox_id, "sbx-ready")
        self.assertEqual(sandbox.name, "queued-name")
        self.assertEqual(sandbox.info().status, SandboxStatus.RUNNING)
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
        # A handle from client.create(wait=False).ready() is not owned:
        # closing it must not terminate.
        self.assertFalse(sandbox._owns_sandbox)
        self.assertEqual(fake.delete_calls, [])

    def test_ready_raises_pending_without_deleting(self):
        class _StillPendingRustClient(_FakeRustClient):
            def wait_for_sandbox(
                self, *, sandbox_id, timeout_sec, poll_interval_sec=None
            ):
                return "trace-wait", json.dumps(
                    _sandbox_info_payload(sandbox_id, status="pending")
                    | {"pending_reason": "pool_at_capacity"}
                )

        client = SandboxClient(api_url="https://api.tensorlake.ai", api_key="k")
        fake = _StillPendingRustClient()
        client._rust_client = fake

        pending = client.create(image="python:3.11", wait=False)
        with self.assertRaises(SandboxPending) as caught:
            pending.ready(timeout=30.0)
        self.assertEqual(caught.exception.sandbox_id, "sbx-1")
        self.assertEqual(caught.exception.pending_reason, "pool_at_capacity")
        self.assertEqual(caught.exception.timeout, 30.0)
        self.assertEqual(fake.delete_calls, [])
        self.assertEqual(fake.connect_proxy_calls, [])

        # Calling ready() again keeps waiting on the same handle.
        with self.assertRaises(SandboxPending):
            pending.ready(timeout=30.0)

        with self.assertRaisesRegex(SandboxError, "did not start within 30s"):
            pending.ready(timeout=30.0, cancel_on_timeout=True)
        self.assertEqual(fake.delete_calls, ["sbx-1"])

    def test_ready_surfaces_no_capacity_with_the_reason(self):
        class _NoCapacityRustClient(_FakeRustClient):
            def wait_for_sandbox(
                self, *, sandbox_id, timeout_sec, poll_interval_sec=None
            ):
                return "trace-wait", json.dumps(
                    _sandbox_info_payload(sandbox_id, status="terminated")
                    | {
                        "termination_reason": "no_capacity",
                        "pending_reason": "no_executors_available",
                        "error_details": "no host could place 4 CPUs within 1800s",
                    }
                )

        client = SandboxClient(api_url="https://api.tensorlake.ai", api_key="k")
        client._rust_client = _NoCapacityRustClient()

        with self.assertRaises(SandboxError) as caught:
            client.create(image="python:3.11", wait=False).ready(timeout=5.0)
        self.assertNotIsInstance(caught.exception, SandboxPending)
        self.assertEqual(caught.exception.reason, "no_capacity")
        self.assertEqual(caught.exception.sandbox_id, "sbx-1")
        self.assertIn("no_capacity", str(caught.exception))
        self.assertIn("no host could place", str(caught.exception))

    def test_ready_reports_a_cancelled_sandbox(self):
        class _CancelledRustClient(_FakeRustClient):
            def wait_for_sandbox(
                self, *, sandbox_id, timeout_sec, poll_interval_sec=None
            ):
                return "trace-wait", json.dumps(
                    _sandbox_info_payload(sandbox_id, status="terminated")
                    | {"termination_reason": "cancelled"}
                )

        client = SandboxClient(api_url="https://api.tensorlake.ai", api_key="k")
        client._rust_client = _CancelledRustClient()
        with self.assertRaises(SandboxError) as caught:
            client.create(image="python:3.11", wait=False).ready(timeout=5.0)
        self.assertEqual(caught.exception.reason, "cancelled")

    def test_ready_maps_404_to_not_found(self):
        class FakeRustError(Exception):
            pass

        class _MissingRustClient(_FakeRustClient):
            def wait_for_sandbox(self, **kwargs):
                raise FakeRustError(("remote_api", 404, "not found"))

        client = SandboxClient(api_url="https://api.tensorlake.ai", api_key="k")
        client._rust_client = _MissingRustClient()
        with patch(
            "tensorlake.sandbox.client.RustCloudSandboxClientError", FakeRustError
        ):
            with self.assertRaises(SandboxNotFoundError):
                client.create(image="python:3.11", wait=False).ready(timeout=1.0)

    def test_sandbox_create_wait_false_then_ready(self):
        from tensorlake.sandbox.sandbox import Sandbox

        class _QueuedRustClient(_RecordingCreateRustClient):
            def create_sandbox_no_wait(self, *, request_json):
                self.create_calls += 1
                self.request_json = request_json
                return "trace-accepted", json.dumps(
                    {
                        "sandbox_id": "sbx-q",
                        "state": "pending",
                        "pending_reason": "scheduling",
                    }
                )

            def wait_for_sandbox(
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
            "tensorlake.sandbox.client.RustCloudSandboxClient", _QueuedRustClient
        ):
            pending = Sandbox.create(
                image="python:3.11",
                api_url="http://localhost:8900",
                api_key="k",
                wait=False,
            )
            self.assertIsInstance(pending, PendingSandbox)
            self.assertEqual(pending.sandbox_id, "sbx-q")
            self.assertEqual(pending.state, SandboxStatus.PENDING)
            self.assertIs(
                json.loads(_QueuedRustClient.instances[0].request_json)["wait"], False
            )
            sandbox = pending.ready(timeout=30)

        self.assertEqual(sandbox.sandbox_id, "sbx-q")
        # A handle from Sandbox.create(wait=False).ready() owns the sandbox,
        # like one from Sandbox.create().
        self.assertTrue(sandbox._owns_sandbox)
        self.assertEqual(
            _QueuedRustClient.instances[0].wait_calls,
            [{"sandbox_id": "sbx-q", "timeout_sec": 30.0}],
        )

    def test_sandbox_create_wait_false_rejects_pool_id(self):
        from tensorlake.sandbox.sandbox import Sandbox

        with patch(
            "tensorlake.sandbox.client.RustCloudSandboxClient",
            _RecordingCreateRustClient,
        ):
            with self.assertRaisesRegex(SandboxError, "pool_id"):
                Sandbox.create(
                    pool_id="pool-1",
                    api_url="http://localhost:8900",
                    api_key="k",
                    wait=False,
                )

    def test_connect_accepts_sandbox_name(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")

        with patch("tensorlake.sandbox.sandbox.Sandbox") as sandbox_cls:
            sandbox_cls.return_value.sandbox_id = "stable-name"

            sandbox = client.connect(
                "stable-name", proxy_url="https://sandbox.tensorlake.ai"
            )

            self.assertEqual(sandbox.sandbox_id, "stable-name")

    def test_connect_rejects_conflicting_identifier_aliases(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")

        with self.assertRaisesRegex(SandboxError, "Provide only one of"):
            client.connect("stable-name", sandbox_id="sbx-123")

    def test_get_reads_network_policy_from_server_response(self):
        policy = {
            "allow_internet_access": False,
            "allow_out": [],
            "deny_out": ["198.51.100.0/24"],
        }

        class _NetworkRustClient(_FakeRustClient):
            def get_sandbox_json(self, sandbox_id):
                self.last_get_sandbox_id = sandbox_id
                return (
                    "trace-get-sandbox",
                    _sandbox_info_json(sandbox_id, network_policy=policy),
                )

            def list_sandboxes_json(self):
                sandbox = _sandbox_info_payload("sbx-1", network_policy=policy)
                return ("trace-list-sandboxes", json.dumps({"sandboxes": [sandbox]}))

        client = SandboxClient(api_url="https://api.tensorlake.ai", api_key="k")
        client._rust_client = _NetworkRustClient()

        expected = NetworkConfig(
            allow_internet_access=False, deny_out=["198.51.100.0/24"]
        )
        info = client.get("sbx-1")
        self.assertEqual(info.network_policy, expected)
        with self.assertWarns(DeprecationWarning):
            self.assertEqual(info.network, expected)

        listed = list(client.list())
        self.assertEqual(listed[0].network_policy, expected)

    def test_sandbox_info_separates_network_membership_from_policy(self):
        payload = _sandbox_info_payload("sbx-1")
        payload["network"] = {
            "network": "build-net",
            "address": "10.42.0.10",
            "cidr": "10.42.0.0/24",
        }
        payload["virtual_ip"] = "100.64.0.19"
        info = SandboxInfo.model_validate(payload)
        self.assertIsNone(info.network_policy)
        self.assertEqual(info.network_membership.address, "10.42.0.10")
        self.assertEqual(info.virtual_ip, "100.64.0.19")

    def test_connect_prefers_server_sandbox_url_when_proxy_url_omitted(self):
        client = SandboxClient(api_url="https://api.tensorlake.ai", api_key="k")
        fake = _FakeRustClient()
        client._rust_client = fake

        sandbox = client.connect("stable-name")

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

    def test_connect_uses_env_proxy_override_when_server_url_missing(self):
        class _NoSandboxUrlRustClient(_FakeRustClient):
            def get_sandbox_json(self, sandbox_id):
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

        client = SandboxClient(api_url="https://api.tensorlake.ai", api_key="k")
        fake = _NoSandboxUrlRustClient()
        client._rust_client = fake

        with patch.dict(
            "os.environ",
            {"TENSORLAKE_SANDBOX_PROXY_URL": "https://override.example.com"},
        ):
            sandbox = client.connect("stable-name")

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

    def test_connect_waits_for_a_pending_sandbox(self):
        # ADR 0086: connect on a queued sandbox polls it instead of failing
        # with SandboxNotRoutableError.
        class _StartingRustClient(_FakeRustClient):
            def __init__(self):
                super().__init__()
                self.get_calls = 0

            def get_sandbox_json(self, sandbox_id):
                self.get_calls += 1
                self.last_get_sandbox_id = sandbox_id
                status = "pending" if self.get_calls == 1 else "running"
                return (
                    "trace-get-sandbox",
                    _sandbox_info_json(
                        "sbx-1",
                        status=status,
                        sandbox_url=(
                            "https://sbx-1.sandbox.tensorlake.ai"
                            if status == "running"
                            else None
                        ),
                        routing_hint="hint-1" if status == "running" else None,
                    ),
                )

        client = SandboxClient(
            api_url="https://api.tensorlake.ai",
            api_key="k",
            request_timeout=42.0,
            _internal=True,
        )
        fake = _StartingRustClient()
        client._rust_client = fake

        sandbox = client.connect("stable-name")

        self.assertEqual(sandbox.sandbox_id, "sbx-1")
        self.assertEqual(fake.wait_calls[0]["sandbox_id"], "sbx-1")
        self.assertEqual(fake.wait_calls[0]["timeout_sec"], 42.0)
        self.assertEqual(
            fake.connect_proxy_calls,
            [
                {
                    "proxy_url": "https://sbx-1.sandbox.tensorlake.ai",
                    "sandbox_id": "sbx-1",
                    "routing_hint": "hint-1",
                }
            ],
        )

    def test_connect_raises_pending_when_the_sandbox_stays_queued(self):
        # A sandbox still queued after the request timeout surfaces as
        # SandboxPending; it is never deleted and no proxy handle is built.
        class _PendingRustClient(_FakeRustClient):
            def get_sandbox_json(self, sandbox_id):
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

        client = SandboxClient(api_url="https://api.tensorlake.ai", api_key="k")
        fake = _PendingRustClient()
        client._rust_client = fake

        with self.assertRaises(SandboxPending) as ctx:
            client.connect("stable-name", request_timeout=3.0)

        self.assertEqual(ctx.exception.sandbox_id, "sbx-1")
        self.assertEqual(fake.wait_calls[-1]["timeout_sec"], 3.0)
        self.assertEqual(fake.connect_proxy_calls, [])
        self.assertEqual(fake.delete_calls, [])

    def test_connect_raises_not_routable_for_a_settled_sandbox_without_routing(self):
        # A settled (not pending) sandbox with no sandbox_url still surfaces
        # SandboxNotRoutableError, which get_or_create handles.
        class _UnroutableRustClient(_FakeRustClient):
            def get_sandbox_json(self, sandbox_id):
                return "trace-get-sandbox", _sandbox_info_json(
                    "sbx-1", status="suspending"
                )

        client = SandboxClient(api_url="https://api.tensorlake.ai", api_key="k")
        fake = _UnroutableRustClient()
        client._rust_client = fake

        with self.assertRaises(SandboxNotRoutableError) as ctx:
            client.connect("stable-name")

        self.assertEqual(ctx.exception.sandbox_id, "sbx-1")
        self.assertEqual(ctx.exception.status, SandboxStatus.SUSPENDING)
        self.assertEqual(fake.connect_proxy_calls, [])

    def test_create_uses_rust_backend(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FakeRustClient()
        client._rust_client = fake

        response = client.create(image="python:3.11", cpus=2.0)

        self.assertEqual(response.sandbox_id, "sbx-1")
        request_json = json.loads(fake.create_request_json)
        self.assertEqual(request_json["image"], "python:3.11")
        self.assertEqual(request_json["resources"]["cpus"], 2.0)
        self.assertEqual(request_json["resources"]["memory_mb"], 1024)

    def test_creation_access_settings_reach_rust(self):
        class RunningClient(_FakeRustClient):
            def create_sandbox(self, request_json):
                self.create_request_json = request_json
                return (
                    "trace-create",
                    '{"sandbox_id":"sbx-1","status":"running",'
                    '"sandbox_url":"https://sbx-1.example.test"}',
                )

        fake = RunningClient()
        with (
            patch("tensorlake.sandbox.client._RUST_SANDBOX_CLIENT_AVAILABLE", True),
            patch(
                "tensorlake.sandbox.client.RustCloudSandboxClient", return_value=fake
            ),
        ):
            client = SandboxClient(api_key="k", api_url="http://localhost:8900")
            create_calls = (
                client.create,
                partial(client.create, wait=False),
                client.create_and_connect,
                partial(Sandbox.create, api_key="k", api_url="http://localhost:8900"),
                partial(
                    Sandbox.create,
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
                            create(snapshot_id=snapshot_id, **options)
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

    def test_create_rejects_invalid_exposed_ports_before_sending(self):
        fake = _FakeRustClient()
        with (
            patch("tensorlake.sandbox.client._RUST_SANDBOX_CLIENT_AVAILABLE", True),
            patch(
                "tensorlake.sandbox.client.RustCloudSandboxClient", return_value=fake
            ),
        ):
            client = SandboxClient(api_key="k", api_url="http://localhost:8900")
            for wait in (True, False):
                for port in (0, -1, 65536, 9501, True, False, 8080.5, "8080"):
                    with self.subTest(wait=wait, port=port):
                        with self.assertRaises(SandboxError):
                            client.create(wait=wait, exposed_ports=[port])
            self.assertFalse(fake.create_request_json)

    def test_pool_creation_rejects_access_overrides_before_claiming(self):
        fake = _FakeRustClient()
        with (
            patch("tensorlake.sandbox.client._RUST_SANDBOX_CLIENT_AVAILABLE", True),
            patch(
                "tensorlake.sandbox.client.RustCloudSandboxClient", return_value=fake
            ),
            patch.object(SandboxClient, "claim") as claim,
        ):
            client = SandboxClient(api_key="k", api_url="http://localhost:8900")
            for create in (
                client.create_and_connect,
                partial(Sandbox.create, api_key="k", api_url="http://localhost:8900"),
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
                            create(pool_id="pool-1", **options)
            claim.assert_not_called()
            self.assertFalse(fake.create_request_json)
            self.assertEqual(fake.connect_proxy_calls, [])

    def test_create_snapshot_restore_inherits_resources_when_omitted(self):
        fake = _FakeRustClient()
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = fake

        client.create(snapshot_id="snap-memory")

        request_json = json.loads(fake.create_request_json)
        self.assertEqual(request_json["snapshot_id"], "snap-memory")
        self.assertNotIn("resources", request_json)

    def test_create_snapshot_restore_sends_only_explicit_resource_overrides(self):
        fake = _FakeRustClient()
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = fake

        client.create(snapshot_id="snap-memory", cpus=2.0)

        request_json = json.loads(fake.create_request_json)
        self.assertEqual(request_json["resources"], {"cpus": 2.0})

    def test_create_sends_gpu_request(self):
        fake = _FakeRustClient()
        with (
            patch("tensorlake.sandbox.client._RUST_SANDBOX_CLIENT_AVAILABLE", True),
            patch(
                "tensorlake.sandbox.client.RustCloudSandboxClient",
                return_value=fake,
            ),
        ):
            client = SandboxClient(api_url="http://localhost:8900", api_key="k")
            client.create(gpus=1, gpu_model="A10")

        request_json = json.loads(fake.create_request_json)
        self.assertEqual(
            request_json["resources"]["gpus"], [{"count": 1, "model": "A10"}]
        )

    def test_create_sends_gpu_request_with_default_model(self):
        fake = _FakeRustClient()
        with (
            patch("tensorlake.sandbox.client._RUST_SANDBOX_CLIENT_AVAILABLE", True),
            patch(
                "tensorlake.sandbox.client.RustCloudSandboxClient",
                return_value=fake,
            ),
        ):
            client = SandboxClient(api_url="http://localhost:8900", api_key="k")
            client.create(gpus=1)

        request_json = json.loads(fake.create_request_json)
        self.assertEqual(
            request_json["resources"]["gpus"], [{"count": 1, "model": "A10"}]
        )

    def test_create_supports_all_gpu_models(self):
        fake = _FakeRustClient()
        with (
            patch("tensorlake.sandbox.client._RUST_SANDBOX_CLIENT_AVAILABLE", True),
            patch(
                "tensorlake.sandbox.client.RustCloudSandboxClient",
                return_value=fake,
            ),
        ):
            client = SandboxClient(api_url="http://localhost:8900", api_key="k")
            for model in GpuModel:
                client.create(gpus=2, gpu_model=model)
                request_json = json.loads(fake.create_request_json)
                self.assertEqual(
                    request_json["resources"]["gpus"],
                    [{"count": 2, "model": model.value}],
                )

            client.create(gpu=GpuRequest(count=2, model=GpuModel.H100))
            request_json = json.loads(fake.create_request_json)
            self.assertEqual(
                request_json["resources"]["gpus"],
                [{"count": 2, "model": "H100"}],
            )

    def test_create_rejects_unknown_gpu_model(self):
        fake = _FakeRustClient()
        with (
            patch("tensorlake.sandbox.client._RUST_SANDBOX_CLIENT_AVAILABLE", True),
            patch(
                "tensorlake.sandbox.client.RustCloudSandboxClient",
                return_value=fake,
            ),
        ):
            client = SandboxClient(api_url="http://localhost:8900", api_key="k")
            with self.assertRaisesRegex(SandboxError, "unsupported GPU model"):
                client.create(gpus=1, gpu_model="V100")

        self.assertIsNone(fake.create_request_json)

    def test_create_sends_disk_override_when_provided(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FakeRustClient()
        client._rust_client = fake

        client.create(disk_mb=25 * 1024)

        request_json = json.loads(fake.create_request_json)
        self.assertEqual(request_json["resources"]["disk_mb"], 25 * 1024)
        self.assertNotIn("ephemeral_disk_mb", request_json["resources"])

    def test_create_and_connect_raises_error_details_from_startup_failure(self):
        class _StartupFailureRustClient(_FakeRustClient):
            def get_sandbox_json(self, sandbox_id):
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

        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = _StartupFailureRustClient()

        with self.assertRaisesRegex(
            SandboxError,
            "terminated during startup: failed to pull image tensorlake/missing-image",
        ):
            client.create_and_connect(image="tensorlake/missing-image")

    def test_create_and_connect_uses_sandbox_url_from_running_response(self):
        class _RunningRustClient(_FakeRustClient):
            def create_sandbox(self, request_json):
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

        client = SandboxClient(api_url="https://api.tensorlake.ai", api_key="k")
        fake = _RunningRustClient()
        client._rust_client = fake

        sandbox = client.create_and_connect(image="python:3.11")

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

    def test_create_and_connect_uses_env_proxy_override_when_server_url_missing(self):
        class _RunningRustClient(_FakeRustClient):
            def create_sandbox(self, request_json):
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

        client = SandboxClient(api_url="https://api.tensorlake.ai", api_key="k")
        fake = _RunningRustClient()
        client._rust_client = fake

        with patch.dict(
            "os.environ",
            {"TENSORLAKE_SANDBOX_PROXY_URL": "https://override.example.com"},
        ):
            sandbox = client.create_and_connect(image="python:3.11")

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

    def test_create_and_connect_uses_canonical_id_from_polled_running_response(self):
        class _PollCanonicalRustClient(_FakeRustClient):
            def create_sandbox(self, request_json):
                self.create_request_json = request_json
                return (
                    "trace-create-sandbox",
                    json.dumps({"sandbox_id": "sbx-original", "status": "pending"}),
                )

            def get_sandbox_json(self, sandbox_id):
                self.last_get_sandbox_id = sandbox_id
                return (
                    "trace-get-sandbox",
                    json.dumps(
                        {
                            "id": "sbx-canonical",
                            "namespace": "default",
                            "status": "running",
                            "resources": {
                                "cpus": 1.0,
                                "memory_mb": 512,
                                "disk_mb": 1024,
                            },
                            "routing_hint": "hint-2",
                            "sandbox_url": "https://sbx-canonical.sandbox.tensorlake.ai",
                        }
                    ),
                )

        client = SandboxClient(
            api_url="https://api.tensorlake.ai",
            api_key="k",
            request_timeout=1,
            _internal=True,
        )
        fake = _PollCanonicalRustClient()
        client._rust_client = fake

        sandbox = client.create_and_connect(image="python:3.11", request_timeout=1)

        self.assertEqual(fake.last_get_sandbox_id, "sbx-original")
        self.assertEqual(sandbox.sandbox_id, "sbx-canonical")
        self.assertEqual(
            fake.connect_proxy_calls,
            [
                {
                    "proxy_url": "https://sbx-canonical.sandbox.tensorlake.ai",
                    "sandbox_id": "sbx-canonical",
                    "routing_hint": "hint-2",
                    "request_timeout_sec": 1,
                }
            ],
        )

    def test_list_uses_rust_backend(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = _FakeRustClient()

        sandboxes = client.list()
        sandboxes_list = list(sandboxes)

        self.assertEqual(len(sandboxes_list), 1)
        self.assertEqual(sandboxes_list[0].sandbox_id, "sbx-1")
        self.assertEqual(sandboxes_list[0].status, "running")

    def test_copy_uses_rust_backend_and_allows_partial_failures(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FakeRustClient()
        client._rust_client = fake

        response = client.copy("sbx-1", times=2)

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

    def test_copy_rejects_invalid_times(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = _FakeRustClient()

        with self.assertRaisesRegex(SandboxError, "times must be a positive integer"):
            client.copy("sbx-1", times=0)

    def test_update_sandbox_sends_port_access_fields(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FakeRustClient()
        client._rust_client = fake

        info = client.update_sandbox(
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

    def test_update_sandbox_sets_network_policy(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FakeRustClient()
        client._rust_client = fake

        client.update_sandbox(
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

    def test_update_sandbox_clears_network_policy_with_explicit_null(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FakeRustClient()
        client._rust_client = fake

        client.update_sandbox("sbx-1", network=CLEAR_NETWORK_POLICY)

        request_json = json.loads(fake.update_request_json)
        self.assertIn("network", request_json)
        self.assertIsNone(request_json["network"])

    def test_update_sandbox_omits_network_when_unset(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FakeRustClient()
        client._rust_client = fake

        client.update_sandbox("sbx-1", name="renamed")

        request_json = json.loads(fake.update_request_json)
        self.assertNotIn("network", request_json)

    def test_update_sandbox_requires_at_least_one_field(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = _FakeRustClient()

        with self.assertRaises(SandboxError):
            client.update_sandbox("sbx-1")

    def test_get_port_access_reads_current_settings(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = _FakeRustClient()

        access = client.get_port_access("sbx-1")

        self.assertFalse(access.allow_unauthenticated_access)
        self.assertEqual(access.exposed_ports, [8080])
        self.assertEqual(
            access.ingress_endpoint,
            "https://sandbox.us-east-1.aws.tensorlake.ai",
        )
        self.assertEqual(access.sandbox_url, "https://sbx-1.sandbox.tensorlake.ai")

    def test_expose_ports_merges_existing_ports(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FakeRustClient()
        client._rust_client = fake

        info = client.expose_ports(
            "sbx-1",
            [8081, 8080],
            allow_unauthenticated_access=True,
        )

        request_json = json.loads(fake.update_request_json)
        self.assertEqual(request_json["exposed_ports"], [8080, 8081])
        self.assertTrue(request_json["allow_unauthenticated_access"])
        self.assertEqual(info.exposed_ports, [8080, 8081])

    def test_unexpose_ports_removes_ports_and_disables_public_access_when_empty(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FakeRustClient()
        client._rust_client = fake

        info = client.unexpose_ports("sbx-1", [8080])

        request_json = json.loads(fake.update_request_json)
        self.assertEqual(request_json["exposed_ports"], [])
        self.assertFalse(request_json["allow_unauthenticated_access"])
        self.assertEqual(info.exposed_ports, [])

    def test_port_management_rejects_reserved_management_port(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = _FakeRustClient()

        with self.assertRaisesRegex(SandboxError, "reserved for sandbox management"):
            client.expose_ports("sbx-1", [9501])

    def test_suspend_calls_rust_backend(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FakeRustClient()
        client._rust_client = fake

        client.suspend("my-env", wait=False)

        self.assertEqual(fake.suspend_calls, ["my-env"])
        self.assertEqual(fake.resume_calls, [])

    def test_resume_calls_rust_backend(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FakeRustClient()
        client._rust_client = fake

        client.resume("my-env", wait=False)

        self.assertEqual(fake.resume_calls, ["my-env"])
        self.assertEqual(fake.suspend_calls, [])

    def test_suspend_and_resume_wait_on_the_server(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FakeRustClient()
        # The server's answer settles the wait; nothing polls.
        fake.get_sandbox_json = lambda *args, **kwargs: self.fail("polled")
        client._rust_client = fake

        self.assertEqual(client.suspend("my-env").trace_id, "trace-suspend")
        self.assertEqual(client.resume("my-env").trace_id, "trace-resume")

        self.assertEqual(fake.suspend_calls, ["my-env"])
        self.assertEqual(fake.resume_calls, ["my-env"])

    def test_suspend_polls_when_the_server_wait_runs_out(self):
        class _PendingRustClient(_FakeRustClient):
            def __init__(self):
                super().__init__()
                self.statuses = ["suspending", "suspended"]
                self.wait_secs = []

            def suspend_sandbox_and_wait(self, *, sandbox_id, wait_sec):
                self.wait_secs.append(wait_sec)
                return "trace-suspend", False

            def get_sandbox_json(self, sandbox_id):
                return (
                    "trace-get-sandbox",
                    json.dumps(
                        {
                            **json.loads(_sandbox_info_json(sandbox_id)),
                            "status": self.statuses.pop(0),
                        }
                    ),
                )

        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _PendingRustClient()
        client._rust_client = fake

        result = client.suspend("my-env", timeout=2.0, poll_interval=0.01)

        self.assertEqual(result.trace_id, "trace-suspend")
        self.assertEqual(fake.wait_secs, [2.0])
        self.assertEqual(fake.statuses, [])

    def test_handle_resume_wait_rebinds_proxy_from_fresh_info(self):
        class _ResumeRoutingRustClient(_FakeRustClient):
            def __init__(self):
                super().__init__()
                self._responses = [
                    _sandbox_info_json(
                        "sbx-1",
                        sandbox_url="https://old.sandbox.tensorlake.ai",
                        routing_hint="old-hint",
                    ),
                    _sandbox_info_json(
                        "sbx-1",
                        sandbox_url="https://new.sandbox.tensorlake.ai",
                        routing_hint="new-hint",
                    ),
                    _sandbox_info_json(
                        "sbx-1",
                        sandbox_url="https://new.sandbox.tensorlake.ai",
                        routing_hint="new-hint",
                    ),
                ]

            def get_sandbox_json(self, sandbox_id):
                self.last_get_sandbox_id = sandbox_id
                idx = min(len(self.connect_proxy_calls), len(self._responses) - 1)
                if self.resume_calls:
                    idx = min(2, len(self._responses) - 1)
                return ("trace-get-sandbox", self._responses[idx])

        client = SandboxClient(
            api_url="http://localhost:8900",
            api_key="k",
            request_timeout=9.0,
            _internal=True,
        )
        fake = _ResumeRoutingRustClient()
        client._rust_client = fake
        clamped_timeouts = []
        client._with_request_timeout = lambda request_timeout: (
            clamped_timeouts.append(request_timeout) or client
        )
        sandbox = client.connect("stable-name", request_timeout=7.0)

        sandbox.resume(wait=True, timeout=2.0, poll_interval=0.01)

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
        self.assertTrue(clamped_timeouts)
        self.assertLessEqual(clamped_timeouts[-1], 2.0)

    def test_handle_resume_wait_false_does_not_rebind_proxy(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FakeRustClient()
        client._rust_client = fake
        sandbox = client.connect("stable-name")

        sandbox.resume(wait=False)

        self.assertEqual(len(fake.connect_proxy_calls), 1)
        self.assertEqual(fake.resume_calls, ["sbx-1"])

    def test_handle_resume_requires_routing_info_without_explicit_proxy(self):
        class _MissingRoutingRustClient(_FakeRustClient):
            def __init__(self):
                super().__init__()
                self._calls = 0

            def get_sandbox_json(self, sandbox_id):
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

        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _MissingRoutingRustClient()
        client._rust_client = fake
        client._with_request_timeout = lambda request_timeout: client
        sandbox = client.connect("stable-name")

        with self.assertRaisesRegex(SandboxError, "refreshed proxy routing"):
            sandbox.resume(wait=True, timeout=0.02, poll_interval=0.01)

        self.assertEqual(len(fake.connect_proxy_calls), 1)

    def test_handle_resume_rebind_failure_leaves_existing_proxy_intact(self):
        class _FailingRebindRustClient(_FakeRustClient):
            def __init__(self):
                super().__init__()
                self._calls = 0

            def get_sandbox_json(self, sandbox_id):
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

        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FailingRebindRustClient()
        client._rust_client = fake
        client._with_request_timeout = lambda request_timeout: client
        sandbox = client.connect("stable-name")

        with self.assertRaisesRegex(SandboxError, "boom"):
            sandbox.resume(wait=True, timeout=2.0, poll_interval=0.01)

        self.assertEqual(sandbox._proxy_url, "https://old.sandbox.tensorlake.ai")
        self.assertEqual(sandbox._base_url, "https://old.sandbox.tensorlake.ai")

    def test_suspend_maps_404_to_sandbox_not_found(self):
        class FakeRustError(Exception):
            pass

        class _NotFoundRustClient:
            def close(self):
                return None

            def suspend_sandbox_and_wait(self, *, sandbox_id, wait_sec):
                raise FakeRustError(
                    ("remote_api", 404, f"sandbox {sandbox_id} not found")
                )

        import tensorlake.sandbox.client as sandbox_client_module

        previous = sandbox_client_module.RustCloudSandboxClientError
        try:
            sandbox_client_module.RustCloudSandboxClientError = FakeRustError
            client = SandboxClient(api_url="http://localhost:8900", api_key="k")
            client._rust_client = _NotFoundRustClient()

            with self.assertRaises(SandboxNotFoundError):
                client.suspend("missing")
        finally:
            sandbox_client_module.RustCloudSandboxClientError = previous

    def test_resume_maps_404_to_sandbox_not_found(self):
        class FakeRustError(Exception):
            pass

        class _NotFoundRustClient:
            def close(self):
                return None

            def resume_sandbox_and_wait(self, *, sandbox_id, wait_sec):
                raise FakeRustError(
                    ("remote_api", 404, f"sandbox {sandbox_id} not found")
                )

        import tensorlake.sandbox.client as sandbox_client_module

        previous = sandbox_client_module.RustCloudSandboxClientError
        try:
            sandbox_client_module.RustCloudSandboxClientError = FakeRustError
            client = SandboxClient(api_url="http://localhost:8900", api_key="k")
            client._rust_client = _NotFoundRustClient()

            with self.assertRaises(SandboxNotFoundError):
                client.resume("missing")
        finally:
            sandbox_client_module.RustCloudSandboxClientError = previous

    def test_get_maps_404_to_sandbox_not_found(self):
        class FakeRustError(Exception):
            pass

        class _NotFoundRustClient:
            def close(self):
                return None

            def get_sandbox_json(self, sandbox_id):
                raise FakeRustError(
                    ("remote_api", 404, f"sandbox {sandbox_id} not found")
                )

        import tensorlake.sandbox.client as sandbox_client_module

        previous = sandbox_client_module.RustCloudSandboxClientError
        try:
            sandbox_client_module.RustCloudSandboxClientError = FakeRustError
            client = SandboxClient(api_url="http://localhost:8900", api_key="k")
            client._rust_client = _NotFoundRustClient()

            with self.assertRaises(SandboxNotFoundError):
                client.get("missing")
        finally:
            sandbox_client_module.RustCloudSandboxClientError = previous

    def test_delete_pool_maps_409_to_pool_in_use(self):
        class FakeRustError(Exception):
            pass

        class _PoolInUseRustClient:
            def close(self):
                return None

            def delete_pool(self, pool_id):
                raise FakeRustError(("remote_api", 409, f"pool {pool_id} is in use"))

        import tensorlake.sandbox.client as sandbox_client_module

        previous = sandbox_client_module.RustCloudSandboxClientError
        try:
            sandbox_client_module.RustCloudSandboxClientError = FakeRustError
            client = SandboxClient(api_url="http://localhost:8900", api_key="k")
            client._rust_client = _PoolInUseRustClient()

            with self.assertRaises(PoolInUseError):
                client.delete_pool("pool-1")
        finally:
            sandbox_client_module.RustCloudSandboxClientError = previous

    def test_pool_network_policy_is_sent_and_returned(self):
        captured: dict[str, str] = {}

        class _PoolRustClient:
            def close(self):
                return None

            def create_pool(self, request_json):
                captured["request_json"] = request_json
                return (
                    "trace-create",
                    '{"pool_id":"pool-1","namespace":"default"}',
                )

            def get_pool_json(self, pool_id):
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
                                "disk_mb": 20 * 1024,
                                "ephemeral_disk_mb": 1024,
                            },
                            "network_policy": {
                                "allow_internet_access": False,
                                "allow_out": ["10.0.0.0/8"],
                                "deny_out": ["192.0.2.0/24"],
                            },
                        }
                    ),
                )

        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = _PoolRustClient()
        policy = NetworkConfig(
            allow_internet_access=False,
            allow_out=["10.0.0.0/8"],
            deny_out=["192.0.2.0/24"],
        )

        client.create_pool(image="alpine", disk_mb=25 * 1024, network=policy)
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

        pool = client.get_pool("pool-1")
        self.assertEqual(pool.network_policy, policy)
        self.assertEqual(pool.resources.disk_mb, 20 * 1024)

    def test_clear_sentinel_is_rejected_on_pool_create(self):
        # Clearing is only meaningful against an existing pool; creating one
        # without a policy is just omitting the argument.
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        with self.assertRaises(ValueError) as ctx:
            client.create_pool(image="alpine", network=CLEAR_NETWORK_POLICY)
        self.assertIn("only applies to update_pool", str(ctx.exception))

    def test_pool_network_policy_update_is_sent(self):
        captured: dict[str, str] = {}

        class _PoolRustClient:
            def close(self):
                return None

            def update_pool(self, pool_id, request_json):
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

        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = _PoolRustClient()

        client.update_pool(
            pool_id="pool-1",
            image="alpine",
            disk_mb=25 * 1024,
            network=NetworkConfig(
                allow_internet_access=False,
                allow_out=[],
                deny_out=["192.0.2.0/24"],
            ),
        )
        request = json.loads(captured["request_json"])
        self.assertEqual(captured["pool_id"], "pool-1")
        self.assertEqual(request["resources"]["disk_mb"], 25 * 1024)
        self.assertNotIn("ephemeral_disk_mb", request["resources"])
        self.assertEqual(
            request["network"],
            {
                "allow_internet_access": False,
                "allow_out": [],
                "deny_out": ["192.0.2.0/24"],
            },
        )

        # Omitting the policy must omit the key entirely so the service keeps
        # the pool's current policy.
        client.update_pool(pool_id="pool-1", image="alpine")
        request = json.loads(captured["request_json"])
        self.assertNotIn("network", request)
        self.assertNotIn("disk_mb", request["resources"])
        self.assertNotIn("ephemeral_disk_mb", request["resources"])

        # CLEAR_NETWORK_POLICY must reach the wire as an explicit null so the
        # service removes the policy instead of keeping it.
        client.update_pool(
            pool_id="pool-1", image="alpine", network=CLEAR_NETWORK_POLICY
        )
        request = json.loads(captured["request_json"])
        self.assertIn("network", request)
        self.assertIsNone(request["network"])

    def test_snapshot_threads_snapshot_type_to_rust_backend(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FakeRustClient()
        client._rust_client = fake

        info = client.snapshot_and_wait(
            "sbx-1",
            snapshot_type=SnapshotType.FILESYSTEM,
        )

        self.assertEqual(len(fake.create_snapshot_calls), 1)
        sandbox_id, snapshot_type = fake.create_snapshot_calls[0]
        self.assertEqual(sandbox_id, "sbx-1")
        self.assertEqual(snapshot_type, "filesystem")
        self.assertEqual(info.snapshot_id, "snap-1")
        self.assertEqual(info.snapshot_type, SnapshotType.FILESYSTEM)

    def test_list_sandbox_snapshots_reads_the_sandbox_listing(self):
        calls = []

        class _SandboxListingRustClient(_FakeRustClient):
            def list_sandbox_snapshots_json(self, sandbox_id):
                calls.append(sandbox_id)
                return (
                    "trace-sandbox-snaps",
                    '{"snapshots":[{"id":"snap-1","namespace":"default",'
                    '"sandbox_id":"sbx-1","status":"completed"}]}',
                )

        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = _SandboxListingRustClient()

        snapshots = client.list_sandbox_snapshots("sbx-1")

        self.assertEqual(calls, ["sbx-1"])
        self.assertEqual([s.snapshot_id for s in snapshots], ["snap-1"])
        self.assertEqual(snapshots.trace_id, "trace-sandbox-snaps")

    def test_snapshot_and_wait_returns_on_local_ready_by_default(self):
        class _LocalReadyRustClient(_FakeRustClient):
            def get_snapshot_json(self, snapshot_id):
                return (
                    "trace-get",
                    '{"id":"snap-1","namespace":"default","sandbox_id":"sbx-1",'
                    '"base_image":"python:3.12","status":"local_ready"}',
                )

        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = _LocalReadyRustClient()

        info = client.snapshot_and_wait("sbx-1")

        self.assertIs(info.status, SnapshotStatus.LOCAL_READY)
        self.assertIsNone(info.snapshot_uri)

    def test_snapshot_and_wait_can_wait_for_completed(self):
        class _SnapshotSequenceRustClient(_FakeRustClient):
            def __init__(self):
                super().__init__()
                self.get_calls = 0

            def get_snapshot_json(self, snapshot_id):
                self.get_calls += 1
                status = "local_ready" if self.get_calls == 1 else "completed"
                return (
                    "trace-get",
                    '{"id":"snap-1","namespace":"default","sandbox_id":"sbx-1",'
                    f'"base_image":"python:3.12","status":"{status}",'
                    '"snapshot_uri":"s3://snap-1.tar.zst"}',
                )

        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _SnapshotSequenceRustClient()
        client._rust_client = fake

        info = client.snapshot_and_wait(
            "sbx-1",
            poll_interval=0,
            wait_until=SnapshotWaitCondition.COMPLETED,
        )

        self.assertIs(info.status, SnapshotStatus.COMPLETED)
        self.assertEqual(fake.get_calls, 2)

    def test_snapshot_omits_snapshot_type_when_none(self):
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FakeRustClient()
        client._rust_client = fake

        client.snapshot_and_wait("sbx-1")

        self.assertEqual(len(fake.create_snapshot_calls), 1)
        _, snapshot_type = fake.create_snapshot_calls[0]
        self.assertIsNone(snapshot_type)

    def test_snapshot_wait_does_not_treat_future_status_as_ready(self):
        class _FutureStatusClient(_FakeRustClient):
            get_calls = 0

            def get_snapshot_json(self, snapshot_id):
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

        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        fake = _FutureStatusClient()
        client._rust_client = fake
        info = client.snapshot_and_wait("sbx-1", poll_interval=0)
        self.assertIs(info.status, SnapshotStatus.LOCAL_READY)
        self.assertEqual(fake.get_calls, 2)

    def test_snapshot_wait_rejects_a_missing_or_null_status_before_polling(self):
        fake = _FakeRustClient()
        client = SandboxClient(api_url="http://localhost:8900", api_key="k")
        client._rust_client = fake
        for payload in ({"snapshot_id": "s"}, {"snapshot_id": "s", "status": None}):
            with (
                self.subTest(payload=payload),
                patch.object(
                    fake, "create_snapshot", return_value=("trace", json.dumps(payload))
                ),
                patch.object(fake, "get_snapshot_json") as get,
                self.assertRaisesRegex(SandboxError, "status"),
            ):
                client.snapshot_and_wait("sbx-1", poll_interval=0)
            get.assert_not_called()


class TestSandboxCapabilityCompatibility(unittest.TestCase):
    def test_future_capabilities_decode_to_unknown(self):
        scope = {"namespace": "default", "capabilities": ["nested-virt", "future-cap"]}
        resources = {"cpus": 1.0, "memory_mb": 1024, "disk_mb": 10240}
        for model, payload in (
            (SandboxInfo, {"id": "sbx", "status": "running", "resources": resources}),
            (SandboxPoolInfo, {"id": "pool", "image": "test", "resources": resources}),
            (SnapshotInfo, {"id": "snap", "sandbox_id": "sbx", "status": "completed"}),
        ):
            with self.subTest(model=model.__name__):
                info = model.model_validate_json(json.dumps({**scope, **payload}))
                self.assertIs(info.capabilities[0], SandboxCapability.NESTED_VIRT)
                self.assertIs(info.capabilities[1], SandboxCapability.UNKNOWN)


class TestSnapshotStatusCompatibility(unittest.TestCase):
    def test_snapshot_enums_keep_the_standard_enum_string_form(self):
        self.assertEqual(str(SnapshotStatus.COMPLETED), "SnapshotStatus.COMPLETED")

    def test_non_object_snapshot_responses_report_the_body_shape(self):
        for model in (CreateSnapshotResponse, SnapshotInfo):
            for payload in ("null", "[]", "1", '"bad"'):
                with (
                    self.subTest(model=model, payload=payload),
                    self.assertRaisesRegex(ValueError, "JSON object"),
                ):
                    model.from_response(payload)

    def test_diagnostics_do_not_affect_snapshot_equality(self):
        payload = {
            "id": "s",
            "namespace": "n",
            "sandbox_id": "b",
            "status": "completed",
        }
        a = SnapshotInfo.from_response(payload)
        b = SnapshotInfo.from_response({**payload, "future": 42})
        self.assertEqual(a, b)
        self.assertNotEqual(a.raw, b.raw)
        self.assertNotIn("raw", a.model_dump())

    def test_known_statuses_preserve_enum_values(self):
        for model in (CreateSnapshotResponse, SnapshotInfo):
            for status in SnapshotStatus:
                payload = {
                    "snapshot_id": "snap-1",
                    "namespace": "default",
                    "sandbox_id": "sbx-1",
                    "status": status.value,
                }
                for mode, info in (
                    ("python", model.model_validate(payload)),
                    ("json", model.model_validate_json(json.dumps(payload))),
                ):
                    with self.subTest(model=model.__name__, status=status, mode=mode):
                        self.assertIs(info.status, status)
                        self.assertEqual(info.status.value, status.value)
                        self.assertEqual(
                            json.loads(info.model_dump_json())["status"], status.value
                        )

    def test_unknown_statuses_map_to_unknown_enum(self):
        for model in (CreateSnapshotResponse, SnapshotInfo):
            payload = {
                "snapshot_id": "snap-1",
                "namespace": "default",
                "sandbox_id": "sbx-1",
                "status": "future_status",
            }
            for mode, info in (
                ("python", model.from_response(payload)),
                ("json", model.from_response(json.dumps(payload))),
            ):
                with self.subTest(model=model.__name__, mode=mode):
                    self.assertIs(info.status, SnapshotStatus.UNKNOWN)
                    self.assertEqual(info.status.value, "unknown")
                    self.assertEqual(
                        json.loads(info.model_dump_json())["status"], "unknown"
                    )
                    self.assertEqual(info.raw, payload)
                    self.assertNotIn("raw", info.model_dump())
                    self.assertNotIn("raw", json.loads(info.model_dump_json()))

    def test_response_decoding_requires_status(self):
        payload = {"snapshot_id": "s", "namespace": "n", "sandbox_id": "b"}
        for model in (CreateSnapshotResponse, SnapshotInfo):
            for value in (
                payload,
                json.dumps(payload),
                {**payload, "status": None},
                json.dumps({**payload, "status": None}),
            ):
                with (
                    self.subTest(model=model.__name__, value=value),
                    self.assertRaisesRegex(ValueError, "status"),
                ):
                    model.from_response(value)

    def test_list_response_handles_empty_results_and_validates_nested_records(self):
        for payload in ({}, {"snapshots": None}, None):
            with self.subTest(payload=payload):
                self.assertEqual(
                    ListSnapshotsResponse.from_response(json.dumps(payload)).snapshots,
                    [],
                )
        payload = {
            "snapshots": [
                {
                    "id": "s",
                    "namespace": "n",
                    "sandbox_id": "b",
                    "status": "future_status",
                }
            ]
        }
        snapshot = ListSnapshotsResponse.from_response(json.dumps(payload)).snapshots[0]
        self.assertIs(snapshot.status, SnapshotStatus.UNKNOWN)
        self.assertEqual(snapshot.raw, payload["snapshots"][0])
        for payload in ("[]", '{"snapshots":{}}', '{"snapshots":[{"id":"s"}]}'):
            with self.subTest(payload=payload), self.assertRaises(ValueError):
                ListSnapshotsResponse.from_response(payload)

    def test_constructing_snapshot_models_rejects_status_typos(self):
        for model in (CreateSnapshotResponse, SnapshotInfo):
            with self.subTest(model=model.__name__), self.assertRaises(ValueError):
                model.model_validate(
                    {
                        "snapshot_id": "snap-1",
                        "namespace": "default",
                        "sandbox_id": "sbx-1",
                        "status": "in_progres",
                    }
                )


class TestSandboxFailureCompatibility(unittest.TestCase):
    def test_unrecognized_failure_fields_keep_the_original_body(self):
        body = '{"sandbox_id":"sbx","status":"failed","message":"legacy diagnosis"}'
        error = RemoteAPIError(422, body)
        self.assertEqual(str(error), f"API error (status 422): {body}")
        self.assertEqual(error.sandbox_id, "sbx")
        self.assertIsNone(error.reason)

    def test_unrelated_and_malformed_errors_keep_the_original_message(self):
        for body in (
            "upstream unavailable",
            "{broken",
            "null",
            "[]",
            '{"message":"invalid input"}',
            '{"sandbox_id":42,"status":"failed","reason":"ConfigurationError"}',
            '{"sandbox_id":"sbx","status":"running"}',
        ):
            with self.subTest(body=body):
                error = RemoteAPIError(422, body)
                self.assertEqual(str(error), f"API error (status 422): {body}")
                self.assertIsNone(error.sandbox_id)
                self.assertIsNone(error.reason)
                self.assertIsNone(error.error_details)

    def test_legacy_details_and_unknown_reasons_are_preserved(self):
        for reason in ("InternalError", "FileSystemNotFound", "FutureReason"):
            for details in (None, "", {"message": "diagnosis"}, ["one", "two"]):
                with self.subTest(reason=reason, details=details):
                    error = RemoteAPIError(
                        422,
                        json.dumps(
                            {
                                "sandbox_id": "sbx",
                                "status": "failed",
                                "termination_reason": reason,
                                "error_details": details,
                            }
                        ),
                    )
                    self.assertEqual(error.reason, reason)
                    self.assertEqual(error.error_details, details)
                    self.assertIn(reason, str(error))
                    if isinstance(details, dict):
                        self.assertIn(": diagnosis", str(error))
                    if isinstance(details, list):
                        self.assertIn(": one; two", str(error))


if __name__ == "__main__":
    unittest.main()
