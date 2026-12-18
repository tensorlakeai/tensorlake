import asyncio
import base64
import json
import threading
import unittest
from copy import copy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

from tensorlake._cloud_sdk import (
    CloudApiClient,
    CloudApiClientError,
    CloudSandboxClient,
    CloudSandboxClientError,
    CloudSandboxProxyClient,
)
from tensorlake.repositories import RepositoryClient
from tensorlake.sandbox import (
    AsyncSandbox,
    AsyncSandboxClient,
    Sandbox,
    SandboxClient,
    SandboxError,
)
from tensorlake.sandbox._handle import _acquire_lifecycle_client


class FactoryLifetimeTests(unittest.TestCase):
    def setUp(self):
        self.started = threading.Event()
        self.respond = threading.Event()
        self.respond.set()
        self.changed = threading.Condition()
        self.opened = self.closed = 0
        test = self

        class RejectingAPI(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def handle_request(self):
                self.rfile.read(int(self.headers.get("content-length", 0)))
                with test.changed:
                    test.opened += 1
                test.started.set()
                test.respond.wait(5)
                try:
                    self.send_response(404 if self.command == "GET" else 403)
                    self.send_header("Content-Length", "2")
                    self.end_headers()
                    self.wfile.write(b"{}")
                except (BrokenPipeError, ConnectionResetError):
                    pass

            do_GET = handle_request
            do_POST = handle_request

            def finish(self):
                super().finish()
                with test.changed:
                    test.closed += 1
                    test.changed.notify_all()

            def log_message(self, *_):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), RejectingAPI)
        self.addCleanup(server.server_close)
        self.url = f"http://127.0.0.1:{server.server_port}"
        self.options = dict(api_url=self.url, api_key="test")
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        self.addCleanup(worker.join)
        self.addCleanup(server.shutdown)
        self.addCleanup(self.respond.set)

    def assert_disconnected(self, count):
        with self.changed:
            self.assertEqual(self.opened, count)
            self.assertTrue(
                self.changed.wait_for(lambda: self.closed == count, timeout=3),
                f"{self.closed}/{count} connections closed",
            )

    def test_retained_factory_exceptions_release_connections(self):
        # assertRaises strips traceback frames, which would mask a leak.
        errors = []
        for _ in range(3):
            for factory in (
                lambda: Sandbox.connect("missing", **self.options),
                lambda: Sandbox.create(**self.options),
                lambda: Sandbox.get_or_create(
                    "missing", proxy_url=self.url, **self.options
                ),
            ):
                try:
                    factory()
                except SandboxError as error:
                    errors.append(error)
        self.assert_disconnected(12)
        self.assertEqual(len(errors), 9)
        self.assertTrue(all(error.__traceback__ for error in errors))

    def test_retained_failed_async_tasks_release_connections(self):
        async def run():
            tasks = []
            for _ in range(3):
                for call in (
                    AsyncSandbox.connect("missing", **self.options),
                    AsyncSandbox.create(**self.options),
                    AsyncSandbox.get_or_create(
                        "missing", proxy_url=self.url, **self.options
                    ),
                ):
                    task = asyncio.create_task(call)
                    tasks.append(task)
                    try:
                        await task
                    except SandboxError:
                        pass
            await asyncio.to_thread(self.assert_disconnected, 12)
            self.assertTrue(all(task.exception().__traceback__ for task in tasks))

        asyncio.run(run())

    def test_cancelled_factory_calls_release_connections(self):
        async def run():
            tasks = []
            for call in (
                AsyncSandbox.connect("missing", **self.options),
                AsyncSandbox.create(**self.options),
                AsyncSandbox.get_or_create(
                    "missing", proxy_url=self.url, **self.options
                ),
            ):
                self.respond.clear()
                self.started.clear()
                task = asyncio.create_task(call)
                tasks.append(task)
                try:
                    self.assertTrue(await asyncio.to_thread(self.started.wait, 3))
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
                finally:
                    self.respond.set()
                await asyncio.to_thread(self.assert_disconnected, len(tasks))

        asyncio.run(run())


class NativeClientLifetimeTests(unittest.TestCase):
    def test_close_releases_failed_requests_transport_while_client_is_referenced(self):
        disconnected = threading.Event()

        class MissingSandbox(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_GET(self):
                self.send_response(404)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

            def finish(self):
                super().finish()
                disconnected.set()

            def log_message(self, *_):
                pass

        with ThreadingHTTPServer(("127.0.0.1", 0), MissingSandbox) as server:
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            client = CloudSandboxClient(
                f"http://127.0.0.1:{server.server_port}", api_key="test"
            )
            try:
                with self.assertRaises(CloudSandboxClientError):
                    client.get_sandbox_json("missing")
                self.assertFalse(disconnected.is_set())
                client.close()
                self.assertTrue(disconnected.wait(2))
                with self.assertRaisesRegex(
                    CloudSandboxClientError, "client is closed"
                ):
                    client.get_sandbox_json("missing")
            finally:
                client.close()
                server.shutdown()
                worker.join()

    def test_closed_platform_and_proxy_clients_reject_operations(self):
        url = "http://127.0.0.1:1"
        cloud = CloudApiClient(url, api_key="test")
        proxy = CloudSandboxProxyClient(url, "sandbox", api_key="test")
        cloud.close()
        proxy.close()
        with self.assertRaisesRegex(CloudApiClientError, "client is closed"):
            cloud.git_repo_url("project", "repo")
        with self.assertRaisesRegex(CloudSandboxClientError, "client is closed"):
            proxy.list_processes_json()


class OperationLifetimeTests(unittest.IsolatedAsyncioTestCase):
    """Stop requests at a known boundary. Keep handles and tasks alive until EOF."""

    def setUp(self):
        self.started = threading.Event()
        self.respond = threading.Event()
        self.second_started = threading.Event()
        self.respond_second = threading.Event()
        self.respond_second.set()
        self.changed = threading.Condition()
        self.opened = self.closed = 0
        test = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def setup(self):
                super().setup()
                with test.changed:
                    test.opened += 1

            def finish(self):
                try:
                    super().finish()
                finally:
                    with test.changed:
                        test.closed += 1
                        test.changed.notify_all()

            def handle_request(self):
                self.rfile.read(int(self.headers.get("content-length", 0)))
                test.requests.append((self.command, self.path))
                response = test.responses.pop(0)
                if len(test.requests) == test.block:
                    test.started.set()
                    test.respond.wait(5)
                elif len(test.requests) == 2:
                    test.second_started.set()
                    test.respond_second.wait(5)
                status, payload = (
                    response if isinstance(response, tuple) else (200, response)
                )
                data = json.dumps(payload).encode()
                try:
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            do_GET = do_POST = do_DELETE = do_PATCH = handle_request

            def log_message(self, *_):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.addCleanup(server.server_close)
        self.url = f"http://127.0.0.1:{server.server_port}"
        self.options = dict(api_url=self.url, api_key="test", _internal=True)
        self.info = dict(
            id="sb-1",
            namespace="default",
            status="running",
            sandbox_url=self.url,
            resources=dict(cpus=1, memory_mb=512, disk_mb=1024),
        )
        worker = threading.Thread(
            target=server.serve_forever, args=(0.02,), daemon=True
        )
        worker.start()
        self.addCleanup(worker.join)
        self.addCleanup(server.shutdown)
        self.addCleanup(self.respond.set)
        self.addCleanup(self.respond_second.set)

    def script(self, *responses, block=1):
        self.responses = list(responses)
        self.requests = []
        self.started.clear()
        self.respond.clear()
        self.block = block
        self.before = self.opened

    async def blocked(self):
        self.assertTrue(await asyncio.to_thread(self.started.wait, 3), self.requests)

    async def disconnected(self):
        def wait():
            with self.changed:
                return self.changed.wait_for(
                    lambda: self.closed == self.opened, timeout=3
                )

        self.assertTrue(await asyncio.to_thread(wait), self.requests)
        self.assertGreater(self.opened, self.before)
        self.assertFalse(self.responses, self.requests)

    async def test_close_during_repository_credential_mint(self):
        payload = base64.urlsafe_b64encode(b'{"iss":"project_123"}').rstrip(b"=")
        credential = dict(
            token=f"header.{payload.decode()}.signature",
            tokenType="bearer",
            expiresAt="2099-01-01T00:00:00Z",
            gitUsername="test",
            repoPattern="*",
            scopes=[],
        )
        self.script(credential, {"project": "project_123", "repos": []})
        client = RepositoryClient(api_url=self.url, api_key="test")
        operation = asyncio.create_task(asyncio.to_thread(client.list))
        await self.blocked()
        client.close()
        client.close()
        self.respond.set()
        self.assertEqual(await operation, [])
        self.assertEqual(self.requests[0], ("POST", "/artifact-storage/v1/token"))
        self.assertIn("/project/project_123/repos", self.requests[1][1])
        await self.disconnected()

    async def test_close_during_pty_creation(self):
        for kind in (Sandbox, AsyncSandbox):
            with self.subTest(kind=kind):
                self.script({"session_id": "sess", "token": "test"})
                sandbox = kind(sandbox_id="sb-1", proxy_url=self.url, api_key="test")
                with patch(
                    (
                        "tensorlake.sandbox.pty.AsyncPty.connect"
                        if kind is AsyncSandbox
                        else "tensorlake.sandbox.pty.Pty.connect"
                    ),
                    autospec=True,
                ) as attach:
                    call = (
                        sandbox.create_pty("sh")
                        if kind is AsyncSandbox
                        else asyncio.to_thread(sandbox.create_pty, "sh")
                    )
                    operation = asyncio.create_task(call)
                    await self.blocked()
                    sandbox.close()
                    self.respond.set()
                    self.assertIs(await operation, attach.return_value)
                    self.assertEqual(attach.call_args.args[0].session_id, "sess")
                self.assertEqual([verb for verb, _ in self.requests], ["POST"])
                await self.disconnected()

    async def test_cancel_during_pty_upgrade_deletes_allocated_session(self):
        self.script({"session_id": "sess", "token": "test"}, (403, {}), {}, block=2)
        sandbox = AsyncSandbox(sandbox_id="sb-1", proxy_url=self.url, api_key="test")
        operation = asyncio.create_task(sandbox.create_pty("sh"))
        await self.blocked()
        sandbox.close()
        operation.cancel()
        try:
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(operation, timeout=4)
        finally:
            self.respond.set()
        self.assertEqual([verb for verb, _ in self.requests], ["POST", "GET", "DELETE"])
        self.assertTrue(self.requests[1][1].split("?")[0].endswith("/pty/sess/ws"))
        self.assertTrue(self.requests[2][1].endswith("/pty/sess"))
        await self.disconnected()

    async def test_independent_owners_and_closed_acquisition(self):
        self.script(self.info, self.info, self.info, block=None)
        client = SandboxClient(**self.options)
        with _acquire_lifecycle_client(client) as first:
            with _acquire_lifecycle_client(client) as sibling:
                await asyncio.to_thread(first.get, "sb-1")
                client.close()
                client.close()
                with self.assertRaisesRegex(CloudSandboxClientError, "closed"):
                    copy(client._rust_client)
                with self.assertRaisesRegex(SandboxError, "closed"):
                    client.create_and_connect()
                await asyncio.to_thread(sibling.get, "sb-1")
            await asyncio.to_thread(first.get, "sb-1")
            self.assertEqual(self.closed, 0)
        await self.disconnected()
        self.assertEqual(self.opened, 1)

    async def test_parent_close_during_factory(self):
        running = dict(sandbox_id="sb-1", status="running", sandbox_url=self.url)
        for case in ("create", "claim", "poll", "pending", "connect", "thread"):
            with self.subTest(case=case):
                first = {
                    "poll": [dict(sandbox_id="sb-1", status="pending"), self.info],
                    "pending": [
                        dict(sandbox_id="sb-1", state="pending"),
                        self.info,
                        self.info,
                    ],
                    "connect": [self.info],
                }.get(case, [running])
                self.script(
                    *first,
                    self.info,
                    {"healthy": True},
                    {},
                    block=2 if case == "poll" else 1,
                )
                if case == "thread":
                    parent = SandboxClient(**self.options)
                    task = asyncio.create_task(
                        asyncio.to_thread(parent.create_and_connect)
                    )
                    await self.blocked()
                    parent.close()
                    self.respond.set()
                    sandbox = await task
                    self.assertEqual(
                        await asyncio.to_thread(lambda: sandbox.status), "running"
                    )
                    self.assertTrue((await asyncio.to_thread(sandbox.health)).healthy)
                    await asyncio.to_thread(sandbox.terminate)
                else:
                    parent = AsyncSandboxClient(**self.options)
                    if case == "connect":
                        op = parent.connect("name")
                    elif case == "pending":
                        op = parent.create(wait=False)
                    else:
                        op = parent.create_and_connect(
                            pool_id="pool" if case == "claim" else None
                        )
                    task = asyncio.create_task(op)
                    await self.blocked()
                    await parent.close()
                    self.respond.set()
                    sandbox = await task
                    if case == "pending":
                        pending = sandbox
                        self.assertEqual((await pending.status()).status, "running")
                        sandbox = await pending.ready()
                        # A pending handle is reusable and has no public close.
                        await pending._client.close()
                    self.assertEqual(await sandbox.status(), "running")
                    self.assertTrue((await sandbox.health()).healthy)
                    await sandbox.terminate()
                self.assertEqual(self.requests[-1][0], "DELETE")
                await self.disconnected()

    async def test_checkpoint_boundaries(self):
        created = dict(snapshot_id="snap", status="in_progress")
        progress = dict(
            id="snap", status="in_progress", namespace="default", sandbox_id="sb-1"
        )
        done = dict(progress, status="completed")
        for stage in ("post", "after_post", "intermediate", "sleep", "final", "thread"):
            with self.subTest(stage=stage):
                if stage == "thread":
                    self.script(self.info, created, progress, done, block=1)
                    sandbox = Sandbox.connect(
                        "name", proxy_url=self.url, api_url=self.url
                    )
                    task = asyncio.create_task(
                        asyncio.to_thread(sandbox.checkpoint, poll_interval=0)
                    )
                    await self.blocked()
                    sandbox.close()
                    self.respond.set()
                    result = await task
                else:
                    self.script(
                        created,
                        progress,
                        done,
                        block={"post": 1, "intermediate": 2, "final": 3}.get(stage),
                    )
                    sandbox = await AsyncSandbox.connect(
                        "sb-1", proxy_url=self.url, api_url=self.url
                    )
                    snapshot = AsyncSandboxClient.snapshot
                    sleep = asyncio.sleep

                    async def after_post(client, *args, **kwargs):
                        result = await snapshot(client, *args, **kwargs)
                        if stage == "after_post":
                            sandbox.close()
                        return result

                    async def between_polls(seconds):
                        if stage == "sleep":
                            asyncio.get_running_loop().call_soon(sandbox.close)
                        await sleep(seconds)

                    with (
                        patch.object(AsyncSandboxClient, "snapshot", after_post),
                        patch("asyncio.sleep", between_polls),
                    ):
                        task = asyncio.create_task(
                            sandbox.checkpoint(poll_interval=0.001)
                        )
                        if self.block:
                            await self.blocked()
                            sandbox.close()
                            sandbox.close()
                            self.respond.set()
                        result = await task
                self.assertEqual(result.snapshot_id, "snap")
                self.assertEqual(
                    [r[0] for r in self.requests[-3:]], ["POST", "GET", "GET"]
                )
                self.assertIsNone(sandbox._lifecycle_client)
                await self.disconnected()
                # The POST uses the ordinary pool. Both GETs reuse a single
                # connection from the address-specific metadata pool.
                self.assertEqual(self.opened - self.before, 2)

    async def test_checkpoint_exit_paths_and_failed_termination(self):
        created = dict(snapshot_id="snap", status="in_progress")
        denied = (403, {})
        retained = []
        for stage, responses in (
            ("post", [denied]),
            ("poll", [created, denied]),
            ("timeout", [created]),
            ("cancel", [created]),
            ("terminate", [denied]),
        ):
            with self.subTest(stage=stage):
                self.script(*responses)
                sandbox = await AsyncSandbox.connect(
                    "sb-1", proxy_url=self.url, api_url=self.url
                )
                task = asyncio.create_task(
                    sandbox.terminate()
                    if stage == "terminate"
                    else sandbox.checkpoint(timeout=0 if stage == "timeout" else 10)
                )
                await self.blocked()
                sandbox.close()
                if stage == "cancel":
                    task.cancel()
                self.respond.set()
                try:
                    await task
                except (SandboxError, asyncio.CancelledError) as error:
                    retained.append((sandbox, task, error))
                    if stage == "cancel":
                        self.assertTrue(task.cancelled())
                    elif stage == "timeout":
                        self.assertIn("did not reach", str(error))
                    else:
                        self.assertEqual(error.status_code, 403)
                else:
                    self.fail("operation unexpectedly succeeded")
                await self.disconnected()

    async def test_close_with_two_checkpoints_in_flight(self):
        created = dict(snapshot_id="snap", status="in_progress")
        done = dict(
            id="snap", status="completed", namespace="default", sandbox_id="sb-1"
        )
        self.script(created, created, done, done)
        sandbox = await AsyncSandbox.connect(
            "sb-1", proxy_url=self.url, api_url=self.url
        )
        first = asyncio.create_task(sandbox.checkpoint())
        await self.blocked()
        self.respond_second.clear()
        second = asyncio.create_task(sandbox.checkpoint())
        self.assertTrue(await asyncio.to_thread(self.second_started.wait, 3))
        sandbox.close()
        self.respond_second.set()
        await second
        self.assertEqual(self.closed, 0)
        self.respond.set()
        await first
        await self.disconnected()

    async def test_parent_close_during_port_update(self):
        for method in ("expose_ports", "unexpose_ports"):
            self.script(self.info, self.info)
            client = AsyncSandboxClient(**self.options)
            task = asyncio.create_task(getattr(client, method)("sb-1", [8080]))
            await self.blocked()
            await client.close()
            self.respond.set()
            await task
            self.assertEqual([r[0] for r in self.requests], ["GET", "PATCH"])
            await self.disconnected()

    async def test_close_during_lifecycle_polling_and_conflict_recovery(self):
        for method, responses in (
            ("resume", [{}, self.info]),
            ("resume", [(409, {}), self.info, self.info]),
            ("resume", [(202, {}), self.info, self.info]),
            ("suspend", [(202, {}), dict(self.info, status="suspended")]),
        ):
            self.script(*responses)
            sandbox = await AsyncSandbox.connect(
                "sb-1", proxy_url=self.url, api_url=self.url
            )
            task = asyncio.create_task(getattr(sandbox, method)())
            await self.blocked()
            sandbox.close()
            self.respond.set()
            await task
            self.assertIsNone(sandbox._lifecycle_client)
            with self.assertRaisesRegex(SandboxError, "closed"):
                await sandbox.health()
            await self.disconnected()
