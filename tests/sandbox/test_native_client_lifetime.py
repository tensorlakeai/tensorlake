import asyncio
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from tensorlake._cloud_sdk import (
    CloudApiClient,
    CloudApiClientError,
    CloudSandboxClient,
    CloudSandboxClientError,
    CloudSandboxProxyClient,
)
from tensorlake.sandbox import AsyncSandbox, Sandbox, SandboxError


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
