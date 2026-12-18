"""Exercise the public SDK through the native binding against a local contract server.

This verifies SDK transport and error behavior, not real server/proxy lifecycle behavior.
"""

import asyncio
import json
import threading
import unittest
import warnings
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from tensorlake.sandbox import AsyncSandbox, AsyncSandboxClient, Sandbox, SandboxClient
from tensorlake.sandbox.exceptions import RemoteAPIError, SandboxError


class TestAutoResumeTransport(unittest.TestCase):
    def setUp(self):
        self.requests = []
        self.flag = True
        self.status = "running"
        self.legacy = False
        self.delete_status = 403
        self.lookup_started = threading.Event()
        self.continue_lookup = threading.Event()
        self.continue_lookup.set()
        test = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def handle_request(self):
                length = int(self.headers.get("content-length", 0))
                body = json.loads(self.rfile.read(length)) if length else {}
                path = urlsplit(self.path).path
                test.requests.append((self.command, path, body))
                code = 200
                payload = {}
                if self.command == "DELETE":
                    code = test.delete_status
                elif path.endswith("/snapshots"):
                    payload = {"snapshots": []}
                elif path.endswith("/logs"):
                    payload = {"logs": []}
                elif path.endswith("/processes"):
                    payload = {"processes": []}
                elif path.endswith("/resume"):
                    test.status = "running"
                elif path.endswith("/suspend"):
                    test.status = "suspended"
                elif path.startswith("/api/v1/files"):
                    code = 409
                    payload = {
                        "error": "Automatic resume disabled",
                        "code": "SANDBOX_AUTO_RESUME_DISABLED",
                    }
                elif self.command == "POST":
                    test.flag = body.get("auto_resume", True)
                    payload = {"sandbox_id": "sbx-1", "status": "running"}
                else:
                    if path.endswith("/parked-agent"):
                        test.lookup_started.set()
                        test.continue_lookup.wait(5)
                    if self.command == "PATCH":
                        test.flag = body.get("auto_resume", test.flag)
                    payload = {
                        "id": "sbx-1",
                        "namespace": "default",
                        "name": "parked-agent",
                        "status": test.status,
                        "resources": {"cpus": 1, "memory_mb": 512, "disk_mb": 1024},
                        "auto_resume": test.flag,
                        "sandbox_url": test.url,
                    }
                if test.legacy:
                    payload.pop("auto_resume", None)
                encoded = json.dumps(payload).encode()
                self.send_response(code)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            do_GET = handle_request
            do_POST = handle_request
            do_PATCH = handle_request
            do_DELETE = handle_request

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.continue_lookup.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    def test_parent_can_close_before_owned_sandbox(self):
        self.delete_status = 200
        options = dict(api_url=self.url, api_key="test", _internal=True)
        with SandboxClient(**options) as client:
            sandbox = client.create_and_connect(proxy_url=self.url)
            pending = client.create(wait=False)
        with sandbox:
            self.assertEqual(sandbox.status, "running")
        pending.ready().close()
        self.assertEqual(pending.status().status, "running")

        async def run():
            async with AsyncSandboxClient(**options) as client:
                sandbox = await client.create_and_connect(proxy_url=self.url)
                pending = await client.create(wait=False)
            async with sandbox:
                self.assertEqual(await sandbox.status(), "running")
            (await pending.ready()).close()
            self.assertEqual((await pending.status()).status, "running")

        asyncio.run(run())
        self.assertEqual(sum(m == "DELETE" for m, _, _ in self.requests), 2)

    def test_automatic_termination_after_close_ignores_warning_filters(self):
        self.delete_status = 200
        options = dict(api_url=self.url, api_key="test", proxy_url=self.url)

        async def run():
            async with await AsyncSandbox.create(**options) as sandbox:
                sandbox.close()

        with warnings.catch_warnings():
            warnings.simplefilter("error", FutureWarning)
            with Sandbox.create(**options) as sandbox:
                sandbox.close()
            asyncio.run(run())
        self.assertEqual(sum(m == "DELETE" for m, _, _ in self.requests), 2)

    def test_async_close_during_name_resolution(self):
        async def run(operation, endpoint):
            self.lookup_started.clear()
            self.continue_lookup.clear()
            sandbox = await AsyncSandbox.connect(
                "parked-agent", api_url=self.url, api_key="test", proxy_url=self.url
            )
            task = asyncio.create_task(getattr(sandbox, operation)())
            try:
                self.assertTrue(await asyncio.to_thread(self.lookup_started.wait, 3))
                sandbox.close()
            finally:
                self.continue_lookup.set()
            await task
            self.assertTrue(self.requests[-1][1].endswith(f"/sbx-1/{endpoint}"))
            self.assertIsNone(sandbox._lifecycle_client)

        for operation, endpoint in [
            ("get_logs", "logs"),
            ("list_snapshots", "snapshots"),
            ("list_log_processes", "processes"),
        ]:
            with self.subTest(operation=operation):
                asyncio.run(run(operation, endpoint))

    def test_close_releases_owned_clients_and_warns_on_legacy_reuse(self):
        sandbox = Sandbox.get_or_create(
            "parked-agent", api_url=self.url, api_key="test", request_timeout=12
        )
        original = sandbox._lifecycle_client
        sandbox.close()
        sandbox.close()
        self.assertIsNone(sandbox._lifecycle_client)
        with self.assertRaisesRegex(SandboxError, "closed"):
            original.get("sbx-1")
        with self.assertRaisesRegex(SandboxError, "closed"):
            sandbox.read_file("/test")
        with self.assertRaisesRegex(SandboxError, "closed"):
            sandbox.create_tunnel(80)
        self.assertEqual(len(self.requests), 1)

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            self.assertEqual(sandbox.status, "running")
            sandbox.resume()
            sandbox.info()
        self.assertEqual(len(caught), 1)
        self.assertIn("deprecated", str(caught[0].message))
        replacement = sandbox._lifecycle_client
        self.assertIsNot(replacement, original)
        self.assertEqual(replacement._client_options, original._client_options)
        with self.assertRaisesRegex(SandboxError, "closed"):
            sandbox.read_file("/test")
        sandbox.close()
        with self.assertRaisesRegex(SandboxError, "closed"):
            replacement.get("sbx-1")

    def test_shared_client_survives_close_and_legacy_terminate(self):
        with SandboxClient(api_url=self.url, api_key="test", _internal=True) as client:
            first = client.connect("sbx-1")
            sibling = client.connect("sbx-1")
            first.close()
            with self.assertWarnsRegex(FutureWarning, "deprecated"):
                with self.assertRaises(RemoteAPIError):
                    first.terminate()
            first.terminate()
            self.assertEqual(sum(m == "DELETE" for m, _, _ in self.requests), 1)
            self.assertEqual(sibling.status, "running")
            sibling.close()

    def test_async_close_and_failed_terminate_release_both_clients(self):
        async def run():
            sandbox = await AsyncSandbox.create(
                api_url=self.url, proxy_url=self.url, api_key="test"
            )
            original = sandbox._lifecycle_client
            sandbox.close()
            sandbox.close()
            with self.assertRaisesRegex(SandboxError, "closed"):
                await original.get("sbx-1")
            with self.assertRaisesRegex(SandboxError, "closed"):
                await sandbox.connect_pty("session", "token")
            with self.assertWarnsRegex(FutureWarning, "deprecated"):
                await sandbox.resume()
            self.assertEqual(await sandbox.status(), "running")
            with self.assertRaisesRegex(SandboxError, "closed"):
                await sandbox.read_file("/test")
            replacement = sandbox._lifecycle_client
            with self.assertRaises(RemoteAPIError):
                await sandbox.terminate()
            with self.assertRaisesRegex(SandboxError, "closed"):
                await replacement.get("sbx-1")
            with self.assertRaisesRegex(SandboxError, "no lifecycle client"):
                await sandbox.status()

        asyncio.run(run())

    def test_sync_documented_park_resume_release_flow(self):
        sandbox = Sandbox.create(
            name="parked-agent",
            auto_resume=False,
            api_url=self.url,
            proxy_url=self.url,
            api_key="test",
        )
        try:
            self.assertFalse(sandbox.info().auto_resume)
            sandbox.suspend()
            self.assertEqual(sandbox.info().status, "suspended")
            before = len(self.requests)
            with self.assertRaises(RemoteAPIError) as caught:
                sandbox.read_file("/test")
            self.assertEqual(caught.exception.code, "SANDBOX_AUTO_RESUME_DISABLED")
            self.assertEqual(caught.exception.status_code, 409)
            self.assertEqual(len(self.requests), before + 1)
            sandbox.resume()
            self.assertFalse(sandbox.info().auto_resume)
            sandbox.suspend()
            sandbox.update(auto_resume=True)
            self.assertTrue(sandbox.info().auto_resume)
            self.assertEqual(self.status, "suspended")
            self.legacy = True
            self.assertTrue(sandbox.info().auto_resume)
            self.assertEqual(
                sum(path.endswith("/resume") for _, path, _ in self.requests), 1
            )
        finally:
            sandbox.close()

    def test_async_documented_park_resume_release_flow(self):
        async def run():
            sandbox = await AsyncSandbox.create(
                name="parked-agent",
                auto_resume=False,
                api_url=self.url,
                proxy_url=self.url,
                api_key="test",
            )
            try:
                self.assertFalse((await sandbox.info()).auto_resume)
                await sandbox.suspend()
                before = len(self.requests)
                with self.assertRaises(RemoteAPIError) as caught:
                    await sandbox.read_file("/test")
                self.assertEqual(caught.exception.code, "SANDBOX_AUTO_RESUME_DISABLED")
                self.assertEqual(caught.exception.status_code, 409)
                self.assertEqual(len(self.requests), before + 1)
                await sandbox.resume()
                self.assertFalse((await sandbox.info()).auto_resume)
                await sandbox.suspend()
                await sandbox.update(auto_resume=True)
                self.assertTrue((await sandbox.info()).auto_resume)
                self.assertEqual(self.status, "suspended")
                self.assertEqual(
                    sum(path.endswith("/resume") for _, path, _ in self.requests), 1
                )
            finally:
                sandbox.close()

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
