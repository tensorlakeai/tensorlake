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
