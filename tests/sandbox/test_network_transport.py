"""Exercise both Python interfaces and their native transports against a local API."""

import asyncio
import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from tensorlake.sandbox import AsyncSandbox, NetworkConfig, NetworkMembership, Sandbox

NETWORK = {
    "id": "build-net",
    "namespace": "default",
    "cidr": "10.42.0.0/24",
    "vni": 10,
    "members": 0,
    "created_at_ms": 123,
}
DEFAULT = {
    "id": "default",
    "namespace": "default",
    "cidr": "100.64.0.0/10",
    "is_default": True,
    "vni": 0,
    "members": 1,
    "created_at_ms": 0,
}
VIP = {"sandbox_id": "sbx-2", "address": "100.64.0.19"}
MEMBER = {"sandbox_id": "sbx-1", "address": "10.42.0.10"}


class TestNetworkTransport(unittest.TestCase):
    def setUp(self):
        self.requests = []
        requests = self.requests

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def handle_request(self):
                length = int(self.headers.get("content-length", 0))
                body = json.loads(self.rfile.read(length)) if length else {}
                requests.append((self.command, self.path, body))
                status = 200
                if self.command == "DELETE":
                    status, data = 204, None
                elif self.path.endswith("/networks"):
                    if self.command == "POST":
                        status, data = 201, NETWORK
                    else:
                        data = {"networks": [DEFAULT, NETWORK]}
                elif self.path.endswith("/networks/default"):
                    data = {**DEFAULT, "members_list": [VIP]}
                elif self.path.endswith("/networks/build-net"):
                    data = {**NETWORK, "members": 1, "members_list": [MEMBER]}
                elif self.path.endswith("/sandboxes"):
                    data = {
                        "sandbox_id": "sbx-1",
                        "status": "running",
                        "sandbox_url": f"http://127.0.0.1:{self.server.server_port}",
                    }
                else:
                    data = {
                        "id": "sbx-1",
                        "namespace": "default",
                        "status": "running",
                        "resources": {"cpus": 1, "memory_mb": 512, "disk_mb": 1024},
                        "network": {
                            "network": "build-net",
                            "address": MEMBER["address"],
                            "cidr": NETWORK["cidr"],
                        },
                        "network_policy": body.get("network"),
                        "virtual_ip": "100.64.0.19",
                    }
                encoded = json.dumps(data).encode() if data else b""
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            do_POST = do_GET = do_PATCH = do_DELETE = handle_request

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 5)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.options = dict(
            api_url=f"http://127.0.0.1:{server.server_port}", api_key="test"
        )

    def test_network_lifecycle(self):
        net = Sandbox.create_network("build-net", cidr=NETWORK["cidr"], **self.options)
        self.assertEqual(net.id, "build-net")
        self.assertEqual(
            self.requests[-1][2], {"id": "build-net", "cidr": NETWORK["cidr"]}
        )
        default, custom = Sandbox.list_networks(**self.options)
        self.assertTrue(default.is_default)
        self.assertEqual(default.cidr, DEFAULT["cidr"])
        self.assertEqual(custom.id, net.id)
        self.assertFalse(custom.is_default)
        builtin = Sandbox.get_network(default.id, **self.options)
        self.assertTrue(builtin.is_default)
        self.assertEqual(builtin.members_list[0].address, VIP["address"])
        details = Sandbox.get_network(net.id, **self.options)
        self.assertEqual(details.members_list[0].address, MEMBER["address"])
        Sandbox.delete_network(net.id, **self.options)
        self.assertEqual(self.requests[-1][0], "DELETE")
        self.assertTrue(self.requests[-1][1].endswith("/networks/build-net"))

    def test_async_network_lifecycle(self):
        async def run():
            net = await AsyncSandbox.create_network(**self.options)
            self.assertEqual(self.requests[-1][2], {})
            default, custom = await AsyncSandbox.list_networks(**self.options)
            self.assertTrue(default.is_default)
            self.assertFalse(custom.is_default)
            self.assertEqual(custom.id, net.id)
            builtin = await AsyncSandbox.get_network(default.id, **self.options)
            self.assertEqual(builtin.members_list[0].sandbox_id, VIP["sandbox_id"])
            details = await AsyncSandbox.get_network(net.id, **self.options)
            self.assertEqual(details.members_list[0].sandbox_id, "sbx-1")
            await AsyncSandbox.delete_network(net.id, **self.options)
            self.assertEqual(self.requests[-1][0], "DELETE")

        asyncio.run(run())

    def test_membership_and_policy(self):
        with Sandbox.create(
            network_membership=NetworkMembership(network="build-net"),
            allow_in=["100.64.0.18"],
            **self.options,
        ) as sandbox:
            body = self.requests[0][2]
            self.assertEqual(body["network_membership"], {"network": "build-net"})
            self.assertEqual(body["network"]["allow_in"], ["100.64.0.18"])
            info = sandbox.update(network=NetworkConfig(deny_in=["10.42.0.1"]))
            self.assertNotIn("network_membership", self.requests[-1][2])
            self.assertEqual(info.network_membership.address, MEMBER["address"])
            self.assertEqual(info.network_policy.deny_in, ["10.42.0.1"])
            self.assertEqual(info.virtual_ip, "100.64.0.19")
