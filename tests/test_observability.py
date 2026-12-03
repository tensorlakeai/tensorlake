"""Unit tests for tensorlake.observability (backed by Rust PyO3 bindings)."""

from __future__ import annotations

import base64
import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse

from tensorlake import ObservabilityClient
from tensorlake.cloud_client import RemoteAPIError, SDKUsageError
from tensorlake.observability import (
    ObservabilityError,
    attach_with_seed_key,
    build_attach_shell_command,
    build_hosted_proxy_env,
    mint_bootstrap_token,
    mint_proxy_token,
)


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(s: str) -> bytes:
    pad = "=" * ((4 - (len(s) % 4)) % 4)
    return base64.urlsafe_b64decode((s + pad).encode("ascii"))


def _make_test_seed_key(
    org: str = "org_acme", prj: str = "prj_demo", kid: str = "kid_test"
) -> str:
    payload = {
        "v": 1,
        "org": org,
        "prj": prj,
        "kid": kid,
        "seed": _b64url_encode(bytes([9]) * 32),
    }
    return "obsd_seed." + _b64url_encode(json.dumps(payload).encode("utf-8"))


class _StubState:
    def __init__(self) -> None:
        self.requests: list[
            tuple[str, str, dict[str, list[str]], dict | None, dict[str, str]]
        ] = []
        self.policy: dict = {"default_mode": "alert"}


def _start_stub_server(state: _StubState) -> tuple[HTTPServer, str]:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            pass

        def _handle(self, method: str) -> None:
            parsed = urlparse(self.path)
            length = int(self.headers.get("Content-Length", "0"))
            body = (
                json.loads(self.rfile.read(length).decode("utf-8"))
                if length > 0
                else None
            )
            headers = {k.lower(): v for k, v in self.headers.items()}
            state.requests.append(
                (method, parsed.path, parse_qs(parsed.query), body, headers)
            )

            if headers.get("authorization") == "Bearer bad-key":
                self._send(401, {"error": "invalid api key"})
                return

            if method == "POST" and parsed.path.endswith("/bootstrap-tokens"):
                self._send(
                    200,
                    {
                        "org_id": (body or {}).get("org_id") or "org_acme",
                        "project_id": (body or {}).get("project_id") or "prj_demo",
                        "sandbox_id": (body or {}).get("sandbox_id") or "*",
                        "provider": (body or {}).get("provider") or "generic_vm",
                        "template_id": (body or {}).get("template_id") or "",
                        "bootstrap_token": "obsd_boot.stubclaims.stubsig",
                        "bootstrap_expires_at": 1_800_000_120,
                        "proxy_token": "obsd_pxy.stubclaims.stubsig",
                        "proxy_expires_at": 1_800_003_600,
                        "ingest_endpoint": "https://ingest.tensorlake.ai",
                        "gateway_url": "https://proxy.tensorlake.ai:8443",
                        "proxy_env": {
                            "HTTP_PROXY": "https://obsd_pxy.stubclaims.stubsig:@proxy.tensorlake.ai:8443",
                            "HTTPS_PROXY": "https://obsd_pxy.stubclaims.stubsig:@proxy.tensorlake.ai:8443",
                            "http_proxy": "https://obsd_pxy.stubclaims.stubsig:@proxy.tensorlake.ai:8443",
                            "https_proxy": "https://obsd_pxy.stubclaims.stubsig:@proxy.tensorlake.ai:8443",
                        },
                    },
                )
                return

            if method == "GET" and parsed.path.endswith("/sandboxes"):
                self._send(
                    200, {"sandboxes": [{"sandbox_id": "sbx_1", "provider": "e2b"}]}
                )
                return

            if method == "GET" and parsed.path.endswith("/alerts"):
                self._send(
                    200,
                    {
                        "alerts": [
                            {"rule_id": "PUBLIC_PORT_SCAN", "severity": "critical"}
                        ]
                    },
                )
                return

            if method == "GET" and parsed.path.endswith("/rules"):
                self._send(200, {"rules": [{"rule_id": "PUBLIC_PORT_SCAN"}]})
                return

            if method == "PUT" and parsed.path.endswith("/policy"):
                state.policy = body or {}
                self._send(200, {"status": "ok", "policy": state.policy})
                return

            if method == "GET" and parsed.path.endswith("/policy"):
                self._send(200, {"policy": state.policy})
                return

            self._send(404, {"error": f"not found: {method} {parsed.path}"})

        def _send(self, status: int, payload: dict) -> None:
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            self._handle("GET")

        def do_POST(self) -> None:
            self._handle("POST")

        def do_PUT(self) -> None:
            self._handle("PUT")

        def do_DELETE(self) -> None:
            self._handle("DELETE")

    server = HTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{port}"


class TestObservabilityOfflineHelpers(unittest.TestCase):
    def test_mint_bootstrap_and_proxy_tokens_in_rust(self) -> None:
        seed_key = _make_test_seed_key()
        boot = mint_bootstrap_token(
            seed_key,
            sandbox_id="sbx_e2b_1",
            provider="e2b",
            template_id="agent-py",
            ttl_s=120,
            max_ttl_s=3600,
            now_unix=1_700_000_000,
        )
        parts = boot.split(".")
        self.assertEqual(len(parts), 3)
        self.assertEqual(parts[0], "obsd_boot")
        claims = json.loads(_b64url_decode(parts[1]).decode("utf-8"))
        self.assertEqual(claims["org"], "org_acme")
        self.assertEqual(claims["prj"], "prj_demo")
        self.assertEqual(claims["sbx"], "sbx_e2b_1")
        self.assertEqual(claims["prv"], "e2b")
        self.assertEqual(claims["tpl"], "agent-py")
        self.assertEqual(claims["exp"], 1_700_000_120)

        pxy = mint_proxy_token(
            seed_key, sandbox_id="sbx_e2b_1", ttl_s=1800, now_unix=1_700_000_000
        )
        p_parts = pxy.split(".")
        self.assertEqual(p_parts[0], "obsd_pxy")
        p_claims = json.loads(_b64url_decode(p_parts[1]).decode("utf-8"))
        self.assertEqual(p_claims["sbx"], "sbx_e2b_1")
        self.assertEqual(p_claims["exp"], 1_700_001_800)

    def test_build_hosted_proxy_env_and_attach_command(self) -> None:
        seed_key = _make_test_seed_key()
        env = build_hosted_proxy_env(
            "https://proxy.tensorlake.ai:8443", seed_key=seed_key, sandbox_id="sbx_1"
        )
        self.assertTrue(env["HTTP_PROXY"].startswith("https://obsd_pxy."))
        self.assertEqual(env["HTTP_PROXY"], env["HTTPS_PROXY"])
        self.assertEqual(env["http_proxy"], env["https_proxy"])

        captured: list[str] = []
        res = attach_with_seed_key(
            lambda cmd: captured.append(cmd) or "started",
            endpoint="https://ingest.tensorlake.ai",
            sandbox_id="sbx_modal_1",
            provider="modal",
            template_id="worker",
            seed_key=seed_key,
            tags={"env": "staging"},
        )
        self.assertEqual(res, "started")
        self.assertEqual(len(captured), 1)
        self.assertIn("obsd_boot.", captured[0])
        self.assertIn("--provider modal", captured[0])
        self.assertIn("env=staging", captured[0])
        self.assertIn("template_id=worker", captured[0])

    def test_build_attach_shell_command_validation(self) -> None:
        with self.assertRaises(ValueError):
            build_attach_shell_command(
                endpoint="", bootstrap_token="tok", sandbox_id="sbx_1"
            )


class TestObservabilityClient(unittest.TestCase):
    def setUp(self) -> None:
        self.state = _StubState()
        self.server, self.url = _start_stub_server(self.state)

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def test_namespaced_bootstrap_attach_and_queries(self) -> None:
        with ObservabilityClient(
            api_url=self.url, api_key="tl_test_key", namespace="prj_demo"
        ) as client:
            executed: list[str] = []
            res = client.attach(
                lambda cmd: executed.append(cmd) or {"exit_code": 0},
                sandbox_id="sbx_ext_42",
                provider="e2b",
                template_id="agent-v1",
                tags={"team": "ml"},
            )
            self.assertEqual(
                res.credentials.bootstrap_token, "obsd_boot.stubclaims.stubsig"
            )
            self.assertEqual(
                res.credentials.ingest_endpoint, "https://ingest.tensorlake.ai"
            )
            self.assertIsNotNone(res.credentials.proxy_env)
            self.assertEqual(res.exec_result, {"exit_code": 0})
            self.assertEqual(len(executed), 1)
            self.assertIn("--sandbox-id sbx_ext_42", executed[0])
            self.assertIn("--provider e2b", executed[0])

            sandboxes = client.list_sandboxes()
            self.assertEqual(sandboxes["sandboxes"][0]["sandbox_id"], "sbx_1")

            alerts = client.list_alerts(
                sandbox_id="sbx_1", severity="critical", limit=10
            )
            self.assertEqual(alerts["alerts"][0]["rule_id"], "PUBLIC_PORT_SCAN")

            rules = client.list_rules()
            self.assertEqual(rules["rules"][0]["rule_id"], "PUBLIC_PORT_SCAN")

            client.put_policy({"egress_allowlist": ["api.openai.com"]})
            pol = client.get_policy()
            self.assertEqual(pol["policy"]["egress_allowlist"], ["api.openai.com"])

        paths = [(m, p) for m, p, *_ in self.state.requests]
        self.assertIn(
            ("POST", "/v1/namespaces/prj_demo/observability/bootstrap-tokens"), paths
        )
        self.assertIn(("GET", "/v1/namespaces/prj_demo/observability/sandboxes"), paths)
        self.assertIn(("GET", "/v1/namespaces/prj_demo/observability/alerts"), paths)
        self.assertIn(("PUT", "/v1/namespaces/prj_demo/observability/policy"), paths)

    def test_standalone_mode_routes_and_errors(self) -> None:
        client = ObservabilityClient(
            api_url=self.url,
            api_key="admin_key",
            namespace="",
            organization_id="org_acme",
            project_id="prj_prod",
        )
        creds = client.create_bootstrap_token(
            sandbox_id="sbx_docker_1", provider="docker"
        )
        self.assertEqual(creds.org_id, "org_acme")
        self.assertEqual(self.state.requests[-1][1], "/v1/bootstrap-tokens")

        client.get_policy()
        _, path, query, _, _ = self.state.requests[-1]
        self.assertEqual(path, "/v1/policy")
        self.assertEqual(query["org"], ["org_acme"])
        self.assertEqual(query["project"], ["prj_prod"])

        bad_client = ObservabilityClient(
            api_url=self.url, api_key="bad-key", namespace="prj_demo"
        )
        with self.assertRaises(SDKUsageError):
            bad_client.list_sandboxes()

        with self.assertRaises(RemoteAPIError):
            client.get_timeline("missing")


if __name__ == "__main__":
    unittest.main()
