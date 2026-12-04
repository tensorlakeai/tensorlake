"""Unit tests for inbound OIDC workload authentication in the Python SDK."""

from __future__ import annotations

import json
import os
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest import mock

from tensorlake.oidc import (
    OidcAuthError,
    OidcTokenManager,
    exchange_oidc_token,
    get_ambient_oidc_token,
    resolve_bearer_token,
)


class _MockOidcServer:
    def __init__(self) -> None:
        self.exchange_calls = 0
        self.github_calls = 0
        self.last_exchange_body: dict | None = None
        self.last_github_path: str | None = None
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_GET(self) -> None:
                if self.path.startswith("/github-oidc"):
                    outer.github_calls += 1
                    outer.last_github_path = self.path
                    auth = self.headers.get("Authorization")
                    if auth != "Bearer gh-request-secret":
                        self.send_response(401)
                        self.end_headers()
                        self.wfile.write(b"unauthorized")
                        return
                    payload = json.dumps({"value": "gh.oidc.jwt"}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(payload)
                    return
                self.send_response(404)
                self.end_headers()

            def do_POST(self) -> None:
                if self.path == "/redirect/platform/v1/auth/oidc/token":
                    self.send_response(307)
                    self.send_header("Location", "https://evil.example/steal")
                    self.end_headers()
                    return
                if self.path == "/platform/v1/auth/oidc/token":
                    outer.exchange_calls += 1
                    length = int(self.headers.get("Content-Length", "0"))
                    body = json.loads(self.rfile.read(length).decode("utf-8"))
                    outer.last_exchange_body = body
                    if body.get("token") == "invalid-jwt":
                        err = json.dumps(
                            {
                                "code": "TL_UNAUTHORIZED",
                                "message": "OIDC token verification failed",
                            }
                        ).encode("utf-8")
                        self.send_response(401)
                        self.send_header("Content-Type", "application/json")
                        self.end_headers()
                        self.wfile.write(err)
                        return

                    expires_at = (
                        datetime.now(timezone.utc) + timedelta(minutes=15)
                    ).isoformat()
                    resp = json.dumps(
                        {
                            "token": f"tl_wt_py_{outer.exchange_calls}",
                            "tokenType": "Bearer",
                            "expiresAt": expires_at,
                            "expiresIn": 900,
                            "organizationId": "org_py_123",
                            "projectId": body.get("projectId") or "project_py_123",
                            "policyId": body.get("policyId") or "oidc_pol_py_123",
                            "scope": "member",
                        }
                    ).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(resp)
                    return
                self.send_response(404)
                self.end_headers()

        self._httpd = HTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = f"http://127.0.0.1:{self._httpd.server_port}"
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()


class TestPythonOidc(unittest.TestCase):
    def setUp(self) -> None:
        self.server = _MockOidcServer()

    def tearDown(self) -> None:
        self.server.close()

    def test_exchange_explicit_token(self) -> None:
        token = exchange_oidc_token(
            "eyJhbGciOiJSUzI1NiJ9.payload.sig",
            project_id="project_abc",
            api_url=self.server.base_url,
        )
        self.assertEqual(token.token, "tl_wt_py_1")
        self.assertEqual(token.organization_id, "org_py_123")
        self.assertEqual(token.project_id, "project_abc")
        self.assertEqual(token.scope, "member")

    def test_exchange_rejects_invalid_token(self) -> None:
        with self.assertRaises(OidcAuthError) as ctx:
            exchange_oidc_token(
                "invalid-jwt",
                project_id="project_abc",
                api_url=self.server.base_url,
            )
        self.assertEqual(ctx.exception.status_code, 401)

    def test_ambient_vercel_token_and_token_file(self) -> None:
        with mock.patch.dict(
            os.environ,
            {"VERCEL_OIDC_TOKEN": "vercel.jwt.token"},
            clear=True,
        ):
            self.assertEqual(get_ambient_oidc_token(), "vercel.jwt.token")

        with tempfile.NamedTemporaryFile("w", delete=False) as tmp:
            tmp.write("  k8s.sa.jwt \n")
            tmp_path = tmp.name
        try:
            with mock.patch.dict(
                os.environ,
                {"TENSORLAKE_OIDC_TOKEN_FILE": tmp_path},
                clear=True,
            ):
                self.assertEqual(get_ambient_oidc_token(), "k8s.sa.jwt")
        finally:
            os.unlink(tmp_path)

    def test_ambient_github_actions_oidc_and_caching(self) -> None:
        env = {
            "ACTIONS_ID_TOKEN_REQUEST_URL": f"{self.server.base_url}/github-oidc?version=2",
            "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "gh-request-secret",
            "TENSORLAKE_PROJECT_ID": "project_gh_1",
        }
        with mock.patch.dict(os.environ, env, clear=True):
            manager = OidcTokenManager(api_url=self.server.base_url)
            t1 = manager.get_token()
            t2 = manager.get_token()
            self.assertEqual(t1, "tl_wt_py_1")
            self.assertEqual(t2, "tl_wt_py_1")
            self.assertEqual(self.server.github_calls, 1)
            self.assertEqual(self.server.exchange_calls, 1)
            self.assertIn(
                "audience=https%3A%2F%2Fapi.tensorlake.ai",
                self.server.last_github_path or "",
            )

    def test_api_key_takes_precedence_over_oidc(self) -> None:
        resolved = resolve_bearer_token(
            api_key="tl_apiKey_explicit",
            oidc_token="unused-jwt",
            project_id="project_abc",
            api_url=self.server.base_url,
        )
        self.assertEqual(resolved, "tl_apiKey_explicit")
        self.assertEqual(self.server.exchange_calls, 0)

        resolved_oidc = resolve_bearer_token(
            api_key=None,
            oidc_token="valid-jwt",
            project_id="project_abc",
            api_url=self.server.base_url,
        )
        self.assertEqual(resolved_oidc, "tl_wt_py_1")

    def test_client_hardening_rejects_remote_http_redirects_and_oversized_files(
        self,
    ) -> None:
        with self.assertRaises(OidcAuthError):
            exchange_oidc_token(
                "valid-jwt",
                project_id="project_abc",
                api_url="http://api.example.com",
            )

        with self.assertRaises(OidcAuthError) as redirect_ctx:
            exchange_oidc_token(
                "valid-jwt",
                project_id="project_abc",
                api_url=f"{self.server.base_url}/redirect",
            )
        self.assertEqual(redirect_ctx.exception.status_code, 307)

        with tempfile.NamedTemporaryFile("wb", delete=False) as tmp:
            tmp.write(b"a" * (64 * 1024 + 1))
            big_path = tmp.name
        try:
            with self.assertRaises(OidcAuthError):
                get_ambient_oidc_token(token_file=big_path)
        finally:
            os.unlink(big_path)


if __name__ == "__main__":
    unittest.main()
