"""Inbound OIDC workload authentication for the Tensorlake Python SDK.

Exchanges an external OIDC JWT (from GitHub Actions, Vercel OIDC, Kubernetes
projected ServiceAccount tokens, or any configured OIDC issuer) at
``POST /platform/v1/auth/oidc/token`` for a short-lived, project-scoped
Tensorlake workload token (``tl_wt_*``).
"""

from __future__ import annotations

import asyncio
import json
import os
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable
from urllib import error as urllib_error
from urllib import parse as urllib_parse
from urllib import request as urllib_request

from tensorlake._tracing import USER_AGENT

DEFAULT_API_URL: str = "https://api.tensorlake.ai"
DEFAULT_OIDC_AUDIENCE: str = "https://api.tensorlake.ai"
_REFRESH_MARGIN_SECS: float = 60.0
_DEFAULT_TIMEOUT_SECS: float = 15.0
_MAX_TOKEN_FILE_BYTES: int = 64 * 1024
_MAX_ERROR_BODY_CHARS: int = 512

ENV_API_KEY = "TENSORLAKE_API_KEY"
ENV_OIDC_TOKEN = "TENSORLAKE_OIDC_TOKEN"
ENV_OIDC_TOKEN_FILE = "TENSORLAKE_OIDC_TOKEN_FILE"
ENV_OIDC_POLICY_ID = "TENSORLAKE_OIDC_POLICY_ID"
ENV_OIDC_AUDIENCE = "TENSORLAKE_OIDC_AUDIENCE"
ENV_PROJECT_ID = "TENSORLAKE_PROJECT_ID"
ENV_VERCEL_OIDC_TOKEN = "VERCEL_OIDC_TOKEN"
ENV_ACTIONS_ID_TOKEN_URL = "ACTIONS_ID_TOKEN_REQUEST_URL"
ENV_ACTIONS_ID_TOKEN_TOKEN = "ACTIONS_ID_TOKEN_REQUEST_TOKEN"


class OidcAuthError(RuntimeError):
    """Raised when resolving or exchanging an OIDC token fails."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


@dataclass(frozen=True)
class OidcToken:
    """Short-lived Tensorlake workload token returned by OIDC token exchange."""

    token: str
    token_type: str
    expires_at: str
    expires_in: int
    organization_id: str
    project_id: str
    policy_id: str
    scope: str


def _non_empty_env(name: str) -> str | None:
    value = os.getenv(name)
    if value is None:
        return None
    stripped = value.strip()
    return stripped or None


class _NoRedirectHandler(urllib_request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[override]
        raise OidcAuthError(
            f"Refused unexpected HTTP redirect (HTTP {code}) during OIDC authentication",
            status_code=code,
        )


_NO_REDIRECT_OPENER = urllib_request.build_opener(_NoRedirectHandler())


def _is_localhost_url(url: str) -> bool:
    host = urllib_parse.urlparse(url).hostname
    return host in ("localhost", "127.0.0.1", "::1")


def _validate_oidc_http_url(url: str, label: str) -> urllib_parse.SplitResult:
    parsed = urllib_parse.urlsplit(url)
    if parsed.scheme == "https" and parsed.netloc:
        return parsed
    if parsed.scheme == "http" and _is_localhost_url(url):
        return parsed
    if parsed.scheme == "http":
        raise OidcAuthError(
            f"{label} must use https:// (http:// is only permitted for localhost)"
        )
    raise OidcAuthError(f"{label} must be a valid https:// URL")


def _truncate_error_body(body: str) -> str:
    stripped = body.strip()
    if len(stripped) <= _MAX_ERROR_BODY_CHARS:
        return stripped
    return f"{stripped[:_MAX_ERROR_BODY_CHARS]}…"


def _read_token_file(path: str | os.PathLike[str]) -> str:
    try:
        with Path(path).open("rb") as fh:
            raw = fh.read(_MAX_TOKEN_FILE_BYTES + 1)
    except OSError as exc:
        raise OidcAuthError(f"Failed to read OIDC token file {path}: {exc}") from exc
    if len(raw) > _MAX_TOKEN_FILE_BYTES:
        raise OidcAuthError(
            f"OIDC token file {path} exceeds maximum allowed size of {_MAX_TOKEN_FILE_BYTES} bytes"
        )
    try:
        content = raw.decode("utf-8").strip()
    except UnicodeDecodeError as exc:
        raise OidcAuthError(
            f"OIDC token file {path} is not valid UTF-8: {exc}"
        ) from exc
    if not content:
        raise OidcAuthError(f"OIDC token file {path} is empty")
    return content


def _fetch_github_actions_oidc_token(
    request_url: str,
    request_token: str,
    audience: str,
    timeout: float,
) -> str:
    parsed = _validate_oidc_http_url(request_url, "ACTIONS_ID_TOKEN_REQUEST_URL")
    query_pairs = urllib_parse.parse_qsl(parsed.query, keep_blank_values=True)
    query_pairs.append(("audience", audience))
    full_url = urllib_parse.urlunsplit(
        (
            parsed.scheme,
            parsed.netloc,
            parsed.path,
            urllib_parse.urlencode(query_pairs),
            parsed.fragment,
        )
    )
    req = urllib_request.Request(
        full_url,
        method="GET",
        headers={
            "Authorization": f"Bearer {request_token}",
            "Accept": "application/json; api-version=2.0",
            "User-Agent": USER_AGENT,
        },
    )
    try:
        with _NO_REDIRECT_OPENER.open(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8")
    except OidcAuthError:
        raise
    except urllib_error.HTTPError as exc:
        err_body = _truncate_error_body(exc.read().decode("utf-8", errors="replace"))
        raise OidcAuthError(
            f"Failed to request GitHub Actions OIDC token (HTTP {exc.code}): {err_body}",
            status_code=exc.code,
        ) from exc
    except urllib_error.URLError as exc:
        raise OidcAuthError(
            f"Failed to contact GitHub Actions OIDC endpoint: {exc.reason}"
        ) from exc

    try:
        payload = json.loads(body)
        value = payload.get("value")
    except (ValueError, AttributeError) as exc:
        raise OidcAuthError(
            "GitHub Actions OIDC endpoint returned invalid JSON"
        ) from exc

    if not isinstance(value, str) or not value.strip():
        raise OidcAuthError("GitHub Actions OIDC endpoint returned an empty token")
    return value.strip()


def get_ambient_oidc_token(
    *,
    audience: str | None = None,
    token_file: str | os.PathLike[str] | None = None,
    timeout: float = _DEFAULT_TIMEOUT_SECS,
) -> str | None:
    """Resolve an external OIDC JWT from the ambient runtime environment.

    Lookup order:
    1. Explicit ``token_file`` argument
    2. ``TENSORLAKE_OIDC_TOKEN`` environment variable
    3. ``TENSORLAKE_OIDC_TOKEN_FILE`` environment variable
    4. ``VERCEL_OIDC_TOKEN`` environment variable
    5. GitHub Actions OIDC (``ACTIONS_ID_TOKEN_REQUEST_URL`` and
       ``ACTIONS_ID_TOKEN_REQUEST_TOKEN``)
    """
    if token_file is not None:
        return _read_token_file(token_file)

    explicit = _non_empty_env(ENV_OIDC_TOKEN)
    if explicit is not None:
        return explicit

    env_file = _non_empty_env(ENV_OIDC_TOKEN_FILE)
    if env_file is not None:
        return _read_token_file(env_file)

    vercel_token = _non_empty_env(ENV_VERCEL_OIDC_TOKEN)
    if vercel_token is not None:
        return vercel_token

    gh_url = _non_empty_env(ENV_ACTIONS_ID_TOKEN_URL)
    gh_token = _non_empty_env(ENV_ACTIONS_ID_TOKEN_TOKEN)
    if gh_url is not None and gh_token is not None:
        effective_audience = (
            audience or _non_empty_env(ENV_OIDC_AUDIENCE) or DEFAULT_OIDC_AUDIENCE
        )
        return _fetch_github_actions_oidc_token(
            gh_url, gh_token, effective_audience, timeout=timeout
        )

    return None


def exchange_oidc_token(
    token: str | None = None,
    *,
    project_id: str | None = None,
    policy_id: str | None = None,
    api_url: str | None = None,
    audience: str | None = None,
    token_file: str | os.PathLike[str] | None = None,
    timeout: float = _DEFAULT_TIMEOUT_SECS,
) -> OidcToken:
    """Exchange an external OIDC JWT for a short-lived Tensorlake workload token.

    When ``token`` is omitted, :func:`get_ambient_oidc_token` resolves the JWT
    from the environment (Vercel, GitHub Actions, Kubernetes token file, or
    ``TENSORLAKE_OIDC_TOKEN``). At least one of ``project_id`` (or
    ``TENSORLAKE_PROJECT_ID``) or ``policy_id`` (or
    ``TENSORLAKE_OIDC_POLICY_ID``) must be provided.
    """
    resolved_project_id = project_id or _non_empty_env(ENV_PROJECT_ID)
    resolved_policy_id = policy_id or _non_empty_env(ENV_OIDC_POLICY_ID)
    if not resolved_project_id and not resolved_policy_id:
        raise OidcAuthError(
            "Either project_id (or TENSORLAKE_PROJECT_ID) or policy_id "
            "(or TENSORLAKE_OIDC_POLICY_ID) is required for OIDC token exchange."
        )

    external_jwt = (
        token.strip()
        if isinstance(token, str) and token.strip()
        else get_ambient_oidc_token(
            audience=audience, token_file=token_file, timeout=timeout
        )
    )
    if not external_jwt:
        raise OidcAuthError(
            "No external OIDC token found. Pass token=..., set TENSORLAKE_OIDC_TOKEN "
            "or TENSORLAKE_OIDC_TOKEN_FILE, or run on Vercel / GitHub Actions with OIDC enabled."
        )

    base_url = (api_url or os.getenv("TENSORLAKE_API_URL") or DEFAULT_API_URL).rstrip(
        "/"
    )
    endpoint = f"{base_url}/platform/v1/auth/oidc/token"
    _validate_oidc_http_url(endpoint, "OIDC exchange API URL")
    payload: dict[str, str] = {"token": external_jwt}
    if resolved_project_id:
        payload["projectId"] = resolved_project_id
    if resolved_policy_id:
        payload["policyId"] = resolved_policy_id

    req = urllib_request.Request(
        endpoint,
        data=json.dumps(payload).encode("utf-8"),
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": USER_AGENT,
        },
    )
    try:
        with _NO_REDIRECT_OPENER.open(req, timeout=timeout) as resp:
            raw_body = resp.read().decode("utf-8")
    except OidcAuthError:
        raise
    except urllib_error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace")
        message = _truncate_error_body(err_body)
        try:
            err_json = json.loads(err_body)
            if isinstance(err_json, dict):
                message = (
                    err_json.get("message")
                    or err_json.get("error")
                    or _truncate_error_body(err_body)
                )
        except ValueError:
            pass
        raise OidcAuthError(
            f"OIDC token exchange failed (HTTP {exc.code}): {message}",
            status_code=exc.code,
        ) from exc
    except urllib_error.URLError as exc:
        raise OidcAuthError(
            f"Failed to contact Tensorlake OIDC exchange endpoint: {exc.reason}"
        ) from exc

    try:
        data = json.loads(raw_body)
        return OidcToken(
            token=str(data["token"]),
            token_type=str(data["tokenType"]),
            expires_at=str(data["expiresAt"]),
            expires_in=int(data["expiresIn"]),
            organization_id=str(data["organizationId"]),
            project_id=str(data["projectId"]),
            policy_id=str(data["policyId"]),
            scope=str(data["scope"]),
        )
    except (ValueError, KeyError, TypeError) as exc:
        raise OidcAuthError(
            "Tensorlake OIDC exchange endpoint returned an unexpected payload"
        ) from exc


async def async_exchange_oidc_token(
    token: str | None = None,
    *,
    project_id: str | None = None,
    policy_id: str | None = None,
    api_url: str | None = None,
    audience: str | None = None,
    token_file: str | os.PathLike[str] | None = None,
    timeout: float = _DEFAULT_TIMEOUT_SECS,
) -> OidcToken:
    """Async counterpart to :func:`exchange_oidc_token`."""
    return await asyncio.to_thread(
        exchange_oidc_token,
        token,
        project_id=project_id,
        policy_id=policy_id,
        api_url=api_url,
        audience=audience,
        token_file=token_file,
        timeout=timeout,
    )


def _refresh_deadline(exchanged: OidcToken) -> float:
    now = time.monotonic()
    ttl = float(exchanged.expires_in)
    try:
        parsed_exp = datetime.fromisoformat(exchanged.expires_at.replace("Z", "+00:00"))
        remaining = (parsed_exp - datetime.now(timezone.utc)).total_seconds()
        ttl = min(ttl, max(0.0, remaining))
    except ValueError:
        pass
    if ttl > _REFRESH_MARGIN_SECS:
        return now + (ttl - _REFRESH_MARGIN_SECS)
    return now + (ttl / 2.0)


class OidcTokenManager:
    """Caches exchanged ``tl_wt_*`` tokens and refreshes them before expiry."""

    def __init__(
        self,
        *,
        project_id: str | None = None,
        policy_id: str | None = None,
        api_url: str | None = None,
        audience: str | None = None,
        token_file: str | os.PathLike[str] | None = None,
        token_provider: Callable[[], str] | None = None,
        timeout: float = _DEFAULT_TIMEOUT_SECS,
    ) -> None:
        self._project_id = project_id
        self._policy_id = policy_id
        self._api_url = api_url
        self._audience = audience
        self._token_file = token_file
        self._token_provider = token_provider
        self._timeout = timeout
        self._lock = threading.Lock()
        self._cached: OidcToken | None = None
        self._refresh_at: float = 0.0

    def get_token(self) -> str:
        """Return a valid ``tl_wt_*`` bearer token, refreshing when needed."""
        with self._lock:
            if self._cached is not None and time.monotonic() < self._refresh_at:
                return self._cached.token
            raw_token = (
                self._token_provider() if self._token_provider is not None else None
            )
            exchanged = exchange_oidc_token(
                raw_token,
                project_id=self._project_id,
                policy_id=self._policy_id,
                api_url=self._api_url,
                audience=self._audience,
                token_file=self._token_file,
                timeout=self._timeout,
            )
            self._cached = exchanged
            self._refresh_at = _refresh_deadline(exchanged)
            return exchanged.token

    async def aget_token(self) -> str:
        """Async counterpart to :meth:`get_token`."""
        return await asyncio.to_thread(self.get_token)


def has_ambient_oidc_env(project_id: str | None = None) -> bool:
    """Return True when ambient OIDC env vars + a project/policy target exist."""
    if not (
        project_id
        or _non_empty_env(ENV_PROJECT_ID)
        or _non_empty_env(ENV_OIDC_POLICY_ID)
    ):
        return False
    return bool(
        _non_empty_env(ENV_OIDC_TOKEN)
        or _non_empty_env(ENV_OIDC_TOKEN_FILE)
        or _non_empty_env(ENV_VERCEL_OIDC_TOKEN)
        or (
            _non_empty_env(ENV_ACTIONS_ID_TOKEN_URL)
            and _non_empty_env(ENV_ACTIONS_ID_TOKEN_TOKEN)
        )
    )


def resolve_bearer_token(
    *,
    api_key: str | None,
    oidc_token: str | None = None,
    oidc_policy_id: str | None = None,
    oidc_audience: str | None = None,
    project_id: str | None = None,
    api_url: str = DEFAULT_API_URL,
) -> str | None:
    """Resolve the bearer token for a client constructor.

    Precedence:
    1. Explicit ``api_key`` (or ``TENSORLAKE_API_KEY`` passed as default)
    2. Explicit ``oidc_token`` / ``oidc_policy_id`` exchanged to ``tl_wt_*``
    3. Ambient OIDC environment variables (when ``api_url`` is not localhost)
    """
    if api_key is not None and api_key.strip():
        return api_key

    explicit_oidc = bool(
        (oidc_token is not None and oidc_token.strip())
        or (oidc_policy_id is not None and oidc_policy_id.strip())
    )
    if explicit_oidc:
        exchanged = exchange_oidc_token(
            oidc_token,
            project_id=project_id,
            policy_id=oidc_policy_id,
            api_url=api_url,
            audience=oidc_audience,
        )
        return exchanged.token

    if not _is_localhost_url(api_url) and has_ambient_oidc_env(project_id=project_id):
        exchanged = exchange_oidc_token(
            project_id=project_id,
            api_url=api_url,
            audience=oidc_audience,
        )
        return exchanged.token

    return api_key
