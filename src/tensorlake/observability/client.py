"""Sandbox Observability & Runtime Security client backed by the Rust cloud SDK."""

from __future__ import annotations

import importlib
import json
import os
from collections.abc import Callable
from typing import Any

from tensorlake._tracing import USER_AGENT
from tensorlake.cloud_client import _raise_as_tensorlake_error
from tensorlake.observability.models import (
    AttachResult,
    BootstrapCredentials,
    HostedProxyEnv,
)

DEFAULT_OBSD_INSTALLER_URL = "https://get.tensorlake.ai/obsd.sh"
DEFAULT_OBSD_VERSION = "latest"
DEFAULT_PROVIDER = "generic_vm"


class ObservabilityError(RuntimeError):
    """Raised when observability SDK configuration or helper inputs are invalid."""


def _load_native_module() -> Any:
    last_err: Exception | None = None
    for mod_name in ("tensorlake._cloud_sdk", "_cloud_sdk"):
        try:
            mod = importlib.import_module(mod_name)
            if hasattr(mod, "CloudObservabilityClient"):
                return mod
        except Exception as exc:  # pragma: no cover - import fallback
            last_err = exc
    details = (
        f" Import error: {type(last_err).__name__}: {last_err}"
        if last_err is not None
        else ""
    )
    raise ObservabilityError(
        "Rust Cloud SDK observability bindings are unavailable. "
        f"Build/install them with `make build_cloud_sdk`.{details}"
    )


def _non_empty_env(name: str) -> str | None:
    value = os.environ.get(name)
    return value.strip() if value and value.strip() else None


def _parse_json(raw: str) -> dict[str, Any]:
    return json.loads(raw) if raw else {}


def mint_bootstrap_token(
    seed_key: str | None = None,
    *,
    sandbox_id: str = "*",
    provider: str = "*",
    template_id: str = "",
    ttl_s: int = 120,
    max_ttl_s: int = 3600,
    now_unix: int | None = None,
) -> str:
    """Offline-mint a single-use Flow A ``obsd_boot.<claims>.<sig>`` token (~30us).

    Backed by native Rust Ed25519 signing (zero network calls, no Python crypto deps).
    When ``seed_key`` is omitted, reads ``OBSD_SEED_KEY`` from the environment.
    """
    mod = _load_native_module()
    return mod.mint_bootstrap_token(
        seed_key=seed_key,
        sandbox_id=sandbox_id,
        provider=provider,
        template_id=template_id,
        ttl_s=int(ttl_s),
        max_ttl_s=int(max_ttl_s),
        now_unix=int(now_unix) if now_unix is not None else None,
    )


def mint_proxy_token(
    seed_key: str | None = None,
    *,
    sandbox_id: str = "*",
    ttl_s: int = 3600,
    now_unix: int | None = None,
) -> str:
    """Offline-mint a short-lived ``obsd_pxy.<claims>.<sig>`` token (~30us)
    for authenticating directly against Tensorlake's hosted egress proxy.
    """
    mod = _load_native_module()
    return mod.mint_proxy_token(
        seed_key=seed_key,
        sandbox_id=sandbox_id,
        ttl_s=int(ttl_s),
        now_unix=int(now_unix) if now_unix is not None else None,
    )


def build_hosted_proxy_env(
    gateway_url: str,
    *,
    token: str | None = None,
    seed_key: str | None = None,
    sandbox_id: str = "*",
    ttl_s: int = 3600,
) -> dict[str, str]:
    """Build ``HTTP_PROXY``/``HTTPS_PROXY`` env vars targeting Tensorlake's hosted proxy."""
    mod = _load_native_module()
    raw = mod.build_hosted_proxy_env(
        gateway_url=gateway_url,
        token=token,
        seed_key=seed_key,
        sandbox_id=sandbox_id,
        ttl_s=int(ttl_s),
    )
    return HostedProxyEnv.model_validate_json(raw).to_env_dict()


def build_attach_shell_command(
    *,
    endpoint: str,
    bootstrap_token: str,
    sandbox_id: str,
    provider: str = DEFAULT_PROVIDER,
    template_id: str = "",
    version: str = DEFAULT_OBSD_VERSION,
    installer_url: str = DEFAULT_OBSD_INSTALLER_URL,
    tags: dict[str, str] | None = None,
) -> str:
    """Build an idempotent POSIX shell command that writes the single-use bootstrap token,
    installs ``obsd`` (if not already present), and launches ``obsd daemon`` detached.
    """
    mod = _load_native_module()
    return mod.build_attach_shell_command(
        endpoint=endpoint,
        bootstrap_token=bootstrap_token,
        sandbox_id=sandbox_id,
        provider=provider,
        template_id=template_id,
        version=version,
        installer_url=installer_url,
        tags=dict(tags) if tags else None,
    )


def attach_with_seed_key(
    exec_fn: Callable[[str], Any],
    *,
    endpoint: str,
    sandbox_id: str,
    provider: str = DEFAULT_PROVIDER,
    template_id: str = "",
    seed_key: str | None = None,
    ttl_s: int = 120,
    max_ttl_s: int = 3600,
    version: str = DEFAULT_OBSD_VERSION,
    installer_url: str = DEFAULT_OBSD_INSTALLER_URL,
    tags: dict[str, str] | None = None,
) -> Any:
    """Attach ``obsd`` to any external sandbox (E2B, Modal, Daytona, Docker, SSH) in one
    offline call using ``OBSD_SEED_KEY`` (zero control-plane network round-trips).
    """
    tok = mint_bootstrap_token(
        seed_key=seed_key,
        sandbox_id=sandbox_id,
        provider=provider,
        template_id=template_id,
        ttl_s=ttl_s,
        max_ttl_s=max_ttl_s,
    )
    cmd = build_attach_shell_command(
        endpoint=endpoint,
        bootstrap_token=tok,
        sandbox_id=sandbox_id,
        provider=provider,
        template_id=template_id,
        version=version,
        installer_url=installer_url,
        tags=tags,
    )
    return exec_fn(cmd)


class ObservabilityClient:
    """Client for Tensorlake Sandbox Observability & Runtime Security.

    Works for both Tensorlake-managed sandboxes and external sandbox providers
    (E2B, Modal, Daytona, Docker, SSH). Exchanges ``TENSORLAKE_API_KEY`` for
    short-lived per-sandbox ``obsd_boot`` / ``obsd_pxy`` tokens so long-lived
    credentials never enter the sandbox VM.
    """

    def __init__(
        self,
        api_url: str | None = None,
        api_key: str | None = None,
        namespace: str | None = None,
        organization_id: str | None = None,
        project_id: str | None = None,
        request_timeout_sec: float | None = None,
    ) -> None:
        resolved_url = (
            api_url
            or _non_empty_env("TENSORLAKE_API_URL")
            or "https://api.tensorlake.ai"
        )
        resolved_key = api_key if api_key is not None else _non_empty_env("TENSORLAKE_API_KEY")
        if namespace is None:
            resolved_ns: str | None = (
                _non_empty_env("TENSORLAKE_NAMESPACE")
                or _non_empty_env("INDEXIFY_NAMESPACE")
                or "default"
            )
        else:
            # Explicit empty string "" selects standalone `/v1/...` routes.
            resolved_ns = namespace

        mod = _load_native_module()
        try:
            self._client = mod.CloudObservabilityClient(
                api_url=resolved_url,
                api_key=resolved_key,
                organization_id=organization_id,
                project_id=project_id,
                namespace=resolved_ns,
                user_agent=USER_AGENT,
                request_timeout_sec=request_timeout_sec,
            )
        except Exception as exc:
            _raise_as_tensorlake_error(exc)

    @classmethod
    def from_env(cls) -> "ObservabilityClient":
        return cls()

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "ObservabilityClient":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def _call(self, fn: Callable[..., str], *args: Any, **kwargs: Any) -> str:
        try:
            return fn(*args, **kwargs)
        except Exception as exc:
            _raise_as_tensorlake_error(exc)
            raise  # unreachable

    # ---- Flow A credential exchange & external sandbox attach --------------

    def create_bootstrap_token(
        self,
        *,
        sandbox_id: str = "*",
        provider: str = DEFAULT_PROVIDER,
        template_id: str = "",
        ttl_s: int = 120,
        max_ttl_s: int = 3600,
        include_proxy_token: bool = True,
        proxy_ttl_s: int = 3600,
        org_id: str | None = None,
        project_id: str | None = None,
    ) -> BootstrapCredentials:
        """Exchange your Tensorlake API key for short-lived, sandbox-scoped Flow A
        credentials (``bootstrap_token`` + optional ``proxy_token`` and ``proxy_env``).
        """
        raw = self._call(
            self._client.create_bootstrap_token,
            sandbox_id=sandbox_id,
            provider=provider,
            template_id=template_id,
            ttl_s=int(ttl_s),
            max_ttl_s=int(max_ttl_s),
            include_proxy_token=bool(include_proxy_token),
            proxy_ttl_s=int(proxy_ttl_s),
            org_id=org_id,
            project_id=project_id,
        )
        return BootstrapCredentials.model_validate_json(raw)

    def attach(
        self,
        exec_fn: Callable[[str], Any],
        *,
        sandbox_id: str,
        provider: str = DEFAULT_PROVIDER,
        template_id: str = "",
        ingest_endpoint: str | None = None,
        include_proxy_token: bool = True,
        ttl_s: int = 120,
        max_ttl_s: int = 3600,
        proxy_ttl_s: int = 3600,
        version: str = DEFAULT_OBSD_VERSION,
        installer_url: str = DEFAULT_OBSD_INSTALLER_URL,
        tags: dict[str, str] | None = None,
        org_id: str | None = None,
        project_id: str | None = None,
    ) -> AttachResult:
        """Attach ``obsd`` to any running sandbox (Tensorlake, E2B, Modal, Daytona, Docker, SSH).

        Exchanges ``TENSORLAKE_API_KEY`` for a single-use 120s bootstrap token (and optional
        hosted proxy token), builds the idempotent install+launch command in Rust, executes it
        via ``exec_fn``, and returns the minted credentials and command result.
        """
        creds = self.create_bootstrap_token(
            sandbox_id=sandbox_id,
            provider=provider,
            template_id=template_id,
            ttl_s=ttl_s,
            max_ttl_s=max_ttl_s,
            include_proxy_token=include_proxy_token,
            proxy_ttl_s=proxy_ttl_s,
            org_id=org_id,
            project_id=project_id,
        )
        endpoint = (ingest_endpoint or creds.ingest_endpoint or "").strip()
        if not endpoint:
            raise ObservabilityError(
                "Server did not return ingest_endpoint; pass ingest_endpoint='https://...'"
            )
        cmd = build_attach_shell_command(
            endpoint=endpoint,
            bootstrap_token=creds.bootstrap_token,
            sandbox_id=sandbox_id,
            provider=provider,
            template_id=template_id,
            version=version,
            installer_url=installer_url,
            tags=tags,
        )
        exec_res = exec_fn(cmd)
        return AttachResult(credentials=creds, command=cmd, exec_result=exec_res)

    # ---- Fleet telemetry, SBOM, vulnerabilities & forensics ----------------

    def list_sandboxes(self) -> dict[str, Any]:
        return _parse_json(self._call(self._client.list_sandboxes))

    def get_timeline(self, sandbox_id: str) -> dict[str, Any]:
        return _parse_json(self._call(self._client.get_timeline, sandbox_id))

    def get_sbom(self, sandbox_id: str) -> dict[str, Any]:
        return _parse_json(self._call(self._client.get_sbom, sandbox_id))

    def get_sandbox_vulns(
        self, sandbox_id: str, *, only_in_use: bool = False
    ) -> dict[str, Any]:
        return _parse_json(
            self._call(
                self._client.get_sandbox_vulns, sandbox_id, only_in_use=only_in_use
            )
        )

    def trigger_forensic_snapshot(self, sandbox_id: str) -> dict[str, Any]:
        return _parse_json(
            self._call(self._client.trigger_forensic_snapshot, sandbox_id)
        )

    def list_forensics(self) -> dict[str, Any]:
        return _parse_json(self._call(self._client.list_forensics))

    def get_forensic_detail(self, snapshot_id: str) -> dict[str, Any]:
        return _parse_json(self._call(self._client.get_forensic_detail, snapshot_id))

    # ---- Alerts, rules, policy, responses & search -------------------------

    def list_alerts(
        self,
        *,
        sandbox_id: str | None = None,
        severity: str | None = None,
        format: str | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        return _parse_json(
            self._call(
                self._client.list_alerts,
                sandbox_id=sandbox_id,
                severity=severity,
                format=format,
                limit=limit,
            )
        )

    def list_responses(
        self,
        *,
        sandbox_id: str | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        return _parse_json(
            self._call(
                self._client.list_responses, sandbox_id=sandbox_id, limit=limit
            )
        )

    def list_rules(self) -> dict[str, Any]:
        return _parse_json(self._call(self._client.list_rules))

    def get_policy(self) -> dict[str, Any]:
        return _parse_json(self._call(self._client.get_policy))

    def put_policy(self, policy: dict[str, Any]) -> dict[str, Any]:
        return _parse_json(
            self._call(self._client.put_policy, json.dumps(policy))
        )

    def delete_policy(self) -> dict[str, Any]:
        return _parse_json(self._call(self._client.delete_policy))

    def search_flows(
        self,
        *,
        domain: str | None = None,
        ip: str | None = None,
        ja4: str | None = None,
    ) -> dict[str, Any]:
        return _parse_json(
            self._call(self._client.search_flows, domain=domain, ip=ip, ja4=ja4)
        )

    def search_packages(self, name: str) -> dict[str, Any]:
        return _parse_json(self._call(self._client.search_packages, name))

    # ---- Signing keys, proxy keys & bandwidth metering ---------------------

    def list_signing_keys(self) -> dict[str, Any]:
        return _parse_json(self._call(self._client.list_signing_keys))

    def create_signing_key(
        self,
        *,
        name: str = "",
        kid: str | None = None,
        pubkey_b64: str | None = None,
        org_id: str | None = None,
        project_id: str | None = None,
    ) -> dict[str, Any]:
        return _parse_json(
            self._call(
                self._client.create_signing_key,
                name=name,
                kid=kid,
                pubkey_b64=pubkey_b64,
                org_id=org_id,
                project_id=project_id,
            )
        )

    def revoke_signing_key(self, kid: str) -> dict[str, Any]:
        return _parse_json(self._call(self._client.revoke_signing_key, kid))

    def list_proxy_keys(self) -> dict[str, Any]:
        return _parse_json(self._call(self._client.list_proxy_keys))

    def create_proxy_key(
        self,
        *,
        name: str = "",
        ttl_s: int | None = None,
        org_id: str | None = None,
        project_id: str | None = None,
    ) -> dict[str, Any]:
        return _parse_json(
            self._call(
                self._client.create_proxy_key,
                name=name,
                ttl_s=ttl_s,
                org_id=org_id,
                project_id=project_id,
            )
        )

    def revoke_proxy_key(self, key_id: str) -> dict[str, Any]:
        return _parse_json(self._call(self._client.revoke_proxy_key, key_id))

    def get_bandwidth_usage(
        self,
        *,
        sandbox_id: str | None = None,
        from_unix: int | None = None,
        to_unix: int | None = None,
        group_by: str | None = None,
    ) -> dict[str, Any]:
        return _parse_json(
            self._call(
                self._client.get_bandwidth_usage,
                sandbox_id=sandbox_id,
                from_unix=from_unix,
                to_unix=to_unix,
                group_by=group_by,
            )
        )

    # ---- Audit logs & template baselines -----------------------------------

    def list_audit_logs(
        self,
        *,
        action: str | None = None,
        actor: str | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        return _parse_json(
            self._call(
                self._client.list_audit_logs,
                action=action,
                actor=actor,
                limit=limit,
            )
        )

    def verify_audit_logs(self) -> dict[str, Any]:
        return _parse_json(self._call(self._client.verify_audit_logs))

    def list_baselines(self) -> dict[str, Any]:
        return _parse_json(self._call(self._client.list_baselines))

    def get_baseline(self, template_id: str) -> dict[str, Any]:
        return _parse_json(self._call(self._client.get_baseline, template_id))

    def lock_baseline(
        self, template_id: str, *, mode: str | None = None
    ) -> dict[str, Any]:
        return _parse_json(
            self._call(self._client.lock_baseline, template_id, mode=mode)
        )

    def delete_baseline(self, template_id: str) -> dict[str, Any]:
        return _parse_json(self._call(self._client.delete_baseline, template_id))
