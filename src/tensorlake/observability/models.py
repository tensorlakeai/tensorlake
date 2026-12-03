"""Pydantic models for Tensorlake Sandbox Observability."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class _Model(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")


class HostedProxyEnv(_Model):
    """Standard proxy environment variables targeting Tensorlake's hosted egress proxy."""

    HTTP_PROXY: str
    HTTPS_PROXY: str
    http_proxy: str
    https_proxy: str

    def to_env_dict(self) -> dict[str, str]:
        return {
            "HTTP_PROXY": self.HTTP_PROXY,
            "HTTPS_PROXY": self.HTTPS_PROXY,
            "http_proxy": self.http_proxy,
            "https_proxy": self.https_proxy,
        }


class BootstrapCredentials(_Model):
    """Short-lived, sandbox-scoped Flow A credentials returned by Tensorlake."""

    org_id: str
    project_id: str = ""
    sandbox_id: str
    provider: str
    template_id: str = ""
    bootstrap_token: str
    bootstrap_expires_at: int
    proxy_token: str | None = None
    proxy_expires_at: int | None = None
    ingest_endpoint: str | None = None
    gateway_url: str | None = None
    proxy_env: HostedProxyEnv | None = None


class AttachResult(_Model):
    """Result returned by :meth:`ObservabilityClient.attach`."""

    credentials: BootstrapCredentials
    command: str
    exec_result: Any = Field(default=None)
