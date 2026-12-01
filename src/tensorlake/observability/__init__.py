"""Tensorlake Sandbox Observability & Runtime Security SDK.

Provides :class:`ObservabilityClient` for Tensorlake Cloud and external sandboxes
(E2B, Modal, Daytona, Docker, SSH), plus pure-Rust offline Flow A signing helpers.
"""

from tensorlake.observability.client import (
    DEFAULT_OBSD_INSTALLER_URL,
    DEFAULT_OBSD_VERSION,
    DEFAULT_PROVIDER,
    ObservabilityClient,
    ObservabilityError,
    attach_with_seed_key,
    build_attach_shell_command,
    build_hosted_proxy_env,
    mint_bootstrap_token,
    mint_proxy_token,
)
from tensorlake.observability.models import (
    AttachResult,
    BootstrapCredentials,
    HostedProxyEnv,
)

__all__ = [
    "AttachResult",
    "BootstrapCredentials",
    "DEFAULT_OBSD_INSTALLER_URL",
    "DEFAULT_OBSD_VERSION",
    "DEFAULT_PROVIDER",
    "HostedProxyEnv",
    "ObservabilityClient",
    "ObservabilityError",
    "attach_with_seed_key",
    "build_attach_shell_command",
    "build_hosted_proxy_env",
    "mint_bootstrap_token",
    "mint_proxy_token",
]
