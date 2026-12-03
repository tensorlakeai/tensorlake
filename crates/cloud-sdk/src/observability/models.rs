//! Request and response models for the Tensorlake Sandbox Observability API.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Default installer script URL used when attaching `obsd` to an external sandbox.
pub const DEFAULT_OBSD_INSTALLER_URL: &str = "https://get.tensorlake.ai/obsd.sh";
/// Default `obsd` release version passed to the installer script.
pub const DEFAULT_OBSD_VERSION: &str = "latest";
/// Default provider label when attaching to a generic/external VM or container.
pub const DEFAULT_PROVIDER: &str = "generic_vm";

/// Request payload for `POST /v1/namespaces/{ns}/observability/bootstrap-tokens`
/// (or `POST /v1/bootstrap-tokens` when no namespace is configured).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CreateBootstrapTokenRequest {
    /// Optional organization ID (used in self-hosted/admin-key deployments).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub org_id: Option<String>,
    /// Optional project ID (used in self-hosted/admin-key deployments).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    /// Target sandbox ID to bind the single-use bootstrap token to (defaults to `"*"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox_id: Option<String>,
    /// Sandbox provider label (`tensorlake`, `e2b`, `modal`, `daytona`, `docker`, `generic_vm`, `*`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    /// Optional template ID for automatic behavioral baselining.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub template_id: Option<String>,
    /// Single-use bootstrap token TTL in seconds (server clamps 30..=600, default 120).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_s: Option<u64>,
    /// Maximum sliding session lifetime in seconds (server clamps 300..=86400, default 3600).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_ttl_s: Option<u64>,
    /// Also mint a short-lived `obsd_pxy` token for the hosted egress proxy (default `true`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub include_proxy_token: Option<bool>,
    /// Hosted proxy token TTL in seconds (server clamps 60..=86400, default 3600).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_ttl_s: Option<u64>,
}

/// Environment variables that route sandbox HTTP/HTTPS egress through Tensorlake's
/// hosted multi-tenant proxy gateway.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostedProxyEnv {
    #[serde(rename = "HTTP_PROXY")]
    pub http_proxy_upper: String,
    #[serde(rename = "HTTPS_PROXY")]
    pub https_proxy_upper: String,
    pub http_proxy: String,
    pub https_proxy: String,
}

impl HostedProxyEnv {
    /// Construct a [`HostedProxyEnv`] setting all four standard proxy variables to `proxy_url`.
    pub fn from_proxy_url(proxy_url: impl Into<String>) -> Self {
        let url = proxy_url.into();
        Self {
            http_proxy_upper: url.clone(),
            https_proxy_upper: url.clone(),
            http_proxy: url.clone(),
            https_proxy: url,
        }
    }

    /// Convert to a plain key-value map suitable for injecting into sandbox process environments.
    pub fn to_env_map(&self) -> BTreeMap<String, String> {
        let mut map = BTreeMap::new();
        map.insert("HTTP_PROXY".to_string(), self.http_proxy_upper.clone());
        map.insert("HTTPS_PROXY".to_string(), self.https_proxy_upper.clone());
        map.insert("http_proxy".to_string(), self.http_proxy.clone());
        map.insert("https_proxy".to_string(), self.https_proxy.clone());
        map
    }
}

/// Short-lived, sandbox-scoped Flow A credentials returned by the control plane.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootstrapCredentials {
    pub org_id: String,
    #[serde(default)]
    pub project_id: String,
    pub sandbox_id: String,
    pub provider: String,
    #[serde(default)]
    pub template_id: String,
    pub bootstrap_token: String,
    pub bootstrap_expires_at: u64,
    #[serde(default)]
    pub proxy_token: Option<String>,
    #[serde(default)]
    pub proxy_expires_at: Option<u64>,
    #[serde(default)]
    pub ingest_endpoint: Option<String>,
    #[serde(default)]
    pub gateway_url: Option<String>,
    #[serde(default)]
    pub proxy_env: Option<HostedProxyEnv>,
}

/// Options for building an idempotent shell command that installs (if needed) and starts `obsd`
/// inside any Linux sandbox (Tensorlake, E2B, Modal, Daytona, Docker, or SSH host).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttachShellCommandOptions {
    pub endpoint: String,
    pub bootstrap_token: String,
    pub sandbox_id: String,
    #[serde(default = "default_provider")]
    pub provider: String,
    #[serde(default)]
    pub template_id: String,
    #[serde(default = "default_version")]
    pub version: String,
    #[serde(default = "default_installer_url")]
    pub installer_url: String,
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
}

fn default_provider() -> String {
    DEFAULT_PROVIDER.to_string()
}

fn default_version() -> String {
    DEFAULT_OBSD_VERSION.to_string()
}

fn default_installer_url() -> String {
    DEFAULT_OBSD_INSTALLER_URL.to_string()
}

impl AttachShellCommandOptions {
    pub fn new(
        endpoint: impl Into<String>,
        bootstrap_token: impl Into<String>,
        sandbox_id: impl Into<String>,
    ) -> Self {
        Self {
            endpoint: endpoint.into(),
            bootstrap_token: bootstrap_token.into(),
            sandbox_id: sandbox_id.into(),
            provider: DEFAULT_PROVIDER.to_string(),
            template_id: String::new(),
            version: DEFAULT_OBSD_VERSION.to_string(),
            installer_url: DEFAULT_OBSD_INSTALLER_URL.to_string(),
            tags: BTreeMap::new(),
        }
    }
}

/// Query parameters for listing security alerts.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListAlertsParams {
    pub sandbox_id: Option<String>,
    pub severity: Option<String>,
    /// Optional output format (e.g. `"ocsf"`).
    pub format: Option<String>,
    pub limit: Option<usize>,
}

/// Query parameters for listing automated response action audits.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListResponsesParams {
    pub sandbox_id: Option<String>,
    pub limit: Option<usize>,
}

/// Query parameters for searching network flows.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SearchFlowsParams {
    pub domain: Option<String>,
    pub ip: Option<String>,
    pub ja4: Option<String>,
}

/// Query parameters for metered hosted-proxy bandwidth usage.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BandwidthUsageParams {
    pub sandbox_id: Option<String>,
    pub from: Option<u64>,
    pub to: Option<u64>,
    pub group_by: Option<String>,
}

/// Query parameters for listing administrative audit logs.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListAuditLogsParams {
    pub action: Option<String>,
    pub actor: Option<String>,
    pub limit: Option<usize>,
}

/// Request payload for creating a Flow A Ed25519 signing key (`obsd_seed.<b64>`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CreateSigningKeyRequest {
    #[serde(default)]
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pubkey_b64: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub org_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
}

/// Request payload for creating a per-project hosted proxy API key (`obsd_pxyk_...`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CreateProxyKeyRequest {
    #[serde(default)]
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_s: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub org_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
}

/// Request payload for locking a learned template behavioral baseline.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LockBaselineRequest {
    /// Enforcement mode (e.g. `"alert"`, `"enforce"`, `"learn"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
}
