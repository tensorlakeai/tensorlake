//! PyO3 bindings for Tensorlake Sandbox Observability & Flow A token helpers.

use std::collections::BTreeMap;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use tensorlake::ClientBuilder;
use tensorlake::observability::{
    AttachShellCommandOptions, BandwidthUsageParams, CreateBootstrapTokenRequest,
    CreateProxyKeyRequest, CreateSigningKeyRequest, DEFAULT_OBSD_INSTALLER_URL,
    DEFAULT_OBSD_VERSION, DEFAULT_PROVIDER, ListAlertsParams, ListAuditLogsParams,
    ListResponsesParams, ObservabilityClient, SearchFlowsParams,
    build_attach_shell_command as rust_build_attach_shell_command,
    build_hosted_proxy_env as rust_build_hosted_proxy_env,
    mint_bootstrap_token as rust_mint_bootstrap_token, mint_proxy_token as rust_mint_proxy_token,
};

use crate::{duration_from_seconds, into_py_error, shared_runtime};

fn to_json_string<T: serde::Serialize>(value: &T) -> PyResult<String> {
    serde_json::to_string(value).map_err(|e| into_py_error(e.into()))
}

fn block_on_json<F, T>(py: Python<'_>, fut: F) -> PyResult<String>
where
    F: std::future::Future<Output = Result<tensorlake::Traced<T>, tensorlake::error::SdkError>>
        + Send,
    T: serde::Serialize + Send,
{
    let traced = py
        .detach(|| shared_runtime().block_on(fut))
        .map_err(into_py_error)?;
    to_json_string(&*traced)
}

/// Rust-backed client for Tensorlake Sandbox Observability & Runtime Security APIs.
#[pyclass]
pub struct CloudObservabilityClient {
    client: ObservabilityClient,
}

#[pymethods]
impl CloudObservabilityClient {
    #[new]
    #[pyo3(signature = (
        api_url,
        api_key=None,
        organization_id=None,
        project_id=None,
        namespace=None,
        user_agent=None,
        request_timeout_sec=None
    ))]
    fn new(
        api_url: String,
        api_key: Option<String>,
        organization_id: Option<String>,
        project_id: Option<String>,
        namespace: Option<String>,
        user_agent: Option<String>,
        request_timeout_sec: Option<f64>,
    ) -> PyResult<Self> {
        let mut builder = ClientBuilder::new(&api_url);
        if let Some(token) = api_key.as_deref().filter(|s| !s.is_empty()) {
            builder = builder.bearer_token(token);
        }
        if let (Some(org_id), Some(proj_id)) = (
            organization_id.as_deref().filter(|s| !s.is_empty()),
            project_id.as_deref().filter(|s| !s.is_empty()),
        ) {
            builder = builder.scope(org_id, proj_id);
        }
        if let Some(ua) = user_agent.as_deref().filter(|s| !s.is_empty()) {
            builder = builder.user_agent(ua);
        }
        if let Some(seconds) = request_timeout_sec {
            builder = builder.timeout(duration_from_seconds("request_timeout_sec", seconds)?);
        }

        let http_client = builder.build().map_err(into_py_error)?;
        let client = ObservabilityClient::new(http_client, namespace.unwrap_or_default())
            .with_scope(organization_id, project_id);

        Ok(Self { client })
    }

    fn close(&self) {
        // Underlying reqwest client is cleaned up on drop; kept for API parity.
    }

    #[pyo3(signature = (
        sandbox_id=None,
        provider=None,
        template_id=None,
        ttl_s=None,
        max_ttl_s=None,
        include_proxy_token=None,
        proxy_ttl_s=None,
        org_id=None,
        project_id=None
    ))]
    fn create_bootstrap_token(
        &self,
        py: Python<'_>,
        sandbox_id: Option<String>,
        provider: Option<String>,
        template_id: Option<String>,
        ttl_s: Option<u64>,
        max_ttl_s: Option<u64>,
        include_proxy_token: Option<bool>,
        proxy_ttl_s: Option<u64>,
        org_id: Option<String>,
        project_id: Option<String>,
    ) -> PyResult<String> {
        let client = self.client.clone();
        let req = CreateBootstrapTokenRequest {
            org_id,
            project_id,
            sandbox_id,
            provider,
            template_id,
            ttl_s,
            max_ttl_s,
            include_proxy_token,
            proxy_ttl_s,
        };
        block_on_json(py, async move { client.create_bootstrap_token(&req).await })
    }

    fn list_sandboxes(&self, py: Python<'_>) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move { client.list_sandboxes().await })
    }

    fn get_timeline(&self, py: Python<'_>, sandbox_id: String) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move { client.get_timeline(&sandbox_id).await })
    }

    fn get_sbom(&self, py: Python<'_>, sandbox_id: String) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move { client.get_sbom(&sandbox_id).await })
    }

    #[pyo3(signature = (sandbox_id, only_in_use=false))]
    fn get_sandbox_vulns(
        &self,
        py: Python<'_>,
        sandbox_id: String,
        only_in_use: bool,
    ) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move {
            client.get_sandbox_vulns(&sandbox_id, only_in_use).await
        })
    }

    fn trigger_forensic_snapshot(&self, py: Python<'_>, sandbox_id: String) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move {
            client.trigger_forensic_snapshot(&sandbox_id).await
        })
    }

    fn list_forensics(&self, py: Python<'_>) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move { client.list_forensics().await })
    }

    fn get_forensic_detail(&self, py: Python<'_>, snapshot_id: String) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(
            py,
            async move { client.get_forensic_detail(&snapshot_id).await },
        )
    }

    #[pyo3(signature = (sandbox_id=None, severity=None, format=None, limit=None))]
    fn list_alerts(
        &self,
        py: Python<'_>,
        sandbox_id: Option<String>,
        severity: Option<String>,
        format: Option<String>,
        limit: Option<usize>,
    ) -> PyResult<String> {
        let client = self.client.clone();
        let params = ListAlertsParams {
            sandbox_id,
            severity,
            format,
            limit,
        };
        block_on_json(py, async move { client.list_alerts(&params).await })
    }

    #[pyo3(signature = (sandbox_id=None, limit=None))]
    fn list_responses(
        &self,
        py: Python<'_>,
        sandbox_id: Option<String>,
        limit: Option<usize>,
    ) -> PyResult<String> {
        let client = self.client.clone();
        let params = ListResponsesParams { sandbox_id, limit };
        block_on_json(py, async move { client.list_responses(&params).await })
    }

    fn list_rules(&self, py: Python<'_>) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move { client.list_rules().await })
    }

    fn get_policy(&self, py: Python<'_>) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move { client.get_policy().await })
    }

    fn put_policy(&self, py: Python<'_>, policy_json: String) -> PyResult<String> {
        let policy: serde_json::Value = serde_json::from_str(&policy_json)
            .map_err(|e| PyValueError::new_err(format!("invalid policy_json: {e}")))?;
        let client = self.client.clone();
        block_on_json(py, async move { client.put_policy(&policy).await })
    }

    fn delete_policy(&self, py: Python<'_>) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move { client.delete_policy().await })
    }

    #[pyo3(signature = (domain=None, ip=None, ja4=None))]
    fn search_flows(
        &self,
        py: Python<'_>,
        domain: Option<String>,
        ip: Option<String>,
        ja4: Option<String>,
    ) -> PyResult<String> {
        let client = self.client.clone();
        let params = SearchFlowsParams { domain, ip, ja4 };
        block_on_json(py, async move { client.search_flows(&params).await })
    }

    fn search_packages(&self, py: Python<'_>, name: String) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move { client.search_packages(&name).await })
    }

    fn list_signing_keys(&self, py: Python<'_>) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move { client.list_signing_keys().await })
    }

    #[pyo3(signature = (name="", kid=None, pubkey_b64=None, org_id=None, project_id=None))]
    fn create_signing_key(
        &self,
        py: Python<'_>,
        name: &str,
        kid: Option<String>,
        pubkey_b64: Option<String>,
        org_id: Option<String>,
        project_id: Option<String>,
    ) -> PyResult<String> {
        let client = self.client.clone();
        let req = CreateSigningKeyRequest {
            name: name.to_string(),
            kid,
            pubkey_b64,
            org_id,
            project_id,
        };
        block_on_json(py, async move { client.create_signing_key(&req).await })
    }

    fn revoke_signing_key(&self, py: Python<'_>, kid: String) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move { client.revoke_signing_key(&kid).await })
    }

    fn list_proxy_keys(&self, py: Python<'_>) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move { client.list_proxy_keys().await })
    }

    #[pyo3(signature = (name="", ttl_s=None, org_id=None, project_id=None))]
    fn create_proxy_key(
        &self,
        py: Python<'_>,
        name: &str,
        ttl_s: Option<u64>,
        org_id: Option<String>,
        project_id: Option<String>,
    ) -> PyResult<String> {
        let client = self.client.clone();
        let req = CreateProxyKeyRequest {
            name: name.to_string(),
            ttl_s,
            org_id,
            project_id,
        };
        block_on_json(py, async move { client.create_proxy_key(&req).await })
    }

    fn revoke_proxy_key(&self, py: Python<'_>, key_id: String) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move { client.revoke_proxy_key(&key_id).await })
    }

    #[pyo3(signature = (sandbox_id=None, from_unix=None, to_unix=None, group_by=None))]
    fn get_bandwidth_usage(
        &self,
        py: Python<'_>,
        sandbox_id: Option<String>,
        from_unix: Option<u64>,
        to_unix: Option<u64>,
        group_by: Option<String>,
    ) -> PyResult<String> {
        let client = self.client.clone();
        let params = BandwidthUsageParams {
            sandbox_id,
            from: from_unix,
            to: to_unix,
            group_by,
        };
        block_on_json(py, async move { client.get_bandwidth_usage(&params).await })
    }

    #[pyo3(signature = (action=None, actor=None, limit=None))]
    fn list_audit_logs(
        &self,
        py: Python<'_>,
        action: Option<String>,
        actor: Option<String>,
        limit: Option<usize>,
    ) -> PyResult<String> {
        let client = self.client.clone();
        let params = ListAuditLogsParams {
            action,
            actor,
            limit,
        };
        block_on_json(py, async move { client.list_audit_logs(&params).await })
    }

    fn verify_audit_logs(&self, py: Python<'_>) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move { client.verify_audit_logs().await })
    }

    fn list_baselines(&self, py: Python<'_>) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move { client.list_baselines().await })
    }

    fn get_baseline(&self, py: Python<'_>, template_id: String) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move { client.get_baseline(&template_id).await })
    }

    #[pyo3(signature = (template_id, mode=None))]
    fn lock_baseline(
        &self,
        py: Python<'_>,
        template_id: String,
        mode: Option<String>,
    ) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(py, async move {
            client.lock_baseline(&template_id, mode.as_deref()).await
        })
    }

    fn delete_baseline(&self, py: Python<'_>, template_id: String) -> PyResult<String> {
        let client = self.client.clone();
        block_on_json(
            py,
            async move { client.delete_baseline(&template_id).await },
        )
    }
}

/// Offline-mint a single-use Flow A `obsd_boot.<claims>.<sig>` token in native Rust (~30us).
#[pyfunction]
#[pyo3(signature = (
    seed_key=None,
    sandbox_id="*",
    provider="*",
    template_id="",
    ttl_s=120,
    max_ttl_s=3600,
    now_unix=None
))]
pub fn mint_bootstrap_token(
    seed_key: Option<&str>,
    sandbox_id: &str,
    provider: &str,
    template_id: &str,
    ttl_s: u64,
    max_ttl_s: u64,
    now_unix: Option<u64>,
) -> PyResult<String> {
    rust_mint_bootstrap_token(
        seed_key,
        sandbox_id,
        provider,
        template_id,
        ttl_s,
        max_ttl_s,
        now_unix,
    )
    .map_err(|e| PyValueError::new_err(e.to_string()))
}

/// Offline-mint a short-lived `obsd_pxy.<claims>.<sig>` token in native Rust (~30us).
#[pyfunction]
#[pyo3(signature = (
    seed_key=None,
    sandbox_id="*",
    ttl_s=3600,
    now_unix=None
))]
pub fn mint_proxy_token(
    seed_key: Option<&str>,
    sandbox_id: &str,
    ttl_s: u64,
    now_unix: Option<u64>,
) -> PyResult<String> {
    rust_mint_proxy_token(seed_key, sandbox_id, ttl_s, now_unix)
        .map_err(|e| PyValueError::new_err(e.to_string()))
}

/// Build `HTTP_PROXY`/`HTTPS_PROXY` env vars (returned as JSON) for Tensorlake's hosted proxy.
#[pyfunction]
#[pyo3(signature = (
    gateway_url,
    token=None,
    seed_key=None,
    sandbox_id="*",
    ttl_s=3600
))]
pub fn build_hosted_proxy_env(
    gateway_url: &str,
    token: Option<&str>,
    seed_key: Option<&str>,
    sandbox_id: &str,
    ttl_s: u64,
) -> PyResult<String> {
    let env = rust_build_hosted_proxy_env(gateway_url, token, seed_key, sandbox_id, ttl_s)
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    to_json_string(&env)
}

/// Build an idempotent POSIX shell command that installs (if needed) and starts `obsd daemon`.
#[pyfunction]
#[pyo3(signature = (
    endpoint,
    bootstrap_token,
    sandbox_id,
    provider=DEFAULT_PROVIDER,
    template_id="",
    version=DEFAULT_OBSD_VERSION,
    installer_url=DEFAULT_OBSD_INSTALLER_URL,
    tags=None
))]
pub fn build_attach_shell_command(
    endpoint: &str,
    bootstrap_token: &str,
    sandbox_id: &str,
    provider: &str,
    template_id: &str,
    version: &str,
    installer_url: &str,
    tags: Option<BTreeMap<String, String>>,
) -> PyResult<String> {
    let opts = AttachShellCommandOptions {
        endpoint: endpoint.to_string(),
        bootstrap_token: bootstrap_token.to_string(),
        sandbox_id: sandbox_id.to_string(),
        provider: provider.to_string(),
        template_id: template_id.to_string(),
        version: version.to_string(),
        installer_url: installer_url.to_string(),
        tags: tags.unwrap_or_default(),
    };
    rust_build_attach_shell_command(&opts).map_err(|e| PyValueError::new_err(e.to_string()))
}
