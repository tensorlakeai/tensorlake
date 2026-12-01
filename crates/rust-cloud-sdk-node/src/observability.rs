//! napi-rs bindings for Tensorlake Sandbox Observability & Flow A token helpers.

use std::collections::{BTreeMap, HashMap};

use napi_derive::napi;
use serde::de::DeserializeOwned;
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

use crate::sandbox::{TracedJson, duration_from_seconds, into_napi_error, usage_error};

fn parse_json_or_default<T: DeserializeOwned + Default>(raw: Option<String>) -> napi::Result<T> {
    match raw.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(text) => serde_json::from_str(text)
            .map_err(|e| usage_error(format!("invalid JSON argument: {e}"))),
        None => Ok(T::default()),
    }
}

fn to_u64_opt(name: &str, value: Option<f64>) -> napi::Result<Option<u64>> {
    match value {
        None => Ok(None),
        Some(v) => {
            if !v.is_finite() || v < 0.0 || v > (u64::MAX as f64) {
                return Err(usage_error(format!(
                    "{name} must be a non-negative finite number"
                )));
            }
            Ok(Some(v as u64))
        }
    }
}

fn to_traced_json<T: serde::Serialize>(traced: tensorlake::Traced<T>) -> napi::Result<TracedJson> {
    let trace_id = traced.trace_id.clone();
    let json = serde_json::to_string(&*traced).map_err(|e| into_napi_error(e.into()))?;
    Ok(TracedJson { trace_id, json })
}

#[napi]
pub struct NativeObservabilityClient {
    client: ObservabilityClient,
}

#[napi]
impl NativeObservabilityClient {
    #[napi(constructor)]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        api_url: String,
        api_key: Option<String>,
        organization_id: Option<String>,
        project_id: Option<String>,
        namespace: Option<String>,
        user_agent: Option<String>,
        request_timeout_sec: Option<f64>,
    ) -> napi::Result<Self> {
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

        let http_client = builder.build().map_err(into_napi_error)?;
        let client = ObservabilityClient::new(http_client, namespace.unwrap_or_default())
            .with_scope(organization_id, project_id);

        Ok(Self { client })
    }

    #[napi]
    pub async fn create_bootstrap_token(
        &self,
        request_json: Option<String>,
    ) -> napi::Result<TracedJson> {
        let req: CreateBootstrapTokenRequest = parse_json_or_default(request_json)?;
        let traced = self
            .client
            .create_bootstrap_token(&req)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn list_sandboxes(&self) -> napi::Result<TracedJson> {
        let traced = self
            .client
            .list_sandboxes()
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn get_timeline(&self, sandbox_id: String) -> napi::Result<TracedJson> {
        let traced = self
            .client
            .get_timeline(&sandbox_id)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn get_sbom(&self, sandbox_id: String) -> napi::Result<TracedJson> {
        let traced = self
            .client
            .get_sbom(&sandbox_id)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn get_sandbox_vulns(
        &self,
        sandbox_id: String,
        only_in_use: Option<bool>,
    ) -> napi::Result<TracedJson> {
        let traced = self
            .client
            .get_sandbox_vulns(&sandbox_id, only_in_use.unwrap_or(false))
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn trigger_forensic_snapshot(&self, sandbox_id: String) -> napi::Result<TracedJson> {
        let traced = self
            .client
            .trigger_forensic_snapshot(&sandbox_id)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn list_forensics(&self) -> napi::Result<TracedJson> {
        let traced = self
            .client
            .list_forensics()
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn get_forensic_detail(&self, snapshot_id: String) -> napi::Result<TracedJson> {
        let traced = self
            .client
            .get_forensic_detail(&snapshot_id)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn list_alerts(&self, params_json: Option<String>) -> napi::Result<TracedJson> {
        let params: ListAlertsParams = parse_json_or_default(params_json)?;
        let traced = self
            .client
            .list_alerts(&params)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn list_responses(&self, params_json: Option<String>) -> napi::Result<TracedJson> {
        let params: ListResponsesParams = parse_json_or_default(params_json)?;
        let traced = self
            .client
            .list_responses(&params)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn list_rules(&self) -> napi::Result<TracedJson> {
        let traced = self.client.list_rules().await.map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn get_policy(&self) -> napi::Result<TracedJson> {
        let traced = self.client.get_policy().await.map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn put_policy(&self, policy_json: String) -> napi::Result<TracedJson> {
        let policy: serde_json::Value = serde_json::from_str(&policy_json)
            .map_err(|e| usage_error(format!("invalid policy_json: {e}")))?;
        let traced = self
            .client
            .put_policy(&policy)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn delete_policy(&self) -> napi::Result<TracedJson> {
        let traced = self.client.delete_policy().await.map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn search_flows(&self, params_json: Option<String>) -> napi::Result<TracedJson> {
        let params: SearchFlowsParams = parse_json_or_default(params_json)?;
        let traced = self
            .client
            .search_flows(&params)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn search_packages(&self, name: String) -> napi::Result<TracedJson> {
        let traced = self
            .client
            .search_packages(&name)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn list_signing_keys(&self) -> napi::Result<TracedJson> {
        let traced = self
            .client
            .list_signing_keys()
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn create_signing_key(
        &self,
        request_json: Option<String>,
    ) -> napi::Result<TracedJson> {
        let req: CreateSigningKeyRequest = parse_json_or_default(request_json)?;
        let traced = self
            .client
            .create_signing_key(&req)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn revoke_signing_key(&self, kid: String) -> napi::Result<TracedJson> {
        let traced = self
            .client
            .revoke_signing_key(&kid)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn list_proxy_keys(&self) -> napi::Result<TracedJson> {
        let traced = self
            .client
            .list_proxy_keys()
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn create_proxy_key(&self, request_json: Option<String>) -> napi::Result<TracedJson> {
        let req: CreateProxyKeyRequest = parse_json_or_default(request_json)?;
        let traced = self
            .client
            .create_proxy_key(&req)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn revoke_proxy_key(&self, key_id: String) -> napi::Result<TracedJson> {
        let traced = self
            .client
            .revoke_proxy_key(&key_id)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn get_bandwidth_usage(
        &self,
        params_json: Option<String>,
    ) -> napi::Result<TracedJson> {
        let params: BandwidthUsageParams = parse_json_or_default(params_json)?;
        let traced = self
            .client
            .get_bandwidth_usage(&params)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn list_audit_logs(&self, params_json: Option<String>) -> napi::Result<TracedJson> {
        let params: ListAuditLogsParams = parse_json_or_default(params_json)?;
        let traced = self
            .client
            .list_audit_logs(&params)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn verify_audit_logs(&self) -> napi::Result<TracedJson> {
        let traced = self
            .client
            .verify_audit_logs()
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn list_baselines(&self) -> napi::Result<TracedJson> {
        let traced = self
            .client
            .list_baselines()
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn get_baseline(&self, template_id: String) -> napi::Result<TracedJson> {
        let traced = self
            .client
            .get_baseline(&template_id)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn lock_baseline(
        &self,
        template_id: String,
        mode: Option<String>,
    ) -> napi::Result<TracedJson> {
        let traced = self
            .client
            .lock_baseline(&template_id, mode.as_deref())
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }

    #[napi]
    pub async fn delete_baseline(&self, template_id: String) -> napi::Result<TracedJson> {
        let traced = self
            .client
            .delete_baseline(&template_id)
            .await
            .map_err(into_napi_error)?;
        to_traced_json(traced)
    }
}

#[napi(object)]
pub struct MintBootstrapTokenOptionsJs {
    pub seed_key: Option<String>,
    pub sandbox_id: Option<String>,
    pub provider: Option<String>,
    pub template_id: Option<String>,
    pub ttl_s: Option<f64>,
    pub max_ttl_s: Option<f64>,
    pub now_unix: Option<f64>,
}

#[napi(object)]
pub struct MintProxyTokenOptionsJs {
    pub seed_key: Option<String>,
    pub sandbox_id: Option<String>,
    pub ttl_s: Option<f64>,
    pub now_unix: Option<f64>,
}

#[napi(object)]
pub struct HostedProxyEnvOptionsJs {
    pub gateway_url: String,
    pub token: Option<String>,
    pub seed_key: Option<String>,
    pub sandbox_id: Option<String>,
    pub ttl_s: Option<f64>,
}

#[napi(object)]
pub struct AttachShellCommandOptionsJs {
    pub endpoint: String,
    pub bootstrap_token: String,
    pub sandbox_id: String,
    pub provider: Option<String>,
    pub template_id: Option<String>,
    pub version: Option<String>,
    pub installer_url: Option<String>,
    pub tags: Option<HashMap<String, String>>,
}

/// Offline-mint a single-use Flow A `obsd_boot.<claims>.<sig>` token in native Rust.
#[napi]
pub fn mint_bootstrap_token(options: Option<MintBootstrapTokenOptionsJs>) -> napi::Result<String> {
    let opts = options.unwrap_or(MintBootstrapTokenOptionsJs {
        seed_key: None,
        sandbox_id: None,
        provider: None,
        template_id: None,
        ttl_s: None,
        max_ttl_s: None,
        now_unix: None,
    });
    let ttl_s = to_u64_opt("ttl_s", opts.ttl_s)?.unwrap_or(120);
    let max_ttl_s = to_u64_opt("max_ttl_s", opts.max_ttl_s)?.unwrap_or(3600);
    let now_unix = to_u64_opt("now_unix", opts.now_unix)?;
    rust_mint_bootstrap_token(
        opts.seed_key.as_deref(),
        opts.sandbox_id.as_deref().unwrap_or("*"),
        opts.provider.as_deref().unwrap_or("*"),
        opts.template_id.as_deref().unwrap_or(""),
        ttl_s,
        max_ttl_s,
        now_unix,
    )
    .map_err(|e| usage_error(e.to_string()))
}

/// Offline-mint a short-lived `obsd_pxy.<claims>.<sig>` token in native Rust.
#[napi]
pub fn mint_proxy_token(options: Option<MintProxyTokenOptionsJs>) -> napi::Result<String> {
    let opts = options.unwrap_or(MintProxyTokenOptionsJs {
        seed_key: None,
        sandbox_id: None,
        ttl_s: None,
        now_unix: None,
    });
    let ttl_s = to_u64_opt("ttl_s", opts.ttl_s)?.unwrap_or(3600);
    let now_unix = to_u64_opt("now_unix", opts.now_unix)?;
    rust_mint_proxy_token(
        opts.seed_key.as_deref(),
        opts.sandbox_id.as_deref().unwrap_or("*"),
        ttl_s,
        now_unix,
    )
    .map_err(|e| usage_error(e.to_string()))
}

/// Build `HTTP_PROXY`/`HTTPS_PROXY` env vars (returned as JSON) for Tensorlake's hosted proxy.
#[napi]
pub fn build_hosted_proxy_env(options: HostedProxyEnvOptionsJs) -> napi::Result<String> {
    let ttl_s = to_u64_opt("ttl_s", options.ttl_s)?.unwrap_or(3600);
    let env = rust_build_hosted_proxy_env(
        &options.gateway_url,
        options.token.as_deref(),
        options.seed_key.as_deref(),
        options.sandbox_id.as_deref().unwrap_or("*"),
        ttl_s,
    )
    .map_err(|e| usage_error(e.to_string()))?;
    serde_json::to_string(&env).map_err(|e| into_napi_error(e.into()))
}

/// Build an idempotent POSIX shell command that installs (if needed) and starts `obsd daemon`.
#[napi]
pub fn build_attach_shell_command(options: AttachShellCommandOptionsJs) -> napi::Result<String> {
    let tags: BTreeMap<String, String> = options.tags.unwrap_or_default().into_iter().collect();
    let opts = AttachShellCommandOptions {
        endpoint: options.endpoint,
        bootstrap_token: options.bootstrap_token,
        sandbox_id: options.sandbox_id,
        provider: options
            .provider
            .unwrap_or_else(|| DEFAULT_PROVIDER.to_string()),
        template_id: options.template_id.unwrap_or_default(),
        version: options
            .version
            .unwrap_or_else(|| DEFAULT_OBSD_VERSION.to_string()),
        installer_url: options
            .installer_url
            .unwrap_or_else(|| DEFAULT_OBSD_INSTALLER_URL.to_string()),
        tags,
    };
    rust_build_attach_shell_command(&opts).map_err(|e| usage_error(e.to_string()))
}
