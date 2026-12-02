//! Tensorlake Sandbox Observability & Runtime Security client.
//!
//! Provides both:
//! - Control-plane API methods ([`ObservabilityClient`]) for exchanging a Tensorlake API key
//!   for short-lived sandbox bootstrap/proxy tokens, querying monitored sandboxes, timelines,
//!   SBOMs, reachable vulnerabilities, alerts, policies, rules, signing/proxy keys, bandwidth
//!   usage, forensic snapshots, audit logs, and template baselines.
//! - Pure local Flow A helpers ([`mint_bootstrap_token`], [`mint_proxy_token`],
//!   [`build_hosted_proxy_env`], [`build_attach_shell_command`]) for zero-network offline token
//!   minting and attaching `obsd` to Tensorlake or external sandboxes (E2B, Modal, Daytona,
//!   Docker, SSH).

pub mod models;
pub mod tokens;

use reqwest::Method;
use serde_json::Value;

use crate::{
    client::{Client, Traced},
    error::SdkError,
};

pub use models::{
    AttachShellCommandOptions, BandwidthUsageParams, BootstrapCredentials,
    CreateBootstrapTokenRequest, CreateProxyKeyRequest, CreateSigningKeyRequest,
    DEFAULT_OBSD_INSTALLER_URL, DEFAULT_OBSD_VERSION, DEFAULT_PROVIDER, HostedProxyEnv,
    ListAlertsParams, ListAuditLogsParams, ListResponsesParams, LockBaselineRequest,
    SearchFlowsParams,
};
pub use tokens::{
    BOOTSTRAP_TOKEN_PREFIX, PROXY_TOKEN_PREFIX, SEED_KEY_PREFIX, SeedKeyPayload,
    build_attach_shell_command, build_hosted_proxy_env, mint_bootstrap_token, mint_proxy_token,
    parse_seed_key,
};

/// Client for Tensorlake Sandbox Observability and Runtime Security APIs.
#[derive(Clone)]
pub struct ObservabilityClient {
    client: Client,
    namespace: Option<String>,
    org_id: Option<String>,
    project_id: Option<String>,
}

impl ObservabilityClient {
    /// Create a new [`ObservabilityClient`].
    ///
    /// When `namespace` is non-empty (e.g. `"default"` or a Tensorlake project ID),
    /// requests target the namespaced Tensorlake Cloud routes (`/v1/namespaces/{ns}/...`).
    /// When `namespace` is empty, requests target top-level standalone `obsd-server` routes
    /// (`/v1/...`).
    pub fn new(client: Client, namespace: impl Into<String>) -> Self {
        let base = client.base_url().trim_end_matches('/');
        let normalized_client = if base != client.base_url() {
            client.with_base_url(base)
        } else {
            client
        };
        let ns = namespace.into();
        let trimmed = ns.trim();
        Self {
            client: normalized_client,
            namespace: if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            },
            org_id: None,
            project_id: None,
        }
    }

    /// Attach explicit `org_id` / `project_id` defaults for standalone / admin-key deployments.
    pub fn with_scope(mut self, org_id: Option<String>, project_id: Option<String>) -> Self {
        self.org_id = org_id
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        self.project_id = project_id
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        self
    }

    /// Return the configured namespace, if any.
    pub fn namespace(&self) -> Option<&str> {
        self.namespace.as_deref()
    }

    fn observability_path(&self, suffix: &str) -> String {
        match &self.namespace {
            Some(ns) => format!(
                "/v1/namespaces/{}/observability{suffix}",
                urlencoding::encode(ns)
            ),
            None => format!("/v1{suffix}"),
        }
    }

    fn sandboxes_path(&self, suffix: &str) -> String {
        self.observability_path(&format!("/sandboxes{suffix}"))
    }

    fn scope_query_pairs(&self) -> Vec<(String, String)> {
        if self.namespace.is_some() {
            return Vec::new();
        }
        let mut pairs = Vec::new();
        if let Some(org) = &self.org_id {
            pairs.push(("org".to_string(), org.clone()));
        }
        if let Some(project) = &self.project_id {
            pairs.push(("project".to_string(), project.clone()));
        }
        pairs
    }

    async fn get_json(
        &self,
        path: &str,
        extra_query: Vec<(String, String)>,
    ) -> Result<Traced<Value>, SdkError> {
        let mut pairs = self.scope_query_pairs();
        pairs.extend(extra_query);
        let refs: Vec<(&str, &str)> = pairs
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let req = self.client.build_get_json_request(
            path,
            if refs.is_empty() { None } else { Some(&refs) },
        )?;
        self.client.execute_json(req).await
    }

    async fn delete_json(&self, path: &str) -> Result<Traced<Value>, SdkError> {
        let pairs = self.scope_query_pairs();
        let mut builder = self.client.request(Method::DELETE, path);
        if !pairs.is_empty() {
            builder = builder.query(&pairs);
        }
        let req = builder.header("accept", "application/json").build()?;
        self.client.execute_json(req).await
    }

    /// Exchange the caller's Tensorlake API key for short-lived, sandbox-scoped Flow A
    /// credentials (`bootstrap_token` + optional `proxy_token` and `proxy_env`).
    pub async fn create_bootstrap_token(
        &self,
        request: &CreateBootstrapTokenRequest,
    ) -> Result<Traced<BootstrapCredentials>, SdkError> {
        let mut payload = request.clone();
        if payload.org_id.is_none() {
            payload.org_id = self.org_id.clone();
        }
        if payload.project_id.is_none() {
            payload.project_id = self.project_id.clone();
        }
        let path = self.observability_path("/bootstrap-tokens");
        let req = self
            .client
            .build_post_json_request(Method::POST, &path, &payload)?;
        self.client.execute_json(req).await
    }

    /// List monitored sandboxes visible in the current scope.
    pub async fn list_sandboxes(&self) -> Result<Traced<Value>, SdkError> {
        let path = self.sandboxes_path("");
        self.get_json(&path, Vec::new()).await
    }

    /// Fetch the security/process/network timeline for a sandbox.
    pub async fn get_timeline(&self, sandbox_id: &str) -> Result<Traced<Value>, SdkError> {
        let path = self.sandboxes_path(&format!("/{}/timeline", urlencoding::encode(sandbox_id)));
        self.get_json(&path, Vec::new()).await
    }

    /// Fetch the CycloneDX SBOM for a sandbox.
    pub async fn get_sbom(&self, sandbox_id: &str) -> Result<Traced<Value>, SdkError> {
        let path = self.sandboxes_path(&format!("/{}/sbom", urlencoding::encode(sandbox_id)));
        self.get_json(&path, Vec::new()).await
    }

    /// Fetch prioritized vulnerability findings for a sandbox.
    pub async fn get_sandbox_vulns(
        &self,
        sandbox_id: &str,
        only_in_use: bool,
    ) -> Result<Traced<Value>, SdkError> {
        let path = self.sandboxes_path(&format!("/{}/vulns", urlencoding::encode(sandbox_id)));
        let mut query = Vec::new();
        if only_in_use {
            query.push(("only_in_use".to_string(), "true".to_string()));
        }
        self.get_json(&path, query).await
    }

    /// Trigger an on-demand forensic snapshot for a sandbox.
    pub async fn trigger_forensic_snapshot(
        &self,
        sandbox_id: &str,
    ) -> Result<Traced<Value>, SdkError> {
        let path = self.sandboxes_path(&format!("/{}/forensics", urlencoding::encode(sandbox_id)));
        let req = self.client.build_empty_post_request(&path)?;
        self.client.execute_json(req).await
    }

    /// List captured forensic snapshots.
    pub async fn list_forensics(&self) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path("/forensics");
        self.get_json(&path, Vec::new()).await
    }

    /// Fetch details for a specific forensic snapshot.
    pub async fn get_forensic_detail(&self, snapshot_id: &str) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path(&format!("/forensics/{}", urlencoding::encode(snapshot_id)));
        self.get_json(&path, Vec::new()).await
    }

    /// List security alerts, optionally filtered by sandbox, severity, format (`"ocsf"`), or limit.
    pub async fn list_alerts(&self, params: &ListAlertsParams) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path("/alerts");
        let mut query = Vec::new();
        if let Some(sbx) = &params.sandbox_id {
            query.push(("sandbox_id".to_string(), sbx.clone()));
        }
        if let Some(sev) = &params.severity {
            query.push(("severity".to_string(), sev.clone()));
        }
        if let Some(fmt) = &params.format {
            query.push(("format".to_string(), fmt.clone()));
        }
        if let Some(limit) = params.limit {
            query.push(("limit".to_string(), limit.to_string()));
        }
        self.get_json(&path, query).await
    }

    /// List automated Layer 4 response audits.
    pub async fn list_responses(
        &self,
        params: &ListResponsesParams,
    ) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path("/responses");
        let mut query = Vec::new();
        if let Some(sbx) = &params.sandbox_id {
            query.push(("sandbox_id".to_string(), sbx.clone()));
        }
        if let Some(limit) = params.limit {
            query.push(("limit".to_string(), limit.to_string()));
        }
        self.get_json(&path, query).await
    }

    /// List all active built-in and custom detection rules in the rule registry.
    pub async fn list_rules(&self) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path("/rules");
        self.get_json(&path, Vec::new()).await
    }

    /// Fetch the effective tenant security policy.
    pub async fn get_policy(&self) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path("/policy");
        self.get_json(&path, Vec::new()).await
    }

    /// Replace the tenant security policy.
    pub async fn put_policy(&self, policy: &Value) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path("/policy");
        let pairs = self.scope_query_pairs();
        let mut builder = self.client.request(Method::PUT, &path);
        if !pairs.is_empty() {
            builder = builder.query(&pairs);
        }
        let req = builder.json(policy).build()?;
        self.client.execute_json(req).await
    }

    /// Delete the custom tenant security policy, reverting to defaults.
    pub async fn delete_policy(&self) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path("/policy");
        self.delete_json(&path).await
    }

    /// Search observed network flows by domain, IP, or JA4 fingerprint.
    pub async fn search_flows(&self, params: &SearchFlowsParams) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path("/search/flows");
        let mut query = Vec::new();
        if let Some(domain) = &params.domain {
            query.push(("domain".to_string(), domain.clone()));
        }
        if let Some(ip) = &params.ip {
            query.push(("ip".to_string(), ip.clone()));
        }
        if let Some(ja4) = &params.ja4 {
            query.push(("ja4".to_string(), ja4.clone()));
        }
        self.get_json(&path, query).await
    }

    /// Search observed SBOM packages across sandboxes by package name.
    pub async fn search_packages(&self, name: &str) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path("/search/packages");
        self.get_json(&path, vec![("name".to_string(), name.to_string())])
            .await
    }

    /// List registered Flow A Ed25519 signing keys.
    pub async fn list_signing_keys(&self) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path("/signing-keys");
        self.get_json(&path, Vec::new()).await
    }

    /// Create or register a Flow A Ed25519 signing key (`obsd_seed.<b64>`).
    pub async fn create_signing_key(
        &self,
        request: &CreateSigningKeyRequest,
    ) -> Result<Traced<Value>, SdkError> {
        let mut payload = request.clone();
        if payload.org_id.is_none() {
            payload.org_id = self.org_id.clone();
        }
        if payload.project_id.is_none() {
            payload.project_id = self.project_id.clone();
        }
        let path = self.observability_path("/signing-keys");
        let req = self
            .client
            .build_post_json_request(Method::POST, &path, &payload)?;
        self.client.execute_json(req).await
    }

    /// Revoke a Flow A signing key by `kid`.
    pub async fn revoke_signing_key(&self, kid: &str) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path(&format!("/signing-keys/{}", urlencoding::encode(kid)));
        self.delete_json(&path).await
    }

    /// List hosted proxy API keys (`obsd_pxyk_...`).
    pub async fn list_proxy_keys(&self) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path("/proxy-keys");
        self.get_json(&path, Vec::new()).await
    }

    /// Create a new per-project hosted proxy API key.
    pub async fn create_proxy_key(
        &self,
        request: &CreateProxyKeyRequest,
    ) -> Result<Traced<Value>, SdkError> {
        let mut payload = request.clone();
        if payload.org_id.is_none() {
            payload.org_id = self.org_id.clone();
        }
        if payload.project_id.is_none() {
            payload.project_id = self.project_id.clone();
        }
        let path = self.observability_path("/proxy-keys");
        let req = self
            .client
            .build_post_json_request(Method::POST, &path, &payload)?;
        self.client.execute_json(req).await
    }

    /// Revoke a hosted proxy API key by `key_id`.
    pub async fn revoke_proxy_key(&self, key_id: &str) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path(&format!("/proxy-keys/{}", urlencoding::encode(key_id)));
        self.delete_json(&path).await
    }

    /// Query metered hosted-proxy bandwidth usage and monthly quota consumption.
    pub async fn get_bandwidth_usage(
        &self,
        params: &BandwidthUsageParams,
    ) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path("/usage/bandwidth");
        let mut query = Vec::new();
        if let Some(sbx) = &params.sandbox_id {
            query.push(("sandbox_id".to_string(), sbx.clone()));
        }
        if let Some(from) = params.from {
            query.push(("from".to_string(), from.to_string()));
        }
        if let Some(to) = params.to {
            query.push(("to".to_string(), to.to_string()));
        }
        if let Some(group_by) = &params.group_by {
            query.push(("group_by".to_string(), group_by.clone()));
        }
        self.get_json(&path, query).await
    }

    /// List tamper-evident administrative audit logs.
    pub async fn list_audit_logs(
        &self,
        params: &ListAuditLogsParams,
    ) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path("/audit-logs");
        let mut query = Vec::new();
        if let Some(action) = &params.action {
            query.push(("action".to_string(), action.clone()));
        }
        if let Some(actor) = &params.actor {
            query.push(("actor".to_string(), actor.clone()));
        }
        if let Some(limit) = params.limit {
            query.push(("limit".to_string(), limit.to_string()));
        }
        self.get_json(&path, query).await
    }

    /// Verify the cryptographic hash chain of administrative audit logs.
    pub async fn verify_audit_logs(&self) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path("/audit-logs/verify");
        self.get_json(&path, Vec::new()).await
    }

    /// List behavioral template baselines.
    pub async fn list_baselines(&self) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path("/baselines");
        self.get_json(&path, Vec::new()).await
    }

    /// Fetch a behavioral template baseline by `template_id`.
    pub async fn get_baseline(&self, template_id: &str) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path(&format!("/baselines/{}", urlencoding::encode(template_id)));
        self.get_json(&path, Vec::new()).await
    }

    /// Lock (or change enforcement mode of) a behavioral template baseline.
    pub async fn lock_baseline(
        &self,
        template_id: &str,
        mode: Option<&str>,
    ) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path(&format!(
            "/baselines/{}/lock",
            urlencoding::encode(template_id)
        ));
        let pairs = self.scope_query_pairs();
        let body = LockBaselineRequest {
            mode: mode.map(ToOwned::to_owned),
        };
        let mut builder = self.client.request(Method::POST, &path);
        if !pairs.is_empty() {
            builder = builder.query(&pairs);
        }
        let req = builder.json(&body).build()?;
        self.client.execute_json(req).await
    }

    /// Delete a behavioral template baseline.
    pub async fn delete_baseline(&self, template_id: &str) -> Result<Traced<Value>, SdkError> {
        let path = self.observability_path(&format!("/baselines/{}", urlencoding::encode(template_id)));
        self.delete_json(&path).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ClientBuilder;

    #[test]
    fn route_builder_handles_namespaced_and_standalone_modes() {
        let client = ClientBuilder::new("https://api.tensorlake.ai")
            .build()
            .unwrap();
        let namespaced = ObservabilityClient::new(client.clone(), "prj_demo");
        assert_eq!(
            namespaced.observability_path("/bootstrap-tokens"),
            "/v1/namespaces/prj_demo/observability/bootstrap-tokens"
        );
        assert_eq!(
            namespaced.sandboxes_path("/sbx%1/timeline"),
            "/v1/namespaces/prj_demo/observability/sandboxes/sbx%1/timeline"
        );
        assert!(namespaced.scope_query_pairs().is_empty());

        let standalone = ObservabilityClient::new(client, "").with_scope(
            Some("org_acme".to_string()),
            Some("prj_prod".to_string()),
        );
        assert_eq!(
            standalone.observability_path("/bootstrap-tokens"),
            "/v1/bootstrap-tokens"
        );
        assert_eq!(standalone.sandboxes_path(""), "/v1/sandboxes");
        assert_eq!(
            standalone.scope_query_pairs(),
            vec![
                ("org".to_string(), "org_acme".to_string()),
                ("project".to_string(), "prj_prod".to_string()),
            ]
        );
    }
}
