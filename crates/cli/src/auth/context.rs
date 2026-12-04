use reqwest::header::{HeaderMap, HeaderValue};
use tensorlake::{Client, ClientBuilder};

use crate::config::resolver::{ContextSource, ResolvedConfig};
use crate::error::{CliError, Result};
use crate::http;

/// CLI context holding resolved configuration and providing authenticated HTTP clients.
#[derive(Debug, Clone)]
pub struct CliContext {
    pub api_url: String,
    pub cloud_url: String,
    pub namespace: String,
    pub api_key: Option<String>,
    pub personal_access_token: Option<String>,
    pub organization_id: Option<String>,
    pub project_id: Option<String>,
    pub debug: bool,
    /// W3C trace ID for this CLI invocation (32 lowercase hex chars),
    /// injected as the `traceparent` header on every request.
    pub trace_id: String,
    /// The context whose token and scope are in use, if any.
    pub context_name: Option<String>,
    pub context_source: Option<ContextSource>,
    pub oidc_policy_id: Option<String>,
    pub oidc_scope: Option<String>,
    pub oidc_expires_at: Option<String>,
    introspect_cache: Option<IntrospectResult>,
    docker_config: Option<DockerConfigSnapshot>,
}

#[derive(Clone)]
struct DockerConfigSnapshot(String);

impl std::fmt::Debug for DockerConfigSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DockerConfigSnapshot([redacted])")
    }
}

#[derive(Debug, Clone)]
struct IntrospectResult {
    id: Option<String>,
    organization_id: Option<String>,
    project_id: Option<String>,
}

impl CliContext {
    pub fn from_resolved(config: ResolvedConfig) -> Self {
        Self {
            api_url: config.api_url,
            cloud_url: config.cloud_url,
            namespace: config.namespace,
            api_key: config.api_key,
            personal_access_token: config.personal_access_token,
            organization_id: config.organization_id,
            project_id: config.project_id,
            debug: config.debug,
            trace_id: hex::encode(rand::random::<[u8; 16]>()),
            context_name: config.context_name,
            context_source: config.context_source,
            oidc_policy_id: None,
            oidc_scope: None,
            oidc_expires_at: None,
            introspect_cache: None,
            docker_config: None,
        }
    }

    pub fn set_docker_config_json(&mut self, contents: String) {
        self.docker_config = Some(DockerConfigSnapshot(contents));
    }

    pub fn docker_config_json(&self) -> Option<String> {
        self.docker_config
            .as_ref()
            .map(|snapshot| snapshot.0.clone())
    }

    /// Build an authenticated reqwest client with proper headers.
    pub fn client(&self) -> Result<reqwest::Client> {
        let mut headers = HeaderMap::new();
        headers.insert("Accept", HeaderValue::from_static("application/json"));
        headers.insert(
            "User-Agent",
            HeaderValue::from_str(&format!(
                "Tensorlake CLI (rust/{})",
                env!("CARGO_PKG_VERSION")
            ))
            .unwrap_or_else(|_| HeaderValue::from_static("Tensorlake CLI")),
        );

        // Inject W3C traceparent; share trace_id across all requests in this invocation.
        let span_id = hex::encode(rand::random::<[u8; 8]>());
        headers.insert(
            "traceparent",
            HeaderValue::from_str(&format!("00-{}-{}-01", self.trace_id, span_id))
                .unwrap_or_else(|_| HeaderValue::from_static("00-0-0-01")),
        );

        if let Some(key) = &self.api_key {
            headers.insert(
                "Authorization",
                HeaderValue::from_str(&format!("Bearer {}", key))
                    .map_err(|e| CliError::auth(e.to_string()))?,
            );
        } else if let Some(pat) = &self.personal_access_token {
            headers.insert(
                "Authorization",
                HeaderValue::from_str(&format!("Bearer {}", pat))
                    .map_err(|e| CliError::auth(e.to_string()))?,
            );
            if let Some(org_id) = self.effective_organization_id() {
                headers.insert(
                    "X-Forwarded-Organization-Id",
                    HeaderValue::from_str(&org_id).map_err(|e| CliError::auth(e.to_string()))?,
                );
            }
            if let Some(proj_id) = self.effective_project_id() {
                headers.insert(
                    "X-Forwarded-Project-Id",
                    HeaderValue::from_str(&proj_id).map_err(|e| CliError::auth(e.to_string()))?,
                );
            }
        } else {
            return Err(CliError::auth(
                "Missing API key or personal access token. Please run `tensorlake login` to authenticate.",
            ));
        }

        http::client_builder()
            .default_headers(headers)
            .build()
            .map_err(CliError::Http)
    }

    pub fn bearer_token(&self) -> Result<String> {
        self.api_key
            .as_ref()
            .or(self.personal_access_token.as_ref())
            .cloned()
            .ok_or_else(|| CliError::auth("No authentication configured"))
    }

    /// Build a cloud SDK client scoped to the current org/project.
    ///
    /// Scope headers are only attached for personal-access-token auth, since
    /// project API keys are already implicitly scoped.
    pub fn scoped_cloud_client(&self) -> Result<Client> {
        let token = self.bearer_token()?;
        let mut builder = ClientBuilder::new(&self.api_url).bearer_token(&token);
        let use_scope_headers = self.personal_access_token.is_some() && self.api_key.is_none();

        if use_scope_headers
            && let (Some(organization_id), Some(project_id)) = (
                self.effective_organization_id(),
                self.effective_project_id(),
            )
        {
            builder = builder.scope(&organization_id, &project_id);
        }

        builder.build().map_err(Into::into)
    }

    pub fn has_authentication(&self) -> bool {
        self.api_key.is_some() || self.personal_access_token.is_some()
    }

    pub fn has_org_and_project(&self) -> bool {
        self.effective_organization_id().is_some() && self.effective_project_id().is_some()
    }

    pub fn effective_organization_id(&self) -> Option<String> {
        // For API key, org comes from introspection (handled at call site)
        // For PAT, comes from config
        self.organization_id.clone()
    }

    pub fn effective_project_id(&self) -> Option<String> {
        self.project_id.clone()
    }

    /// Introspect API key to get org/project IDs.
    pub async fn introspect(&mut self) -> Result<()> {
        if self.api_key.is_none() {
            return Ok(());
        }
        if self.introspect_cache.is_some() {
            return Ok(());
        }
        // Dev/self-hosted escape (matches the `tl fs` git-credential override): a pre-provisioned
        // git token implies there is no platform control plane to introspect against, so the
        // explicitly configured org/project are taken as-is.
        if std::env::var("TENSORLAKE_GIT_TOKEN").is_ok() && self.has_org_and_project() {
            return Ok(());
        }

        // Pre-exchanged OIDC workload tokens (`tl_wt_*`) passed via
        // `--api-key` or `TENSORLAKE_API_KEY` are rejected by the legacy
        // `/platform/v1/keys/introspect` endpoint; resolve their single
        // confined organization and project via the token-scoped list routes.
        if self
            .api_key
            .as_deref()
            .is_some_and(|token| token.starts_with("tl_wt_"))
        {
            return self.introspect_workload_token().await;
        }

        let client = self.client()?;
        let resp = client
            .post(format!("{}/platform/v1/keys/introspect", self.api_url))
            .send()
            .await
            .map_err(CliError::Http)?;

        if resp.status().as_u16() == 401 {
            return Err(CliError::auth(
                "The TensorLake API key is not valid. Please supply a valid API key with --api-key, or run `tensorlake login`.",
            ));
        }
        if resp.status().as_u16() == 404 {
            return Err(CliError::auth(format!(
                "The server at {} doesn't support TensorLake API introspection.",
                self.api_url
            )));
        }
        if !resp.status().is_success() {
            return Err(CliError::auth(format!(
                "API key validation failed with status {}",
                resp.status()
            )));
        }

        let body: serde_json::Value = resp.json().await.map_err(CliError::Http)?;
        let result = IntrospectResult {
            id: body
                .get("id")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string()),
            organization_id: body
                .get("organizationId")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string()),
            project_id: body
                .get("projectId")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string()),
        };

        // API keys are scoped to exactly one project. Treat the server-returned
        // scope as authoritative so stale local config cannot route API-key
        // requests to an unrelated org/project and trigger confusing 403s.
        self.organization_id = result.organization_id.clone();
        self.project_id = result.project_id.clone();

        self.introspect_cache = Some(result);
        Ok(())
    }

    async fn introspect_workload_token(&mut self) -> Result<()> {
        #[derive(serde::Deserialize)]
        struct IdItem {
            id: String,
        }
        #[derive(serde::Deserialize)]
        struct ItemsPage {
            items: Vec<IdItem>,
        }

        let client = self.client()?;
        let orgs_resp = client
            .get(format!("{}/platform/v1/organizations", self.api_url))
            .send()
            .await
            .map_err(CliError::Http)?;

        if orgs_resp.status().as_u16() == 401 {
            return Err(CliError::auth(
                "The TensorLake OIDC workload token is invalid or has expired.",
            ));
        }
        if !orgs_resp.status().is_success() {
            return Err(CliError::auth(format!(
                "OIDC workload token validation failed with status {}",
                orgs_resp.status()
            )));
        }
        let orgs: ItemsPage = orgs_resp.json().await.map_err(CliError::Http)?;
        let org_id = orgs
            .items
            .into_iter()
            .next()
            .map(|o| o.id)
            .ok_or_else(|| {
                CliError::auth("OIDC workload token does not have access to any organization.")
            })?;

        let proj_resp = client
            .get(format!(
                "{}/platform/v1/organizations/{}/projects",
                self.api_url,
                urlencoding::encode(&org_id)
            ))
            .send()
            .await
            .map_err(CliError::Http)?;
        if !proj_resp.status().is_success() {
            return Err(CliError::auth(format!(
                "Failed to resolve OIDC workload token project scope (status {})",
                proj_resp.status()
            )));
        }
        let projects: ItemsPage = proj_resp.json().await.map_err(CliError::Http)?;
        let project_id = projects.items.into_iter().next().map(|p| p.id);

        self.organization_id = Some(org_id.clone());
        self.project_id = project_id.clone();
        self.introspect_cache = Some(IntrospectResult {
            id: self.oidc_policy_id.clone(),
            organization_id: Some(org_id),
            project_id,
        });
        Ok(())
    }

    /// Apply an OIDC-exchanged short-lived workload token (`tl_wt_*`) to this
    /// CLI context. Populates scope and introspection cache directly from the
    /// exchange response so downstream commands work without calling `/keys/introspect`.
    pub fn apply_oidc_exchange(&mut self, exchanged: tensorlake::OidcTokenExchangeResponse) {
        self.api_key = Some(exchanged.token);
        self.personal_access_token = None;
        self.organization_id = Some(exchanged.organization_id.clone());
        self.project_id = Some(exchanged.project_id.clone());
        self.oidc_policy_id = Some(exchanged.policy_id.clone());
        self.oidc_scope = Some(exchanged.scope);
        self.oidc_expires_at = Some(exchanged.expires_at);
        self.introspect_cache = Some(IntrospectResult {
            id: Some(exchanged.policy_id),
            organization_id: Some(exchanged.organization_id),
            project_id: Some(exchanged.project_id),
        });
    }

    pub fn is_oidc_workload_token(&self) -> bool {
        self.oidc_policy_id.is_some()
            || self
                .api_key
                .as_deref()
                .is_some_and(|token| token.starts_with("tl_wt_"))
    }

    pub fn api_key_id(&self) -> Option<String> {
        self.introspect_cache.as_ref().and_then(|r| r.id.clone())
    }

    pub fn introspect_org_id(&self) -> Option<String> {
        self.introspect_cache
            .as_ref()
            .and_then(|r| r.organization_id.clone())
    }

    pub fn introspect_project_id(&self) -> Option<String> {
        self.introspect_cache
            .as_ref()
            .and_then(|r| r.project_id.clone())
    }
}

/// The project a pre-provisioned git credential is scoped to, read from the JWT `iss` claim
/// (artifact-storage mints carry `iss: "project_..."`). `None` for opaque dev tokens and
/// malformed payloads — callers fall back to configured scope.
pub(crate) fn project_from_git_token() -> Option<String> {
    use base64::Engine;
    let token = std::env::var("TENSORLAKE_GIT_TOKEN").ok()?;
    let payload = token.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .ok()?;
    let claims: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    let iss = claims.get("iss")?.as_str()?;
    iss.starts_with("project_").then(|| iss.to_string())
}
