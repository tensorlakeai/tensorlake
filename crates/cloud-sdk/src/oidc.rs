//! Inbound OIDC workload authentication support.
//!
//! Exchanges an external OIDC JWT (for example from GitHub Actions, Vercel
//! OIDC, Kubernetes projected ServiceAccount tokens, or any configured OIDC
//! issuer) at `POST /platform/v1/auth/oidc/token` for a short-lived
//! project-scoped Tensorlake workload token (`tl_wt_*`), with automatic caching
//! and refresh before expiry.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use reqwest::header::{AUTHORIZATION, HeaderValue};
use reqwest::{Request, Response, StatusCode};
use reqwest_middleware::{Middleware, Next};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;
use tokio::sync::Mutex;

use crate::error::SdkError;
use crate::http_transport;

/// Default audience expected by Tensorlake OIDC trust policies.
pub const DEFAULT_OIDC_AUDIENCE: &str = "https://api.tensorlake.ai";

pub const ENV_OIDC_TOKEN: &str = "TENSORLAKE_OIDC_TOKEN";
pub const ENV_OIDC_TOKEN_FILE: &str = "TENSORLAKE_OIDC_TOKEN_FILE";
pub const ENV_OIDC_POLICY_ID: &str = "TENSORLAKE_OIDC_POLICY_ID";
pub const ENV_OIDC_AUDIENCE: &str = "TENSORLAKE_OIDC_AUDIENCE";
pub const ENV_PROJECT_ID: &str = "TENSORLAKE_PROJECT_ID";
pub const ENV_VERCEL_OIDC_TOKEN: &str = "VERCEL_OIDC_TOKEN";
pub const ENV_ACTIONS_ID_TOKEN_URL: &str = "ACTIONS_ID_TOKEN_REQUEST_URL";
pub const ENV_ACTIONS_ID_TOKEN_TOKEN: &str = "ACTIONS_ID_TOKEN_REQUEST_TOKEN";

/// Refresh cached workload tokens this many seconds before expiry.
const REFRESH_MARGIN_SECS: u64 = 60;
const EXCHANGE_TIMEOUT_SECS: u64 = 15;
const MAX_OIDC_TOKEN_FILE_BYTES: u64 = 64 * 1024;
const MAX_ERROR_BODY_CHARS: usize = 512;

/// Request body for `POST /platform/v1/auth/oidc/token`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OidcTokenExchangeRequest {
    pub token: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub policy_id: Option<String>,
}

/// Response body from `POST /platform/v1/auth/oidc/token`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OidcTokenExchangeResponse {
    pub token: String,
    pub token_type: String,
    pub expires_at: String,
    pub expires_in: u64,
    pub organization_id: String,
    pub project_id: String,
    pub policy_id: String,
    pub scope: String,
}

#[derive(Debug, Deserialize)]
struct ApiErrorBody {
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    error: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GithubActionsOidcResponse {
    value: String,
}

/// Configuration for authenticating requests via inbound OIDC token exchange.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OidcAuthConfig {
    /// Explicit external OIDC JWT. When unset, ambient sources are checked
    /// (`oidc_token_file`, `TENSORLAKE_OIDC_TOKEN`, `TENSORLAKE_OIDC_TOKEN_FILE`,
    /// `VERCEL_OIDC_TOKEN`, GitHub Actions OIDC).
    pub oidc_token: Option<String>,
    /// Path to a file containing an external OIDC JWT (re-read on refresh,
    /// suitable for Kubernetes projected ServiceAccount tokens).
    pub oidc_token_file: Option<PathBuf>,
    /// Target Tensorlake project public ID (`project_...`).
    pub project_id: Option<String>,
    /// Optional explicit OIDC trust policy public ID (`oidc_pol_...`).
    pub policy_id: Option<String>,
    /// Expected audience requested when fetching tokens from ambient OIDC
    /// endpoints such as GitHub Actions (defaults to `https://api.tensorlake.ai`).
    pub audience: Option<String>,
    /// Optional explicit Tensorlake Platform API origin used for
    /// `POST /platform/v1/auth/oidc/token` (overrides `TENSORLAKE_API_URL` and
    /// client base URL derivation).
    pub api_url: Option<String>,
}

impl OidcAuthConfig {
    /// Detect ambient OIDC configuration from environment variables.
    ///
    /// Returns `Some(config)` only when both an OIDC token source and at least
    /// one Tensorlake target (`TENSORLAKE_PROJECT_ID` or
    /// `TENSORLAKE_OIDC_POLICY_ID`) are present in the environment.
    pub fn from_env() -> Option<Self> {
        Self::from_env_with_defaults(None, None, None)
    }

    /// Detect ambient OIDC configuration from environment variables, falling
    /// back to caller-supplied `project_id`, `policy_id`, and `audience` when
    /// the corresponding environment variables are unset.
    pub fn from_env_with_defaults(
        default_project_id: Option<&str>,
        default_policy_id: Option<&str>,
        default_audience: Option<&str>,
    ) -> Option<Self> {
        let project_id = non_empty_env(ENV_PROJECT_ID).or_else(|| {
            default_project_id
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        });
        let policy_id = non_empty_env(ENV_OIDC_POLICY_ID).or_else(|| {
            default_policy_id
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        });
        if project_id.is_none() && policy_id.is_none() {
            return None;
        }

        let oidc_token = non_empty_env(ENV_OIDC_TOKEN);
        let oidc_token_file = non_empty_env(ENV_OIDC_TOKEN_FILE).map(PathBuf::from);
        let has_vercel = non_empty_env(ENV_VERCEL_OIDC_TOKEN).is_some();
        let has_github = non_empty_env(ENV_ACTIONS_ID_TOKEN_URL).is_some()
            && non_empty_env(ENV_ACTIONS_ID_TOKEN_TOKEN).is_some();

        if oidc_token.is_none() && oidc_token_file.is_none() && !has_vercel && !has_github {
            return None;
        }

        let audience = non_empty_env(ENV_OIDC_AUDIENCE).or_else(|| {
            default_audience
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        });

        Some(Self {
            oidc_token,
            oidc_token_file,
            project_id,
            policy_id,
            audience,
            api_url: non_empty_env("TENSORLAKE_API_URL"),
        })
    }

    pub fn effective_audience(&self) -> &str {
        self.audience
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(DEFAULT_OIDC_AUDIENCE)
    }
}

fn non_empty_env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn is_loopback_host(host: &str) -> bool {
    let bare = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    bare.eq_ignore_ascii_case("localhost") || bare == "127.0.0.1" || bare == "::1"
}

fn validate_oidc_http_url(raw: &str, label: &str) -> Result<url::Url, SdkError> {
    let parsed =
        url::Url::parse(raw).map_err(|e| SdkError::ClientError(format!("Invalid {label}: {e}")))?;
    match parsed.scheme() {
        "https" => Ok(parsed),
        "http" if parsed.host_str().is_some_and(is_loopback_host) => Ok(parsed),
        "http" => Err(SdkError::ClientError(format!(
            "{label} must use https:// (http:// is only permitted for localhost)"
        ))),
        other => Err(SdkError::ClientError(format!(
            "{label} has unsupported scheme {other:?}; expected https://"
        ))),
    }
}

fn truncate_error_body(body: &str) -> String {
    let trimmed = body.trim();
    if trimmed.chars().count() <= MAX_ERROR_BODY_CHARS {
        return trimmed.to_string();
    }
    let truncated: String = trimmed.chars().take(MAX_ERROR_BODY_CHARS).collect();
    format!("{truncated}…")
}

async fn read_oidc_token_file(path: &std::path::Path) -> Result<String, SdkError> {
    let file = tokio::fs::File::open(path).await.map_err(|e| {
        SdkError::ClientError(format!(
            "Failed to read OIDC token file {}: {e}",
            path.display()
        ))
    })?;
    let mut buf = Vec::new();
    file.take(MAX_OIDC_TOKEN_FILE_BYTES + 1)
        .read_to_end(&mut buf)
        .await
        .map_err(|e| {
            SdkError::ClientError(format!(
                "Failed to read OIDC token file {}: {e}",
                path.display()
            ))
        })?;
    if buf.len() as u64 > MAX_OIDC_TOKEN_FILE_BYTES {
        return Err(SdkError::ClientError(format!(
            "OIDC token file {} exceeds maximum allowed size of {} bytes",
            path.display(),
            MAX_OIDC_TOKEN_FILE_BYTES
        )));
    }
    let raw = String::from_utf8(buf).map_err(|e| {
        SdkError::ClientError(format!(
            "OIDC token file {} is not valid UTF-8: {e}",
            path.display()
        ))
    })?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(SdkError::ClientError(format!(
            "OIDC token file {} is empty",
            path.display()
        )));
    }
    Ok(trimmed.to_string())
}

/// Resolve an external OIDC JWT from explicit config or ambient runtime sources.
///
/// Lookup order:
/// 1. `config.oidc_token`
/// 2. `config.oidc_token_file` (read fresh on every call)
/// 3. `TENSORLAKE_OIDC_TOKEN`
/// 4. `TENSORLAKE_OIDC_TOKEN_FILE`
/// 5. `VERCEL_OIDC_TOKEN`
/// 6. GitHub Actions (`ACTIONS_ID_TOKEN_REQUEST_URL` + `ACTIONS_ID_TOKEN_REQUEST_TOKEN`)
pub async fn resolve_external_oidc_jwt(config: &OidcAuthConfig) -> Result<String, SdkError> {
    if let Some(token) = config
        .oidc_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Ok(token.to_string());
    }

    if let Some(path) = &config.oidc_token_file {
        return read_oidc_token_file(path).await;
    }

    if let Some(token) = non_empty_env(ENV_OIDC_TOKEN) {
        return Ok(token);
    }

    if let Some(path) = non_empty_env(ENV_OIDC_TOKEN_FILE) {
        return read_oidc_token_file(std::path::Path::new(&path)).await;
    }

    if let Some(token) = non_empty_env(ENV_VERCEL_OIDC_TOKEN) {
        return Ok(token);
    }

    if let (Some(request_url), Some(request_token)) = (
        non_empty_env(ENV_ACTIONS_ID_TOKEN_URL),
        non_empty_env(ENV_ACTIONS_ID_TOKEN_TOKEN),
    ) {
        return fetch_github_actions_oidc_jwt(
            &request_url,
            &request_token,
            config.effective_audience(),
        )
        .await;
    }

    Err(SdkError::ClientError(
        "No OIDC token found. Provide an OIDC token, set TENSORLAKE_OIDC_TOKEN / TENSORLAKE_OIDC_TOKEN_FILE / VERCEL_OIDC_TOKEN, or run inside GitHub Actions with `id-token: write`.".to_string(),
    ))
}

async fn fetch_github_actions_oidc_jwt(
    request_url: &str,
    request_token: &str,
    audience: &str,
) -> Result<String, SdkError> {
    let mut parsed = validate_oidc_http_url(request_url, "ACTIONS_ID_TOKEN_REQUEST_URL")?;
    parsed.query_pairs_mut().append_pair("audience", audience);

    let client = http_transport::https_builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(EXCHANGE_TIMEOUT_SECS))
        .build()?;
    let resp = client
        .get(parsed)
        .bearer_auth(request_token)
        .header("Accept", "application/json; api-version=2.0")
        .send()
        .await?;

    let status = resp.status();
    if status.is_redirection() {
        return Err(SdkError::Authentication(format!(
            "GitHub Actions OIDC endpoint returned an unexpected redirect (HTTP {status})"
        )));
    }
    let body = resp.text().await?;
    if !status.is_success() {
        return Err(SdkError::Authentication(format!(
            "Failed to request GitHub Actions OIDC token (HTTP {status}): {}",
            truncate_error_body(&body)
        )));
    }
    let decoded: GithubActionsOidcResponse = serde_json::from_str(&body)?;
    if decoded.value.trim().is_empty() {
        return Err(SdkError::Authentication(
            "GitHub Actions OIDC endpoint returned an empty token".to_string(),
        ));
    }
    Ok(decoded.value)
}

/// Exchange an external OIDC JWT at Tensorlake's token-exchange endpoint for a
/// short-lived Tensorlake workload token (`tl_wt_*`).
pub async fn exchange_oidc_token(
    api_url: &str,
    request: &OidcTokenExchangeRequest,
) -> Result<OidcTokenExchangeResponse, SdkError> {
    if request.project_id.is_none() && request.policy_id.is_none() {
        return Err(SdkError::ClientError(
            "Either project_id or policy_id is required for OIDC token exchange".to_string(),
        ));
    }

    let endpoint = format!(
        "{}/platform/v1/auth/oidc/token",
        api_url.trim_end_matches('/')
    );
    let validated_endpoint = validate_oidc_http_url(&endpoint, "OIDC exchange API URL")?;
    let client = http_transport::https_builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(EXCHANGE_TIMEOUT_SECS))
        .user_agent(concat!("tensorlake-rust-sdk/", env!("CARGO_PKG_VERSION")))
        .build()?;

    let resp = client.post(validated_endpoint).json(request).send().await?;
    let status = resp.status();
    if status.is_redirection() {
        return Err(SdkError::Authentication(format!(
            "Tensorlake OIDC exchange endpoint returned an unexpected redirect (HTTP {status})"
        )));
    }
    let body = resp.text().await?;

    if status.is_success() {
        let decoded: OidcTokenExchangeResponse = serde_json::from_str(&body)?;
        return Ok(decoded);
    }

    let message = serde_json::from_str::<ApiErrorBody>(&body)
        .ok()
        .and_then(|e| e.message.or(e.error))
        .filter(|m| !m.trim().is_empty())
        .unwrap_or_else(|| truncate_error_body(&body));

    match status {
        StatusCode::UNAUTHORIZED => Err(SdkError::Authentication(message)),
        StatusCode::FORBIDDEN => Err(SdkError::Authorization(message)),
        _ => Err(SdkError::ServerError { status, message }),
    }
}

/// Resolve an external OIDC JWT according to `config` and exchange it for a
/// short-lived Tensorlake workload token (`tl_wt_*`).
pub async fn resolve_workload_token(
    api_url: &str,
    config: &OidcAuthConfig,
) -> Result<OidcTokenExchangeResponse, SdkError> {
    let external_jwt = resolve_external_oidc_jwt(config).await?;
    exchange_oidc_token(
        api_url,
        &OidcTokenExchangeRequest {
            token: external_jwt,
            project_id: config.project_id.clone(),
            policy_id: config.policy_id.clone(),
        },
    )
    .await
}

#[derive(Debug, Clone)]
struct CachedWorkloadToken {
    token: String,
    refresh_at: Instant,
}

/// Middleware that automatically exchanges an external OIDC JWT for a
/// short-lived Tensorlake workload token (`tl_wt_*`), caches it, and refreshes
/// it transparently before expiry.
#[derive(Clone)]
pub struct OidcAuthMiddleware {
    api_url: String,
    config: OidcAuthConfig,
    cache: Arc<Mutex<Option<CachedWorkloadToken>>>,
}

impl OidcAuthMiddleware {
    pub fn new(api_url: String, config: OidcAuthConfig) -> Self {
        Self {
            api_url,
            config,
            cache: Arc::new(Mutex::new(None)),
        }
    }

    /// Return a currently valid `tl_wt_*` token, exchanging and caching a fresh
    /// one if none is cached or the cached token is nearing expiry.
    pub async fn bearer_token(&self) -> Result<String, SdkError> {
        let mut guard = self.cache.lock().await;
        if let Some(entry) = guard.as_ref()
            && Instant::now() < entry.refresh_at
        {
            return Ok(entry.token.clone());
        }

        let exchanged = resolve_workload_token(&self.api_url, &self.config).await?;
        let ttl_secs = compute_refresh_delay_secs(&exchanged);
        let token = exchanged.token;
        *guard = Some(CachedWorkloadToken {
            token: token.clone(),
            refresh_at: Instant::now() + Duration::from_secs(ttl_secs),
        });
        Ok(token)
    }
}

fn compute_refresh_delay_secs(exchanged: &OidcTokenExchangeResponse) -> u64 {
    let raw_ttl = DateTime::parse_from_rfc3339(&exchanged.expires_at)
        .ok()
        .map(|dt| (dt.with_timezone(&Utc) - Utc::now()).num_seconds().max(0) as u64)
        .unwrap_or(exchanged.expires_in);
    let effective = raw_ttl.min(exchanged.expires_in);
    if effective > REFRESH_MARGIN_SECS {
        effective - REFRESH_MARGIN_SECS
    } else {
        effective / 2
    }
}

#[async_trait::async_trait]
impl Middleware for OidcAuthMiddleware {
    async fn handle(
        &self,
        mut req: Request,
        extensions: &mut http::Extensions,
        next: Next<'_>,
    ) -> reqwest_middleware::Result<Response> {
        let mut injected_token: Option<String> = None;
        if !req.headers().contains_key(AUTHORIZATION) {
            let token = self
                .bearer_token()
                .await
                .map_err(|e| reqwest_middleware::Error::Middleware(anyhow::Error::new(e)))?;
            let value = HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|e| reqwest_middleware::Error::Middleware(anyhow::Error::new(e)))?;
            req.headers_mut().insert(AUTHORIZATION, value);
            injected_token = Some(token);
        }
        let resp = next.run(req, extensions).await?;
        if resp.status() == StatusCode::UNAUTHORIZED
            && let Some(used_token) = injected_token
        {
            let mut guard = self.cache.lock().await;
            if guard
                .as_ref()
                .is_some_and(|entry| entry.token == used_token)
            {
                *guard = None;
            }
        }
        Ok(resp)
    }
}

/// Resolve the Platform API base URL that serves `POST /platform/v1/auth/oidc/token`.
///
/// Precedence:
/// 1. `config.api_url` (explicit)
/// 2. `explicit_api_url` (e.g. `ClientBuilder::oidc_api_url`)
/// 3. `TENSORLAKE_API_URL` environment variable
/// 4. Derived from `client_base_url`: maps `sandbox.<domain>` and
///    `*.sandbox.<domain>` hosts back to `api.<domain>`, leaving API/local
///    hosts unchanged.
pub(crate) fn resolve_oidc_exchange_api_url(
    config: &OidcAuthConfig,
    explicit_api_url: Option<&str>,
    client_base_url: &str,
) -> String {
    if let Some(url) = config
        .api_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return url.trim_end_matches('/').to_string();
    }
    if let Some(url) = explicit_api_url.map(str::trim).filter(|s| !s.is_empty()) {
        return url.trim_end_matches('/').to_string();
    }
    if let Some(url) = non_empty_env("TENSORLAKE_API_URL") {
        return url.trim_end_matches('/').to_string();
    }
    if let Ok(mut parsed) = url::Url::parse(client_base_url)
        && let Some(host) = parsed.host_str().map(str::to_string)
    {
        if let Some(rest) = host.strip_prefix("sandbox.") {
            let api_host = format!("api.{rest}");
            if parsed.set_host(Some(&api_host)).is_ok() {
                return parsed.to_string().trim_end_matches('/').to_string();
            }
        } else if let Some((_, rest)) = host.split_once(".sandbox.") {
            let api_host = format!("api.{rest}");
            if parsed.set_host(Some(&api_host)).is_ok() {
                return parsed.to_string().trim_end_matches('/').to_string();
            }
        }
    }
    client_base_url.trim_end_matches('/').to_string()
}

/// True when `url` targets a local development server where ambient cloud OIDC
/// credentials should not be auto-attached.
pub(crate) fn is_localhost_url(url: &str) -> bool {
    url::Url::parse(url)
        .ok()
        .and_then(|u| u.host_str().map(str::to_string))
        .is_some_and(|h| matches!(h.as_str(), "localhost" | "127.0.0.1" | "::1" | "[::1]"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::{BodyExt, Full};
    use hyper::body::Bytes;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    async fn spawn_mock_oidc_server(
        exchange_calls: Arc<AtomicUsize>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let exchange_calls = exchange_calls.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                        let exchange_calls = exchange_calls.clone();
                        async move {
                            let path = req.uri().path().to_string();
                            let auth = req
                                .headers()
                                .get("authorization")
                                .and_then(|v| v.to_str().ok())
                                .map(str::to_string);
                            let body_bytes = req.into_body().collect().await.unwrap().to_bytes();

                            if path == "/platform/v1/auth/oidc/token" {
                                let count = exchange_calls.fetch_add(1, Ordering::SeqCst) + 1;
                                let parsed: OidcTokenExchangeRequest =
                                    serde_json::from_slice(&body_bytes).unwrap();
                                if parsed.token == "bad-jwt" {
                                    let resp = hyper::Response::builder()
                                        .status(401)
                                        .header("content-type", "application/json")
                                        .body(Full::new(Bytes::from(
                                            r#"{"code":"TL_UNAUTHORIZED","message":"OIDC token verification failed"}"#,
                                        )))
                                        .unwrap();
                                    return Ok::<_, hyper::Error>(resp);
                                }
                                let expires_at =
                                    (Utc::now() + chrono::Duration::seconds(900)).to_rfc3339();
                                let payload = OidcTokenExchangeResponse {
                                    token: format!("tl_wt_mock_{count}"),
                                    token_type: "Bearer".to_string(),
                                    expires_at,
                                    expires_in: 900,
                                    organization_id: "org_test123".to_string(),
                                    project_id: parsed
                                        .project_id
                                        .unwrap_or_else(|| "project_test123".to_string()),
                                    policy_id: parsed
                                        .policy_id
                                        .unwrap_or_else(|| "oidc_pol_test123".to_string()),
                                    scope: "member".to_string(),
                                };
                                let resp = hyper::Response::builder()
                                    .status(200)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from(
                                        serde_json::to_vec(&payload).unwrap(),
                                    )))
                                    .unwrap();
                                return Ok(resp);
                            }

                            let resp = hyper::Response::builder()
                                .status(200)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from(
                                    serde_json::json!({ "authorization": auth }).to_string(),
                                )))
                                .unwrap();
                            Ok(resp)
                        }
                    });
                    let _ = http1::Builder::new().serve_connection(io, svc).await;
                });
            }
        });
        (format!("http://{addr}"), handle)
    }

    #[tokio::test]
    async fn exchanges_oidc_token_and_caches_in_middleware() {
        let calls = Arc::new(AtomicUsize::new(0));
        let (base_url, server) = spawn_mock_oidc_server(calls.clone()).await;

        let resp = exchange_oidc_token(
            &base_url,
            &OidcTokenExchangeRequest {
                token: "valid-jwt".to_string(),
                project_id: Some("project_abc".to_string()),
                policy_id: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(resp.token, "tl_wt_mock_1");
        assert_eq!(resp.organization_id, "org_test123");
        assert_eq!(resp.project_id, "project_abc");

        let err = exchange_oidc_token(
            &base_url,
            &OidcTokenExchangeRequest {
                token: "bad-jwt".to_string(),
                project_id: Some("project_abc".to_string()),
                policy_id: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err, SdkError::Authentication(_)));

        // Middleware caches across requests and attaches Bearer tl_wt_*
        let mw = OidcAuthMiddleware::new(
            base_url.clone(),
            OidcAuthConfig {
                oidc_token: Some("valid-jwt".to_string()),
                project_id: Some("project_abc".to_string()),
                ..Default::default()
            },
        );
        let t1 = mw.bearer_token().await.unwrap();
        let t2 = mw.bearer_token().await.unwrap();
        assert_eq!(t1, "tl_wt_mock_3");
        assert_eq!(t2, "tl_wt_mock_3");
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        server.abort();
    }

    #[tokio::test]
    async fn reads_oidc_token_from_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sa-token");
        std::fs::write(&path, "  jwt.from.file\n").unwrap();

        let jwt = resolve_external_oidc_jwt(&OidcAuthConfig {
            oidc_token_file: Some(path),
            project_id: Some("project_abc".to_string()),
            ..Default::default()
        })
        .await
        .unwrap();
        assert_eq!(jwt, "jwt.from.file");

        // Reject oversized token files (> 64 KB)
        let big_path = dir.path().join("big-token");
        std::fs::write(
            &big_path,
            vec![b'a'; (MAX_OIDC_TOKEN_FILE_BYTES + 1) as usize],
        )
        .unwrap();
        let big_err = resolve_external_oidc_jwt(&OidcAuthConfig {
            oidc_token_file: Some(big_path),
            project_id: Some("project_abc".to_string()),
            ..Default::default()
        })
        .await
        .unwrap_err();
        assert!(matches!(big_err, SdkError::ClientError(_)));
    }

    #[tokio::test]
    async fn rejects_remote_http_and_redirects_on_oidc_exchange() {
        let http_err = exchange_oidc_token(
            "http://api.example.com",
            &OidcTokenExchangeRequest {
                token: "valid-jwt".to_string(),
                project_id: Some("project_abc".to_string()),
                policy_id: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(http_err, SdkError::ClientError(_)));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            let _ = tokio::io::AsyncReadExt::read(&mut socket, &mut buf).await;
            let resp = "HTTP/1.1 307 Temporary Redirect\r\nLocation: https://evil.example/steal\r\nContent-Length: 0\r\n\r\n";
            let _ = tokio::io::AsyncWriteExt::write_all(&mut socket, resp.as_bytes()).await;
        });

        let redirect_err = exchange_oidc_token(
            &format!("http://127.0.0.1:{}", addr.port()),
            &OidcTokenExchangeRequest {
                token: "valid-jwt".to_string(),
                project_id: Some("project_abc".to_string()),
                policy_id: None,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(redirect_err, SdkError::Authentication(_)));
        server.abort();
    }

    #[test]
    fn resolves_oidc_exchange_api_url_from_sandbox_and_proxy_hosts() {
        let empty = OidcAuthConfig::default();
        assert_eq!(
            resolve_oidc_exchange_api_url(&empty, None, "https://sandbox.tensorlake.ai"),
            "https://api.tensorlake.ai"
        );
        assert_eq!(
            resolve_oidc_exchange_api_url(&empty, None, "https://sbx_123.sandbox.tensorlake.dev"),
            "https://api.tensorlake.dev"
        );
        assert_eq!(
            resolve_oidc_exchange_api_url(&empty, None, "https://api.tensorlake.ai/"),
            "https://api.tensorlake.ai"
        );
        assert_eq!(
            resolve_oidc_exchange_api_url(
                &empty,
                Some("https://api.custom.example/"),
                "https://byoc.custom.example"
            ),
            "https://api.custom.example"
        );
        assert_eq!(
            resolve_oidc_exchange_api_url(
                &OidcAuthConfig {
                    api_url: Some("https://explicit.example".to_string()),
                    ..Default::default()
                },
                Some("https://api.custom.example"),
                "https://sandbox.tensorlake.ai"
            ),
            "https://explicit.example"
        );
    }
}
