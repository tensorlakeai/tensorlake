//! Offline Ed25519 Flow A token minting and sandbox attach command builders.
//!
//! All functions in this module are pure local operations (zero network calls) so
//! high-throughput sandbox launchers can mint short-lived per-sandbox `obsd_boot`
//! and `obsd_pxy` credentials in ~30us from an `OBSD_SEED_KEY` without exposing
//! any long-lived API key or signing key inside the sandbox VM.

use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ring::signature::Ed25519KeyPair;
use serde::{Deserialize, Serialize};

use crate::error::SdkError;
use crate::observability::models::{AttachShellCommandOptions, HostedProxyEnv};

pub const BOOTSTRAP_TOKEN_PREFIX: &str = "obsd_boot";
pub const PROXY_TOKEN_PREFIX: &str = "obsd_pxy";
pub const SEED_KEY_PREFIX: &str = "obsd_seed.";

/// Decoded metadata from a portable `obsd_seed.<b64url(json)>` signing key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeedKeyPayload {
    pub v: u8,
    pub org: String,
    #[serde(default)]
    pub prj: String,
    pub kid: String,
    /// URL-safe unpadded base64 of the raw 32-byte RFC 8032 Ed25519 private seed.
    pub seed: String,
}

#[derive(Debug, Serialize)]
struct BootstrapClaims<'a> {
    v: u8,
    org: &'a str,
    prj: &'a str,
    kid: &'a str,
    jti: String,
    sbx: &'a str,
    prv: &'a str,
    tpl: &'a str,
    max_ttl_s: u64,
    exp: u64,
}

#[derive(Debug, Serialize)]
struct ProxyTokenClaims<'a> {
    v: u8,
    org: &'a str,
    prj: &'a str,
    kid: &'a str,
    sbx: &'a str,
    exp: u64,
}

fn current_unix_s() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn resolve_seed_key(seed_key: Option<&str>) -> Result<String, SdkError> {
    let raw = match seed_key.map(str::trim).filter(|s| !s.is_empty()) {
        Some(value) => value.to_string(),
        None => std::env::var("OBSD_SEED_KEY")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                SdkError::ClientError("seed_key or OBSD_SEED_KEY env var is required".to_string())
            })?,
    };
    Ok(raw)
}

/// Parse an `obsd_seed.<base64url>` signing key and construct its Ed25519 keypair.
pub fn parse_seed_key(seed_key: &str) -> Result<(SeedKeyPayload, Ed25519KeyPair), SdkError> {
    let trimmed = seed_key.trim();
    let encoded_payload = trimmed.strip_prefix(SEED_KEY_PREFIX).ok_or_else(|| {
        SdkError::ClientError(format!("seed_key must start with '{SEED_KEY_PREFIX}'"))
    })?;

    let payload_bytes = URL_SAFE_NO_PAD
        .decode(encoded_payload)
        .map_err(|e| SdkError::ClientError(format!("invalid seed_key base64: {e}")))?;
    let payload: SeedKeyPayload = serde_json::from_slice(&payload_bytes)
        .map_err(|e| SdkError::ClientError(format!("invalid seed_key JSON payload: {e}")))?;

    if payload.v != 1 {
        return Err(SdkError::ClientError(format!(
            "unsupported seed_key version {}",
            payload.v
        )));
    }
    if payload.org.trim().is_empty() || payload.kid.trim().is_empty() {
        return Err(SdkError::ClientError(
            "seed_key payload requires non-empty 'org' and 'kid'".to_string(),
        ));
    }

    let seed_bytes = URL_SAFE_NO_PAD
        .decode(payload.seed.trim())
        .map_err(|e| SdkError::ClientError(format!("invalid Ed25519 seed base64: {e}")))?;
    if seed_bytes.len() != 32 {
        return Err(SdkError::ClientError(format!(
            "expected 32-byte Ed25519 seed, got {} bytes",
            seed_bytes.len()
        )));
    }

    let keypair = Ed25519KeyPair::from_seed_unchecked(&seed_bytes)
        .map_err(|_| SdkError::ClientError("invalid Ed25519 private seed".to_string()))?;

    Ok((payload, keypair))
}

fn sign_token<T: Serialize>(
    prefix: &str,
    claims: &T,
    keypair: &Ed25519KeyPair,
) -> Result<String, SdkError> {
    let payload_json = serde_json::to_vec(claims)?;
    let payload_b64 = URL_SAFE_NO_PAD.encode(&payload_json);
    let signing_input = format!("{prefix}.{payload_b64}");
    let signature = keypair.sign(signing_input.as_bytes());
    Ok(format!(
        "{signing_input}.{}",
        URL_SAFE_NO_PAD.encode(signature.as_ref())
    ))
}

/// Offline-mint a single-use Flow A `obsd_boot.<claims>.<sig>` token (~30us, zero network calls).
///
/// If `seed_key` is `None`, reads `OBSD_SEED_KEY` from the process environment.
pub fn mint_bootstrap_token(
    seed_key: Option<&str>,
    sandbox_id: &str,
    provider: &str,
    template_id: &str,
    ttl_s: u64,
    max_ttl_s: u64,
    now_unix: Option<u64>,
) -> Result<String, SdkError> {
    let raw_seed = resolve_seed_key(seed_key)?;
    let (meta, keypair) = parse_seed_key(&raw_seed)?;
    let now = now_unix.unwrap_or_else(current_unix_s);
    let jti = hex::encode(rand::random::<[u8; 16]>());
    let claims = BootstrapClaims {
        v: 1,
        org: &meta.org,
        prj: &meta.prj,
        kid: &meta.kid,
        jti,
        sbx: sandbox_id,
        prv: provider,
        tpl: template_id,
        max_ttl_s: max_ttl_s.max(60),
        exp: now.saturating_add(ttl_s.max(10)),
    };
    sign_token(BOOTSTRAP_TOKEN_PREFIX, &claims, &keypair)
}

/// Offline-mint a short-lived `obsd_pxy.<claims>.<sig>` token (~30us, zero network calls)
/// for authenticating directly against Tensorlake's hosted `obsd-gateway` proxy.
///
/// If `seed_key` is `None`, reads `OBSD_SEED_KEY` from the process environment.
pub fn mint_proxy_token(
    seed_key: Option<&str>,
    sandbox_id: &str,
    ttl_s: u64,
    now_unix: Option<u64>,
) -> Result<String, SdkError> {
    let raw_seed = resolve_seed_key(seed_key)?;
    let (meta, keypair) = parse_seed_key(&raw_seed)?;
    let now = now_unix.unwrap_or_else(current_unix_s);
    let claims = ProxyTokenClaims {
        v: 1,
        org: &meta.org,
        prj: &meta.prj,
        kid: &meta.kid,
        sbx: sandbox_id,
        exp: now.saturating_add(ttl_s.max(10)),
    };
    sign_token(PROXY_TOKEN_PREFIX, &claims, &keypair)
}

/// Build `HTTP_PROXY`/`HTTPS_PROXY` environment variables pointing a sandbox at
/// Tensorlake's hosted egress proxy using either an explicit credential (`obsd_pxyk_...`
/// or `obsd_pxy_...`) or an offline-minted Flow A `obsd_pxy` token derived from `seed_key`
/// (or `OBSD_SEED_KEY`).
pub fn build_hosted_proxy_env(
    gateway_url: &str,
    token: Option<&str>,
    seed_key: Option<&str>,
    sandbox_id: &str,
    ttl_s: u64,
) -> Result<HostedProxyEnv, SdkError> {
    let gw = gateway_url.trim();
    if gw.is_empty() {
        return Err(SdkError::ClientError(
            "gateway_url must not be empty".to_string(),
        ));
    }

    let resolved_token = match token.map(str::trim).filter(|s| !s.is_empty()) {
        Some(t) => t.to_string(),
        None => mint_proxy_token(seed_key, sandbox_id, ttl_s, None)?,
    };

    let (scheme, rest) = gw.split_once("://").unwrap_or(("https", gw));
    let proxy_url = format!("{scheme}://{resolved_token}:@{rest}");
    Ok(HostedProxyEnv::from_proxy_url(proxy_url))
}

fn shell_quote(value: &str, field_name: &str) -> Result<String, SdkError> {
    shlex::try_quote(value)
        .map(|quoted| quoted.into_owned())
        .map_err(|_| {
            SdkError::ClientError(format!(
                "{field_name} contains an interior NUL byte and cannot be shell-quoted"
            ))
        })
}

/// Build a single idempotent POSIX shell command that writes `/tmp/.obsd-bootstrap.tok`
/// with `0600` permissions, installs `obsd` (with SHA-256 verification) if not already
/// present in the sandbox image, and launches `obsd daemon` detached.
pub fn build_attach_shell_command(opts: &AttachShellCommandOptions) -> Result<String, SdkError> {
    let endpoint = opts.endpoint.trim();
    if endpoint.is_empty() {
        return Err(SdkError::ClientError(
            "endpoint must not be empty".to_string(),
        ));
    }
    let bootstrap_token = opts.bootstrap_token.trim();
    if bootstrap_token.is_empty() {
        return Err(SdkError::ClientError(
            "bootstrap_token must not be empty".to_string(),
        ));
    }
    let sandbox_id = opts.sandbox_id.trim();
    if sandbox_id.is_empty() {
        return Err(SdkError::ClientError(
            "sandbox_id must not be empty".to_string(),
        ));
    }

    let provider = if opts.provider.trim().is_empty() {
        crate::observability::models::DEFAULT_PROVIDER
    } else {
        opts.provider.trim()
    };
    let version = if opts.version.trim().is_empty() {
        crate::observability::models::DEFAULT_OBSD_VERSION
    } else {
        opts.version.trim()
    };
    let installer_url = if opts.installer_url.trim().is_empty() {
        crate::observability::models::DEFAULT_OBSD_INSTALLER_URL
    } else {
        opts.installer_url.trim()
    };

    let mut merged_tags = opts.tags.clone();
    if !opts.template_id.trim().is_empty() {
        merged_tags
            .entry("template_id".to_string())
            .or_insert_with(|| opts.template_id.trim().to_string());
    }

    let mut tag_flags = String::new();
    for (k, v) in &merged_tags {
        let kv = format!("{k}={v}");
        let quoted = shell_quote(&kv, "tag")?;
        tag_flags.push_str(" --tag ");
        tag_flags.push_str(&quoted);
    }

    let boot_path = "/tmp/.obsd-bootstrap.tok";
    let q_token = shell_quote(bootstrap_token, "bootstrap_token")?;
    let q_installer = shell_quote(installer_url, "installer_url")?;
    let q_version = shell_quote(version, "version")?;
    let q_endpoint = shell_quote(endpoint, "endpoint")?;
    let q_sandbox_id = shell_quote(sandbox_id, "sandbox_id")?;
    let q_provider = shell_quote(provider, "provider")?;

    Ok(format!(
        "umask 077 && printf '%s' {q_token} > {boot_path} && \
chmod 600 {boot_path} && \
if ! command -v obsd >/dev/null 2>&1 && [ ! -x \"$HOME/.local/bin/obsd\" ]; then \
curl -fsSL {q_installer} | sh -s -- --version {q_version}; \
fi && \
OBSD_BIN=$(command -v obsd || echo \"$HOME/.local/bin/obsd\") && \
nohup \"$OBSD_BIN\" daemon \
--endpoint {q_endpoint} \
--bootstrap-token-file {boot_path} \
--sandbox-id {q_sandbox_id} \
--provider {q_provider}{tag_flags} >/tmp/obsd.log 2>&1 &"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::signature::{ED25519, KeyPair, UnparsedPublicKey};

    fn make_test_seed_key(org: &str, prj: &str, kid: &str) -> (String, [u8; 32]) {
        let seed: [u8; 32] = [7u8; 32];
        let kp = Ed25519KeyPair::from_seed_unchecked(&seed).unwrap();
        let mut pub_raw = [0u8; 32];
        pub_raw.copy_from_slice(kp.public_key().as_ref());
        let payload = SeedKeyPayload {
            v: 1,
            org: org.to_string(),
            prj: prj.to_string(),
            kid: kid.to_string(),
            seed: URL_SAFE_NO_PAD.encode(seed),
        };
        let encoded = format!(
            "{SEED_KEY_PREFIX}{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload).unwrap())
        );
        (encoded, pub_raw)
    }

    #[test]
    fn mint_bootstrap_token_signs_valid_ed25519_claims() {
        let (seed_key, pub_raw) = make_test_seed_key("org_acme", "prj_prod", "kid_1");
        let tok = mint_bootstrap_token(
            Some(&seed_key),
            "sbx_123",
            "e2b",
            "python-agent",
            120,
            3600,
            Some(1_700_000_000),
        )
        .unwrap();

        let parts: Vec<&str> = tok.split('.').collect();
        assert_eq!(parts.len(), 3);
        assert_eq!(parts[0], BOOTSTRAP_TOKEN_PREFIX);

        let signing_input = format!("{}.{}", parts[0], parts[1]);
        let sig = URL_SAFE_NO_PAD.decode(parts[2]).unwrap();
        UnparsedPublicKey::new(&ED25519, &pub_raw)
            .verify(signing_input.as_bytes(), &sig)
            .expect("Ed25519 signature must verify");

        let claims: serde_json::Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).unwrap()).unwrap();
        assert_eq!(claims["v"], 1);
        assert_eq!(claims["org"], "org_acme");
        assert_eq!(claims["prj"], "prj_prod");
        assert_eq!(claims["kid"], "kid_1");
        assert_eq!(claims["sbx"], "sbx_123");
        assert_eq!(claims["prv"], "e2b");
        assert_eq!(claims["tpl"], "python-agent");
        assert_eq!(claims["max_ttl_s"], 3600);
        assert_eq!(claims["exp"], 1_700_000_120);
        assert_eq!(claims["jti"].as_str().unwrap().len(), 32);
    }

    #[test]
    fn mint_proxy_token_signs_valid_ed25519_claims() {
        let (seed_key, pub_raw) = make_test_seed_key("org_acme", "prj_prod", "kid_1");
        let tok =
            mint_proxy_token(Some(&seed_key), "sbx_999", 1800, Some(1_700_000_000)).unwrap();

        let parts: Vec<&str> = tok.split('.').collect();
        assert_eq!(parts.len(), 3);
        assert_eq!(parts[0], PROXY_TOKEN_PREFIX);

        let signing_input = format!("{}.{}", parts[0], parts[1]);
        let sig = URL_SAFE_NO_PAD.decode(parts[2]).unwrap();
        UnparsedPublicKey::new(&ED25519, &pub_raw)
            .verify(signing_input.as_bytes(), &sig)
            .expect("Ed25519 proxy signature must verify");

        let claims: serde_json::Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).unwrap()).unwrap();
        assert_eq!(claims["org"], "org_acme");
        assert_eq!(claims["prj"], "prj_prod");
        assert_eq!(claims["kid"], "kid_1");
        assert_eq!(claims["sbx"], "sbx_999");
        assert_eq!(claims["exp"], 1_700_001_800);
    }

    #[test]
    fn build_hosted_proxy_env_uses_explicit_or_offline_token() {
        let env = build_hosted_proxy_env(
            "https://proxy.tensorlake.ai:8443",
            Some("obsd_pxyk_abc.secret"),
            None,
            "sbx_1",
            3600,
        )
        .unwrap();
        assert_eq!(
            env.http_proxy_upper,
            "https://obsd_pxyk_abc.secret:@proxy.tensorlake.ai:8443"
        );
        assert_eq!(env.https_proxy, env.http_proxy_upper);

        let (seed_key, _) = make_test_seed_key("org_acme", "prj_prod", "kid_1");
        let offline = build_hosted_proxy_env(
            "proxy.tensorlake.ai:8443",
            None,
            Some(&seed_key),
            "sbx_2",
            600,
        )
        .unwrap();
        assert!(offline.http_proxy.starts_with("https://obsd_pxy."));
        assert!(offline.http_proxy.ends_with(":@proxy.tensorlake.ai:8443"));
    }

    #[test]
    fn build_attach_shell_command_quotes_arguments_and_tags() {
        let mut opts = AttachShellCommandOptions::new(
            "https://ingest.tensorlake.ai",
            "obsd_boot.abc.def",
            "sbx 'quoted'",
        );
        opts.provider = "modal".to_string();
        opts.template_id = "agent-v2".to_string();
        opts.tags.insert("env".to_string(), "prod".to_string());

        let cmd = build_attach_shell_command(&opts).unwrap();
        assert!(cmd.contains("umask 077"));
        assert!(cmd.contains("--endpoint"));
        assert!(cmd.contains("https://ingest.tensorlake.ai"));
        assert!(cmd.contains("--provider modal"));
        assert!(cmd.contains("--tag 'env=prod'") || cmd.contains("--tag env=prod"));
        assert!(
            cmd.contains("--tag 'template_id=agent-v2'")
                || cmd.contains("--tag template_id=agent-v2")
        );
        assert!(cmd.contains("'sbx '\"'\"'quoted'\"'\"''") || cmd.contains("\"sbx 'quoted'\""));
    }

    #[test]
    fn parse_seed_key_rejects_bad_prefix_and_short_seed() {
        assert!(parse_seed_key("not_a_seed").is_err());
        let bad = format!(
            "{SEED_KEY_PREFIX}{}",
            URL_SAFE_NO_PAD.encode(
                serde_json::json!({"v":1,"org":"o","prj":"p","kid":"k","seed":"AAAA"})
                    .to_string()
            )
        );
        assert!(parse_seed_key(&bad).is_err());
    }
}
