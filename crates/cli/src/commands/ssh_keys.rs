use comfy_table::Cell;
use reqwest::Method;
use serde::{Deserialize, Serialize};
use tensorlake::error::SdkError;
use tensorlake::{Client, ClientBuilder};

use std::path::Path;

use crate::auth::context::CliContext;
use crate::commands::ssh_key_file::{
    SshDirLock, default_identity, generate_ed25519, path_exists, read_public_key as read_key_file,
};
use crate::error::{CliError, Result, remote_message};
use crate::output::table::new_table;

const BASE_PATH: &str = "/platform/v1/users/me/ssh-keys";

#[derive(Debug, Clone, Deserialize)]
struct ApiSshKey {
    id: String,
    name: String,
    #[serde(rename = "keyType")]
    key_type: String,
    fingerprint: String,
    #[serde(rename = "createdAt")]
    created_at: String,
    #[serde(rename = "lastUsedAt")]
    last_used_at: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct ListResponse {
    items: Vec<ApiSshKey>,
}

#[derive(Debug, Clone, Serialize)]
struct CreateRequest<'a> {
    name: &'a str,
    #[serde(rename = "publicKey")]
    public_key: &'a str,
}

pub async fn list(ctx: &CliContext) -> Result<()> {
    let client = http_client(ctx)?;
    let request = client
        .build_get_json_request(BASE_PATH, None)
        .map_err(map_sdk_error)?;
    let traced = client
        .execute_json::<ListResponse>(request)
        .await
        .map_err(map_sdk_error)?;
    let keys = traced.into_inner().items;

    if keys.is_empty() {
        println!("no ssh keys registered");
        return Ok(());
    }

    let mut table = new_table(&["ID", "Name", "Type", "Fingerprint", "Created", "Last Used"]);
    for key in &keys {
        table.add_row(vec![
            Cell::new(&key.id),
            Cell::new(&key.name),
            Cell::new(&key.key_type),
            Cell::new(&key.fingerprint),
            Cell::new(&key.created_at),
            Cell::new(key.last_used_at.as_deref().unwrap_or("-")),
        ]);
    }
    println!("{table}");

    let count = keys.len();
    if count == 1 {
        println!("1 ssh key");
    } else {
        println!("{count} ssh keys");
    }
    Ok(())
}

/// Add a key. `public_key_arg` is interpreted as a file path first; if the
/// path doesn't exist, the argument is treated as the literal key body. This
/// lets `tl ssh-keys add ~/.ssh/id_ed25519.pub` and
/// `tl ssh-keys add "ssh-ed25519 AAAA..."` both work.
pub async fn add(ctx: &CliContext, name: &str, public_key_arg: &str) -> Result<()> {
    let public_key = read_public_key(public_key_arg)?;
    let trimmed_name = name.trim();
    if trimmed_name.is_empty() {
        return Err(CliError::usage("name must not be empty"));
    }

    let client = http_client(ctx)?;
    let body = CreateRequest {
        name: trimmed_name,
        public_key: public_key.trim(),
    };
    let request = client
        .build_post_json_request(Method::POST, BASE_PATH, &body)
        .map_err(map_sdk_error)?;
    let traced = client
        .execute_json::<ApiSshKey>(request)
        .await
        .map_err(map_create_sdk_error)?;
    let created = traced.into_inner();
    println!("registered {}", created.id);
    println!("  name        {}", created.name);
    println!("  type        {}", created.key_type);
    println!("  fingerprint {}", created.fingerprint);
    Ok(())
}

/// Create the default key, or read the key at `identity`, and register its public key.
///
/// Only the `.pub` file is read and only `<type> <base64>` and the name are sent. A key
/// whose fingerprint is already registered is reported and left as it is. The fingerprint
/// the server stores must equal the local one.
pub async fn setup(
    ctx: &CliContext,
    identity: Option<&Path>,
    name: Option<&str>,
    force: bool,
) -> Result<()> {
    let key = match identity {
        Some(path) => read_key_file(path)?,
        None => {
            let path = default_identity();
            let _lock = SshDirLock::acquire()?;
            if force || !path_exists(&path) {
                generate_ed25519(&path, force, "tensorlake")?;
                println!("created {}", path.display());
            } else {
                println!("using the existing key {}", path.display());
            }
            read_key_file(&path)?
        }
    };
    let fingerprint = key.fingerprint();

    let client = http_client(ctx)?;
    let request = client
        .build_get_json_request(BASE_PATH, None)
        .map_err(map_sdk_error)?;
    let listing = client
        .execute_json::<ListResponse>(request)
        .await
        .map_err(map_sdk_error)?
        .into_inner()
        .items;
    if let Some(existing) = listing
        .iter()
        .find(|k| same_fingerprint(&k.fingerprint, &fingerprint))
    {
        println!("already registered as {} ({})", existing.id, existing.name);
        println!("  fingerprint {fingerprint}");
        return Ok(());
    }

    let name = match name.map(str::trim) {
        Some("") => return Err(CliError::usage("name must not be empty")),
        Some(name) => name.to_string(),
        None => default_key_name(),
    };
    let public_key = key.openssh_line();
    let body = CreateRequest {
        name: &name,
        public_key: &public_key,
    };
    let request = client
        .build_post_json_request(Method::POST, BASE_PATH, &body)
        .map_err(map_sdk_error)?;
    let created = client
        .execute_json::<ApiSshKey>(request)
        .await
        .map_err(map_create_sdk_error)?
        .into_inner();
    if !same_fingerprint(&created.fingerprint, &fingerprint) {
        return Err(CliError::Other(anyhow::anyhow!(
            "the server stored fingerprint {} for key {}, but the local key is {fingerprint}; \
             remove it with `tl sbx ssh keys rm {}`",
            created.fingerprint,
            created.id,
            created.id
        )));
    }
    println!("registered {}", created.id);
    println!("  name        {}", created.name);
    println!("  type        {}", created.key_type);
    println!("  fingerprint {}", created.fingerprint);
    Ok(())
}

/// `<host name>-<YYYY-MM-DD>`.
fn default_key_name() -> String {
    let host = gethostname::gethostname().to_string_lossy().into_owned();
    let host = host.split('.').next().unwrap_or_default();
    let host = if host.is_empty() { "tl" } else { host };
    format!("{host}-{}", chrono::Local::now().format("%Y-%m-%d"))
}

/// Fingerprints compare with or without the `SHA256:` prefix.
fn same_fingerprint(a: &str, b: &str) -> bool {
    let strip = |value: &str| value.trim().trim_start_matches("SHA256:").to_string();
    strip(a) == strip(b)
}

pub async fn remove(ctx: &CliContext, key_ids: &[String]) -> Result<()> {
    if key_ids.is_empty() {
        return Err(CliError::usage("at least one key id is required"));
    }
    let client = http_client(ctx)?;

    // Resolve "name or id" inputs to ids. We list once then look each up.
    let request = client
        .build_get_json_request(BASE_PATH, None)
        .map_err(map_sdk_error)?;
    let listing = client
        .execute_json::<ListResponse>(request)
        .await
        .map_err(map_sdk_error)?
        .into_inner()
        .items;

    let mut removed = 0_usize;
    for raw in key_ids {
        let resolved = resolve_key_id(raw, &listing)
            .ok_or_else(|| CliError::usage(format!("no ssh key matches \"{raw}\"")))?;
        let path = format!("{BASE_PATH}/{resolved}");
        let request = client
            .request(Method::DELETE, &path)
            .build()
            .map_err(SdkError::from)
            .map_err(map_sdk_error)?;
        client.execute(request).await.map_err(map_sdk_error)?;
        removed += 1;
    }
    if removed == 1 {
        println!("removed 1 ssh key");
    } else {
        println!("removed {removed} ssh keys");
    }
    Ok(())
}

fn resolve_key_id(input: &str, listing: &[ApiSshKey]) -> Option<String> {
    // 1) Exact id match (the `ssh_key_<nanoid>` form returned by the API).
    if listing.iter().any(|k| k.id == input) {
        return Some(input.to_string());
    }
    // 2) Exact name match, then a `SHA256:` fingerprint. Each must match one key.
    let matches: Vec<&ApiSshKey> = listing.iter().filter(|k| k.name == input).collect();
    if let [single] = matches.as_slice() {
        return Some(single.id.clone());
    }
    if !matches.is_empty() || !input.starts_with("SHA256:") {
        return None;
    }
    let matches: Vec<&ApiSshKey> = listing
        .iter()
        .filter(|k| same_fingerprint(&k.fingerprint, input))
        .collect();
    match matches.as_slice() {
        [single] => Some(single.id.clone()),
        _ => None, // 0 or >1 — ambiguous
    }
}

fn read_public_key(arg: &str) -> Result<String> {
    let path = std::path::Path::new(arg);
    if path.is_file() {
        std::fs::read_to_string(path)
            .map_err(|e| CliError::usage(format!("failed to read {}: {e}", path.display())))
    } else {
        Ok(arg.to_string())
    }
}

fn http_client(ctx: &CliContext) -> Result<Client> {
    let token = ctx.bearer_token()?;
    let mut builder = ClientBuilder::new(&ctx.api_url).bearer_token(&token);
    let use_scope_headers = ctx.personal_access_token.is_some() && ctx.api_key.is_none();
    if use_scope_headers
        && let (Some(org), Some(proj)) =
            (ctx.effective_organization_id(), ctx.effective_project_id())
    {
        builder = builder.scope(&org, &proj);
    }
    builder.build().map_err(Into::into)
}

fn map_sdk_error(error: SdkError) -> CliError {
    match error {
        SdkError::Authentication(_) => CliError::auth("authentication failed; run 'tl login'"),
        SdkError::Authorization(_) => {
            CliError::auth("permission denied; run 'tl login' or check your account permissions")
        }
        SdkError::ServerError { status, message } => {
            let code = status.as_u16();
            if (400..500).contains(&code) {
                CliError::usage(format!(
                    "ssh-keys request rejected ({code}): {}",
                    remote_message(&message)
                ))
            } else {
                CliError::Other(anyhow::anyhow!(
                    "platform server error ({code}) on ssh-keys request"
                ))
            }
        }
        other => CliError::from(other),
    }
}

fn map_create_sdk_error(error: SdkError) -> CliError {
    if let SdkError::ServerError { status, message } = &error
        && status.as_u16() == 409
    {
        return CliError::usage(format!(
            "this ssh key is already registered: {}",
            remote_message(message)
        ));
    }
    map_sdk_error(error)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk(id: &str, name: &str) -> ApiSshKey {
        ApiSshKey {
            id: id.into(),
            name: name.into(),
            key_type: "ssh-ed25519".into(),
            fingerprint: "SHA256:fake".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
            last_used_at: None,
        }
    }

    #[test]
    fn resolve_id_matches_exact_id_first() {
        let listing = vec![
            mk("ssh_key_aaa", "laptop"),
            mk("ssh_key_bbb", "ssh_key_aaa"),
        ];
        assert_eq!(
            resolve_key_id("ssh_key_aaa", &listing).as_deref(),
            Some("ssh_key_aaa")
        );
    }

    #[test]
    fn resolve_id_matches_unique_name() {
        let listing = vec![mk("ssh_key_aaa", "laptop"), mk("ssh_key_bbb", "desktop")];
        assert_eq!(
            resolve_key_id("desktop", &listing).as_deref(),
            Some("ssh_key_bbb")
        );
    }

    #[test]
    fn resolve_id_rejects_ambiguous_name() {
        let listing = vec![mk("ssh_key_aaa", "laptop"), mk("ssh_key_bbb", "laptop")];
        assert_eq!(resolve_key_id("laptop", &listing), None);
    }

    #[test]
    fn resolve_id_matches_a_unique_fingerprint() {
        let mut laptop = mk("ssh_key_aaa", "laptop");
        laptop.fingerprint = "SHA256:one".into();
        let mut desktop = mk("ssh_key_bbb", "desktop");
        desktop.fingerprint = "two".into();
        let listing = vec![laptop, desktop];
        assert_eq!(
            resolve_key_id("SHA256:one", &listing).as_deref(),
            Some("ssh_key_aaa")
        );
        // The server may store the fingerprint without its prefix.
        assert_eq!(
            resolve_key_id("SHA256:two", &listing).as_deref(),
            Some("ssh_key_bbb")
        );
        assert_eq!(resolve_key_id("SHA256:three", &listing), None);
        assert_eq!(resolve_key_id("one", &listing), None);
    }

    #[test]
    fn fingerprints_compare_with_or_without_prefix() {
        assert!(same_fingerprint("SHA256:abc", "abc"));
        assert!(same_fingerprint("SHA256:abc", "SHA256:abc"));
        assert!(!same_fingerprint("SHA256:abc", "SHA256:abd"));
    }

    #[test]
    fn resolve_id_rejects_unknown() {
        let listing = vec![mk("ssh_key_aaa", "laptop")];
        assert_eq!(resolve_key_id("nope", &listing), None);
    }

    #[test]
    fn read_public_key_returns_literal_when_not_a_path() {
        let literal = "ssh-ed25519 AAAA test@host";
        assert_eq!(read_public_key(literal).unwrap(), literal);
    }

    #[test]
    fn read_public_key_reads_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("id_ed25519.pub");
        std::fs::write(&path, "ssh-ed25519 AAAA file@host\n").unwrap();
        let body = read_public_key(path.to_str().unwrap()).unwrap();
        assert!(body.starts_with("ssh-ed25519 AAAA"));
    }
}
