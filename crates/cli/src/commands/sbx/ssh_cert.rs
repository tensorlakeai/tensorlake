//! OpenSSH access to a sandbox with short-lived user certificates.
//!
//! `tl sbx ssh-config` prints a config block. ssh then runs two hidden commands:
//! `tl sbx ssh-cert` before each connection, which writes a fresh certificate and the
//! sandbox's host key, and `tl sbx ssh-proxy` as the `ProxyCommand`, which carries the SSH
//! stream to the sandbox's port 22 over a tunnel.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tensorlake::sandboxes::tunnel::TcpTunnel;

use crate::auth::context::CliContext;
use crate::commands::sbx::tunnel::build_proxy_headers;
use crate::commands::sbx::{
    native_ssh, resolve_sandbox_proxy_target, sandbox_endpoint, with_sandbox_headers,
};
use crate::config::files::{config_dir, normalize_api_url, write_file_atomically};
use crate::error::{CliError, Result};

const SSH_PORT: u16 = 22;
const DEFAULT_API_URL: &str = "https://api.tensorlake.ai";
pub(crate) const OLDER_IMAGE_MESSAGE: &str =
    "this sandbox runs an older image; use ssh.tensorlake.ai or restart the sandbox";

#[derive(Serialize)]
struct CertificateRequest<'a> {
    public_key: &'a str,
}

#[derive(Deserialize)]
struct CertificateResponse {
    certificate: String,
}

/// `POST /api/v1/ssh/enable` takes no field in certificate mode.
#[derive(Serialize)]
struct EnableRequest {}

#[derive(Deserialize)]
struct EnableResponse {
    auth: Option<String>,
    host_public_key: Option<String>,
}

#[derive(Deserialize)]
struct SandboxIdentity {
    #[serde(alias = "id")]
    sandbox_id: Option<String>,
    name: Option<String>,
}

/// `~/.config/tensorlake/ssh`, where the default key and the managed known_hosts live.
fn ssh_dir() -> PathBuf {
    config_dir().join("ssh")
}

fn default_identity() -> PathBuf {
    ssh_dir().join("id_ed25519")
}

fn known_hosts_path() -> PathBuf {
    ssh_dir().join("known_hosts")
}

/// One certificate file per sandbox: each certificate names one sandbox, and parallel
/// connections to different sandboxes must not read each other's certificate.
fn certificate_path(identity: &Path, sandbox_id: &str) -> PathBuf {
    let mut name = identity
        .file_name()
        .map(|name| name.to_os_string())
        .unwrap_or_default();
    name.push(format!("-{sandbox_id}-cert.pub"));
    identity.with_file_name(name)
}

/// Returns an error when the login or the project is missing. ssh runs these commands with
/// stdin on the SSH stream or on /dev/null, so they cannot ask the user anything.
pub async fn ensure_auth_without_prompts(ctx: &mut CliContext) -> Result<()> {
    if !ctx.has_authentication() {
        return Err(CliError::auth(
            "not logged in; run `tl login` or set TENSORLAKE_API_KEY",
        ));
    }
    if ctx.api_key.is_some() {
        ctx.introspect().await?;
    }
    if !ctx.has_org_and_project() {
        return Err(CliError::auth(
            "organization and project are not set; run `tl init` or pass --organization and --project",
        ));
    }
    Ok(())
}

/// `tl sbx ssh-cert`: write a fresh certificate for the key and the sandbox's host key.
pub async fn certificate(
    ctx: &CliContext,
    sandbox_id: &str,
    identity: Option<&Path>,
) -> Result<()> {
    let target = resolve_sandbox_proxy_target(ctx, sandbox_id).await?;
    let sandbox_id = target.sandbox_id.as_str();
    native_ssh::validate_sandbox_id(sandbox_id)?;
    let identity = identity
        .map(Path::to_path_buf)
        .unwrap_or_else(default_identity);
    let public_key = {
        let _lock = SshDirLock::acquire()?;
        ensure_key(&identity)?
    };
    let client = ctx.client()?;

    let enable = with_sandbox_headers(
        client
            .post(format!("{}/api/v1/ssh/enable", target.proxy_base))
            .json(&EnableRequest {}),
        &target,
    )
    .send()
    .await
    .map_err(CliError::Http)?;
    // A daemon without certificate mode requires the gateway's `proxy_pubkey`.
    if enable.status() == reqwest::StatusCode::UNPROCESSABLE_ENTITY {
        return Err(CliError::Other(anyhow::anyhow!(OLDER_IMAGE_MESSAGE)));
    }
    if !enable.status().is_success() {
        let status = enable.status();
        let body = enable.text().await.unwrap_or_default();
        return Err(CliError::Other(anyhow::anyhow!(
            "failed to enable SSH in sandbox {sandbox_id} (HTTP {status}): {body}"
        )));
    }
    let enable: EnableResponse = enable.json().await.map_err(CliError::Http)?;
    if enable.auth.as_deref() != Some("certificate") {
        return Err(CliError::Other(anyhow::anyhow!(OLDER_IMAGE_MESSAGE)));
    }
    let host_key = enable
        .host_public_key
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("sandbox {sandbox_id} did not return its SSH host key"))
        .and_then(|line| {
            parse_public_key_line(line)
                .ok_or_else(|| anyhow::anyhow!("sandbox {sandbox_id} returned an invalid host key"))
        })?;

    let response = with_sandbox_headers(
        client
            .post(format!("{}/_tensorlake/ssh/certificate", target.proxy_base))
            .json(&CertificateRequest {
                public_key: &public_key,
            }),
        &target,
    )
    .send()
    .await
    .map_err(CliError::Http)?;
    if !response.status().is_success() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(CliError::Other(anyhow::anyhow!(
            "failed to get an SSH certificate for sandbox {sandbox_id} (HTTP {status}): {body}"
        )));
    }
    let response: CertificateResponse = response.json().await.map_err(CliError::Http)?;
    let certificate = parse_certificate_line(&response.certificate).ok_or_else(|| {
        anyhow::anyhow!("the server returned an invalid SSH certificate for sandbox {sandbox_id}")
    })?;

    write_file_atomically(
        &certificate_path(&identity, sandbox_id),
        format!("{certificate}\n").as_bytes(),
        Some(0o644),
    )?;
    let _lock = SshDirLock::acquire()?;
    let path = known_hosts_path();
    let existing = match fs::read_to_string(&path) {
        Ok(content) => content,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(error.into()),
    };
    let updated = upsert_known_host(&existing, sandbox_id, &host_key);
    write_file_atomically(&path, updated.as_bytes(), Some(0o644))?;
    Ok(())
}

/// `tl sbx ssh-proxy`: carry stdin and stdout to the sandbox's port 22.
pub async fn proxy(ctx: &CliContext, sandbox_id: &str) -> Result<()> {
    let target = resolve_sandbox_proxy_target(ctx, sandbox_id).await?;
    let headers = build_proxy_headers(ctx, &target)?;
    TcpTunnel::stdio(
        &target.proxy_base,
        &headers,
        SSH_PORT,
        Duration::from_secs(10),
    )
    .await
    .map_err(CliError::Sdk)?;
    let _ = std::io::stdout().flush();
    // Tokio reads stdin on a thread that cannot be cancelled; returning would wait on it.
    std::process::exit(0);
}

/// `tl sbx ssh-config`: print the OpenSSH config block for a sandbox.
pub async fn config(
    ctx: &CliContext,
    sandbox_id: &str,
    alias: Option<&str>,
    identity: Option<&Path>,
) -> Result<()> {
    let client = ctx.client()?;
    let response = client
        .get(sandbox_endpoint(ctx, &format!("sandboxes/{sandbox_id}")))
        .send()
        .await
        .map_err(CliError::Http)?;
    if !response.status().is_success() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        return Err(CliError::Other(anyhow::anyhow!(
            "failed to fetch sandbox '{sandbox_id}' (HTTP {status}): {body}"
        )));
    }
    let sandbox: SandboxIdentity = response.json().await.map_err(CliError::Http)?;
    let canonical_id = sandbox
        .sandbox_id
        .filter(|id| !id.is_empty())
        .unwrap_or_else(|| sandbox_id.to_string());
    let name = sandbox.name.filter(|name| !name.is_empty());

    let program = std::env::current_exe()?.display().to_string();
    // ssh runs `ssh-cert` from any directory, so a relative key path becomes absolute.
    let identity = identity.map(std::path::absolute).transpose()?;
    let identity_file = identity.clone().unwrap_or_else(default_identity);
    let identity_override = identity.map(|path| path.display().to_string());
    let global_args = global_args(ctx);
    let block = native_ssh::format_certificate_ssh_config(&native_ssh::CertificateSshConfig {
        sandbox_id: &canonical_id,
        name: name.as_deref(),
        host_alias: alias,
        program: &program,
        global_args: &global_args,
        identity_override: identity_override.as_deref(),
        identity_file: &identity_file.display().to_string(),
        certificate_file: &certificate_path(&identity_file, &canonical_id)
            .display()
            .to_string(),
        known_hosts_file: &known_hosts_path().display().to_string(),
    })?;
    print!("{block}");
    Ok(())
}

/// The flags that keep the generated commands on the same API and context as this run.
fn global_args(ctx: &CliContext) -> Vec<String> {
    let mut args = Vec::new();
    if ctx.api_url != normalize_api_url(DEFAULT_API_URL) {
        args.extend(["--api-url".to_string(), ctx.api_url.clone()]);
    }
    if let Some(context) = &ctx.context_name {
        args.extend(["--context".to_string(), context.clone()]);
    }
    args
}

/// Serializes key creation and known_hosts updates between parallel `ssh-cert` runs.
struct SshDirLock {
    file: fs::File,
}

impl SshDirLock {
    fn acquire() -> Result<Self> {
        let dir = ssh_dir();
        create_private_dir(&dir)?;
        let file = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join(".lock"))?;
        file.lock()?;
        Ok(Self { file })
    }
}

impl Drop for SshDirLock {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

fn create_private_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)?;
    }
    #[cfg(not(unix))]
    fs::create_dir_all(dir)?;
    Ok(())
}

/// Reuse the key at `identity`, or create an ed25519 key there, and return its public key
/// as `<type> <base64>`.
fn ensure_key(identity: &Path) -> Result<String> {
    if !identity.exists() {
        if let Some(parent) = identity.parent().filter(|p| !p.as_os_str().is_empty()) {
            create_private_dir(parent)?;
        }
        let status = Command::new("ssh-keygen")
            .args(["-q", "-t", "ed25519", "-N", "", "-C", "tensorlake", "-f"])
            .arg(identity)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .status()
            .map_err(|error| CliError::usage(format!("failed to run ssh-keygen: {error}")))?;
        if !status.success() {
            return Err(CliError::usage(format!(
                "ssh-keygen could not create {}",
                identity.display()
            )));
        }
    }
    let mut public_path = identity.as_os_str().to_os_string();
    public_path.push(".pub");
    let line = match fs::read_to_string(&public_path) {
        Ok(line) => line,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let output = Command::new("ssh-keygen")
                .arg("-y")
                .arg("-f")
                .arg(identity)
                .stdin(Stdio::null())
                .output()
                .map_err(|error| CliError::usage(format!("failed to run ssh-keygen: {error}")))?;
            if !output.status.success() {
                return Err(CliError::usage(format!(
                    "ssh-keygen could not read the public key of {}",
                    identity.display()
                )));
            }
            String::from_utf8_lossy(&output.stdout).into_owned()
        }
        Err(error) => return Err(error.into()),
    };
    parse_public_key_line(&line).ok_or_else(|| {
        CliError::usage(format!(
            "{} does not hold an OpenSSH public key",
            PathBuf::from(public_path).display()
        ))
    })
}

/// `<type> <base64>` from one OpenSSH public key line, without its comment.
fn parse_public_key_line(line: &str) -> Option<String> {
    let line = line.trim();
    if line.lines().count() != 1 {
        return None;
    }
    let mut fields = line.split_whitespace();
    let key_type = fields.next()?;
    let blob = fields.next()?;
    let type_ok = !key_type.is_empty()
        && key_type
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '.' | '@'));
    let blob_ok = !blob.is_empty()
        && blob
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '+' | '/' | '='));
    (type_ok && blob_ok).then(|| format!("{key_type} {blob}"))
}

/// The certificate as one `<type>-cert-v01@openssh.com <base64> [comment]` line.
fn parse_certificate_line(line: &str) -> Option<String> {
    let line = line.trim();
    if line.chars().any(char::is_control) {
        return None;
    }
    let key = parse_public_key_line(line)?;
    key.split_whitespace()
        .next()?
        .ends_with("-cert-v01@openssh.com")
        .then(|| line.to_string())
}

/// `existing` known_hosts content with every line for `sandbox_id` replaced by one entry.
fn upsert_known_host(existing: &str, sandbox_id: &str, host_key: &str) -> String {
    let mut lines: Vec<&str> = existing
        .lines()
        .filter(|line| line.split_whitespace().next() != Some(sandbox_id))
        .collect();
    let entry = format!("{sandbox_id} {host_key}");
    lines.push(&entry);
    let mut content = lines.join("\n");
    content.push('\n');
    content
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn certificate_path_names_the_sandbox() {
        assert_eq!(
            certificate_path(
                Path::new("/home/u/.config/tensorlake/ssh/id_ed25519"),
                "sbx1"
            ),
            PathBuf::from("/home/u/.config/tensorlake/ssh/id_ed25519-sbx1-cert.pub")
        );
    }

    #[test]
    fn known_hosts_replaces_the_entry_for_the_same_sandbox() {
        let existing = "sbx1 ssh-ed25519 OLD\nsbx2 ssh-ed25519 OTHER\n";
        let updated = upsert_known_host(existing, "sbx1", "ssh-ed25519 NEW");
        assert_eq!(updated, "sbx2 ssh-ed25519 OTHER\nsbx1 ssh-ed25519 NEW\n");
        assert_eq!(
            upsert_known_host("", "sbx1", "ssh-ed25519 NEW"),
            "sbx1 ssh-ed25519 NEW\n"
        );
    }

    #[test]
    fn public_key_lines_drop_the_comment_and_refuse_injection() {
        assert_eq!(
            parse_public_key_line("ssh-ed25519 AAAAC3Nz+/= user@host\n").as_deref(),
            Some("ssh-ed25519 AAAAC3Nz+/=")
        );
        assert_eq!(parse_public_key_line("ssh-ed25519"), None);
        assert_eq!(
            parse_public_key_line("ssh-ed25519 AAAA\nsbx2 ssh-ed25519 BBBB"),
            None
        );
        assert_eq!(parse_public_key_line("ssh-ed25519 AA;rm"), None);
    }

    #[test]
    fn certificates_must_be_one_openssh_certificate_line() {
        let cert = "ssh-ed25519-cert-v01@openssh.com AAAA key-id";
        assert_eq!(parse_certificate_line(cert).as_deref(), Some(cert));
        assert_eq!(parse_certificate_line("ssh-ed25519 AAAA"), None);
        assert_eq!(
            parse_certificate_line("ssh-ed25519-cert-v01@openssh.com AAAA\nmore"),
            None
        );
    }
}
