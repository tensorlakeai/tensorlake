//! OpenSSH access to a sandbox with short-lived user certificates.
//!
//! `tl sbx ssh-config` prints a config block. ssh then runs two hidden commands:
//! `tl sbx ssh-cert` before each connection, which writes a fresh certificate and the
//! sandbox's host key, and `tl sbx ssh-proxy` as the `ProxyCommand`, which carries the SSH
//! stream to the sandbox's port 22 over a tunnel.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tensorlake::sandboxes::tunnel::TcpTunnel;

use crate::auth::context::CliContext;
use crate::commands::sbx::tunnel::build_proxy_headers;
use crate::commands::sbx::{
    native_ssh, resolve_sandbox_proxy_target, resolve_sandbox_proxy_target_with_info,
    sandbox_endpoint, with_sandbox_headers,
};
use crate::commands::ssh_key_file::{
    SshDirLock, default_identity, generate_ed25519, path_exists, public_key_path, read_public_key,
    require_private_key_path, ssh_dir,
};
use crate::config::files::{normalize_api_url, write_file_atomically};
use crate::error::{CliError, Result};

const SSH_PORT: u16 = 22;
const DEFAULT_API_URL: &str = "https://api.tensorlake.ai";
pub(crate) const OLDER_IMAGE_MESSAGE: &str =
    "this sandbox was created before SSH certificate support; create a new sandbox to use SSH";
pub(crate) const NO_HOST_KEY_MESSAGE: &str = "this sandbox has no verified SSH host key yet; it \
     runs on a host without its own identity or an older image";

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

/// The daemon's reply. Its host key is ignored: it passes through sandbox-proxy.
#[derive(Deserialize)]
struct EnableResponse {
    auth: Option<String>,
}

/// The sandbox's SSH host key from the sandbox read API.
#[derive(Deserialize)]
struct SandboxHostKey {
    ssh_host_public_key: Option<String>,
}

#[derive(Deserialize)]
struct SandboxIdentity {
    #[serde(alias = "id")]
    sandbox_id: Option<String>,
    name: Option<String>,
}

fn known_hosts_path() -> PathBuf {
    ssh_dir().join("known_hosts")
}

/// The certificate file, one per sandbox: each certificate names one sandbox, and parallel
/// connections to different sandboxes must not read each other's certificate.
fn signed_key_path(identity: &Path, sandbox_id: &str) -> PathBuf {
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

/// `tl sbx ssh-cert`: write a fresh certificate for the key, and the sandbox's host key from
/// the sandbox read API.
pub async fn certificate(
    ctx: &CliContext,
    sandbox_id: &str,
    identity: Option<&Path>,
) -> Result<()> {
    let (target, info) = resolve_sandbox_proxy_target_with_info(ctx, sandbox_id).await?;
    let sandbox_id = target.sandbox_id.as_str();
    native_ssh::validate_sandbox_id(sandbox_id)?;
    // The host key comes from the control plane's sandbox record, never through
    // sandbox-proxy. Without one, the connection stops here.
    let host_key = serde_json::from_value::<SandboxHostKey>(info)
        .map_err(CliError::Json)?
        .ssh_host_public_key
        .filter(|line| !line.trim().is_empty())
        .ok_or_else(|| anyhow::anyhow!(NO_HOST_KEY_MESSAGE))?;
    let host_key = parse_public_key_line(&host_key).ok_or_else(|| {
        anyhow::anyhow!("the API returned an invalid SSH host key for sandbox {sandbox_id}")
    })?;
    let identity = identity
        .map(Path::to_path_buf)
        .unwrap_or_else(default_identity);
    require_private_key_path(&identity)?;
    let public_key = {
        let _lock = SshDirLock::acquire()?;
        // A lone `.pub` (private key in an agent) is used as it is.
        if !path_exists(&identity) && !path_exists(&public_key_path(&identity)) {
            generate_ed25519(&identity, "tensorlake")?;
            // stderr: under `Match exec`, ssh owns stdout.
            eprintln!("tl: created SSH key {}", identity.display());
        }
        read_public_key(&identity)?.openssh_line()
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
        &signed_key_path(&identity, sandbox_id),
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
    scope_args: &[String],
) -> Result<()> {
    if let Some(identity) = identity {
        require_private_key_path(identity)?;
    }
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
    // `ssh-cert` keys the known_hosts entry by the canonical id, so the block must use it.
    let canonical_id = sandbox
        .sandbox_id
        .filter(|id| !id.is_empty())
        .ok_or_else(|| {
            anyhow::anyhow!("the response for sandbox '{sandbox_id}' has no sandbox id")
        })?;
    let name = sandbox.name.filter(|name| !name.is_empty());
    let block = config_block(
        ctx,
        &canonical_id,
        name.as_deref(),
        alias,
        identity,
        scope_args,
    )?;
    // The leading newline keeps `>> ~/.ssh/config` off a last line with no newline.
    print!("\n{block}");
    Ok(())
}

/// The OpenSSH config block for the sandbox with the canonical id `canonical_id`.
pub fn config_block(
    ctx: &CliContext,
    canonical_id: &str,
    name: Option<&str>,
    alias: Option<&str>,
    identity: Option<&Path>,
    scope_args: &[String],
) -> Result<String> {
    let exe = std::env::current_exe()?;
    let on_path = find_on_path("tl");
    let (program, warning) = choose_program(&exe, on_path.as_deref());
    if let Some(warning) = warning {
        eprintln!("{warning}");
    }
    let program = program.display().to_string();
    // ssh runs `ssh-cert` from any directory, so a relative key path becomes absolute.
    let identity = identity.map(std::path::absolute).transpose()?;
    let identity_file = identity.clone().unwrap_or_else(default_identity);
    let identity_override = identity.map(|path| path.display().to_string());
    let mut global_args = global_args(ctx);
    global_args.extend_from_slice(scope_args);
    native_ssh::format_proxy_ssh_config(&native_ssh::ProxySshConfig {
        sandbox_id: canonical_id,
        name,
        host_alias: alias,
        program: &program,
        global_args: &global_args,
        identity_override: identity_override.as_deref(),
        identity_file: &identity_file.display().to_string(),
        signed_key_file: &signed_key_path(&identity_file, canonical_id)
            .display()
            .to_string(),
        known_hosts_file: &known_hosts_path().display().to_string(),
    })
}

/// `--organization`, `--project` and `--namespace` for the generated commands, from the
/// values this run took from flags or environment variables. ssh or an editor can run
/// the commands with another environment, so they carry the values as flags.
pub fn scope_args(
    organization: Option<&str>,
    project: Option<&str>,
    namespace: Option<&str>,
) -> Vec<String> {
    let mut args = Vec::new();
    for (flag, value) in [
        ("--organization", organization),
        ("--project", project),
        ("--namespace", namespace),
    ] {
        if let Some(value) = value.map(str::trim).filter(|value| !value.is_empty()) {
            args.extend([flag.to_string(), value.to_string()]);
        }
    }
    args
}

/// The `tl` program the config runs. When the `tl` on PATH is this same binary (same
/// canonical file), the config uses the PATH entry: a package manager's versioned install
/// path (Homebrew Cellar, nix store) disappears on upgrade, while the PATH link stays.
/// Otherwise it uses this binary, and the warning names the other `tl` on PATH.
fn choose_program(exe: &Path, on_path: Option<&Path>) -> (PathBuf, Option<String>) {
    let Some(on_path) = on_path else {
        return (exe.to_path_buf(), None);
    };
    let same = match (fs::canonicalize(exe), fs::canonicalize(on_path)) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    };
    if same {
        return (on_path.to_path_buf(), None);
    }
    let warning = format!(
        "warning: `tl` on PATH ({}) is a different binary; the config runs this one ({})",
        on_path.display(),
        exe.display()
    );
    (exe.to_path_buf(), Some(warning))
}

fn find_on_path(name: &str) -> Option<PathBuf> {
    find_in_path_var(&std::env::var_os("PATH")?, name)
}

/// The first `name` in the absolute directories of `path_var`. Relative entries such as
/// `.` depend on the directory ssh runs in, so they are skipped.
fn find_in_path_var(path_var: &std::ffi::OsStr, name: &str) -> Option<PathBuf> {
    let file = if cfg!(windows) {
        format!("{name}.exe")
    } else {
        name.to_string()
    };
    std::env::split_paths(path_var)
        .filter(|dir| dir.is_absolute())
        .map(|dir| dir.join(&file))
        .find(|candidate| candidate.is_file())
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
    fn scope_flags_become_command_flags() {
        assert_eq!(
            scope_args(Some("org_1"), Some("prj_B"), Some("ns")),
            [
                "--organization",
                "org_1",
                "--project",
                "prj_B",
                "--namespace",
                "ns"
            ]
        );
        assert_eq!(
            scope_args(None, Some("prj_B"), Some(" ")),
            ["--project", "prj_B"]
        );
        assert!(scope_args(None, None, None).is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn the_config_runs_tl_from_path() {
        let dir = tempfile::tempdir().unwrap();
        let cellar = dir.path().join("Cellar/tl/1.2.0/bin/tl");
        fs::create_dir_all(cellar.parent().unwrap()).unwrap();
        fs::write(&cellar, "binary").unwrap();
        let linked = dir.path().join("bin/tl");
        fs::create_dir_all(linked.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink(&cellar, &linked).unwrap();

        // The PATH link to this binary wins, with no warning.
        assert_eq!(
            choose_program(&cellar, Some(&linked)),
            (linked.clone(), None)
        );
        // Another binary on PATH loses to the running one, with a warning.
        let other = dir.path().join("other/tl");
        fs::create_dir_all(other.parent().unwrap()).unwrap();
        fs::write(&other, "other").unwrap();
        let (program, warning) = choose_program(&cellar, Some(&other));
        assert_eq!(program, cellar);
        assert!(warning.unwrap().contains("different binary"));
        // Without `tl` on PATH, the running binary.
        assert_eq!(choose_program(&cellar, None), (cellar.clone(), None));
    }

    #[cfg(unix)]
    #[test]
    fn path_lookup_skips_relative_entries() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        fs::create_dir_all(&bin).unwrap();
        fs::write(bin.join("tl"), "binary").unwrap();
        // A relative entry that reaches a `tl` from the current directory is skipped.
        let relative_dir = dir.path().join("relative");
        fs::create_dir_all(&relative_dir).unwrap();
        fs::write(relative_dir.join("tl"), "relative").unwrap();
        let cwd = std::env::current_dir().unwrap();
        let up: PathBuf = cwd.components().skip(1).map(|_| "..").collect();
        let relative = up.join(relative_dir.strip_prefix("/").unwrap());
        assert!(relative.is_relative() && relative.join("tl").is_file());
        let path_var =
            std::env::join_paths([relative.clone(), PathBuf::from("."), bin.clone()]).unwrap();
        assert_eq!(find_in_path_var(&path_var, "tl"), Some(bin.join("tl")));
        let relative_only = std::env::join_paths([relative]).unwrap();
        assert_eq!(find_in_path_var(&relative_only, "tl"), None);
    }

    #[test]
    fn ssh_cert_refuses_a_public_key_identity() {
        let error = require_private_key_path(Path::new("/home/u/.ssh/work.pub")).unwrap_err();
        assert!(error.to_string().contains("pass the private key path"));
    }

    #[test]
    fn certificate_path_names_the_sandbox() {
        assert_eq!(
            signed_key_path(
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
