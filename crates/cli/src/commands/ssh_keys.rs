use comfy_table::Cell;
use reqwest::Method;
use serde::{Deserialize, Serialize};
use tensorlake::error::SdkError;
use tensorlake::{Client, ClientBuilder};

use std::fs;
use std::io::IsTerminal;
use std::path::{Path, PathBuf};

use crate::auth::context::CliContext;
use crate::commands::ssh_key_file::{
    PublicKey, SshDirLock, default_identity, generate_ed25519, path_exists, public_key_path,
    read_public_key as read_key_file,
};
use crate::error::{CliError, Result, remote_message};
use crate::output::table::new_table;
use crate::output::terminal::message;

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

pub(crate) const NO_KEY_CHOICE: &str = "choose a key: pass --identity <path.pub> to register an \
     existing public key, or --generate [--path <file>] to create a new ed25519 key";

/// The key `setup` registers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyChoice {
    /// An existing public key; only its `.pub` file is read.
    Existing(PathBuf),
    /// A new ed25519 key at `path`. `replace` allows replacing a file already there.
    Generate { path: PathBuf, replace: bool },
}

/// The flags of `tl sbx ssh keys setup`.
pub struct SetupOptions<'a> {
    pub identity: Option<&'a Path>,
    pub generate: bool,
    pub path: Option<&'a Path>,
    pub force: bool,
    pub name: Option<&'a str>,
}

/// The key the flags choose, if they choose one.
pub fn key_choice_from_flags(options: &SetupOptions<'_>) -> Option<KeyChoice> {
    if let Some(identity) = options.identity {
        return Some(KeyChoice::Existing(identity.to_path_buf()));
    }
    options.generate.then(|| KeyChoice::Generate {
        path: options
            .path
            .map(Path::to_path_buf)
            .unwrap_or_else(default_identity),
        replace: options.force,
    })
}

/// A public key found on this machine, offered in the interactive choice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub path: PathBuf,
    pub key_type: String,
    pub fingerprint: String,
    pub comment: String,
}

/// The supported public keys in `ssh_dir` (`*.pub`, certificates skipped) and the
/// Tensorlake default public key when it exists.
pub fn find_candidates(ssh_dir: &Path, default_public: &Path) -> Vec<Candidate> {
    let mut paths: Vec<PathBuf> = fs::read_dir(ssh_dir)
        .map(|entries| {
            entries
                .filter_map(|entry| entry.ok().map(|entry| entry.path()))
                .filter(|path| {
                    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
                    name.ends_with(".pub") && !name.ends_with("-cert.pub")
                })
                .collect()
        })
        .unwrap_or_default();
    paths.sort();
    if default_public.is_file() && !paths.iter().any(|path| path == default_public) {
        paths.push(default_public.to_path_buf());
    }
    paths
        .into_iter()
        .filter_map(|path| {
            let text = fs::read_to_string(&path).ok()?;
            let key = PublicKey::parse(&text).ok()?;
            let comment = text
                .split_whitespace()
                .skip(2)
                .collect::<Vec<_>>()
                .join(" ");
            Some(Candidate {
                key_type: key.key_type().to_string(),
                fingerprint: key.fingerprint(),
                comment,
                path,
            })
        })
        .collect()
}

/// One menu line per candidate, then the "generate" entry.
pub fn choice_labels(candidates: &[Candidate], registered: &[String]) -> Vec<String> {
    let mut labels: Vec<String> = candidates
        .iter()
        .map(|candidate| {
            let state = if registered
                .iter()
                .any(|fingerprint| same_fingerprint(fingerprint, &candidate.fingerprint))
            {
                "already registered"
            } else {
                "not registered"
            };
            message(&format!(
                "{}  {} {} {}  ({state})",
                candidate.path.display(),
                candidate.key_type,
                candidate.fingerprint,
                candidate.comment
            ))
            .into_owned()
        })
        .collect();
    labels.push("Generate a new ed25519 key".to_string());
    labels
}

/// The choice for menu entry `index` of [`choice_labels`].
pub fn choice_for_selection(candidates: &[Candidate], index: usize) -> Option<KeyChoice> {
    match candidates.get(index) {
        Some(candidate) => Some(KeyChoice::Existing(candidate.path.clone())),
        None if index == candidates.len() => Some(KeyChoice::Generate {
            path: default_identity(),
            replace: false,
        }),
        None => None,
    }
}

fn prompt_for_key(registered: &[String]) -> Result<KeyChoice> {
    let ssh_dir = dirs::home_dir().unwrap_or_default().join(".ssh");
    let candidates = find_candidates(&ssh_dir, &public_key_path(&default_identity()));
    let labels = choice_labels(&candidates, registered);
    let index = dialoguer::Select::new()
        .with_prompt("Which SSH key should be registered?")
        .items(&labels)
        .default(0)
        .interact()
        .map_err(|_| CliError::Cancelled)?;
    match choice_for_selection(&candidates, index).ok_or(CliError::Cancelled)? {
        KeyChoice::Generate { mut path, .. } => {
            // Generating never replaces a file without an explicit yes.
            while path_exists(&path) {
                let replace = dialoguer::Confirm::new()
                    .with_prompt(format!("{} exists. Replace it?", path.display()))
                    .default(false)
                    .interact()
                    .map_err(|_| CliError::Cancelled)?;
                if replace {
                    return Ok(KeyChoice::Generate {
                        path,
                        replace: true,
                    });
                }
                let input: String = dialoguer::Input::new()
                    .with_prompt("Path for the new key")
                    .interact_text()
                    .map_err(|_| CliError::Cancelled)?;
                path = std::path::absolute(input.trim())?;
            }
            Ok(KeyChoice::Generate {
                path,
                replace: false,
            })
        }
        existing => Ok(existing),
    }
}

/// Register one public key: the key the flags choose, or, on a terminal, the key the user
/// picks from those found on this machine or a new one.
///
/// Only the `.pub` file is read and only `<type> <base64>` and the name are sent. A key
/// whose fingerprint is already registered is reported and left as it is. The fingerprint
/// the server stores must equal the local one.
pub async fn setup(ctx: &CliContext, options: SetupOptions<'_>) -> Result<()> {
    let flag_choice = key_choice_from_flags(&options);
    let interactive = std::io::stdin().is_terminal() && std::io::stderr().is_terminal();
    if flag_choice.is_none() && !interactive {
        return Err(CliError::usage(NO_KEY_CHOICE));
    }
    // A key chosen by flags is checked or created before any request.
    let flag_key = flag_choice.map(resolve_choice).transpose()?;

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
    let key = match flag_key {
        Some(key) => key,
        None => {
            let registered: Vec<String> = listing.iter().map(|k| k.fingerprint.clone()).collect();
            resolve_choice(prompt_for_key(&registered)?)?
        }
    };
    let fingerprint = key.fingerprint();
    if let Some(existing) = listing
        .iter()
        .find(|k| same_fingerprint(&k.fingerprint, &fingerprint))
    {
        println!("already registered as {} ({})", existing.id, existing.name);
        println!("  fingerprint {fingerprint}");
        return Ok(());
    }

    let name = match options.name.map(str::trim) {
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

/// Read the chosen public key, creating the key first when the choice is a new one.
fn resolve_choice(choice: KeyChoice) -> Result<PublicKey> {
    match choice {
        KeyChoice::Existing(path) => read_key_file(&path),
        KeyChoice::Generate { path, replace } => {
            let _lock = SshDirLock::acquire()?;
            generate_ed25519(&path, replace, "tensorlake")?;
            println!("created {}", path.display());
            read_key_file(&path)
        }
    }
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

    const ED25519: &str =
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAICD29lt5OZYTVXrSmdXtTtdLlP8lMza+VZmqZwGOeTRI";
    const ED25519_FP: &str = "SHA256:IC9vT/YiPWEydKGQcuQoeCzaCXQWFAJBh307CT28RS4";
    const ECDSA_384: &str = "ecdsa-sha2-nistp384 AAAAE2VjZHNhLXNoYTItbmlzdHAzODQAAAAIbmlzdHAzODQAAABhBKuE6h/911W0IzOlOAB1l8rEdvFonR2T29IPwm01Bw3rvlSC/GyfevE66ME7FYz9A/UN22ossdhxSk9yhtTJqIUUT2h+KAhOKpgVd0kqPo2wSl9xte3NDioZ9jg3ql80lg==";
    const RSA_2048: &str = "ssh-rsa AAAAB3NzaC1yc2EAAAADAQABAAABAQC6FLSGv8sqmZsW61Tt71HJO3U0oif5/pXTB/wWRpIjikJmQT7byFMXQYaPwBPwRLElEF0EWCPtLqGgJqvModIuBx3Qff/5xrAahUWfcbrDaIz4wuVjpiQQ4Mj8rcQG2z6U4DQbynF7kbwQzfHzh32nRh9R97yv0KsUY2QJitk4+IywQICvKssTb97Zo1qxD4H2gzxSUB1v04DX1hnT71FJcXlCJvp2Za8dJsfgLArK/WDiFHwdu3mIMHeemwCgQbzfiUo5TlppVPJoPHMZfK93nq2KXKEkmuXwkQNI9QHaKjHj3Z7FVpNZXmIl0xxTNjCEenQa7MMm9cIOB7oTtMdx";

    fn options<'a>(
        identity: Option<&'a Path>,
        generate: bool,
        path: Option<&'a Path>,
        force: bool,
    ) -> SetupOptions<'a> {
        SetupOptions {
            identity,
            generate,
            path,
            force,
            name: None,
        }
    }

    #[test]
    fn flags_choose_a_key_or_leave_the_choice_open() {
        assert_eq!(
            key_choice_from_flags(&options(None, false, None, false)),
            None
        );
        assert_eq!(
            key_choice_from_flags(&options(Some(Path::new("/k.pub")), false, None, false)),
            Some(KeyChoice::Existing(PathBuf::from("/k.pub")))
        );
        assert_eq!(
            key_choice_from_flags(&options(None, true, Some(Path::new("/new")), true)),
            Some(KeyChoice::Generate {
                path: PathBuf::from("/new"),
                replace: true
            })
        );
        assert_eq!(
            key_choice_from_flags(&options(None, true, None, false)),
            Some(KeyChoice::Generate {
                path: default_identity(),
                replace: false
            })
        );
    }

    #[test]
    fn candidates_are_supported_public_keys_plus_the_default_key() {
        let home = tempfile::tempdir().unwrap();
        let ssh = home.path().join(".ssh");
        std::fs::create_dir(&ssh).unwrap();
        std::fs::write(ssh.join("id_ed25519.pub"), format!("{ED25519} me@laptop\n")).unwrap();
        std::fs::write(ssh.join("id_ed25519"), "private").unwrap();
        std::fs::write(
            ssh.join("id_ed25519-cert.pub"),
            "ssh-ed25519-cert-v01@openssh.com AAAA\n",
        )
        .unwrap();
        std::fs::write(ssh.join("old_rsa.pub"), format!("{RSA_2048} old\n")).unwrap();
        let default_public = home.path().join("tl/id_ed25519.pub");
        std::fs::create_dir(home.path().join("tl")).unwrap();
        std::fs::write(&default_public, format!("{ECDSA_384} tensorlake\n")).unwrap();

        let candidates = find_candidates(&ssh, &default_public);
        assert_eq!(candidates.len(), 2, "{candidates:?}");
        assert_eq!(candidates[0].path, ssh.join("id_ed25519.pub"));
        assert_eq!(candidates[0].key_type, "ssh-ed25519");
        assert_eq!(candidates[0].fingerprint, ED25519_FP);
        assert_eq!(candidates[0].comment, "me@laptop");
        assert_eq!(candidates[1].path, default_public);
        assert_eq!(candidates[1].key_type, "ecdsa-sha2-nistp384");

        let labels = choice_labels(
            &candidates,
            &[ED25519_FP.trim_start_matches("SHA256:").into()],
        );
        assert_eq!(labels.len(), 3);
        assert!(labels[0].contains(ED25519_FP) && labels[0].contains("(already registered)"));
        assert!(labels[1].contains("(not registered)"));
        assert_eq!(labels[2], "Generate a new ed25519 key");

        assert_eq!(
            choice_for_selection(&candidates, 1),
            Some(KeyChoice::Existing(default_public.clone()))
        );
        assert_eq!(
            choice_for_selection(&candidates, 2),
            Some(KeyChoice::Generate {
                path: default_identity(),
                replace: false
            })
        );
        assert_eq!(choice_for_selection(&candidates, 3), None);
        assert_eq!(
            find_candidates(&home.path().join("missing"), &default_public).len(),
            1
        );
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
