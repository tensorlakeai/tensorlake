//! Local SSH key files: the default key under `~/.config/tensorlake/ssh`, safe key
//! generation, and public key checks.
//!
//! The private key stays on disk: `tl` only reads `.pub` files and sends public keys.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD};
use sha2::{Digest, Sha256};

use crate::config::files::config_dir;
use crate::error::{CliError, Result};

const MIN_RSA_BITS: usize = 3072;

/// `~/.config/tensorlake/ssh`, where the default key and the managed known_hosts live.
pub fn ssh_dir() -> PathBuf {
    config_dir().join("ssh")
}

/// `~/.config/tensorlake/ssh/id_ed25519`.
pub fn default_identity() -> PathBuf {
    ssh_dir().join("id_ed25519")
}

/// Serializes key creation and known_hosts updates between parallel `tl` runs.
pub struct SshDirLock {
    file: fs::File,
}

impl SshDirLock {
    pub fn acquire() -> Result<Self> {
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

/// Create `dir` with mode 0700 when it is missing. A symlink in its place is refused.
pub fn create_private_dir(dir: &Path) -> Result<()> {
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
    if fs::symlink_metadata(dir)?.file_type().is_symlink() {
        return Err(CliError::usage(format!(
            "{} is a symlink; use a plain directory for SSH keys",
            dir.display()
        )));
    }
    Ok(())
}

/// The `.pub` file of `identity`: the path itself when it ends in `.pub`, else `<path>.pub`.
pub fn public_key_path(identity: &Path) -> PathBuf {
    if identity.extension().is_some_and(|ext| ext == "pub") {
        return identity.to_path_buf();
    }
    let mut path = identity.as_os_str().to_os_string();
    path.push(".pub");
    PathBuf::from(path)
}

/// Whether anything, a symlink included, exists at `path`.
pub fn path_exists(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok()
}

/// Checks that `identity` names a private key path, as ssh's `IdentityFile` and key
/// generation need. A `.pub` path is refused.
pub fn require_private_key_path(identity: &Path) -> Result<()> {
    if identity.extension().is_some_and(|ext| ext == "pub") {
        return Err(CliError::usage(format!(
            "{} is a public key; pass the private key path (without `.pub`)",
            identity.display()
        )));
    }
    Ok(())
}

/// Generate an ed25519 key pair at `identity` and `identity.pub`.
///
/// `ssh-keygen` writes into a fresh 0700 directory beside the key, and the files then move
/// into place. Without `overwrite`, hard links place both files, and each fails when
/// anything exists at its path; a failed public key link removes the new private key
/// again. With `overwrite`, renames replace both. Links and renames replace a symlink
/// itself and never write through it.
pub fn generate_ed25519(identity: &Path, overwrite: bool, comment: &str) -> Result<()> {
    require_private_key_path(identity)?;
    let public = public_key_path(identity);
    if !overwrite {
        for path in [identity, public.as_path()] {
            if path_exists(path) {
                return Err(already_exists(path));
            }
        }
    }
    let dir = identity
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    create_private_dir(dir)?;
    let staging = tempfile::Builder::new()
        .prefix(".tl-keygen-")
        .tempdir_in(dir)?;
    let staged = staging.path().join("key");
    let status = Command::new("ssh-keygen")
        .args(["-q", "-t", "ed25519", "-N", "", "-C", comment, "-f"])
        .arg(&staged)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .status()
        .map_err(|error| CliError::usage(format!("failed to run ssh-keygen: {error}")))?;
    if !status.success() {
        return Err(CliError::usage(format!(
            "ssh-keygen could not create a key for {}",
            identity.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&staged, fs::Permissions::from_mode(0o600))?;
    }
    let staged_public = public_key_path(&staged);
    if overwrite {
        fs::rename(&staged, identity)?;
        fs::rename(&staged_public, &public)?;
        return Ok(());
    }
    link_new(&staged, identity)?;
    if let Err(error) = link_new(&staged_public, &public) {
        let _ = fs::remove_file(identity);
        return Err(error);
    }
    Ok(())
}

/// Hard-link `from` to `to`; fails when anything exists at `to`.
fn link_new(from: &Path, to: &Path) -> Result<()> {
    fs::hard_link(from, to).map_err(|error| {
        if error.kind() == std::io::ErrorKind::AlreadyExists {
            already_exists(to)
        } else {
            error.into()
        }
    })
}

fn already_exists(path: &Path) -> CliError {
    CliError::usage(format!(
        "{} already exists; pass --force to replace it",
        path.display()
    ))
}

/// A checked OpenSSH public key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicKey {
    key_type: String,
    blob: Vec<u8>,
}

impl PublicKey {
    /// Parse one OpenSSH public key line. Accepts ssh-ed25519, ecdsa-sha2-nistp256/384/521
    /// and ssh-rsa with at least 3072 bits; refuses private keys and certificates.
    pub fn parse(text: &str) -> Result<Self> {
        if text.contains("PRIVATE KEY") {
            return Err(CliError::usage(
                "this is a private key; pass the public key (`.pub`) instead",
            ));
        }
        let line = text.trim();
        if line.lines().count() != 1 {
            return Err(CliError::usage("expected one OpenSSH public key line"));
        }
        let mut fields = line.split_whitespace();
        let key_type = fields.next().unwrap_or_default();
        let encoded = fields
            .next()
            .ok_or_else(|| CliError::usage("expected `<type> <base64>` in the public key"))?;
        if key_type.contains("-cert-v01@openssh.com") {
            return Err(CliError::usage(
                "this is an SSH certificate; pass the public key instead",
            ));
        }
        let blob = STANDARD
            .decode(encoded)
            .map_err(|_| CliError::usage("the public key is not valid base64"))?;
        let mut reader = WireReader(&blob);
        let inner_type = reader.string()?;
        if inner_type != key_type.as_bytes() {
            return Err(CliError::usage(
                "the public key type does not match its encoded type",
            ));
        }
        match key_type {
            "ssh-ed25519" => {
                if reader.string()?.len() != 32 {
                    return Err(CliError::usage("invalid ssh-ed25519 public key"));
                }
            }
            "ecdsa-sha2-nistp256" | "ecdsa-sha2-nistp384" | "ecdsa-sha2-nistp521" => {
                let curve = reader.string()?;
                if key_type.strip_prefix("ecdsa-sha2-").map(str::as_bytes) != Some(curve) {
                    return Err(CliError::usage(
                        "the ECDSA curve does not match the key type",
                    ));
                }
                if reader.string()?.is_empty() {
                    return Err(CliError::usage("invalid ECDSA public key"));
                }
            }
            "ssh-rsa" => {
                let _exponent = reader.string()?;
                let bits = mpint_bits(reader.string()?);
                if bits < MIN_RSA_BITS {
                    return Err(CliError::usage(format!(
                        "RSA keys need at least {MIN_RSA_BITS} bits; this one has {bits}"
                    )));
                }
            }
            other => {
                return Err(CliError::usage(format!(
                    "unsupported key type `{}`; use ssh-ed25519, ecdsa-sha2-nistp256/384/521 or ssh-rsa with at least {MIN_RSA_BITS} bits",
                    other.escape_debug()
                )));
            }
        }
        if !reader.0.is_empty() {
            return Err(CliError::usage("the public key has trailing data"));
        }
        Ok(Self {
            key_type: key_type.to_string(),
            blob,
        })
    }

    /// The key type, such as `ssh-ed25519`.
    pub fn key_type(&self) -> &str {
        &self.key_type
    }

    /// `<type> <base64>`, without a comment.
    pub fn openssh_line(&self) -> String {
        format!("{} {}", self.key_type, STANDARD.encode(&self.blob))
    }

    /// `SHA256:<base64>`, as `ssh-keygen -l` prints it.
    pub fn fingerprint(&self) -> String {
        format!(
            "SHA256:{}",
            STANDARD_NO_PAD.encode(Sha256::digest(&self.blob))
        )
    }
}

/// Read and check the public key of `identity`. Only the `.pub` file is opened.
pub fn read_public_key(identity: &Path) -> Result<PublicKey> {
    let path = public_key_path(identity);
    let text = fs::read_to_string(&path).map_err(|error| {
        CliError::usage(format!(
            "failed to read the public key {}: {error}",
            path.display()
        ))
    })?;
    PublicKey::parse(&text).map_err(|error| CliError::usage(format!("{}: {error}", path.display())))
}

struct WireReader<'a>(&'a [u8]);

impl<'a> WireReader<'a> {
    fn string(&mut self) -> Result<&'a [u8]> {
        let invalid = || CliError::usage("the public key is truncated");
        let (len, rest) = self.0.split_first_chunk::<4>().ok_or_else(invalid)?;
        let len = u32::from_be_bytes(*len) as usize;
        if rest.len() < len {
            return Err(invalid());
        }
        let (value, rest) = rest.split_at(len);
        self.0 = rest;
        Ok(value)
    }
}

/// The bit length of a positive SSH mpint.
fn mpint_bits(value: &[u8]) -> usize {
    let digits = match value.iter().position(|byte| *byte != 0) {
        Some(first) => &value[first..],
        None => return 0,
    };
    digits.len() * 8 - digits[0].leading_zeros() as usize
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A private key armor line, built at run time so no source line holds one.
    fn armor(edge: &str) -> String {
        format!("-----{edge} OPENSSH {}-----", "PRIVATE KEY")
    }

    const ED25519: &str =
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAICD29lt5OZYTVXrSmdXtTtdLlP8lMza+VZmqZwGOeTRI t";
    const RSA_3072: &str = "ssh-rsa AAAAB3NzaC1yc2EAAAADAQABAAABgQDRWiRTF4mnh9Y6b1zYar5DJFQHD9kGXFwT9DL6NSLdgCOUcHknHlmuQIbQZghiTKy2t3wkjYX80sqMFEcr39wVjK1DpE5QNA8Y0H13KDAUdZOSOMm40LrceC/+oNmP3+xY13dvHIfPTjv7a3EK912GUKch1C3x4ak0GXAyanbgkpn7D/LkIV6D7M2gwGuxP4MqodwfJULQVUv7vOWk1jUYcnBcWH0UJEC866dFDS01injbMVmmyQa5bfyoH4Ys6ekH4MUuDAL3DagLbpb/fhHXAn5Owb9UPs08y8Bve17ShvNYqtym/MORgQhVI4BwIdrXznernVJQARhW0q4vh+oFcv07WJnNIw1H+SaBBaWG+jzHoesH+apywg+0uxm/IdFF7uW4IuWX0Seyd8igOkOcMnr9AuRy5/23+YMZRHha6gobnrqTZe4NyskteuDQV4U/S0zgDIOfV6wk+iR+keG5X6RZtbv6Bun2KIUl3L/6Hk2m+jkKa6RkuYeb+qY5RO8= r";
    const RSA_2048: &str = "ssh-rsa AAAAB3NzaC1yc2EAAAADAQABAAABAQC6FLSGv8sqmZsW61Tt71HJO3U0oif5/pXTB/wWRpIjikJmQT7byFMXQYaPwBPwRLElEF0EWCPtLqGgJqvModIuBx3Qff/5xrAahUWfcbrDaIz4wuVjpiQQ4Mj8rcQG2z6U4DQbynF7kbwQzfHzh32nRh9R97yv0KsUY2QJitk4+IywQICvKssTb97Zo1qxD4H2gzxSUB1v04DX1hnT71FJcXlCJvp2Za8dJsfgLArK/WDiFHwdu3mIMHeemwCgQbzfiUo5TlppVPJoPHMZfK93nq2KXKEkmuXwkQNI9QHaKjHj3Z7FVpNZXmIl0xxTNjCEenQa7MMm9cIOB7oTtMdx r";
    const ECDSA_384: &str = "ecdsa-sha2-nistp384 AAAAE2VjZHNhLXNoYTItbmlzdHAzODQAAAAIbmlzdHAzODQAAABhBKuE6h/911W0IzOlOAB1l8rEdvFonR2T29IPwm01Bw3rvlSC/GyfevE66ME7FYz9A/UN22ossdhxSk9yhtTJqIUUT2h+KAhOKpgVd0kqPo2wSl9xte3NDioZ9jg3ql80lg== e";

    #[test]
    fn fingerprints_match_ssh_keygen() {
        let key = PublicKey::parse(ED25519).unwrap();
        assert_eq!(
            key.fingerprint(),
            "SHA256:IC9vT/YiPWEydKGQcuQoeCzaCXQWFAJBh307CT28RS4"
        );
        assert_eq!(
            key.openssh_line(),
            "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAICD29lt5OZYTVXrSmdXtTtdLlP8lMza+VZmqZwGOeTRI"
        );
        assert_eq!(
            PublicKey::parse(RSA_3072).unwrap().fingerprint(),
            "SHA256:Y+voufCwctf6UUjENW4O9tYx1qgHyqicMAbIE77CqM8"
        );
        assert_eq!(
            PublicKey::parse(ECDSA_384).unwrap().fingerprint(),
            "SHA256:orvRGNu51Cl16kxSGAbgIPk09iPa8syuA4+dr/7xMUE"
        );
    }

    #[test]
    fn refuses_private_keys_certificates_and_weak_or_unknown_types() {
        let private = format!(
            "{}\nb3BlbnNzaC1rZXktdjEAAAAA\n{}\n",
            armor("BEGIN"),
            armor("END")
        );
        assert!(
            PublicKey::parse(&private)
                .unwrap_err()
                .to_string()
                .contains("private key")
        );
        let cert =
            "ssh-ed25519-cert-v01@openssh.com AAAAIHNzaC1lZDI1NTE5LWNlcnQtdjAxQG9wZW5zc2guY29t";
        assert!(
            PublicKey::parse(cert)
                .unwrap_err()
                .to_string()
                .contains("certificate")
        );
        assert!(
            PublicKey::parse(RSA_2048)
                .unwrap_err()
                .to_string()
                .contains("at least 3072 bits; this one has 2048")
        );
        let dss = "ssh-dss AAAAB3NzaC1kc3MAAAA=";
        assert!(
            PublicKey::parse(dss)
                .unwrap_err()
                .to_string()
                .contains("unsupported key type")
        );
        // The outer type must match the encoded one.
        let relabeled = ED25519.replacen("ssh-ed25519", "ssh-rsa", 1);
        assert!(PublicKey::parse(&relabeled).is_err());
        assert!(PublicKey::parse(&format!("{ED25519}\n{ED25519}")).is_err());
        assert!(PublicKey::parse("ssh-ed25519 !!!").is_err());
    }

    #[test]
    fn reads_only_the_public_key_file() {
        let dir = tempfile::tempdir().unwrap();
        let identity = dir.path().join("key");
        // A private key file that is not valid: reading the `.pub` never opens it.
        fs::write(&identity, armor("BEGIN")).unwrap();
        fs::write(public_key_path(&identity), format!("{ED25519}\n")).unwrap();
        assert_eq!(
            read_public_key(&identity).unwrap(),
            PublicKey::parse(ED25519).unwrap()
        );
        assert_eq!(
            read_public_key(&public_key_path(&identity)).unwrap(),
            PublicKey::parse(ED25519).unwrap()
        );
        // A `.pub` that holds a private key is refused.
        fs::write(public_key_path(&identity), format!("{}\n", armor("BEGIN"))).unwrap();
        assert!(read_public_key(&identity).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn generation_writes_private_files_and_refuses_to_overwrite() {
        use std::os::unix::fs::PermissionsExt;
        let home = tempfile::tempdir().unwrap();
        let dir = home.path().join("ssh");
        let identity = dir.join("id_ed25519");
        generate_ed25519(&identity, false, "test").unwrap();
        let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&dir), 0o700);
        assert_eq!(mode(&identity), 0o600);
        let first = read_public_key(&identity).unwrap();
        assert_eq!(first.openssh_line().split(' ').next(), Some("ssh-ed25519"));
        // Only the key files remain: the staging directory is gone.
        let mut names: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        assert_eq!(names, ["id_ed25519", "id_ed25519.pub"]);

        let error = generate_ed25519(&identity, false, "test").unwrap_err();
        assert!(error.to_string().contains("--force"), "{error}");
        assert_eq!(read_public_key(&identity).unwrap(), first);

        generate_ed25519(&identity, true, "test").unwrap();
        assert_ne!(read_public_key(&identity).unwrap(), first);
        assert_eq!(mode(&identity), 0o600);
    }

    #[test]
    fn generation_keeps_a_lone_public_key() {
        // The private key lives in an agent; only `work.pub` is on disk.
        let home = tempfile::tempdir().unwrap();
        let identity = home.path().join("work");
        fs::write(public_key_path(&identity), format!("{ED25519}\n")).unwrap();
        let error = generate_ed25519(&identity, false, "test").unwrap_err();
        assert!(
            error.to_string().contains("work.pub already exists"),
            "{error}"
        );
        assert!(!path_exists(&identity));
        assert_eq!(
            fs::read_to_string(public_key_path(&identity)).unwrap(),
            format!("{ED25519}\n")
        );
    }

    #[test]
    fn a_public_key_path_is_refused_where_a_private_key_is_needed() {
        let home = tempfile::tempdir().unwrap();
        let identity = home.path().join("key.pub");
        let error = generate_ed25519(&identity, false, "test").unwrap_err();
        assert!(
            error.to_string().contains("pass the private key path"),
            "{error}"
        );
        assert!(!path_exists(&identity));
        assert!(require_private_key_path(&home.path().join("key")).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn generation_never_writes_through_a_symlink() {
        let home = tempfile::tempdir().unwrap();
        let target = home.path().join("target");
        fs::write(&target, "keep").unwrap();
        let identity = home.path().join("id_ed25519");
        std::os::unix::fs::symlink(&target, &identity).unwrap();

        assert!(generate_ed25519(&identity, false, "test").is_err());
        assert_eq!(fs::read_to_string(&target).unwrap(), "keep");

        generate_ed25519(&identity, true, "test").unwrap();
        assert_eq!(fs::read_to_string(&target).unwrap(), "keep");
        assert!(
            !fs::symlink_metadata(&identity)
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_symlinked_key_directory_is_refused() {
        let home = tempfile::tempdir().unwrap();
        let real = home.path().join("real");
        fs::create_dir(&real).unwrap();
        let link = home.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        assert!(generate_ed25519(&link.join("id_ed25519"), false, "test").is_err());
        assert!(!real.join("id_ed25519").exists());
    }
}
