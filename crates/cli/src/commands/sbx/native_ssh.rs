use crate::error::{CliError, Result};

/// Maximum length for a value interpolated into the generated SSH config.
const MAX_CONFIG_VALUE_LEN: usize = 128;

/// A sandbox id becomes a file name, a known_hosts key and an SSH config value.
pub fn validate_sandbox_id(sandbox_id: &str) -> Result<()> {
    validate_config_value("sandbox id", sandbox_id)
}

/// The files and command line a certificate SSH config points at.
pub struct ProxySshConfig<'a> {
    /// The canonical sandbox id: the certificate principal and the known_hosts key.
    pub sandbox_id: &'a str,
    pub name: Option<&'a str>,
    pub host_alias: Option<&'a str>,
    /// The `tl` program path, unquoted.
    pub program: &'a str,
    /// Global `tl` flags placed before `sbx`, each a single safe token.
    pub global_args: &'a [String],
    /// Set when the user chose a key with `--identity`, so `ssh-cert` uses the same key.
    pub identity_override: Option<&'a str>,
    pub identity_file: &'a str,
    /// The OpenSSH certificate file (`CertificateFile`).
    pub signed_key_file: &'a str,
    pub known_hosts_file: &'a str,
}

/// An OpenSSH config block that connects through `tl sbx ssh-proxy` with a short-lived
/// user certificate.
///
/// ssh reads `CertificateFile` before it starts `ProxyCommand`, so the `Match ... exec` line
/// runs `tl sbx ssh-cert` first: it refreshes the certificate and the sandbox's host key
/// before each connection.
pub fn format_proxy_ssh_config(config: &ProxySshConfig<'_>) -> Result<String> {
    validate_config_value("sandbox id", config.sandbox_id)?;
    let host_alias = match config.host_alias {
        Some(alias) => alias.trim().to_string(),
        None => format!("tl-{}", config.name.unwrap_or(config.sandbox_id)),
    };
    validate_config_value("host alias", &host_alias)?;
    validate_path_value("tl program path", config.program)?;
    for arg in config.global_args {
        validate_command_token(arg)?;
    }
    for (label, path) in [
        ("identity file", config.identity_file),
        ("certificate file", config.signed_key_file),
        ("known hosts file", config.known_hosts_file),
    ] {
        validate_path_value(label, path)?;
    }

    let id = config.sandbox_id;
    let global = config
        .global_args
        .iter()
        .map(|arg| format!(" {arg}"))
        .collect::<String>();
    let identity = match config.identity_override {
        Some(path) => {
            validate_path_value("identity file", path)?;
            format!(" --identity {}", quote_word(path, false))
        }
        None => String::new(),
    };
    let proxy_command = format!(
        "{}{global} sbx ssh-proxy {id}",
        quote_word(config.program, false)
    );
    let cert_command = format!(
        "{}{global} sbx ssh-cert{} {id}",
        quote_word(config.program, true),
        identity.replace('"', "\\\"")
    );

    let lines = [
        format!("Host {host_alias}"),
        "    User tl-user".to_string(),
        format!("    ProxyCommand {proxy_command}"),
        format!("    CertificateFile \"{}\"", config.signed_key_file),
        format!("    IdentityFile \"{}\"", config.identity_file),
        "    IdentitiesOnly yes".to_string(),
        format!("    UserKnownHostsFile \"{}\"", config.known_hosts_file),
        format!("    HostKeyAlias {id}"),
        "    StrictHostKeyChecking yes".to_string(),
        "    ServerAliveInterval 30".to_string(),
        "    ServerAliveCountMax 3".to_string(),
        format!("Match host {host_alias} exec \"{cert_command}\""),
    ];
    Ok(format!("{}\n", lines.join("\n")))
}

/// One program path or argument as a shell word. POSIX shells take single quotes; Windows
/// takes double quotes, escaped when the word sits inside the double-quoted `exec` value.
fn quote_word(value: &str, inside_double_quotes: bool) -> String {
    if cfg!(windows) {
        if inside_double_quotes {
            format!("\\\"{value}\\\"")
        } else {
            format!("\"{value}\"")
        }
    } else {
        format!("'{value}'")
    }
}

/// Paths go into quoted SSH config values and shell commands. Quotes and control characters
/// would end the value early, and ssh expands `%` tokens in these values.
fn validate_path_value(label: &str, value: &str) -> Result<()> {
    if value.is_empty() {
        return Err(CliError::usage(format!("{label} must not be empty")));
    }
    if value
        .chars()
        .any(|ch| ch.is_control() || matches!(ch, '\'' | '"' | '%'))
    {
        return Err(CliError::usage(format!(
            "{label} `{}` contains a quote, `%` or control character; move it to a plain path",
            value.escape_debug()
        )));
    }
    Ok(())
}

/// Global flags such as `--context dev` or `--api-url https://api.example`, written
/// unquoted into the generated commands.
fn validate_command_token(value: &str) -> Result<()> {
    let safe = !value.is_empty()
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.' | '/' | ':'));
    if !safe {
        return Err(CliError::usage(format!(
            "`{}` cannot be written into an SSH config; only letters, digits, `-`, `_`, `.`, `/` and `:` are allowed",
            value.escape_debug()
        )));
    }
    Ok(())
}

/// Allowlist for values interpolated into the generated SSH configuration.
/// Server-controlled values (sandbox name, sandbox id) can carry hostile
/// payloads — including interior newlines that would start a new SSH
/// directive such as `ProxyCommand` — so only `[A-Za-z0-9._-]` is accepted,
/// the value must not start with `-`, and its length is capped.
fn validate_config_value(label: &str, value: &str) -> Result<()> {
    if value.is_empty() {
        return Err(CliError::usage(format!("{label} must not be empty")));
    }
    if value.len() > MAX_CONFIG_VALUE_LEN {
        return Err(CliError::usage(format!(
            "{label} must be at most {MAX_CONFIG_VALUE_LEN} characters"
        )));
    }
    if value.starts_with('-') {
        return Err(CliError::usage(format!(
            "{label} must not start with a hyphen"
        )));
    }
    if !value
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.'))
    {
        return Err(CliError::usage(format!(
            "{label} `{value}` contains unsupported characters; only letters, digits, `-`, `_`, and `.` are allowed"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{ProxySshConfig, format_proxy_ssh_config};

    fn proxy_config<'a>(
        name: Option<&'a str>,
        program: &'a str,
        global_args: &'a [String],
        identity_override: Option<&'a str>,
    ) -> ProxySshConfig<'a> {
        ProxySshConfig {
            sandbox_id: "sbx123",
            name,
            host_alias: None,
            program,
            global_args,
            identity_override,
            identity_file: "/home/u/.config/tensorlake/ssh/id_ed25519",
            signed_key_file: "/home/u/.config/tensorlake/ssh/id_ed25519-sbx123-cert.pub",
            known_hosts_file: "/home/u/.config/tensorlake/ssh/known_hosts",
        }
    }

    #[cfg(unix)]
    #[test]
    fn certificate_config_refreshes_the_certificate_before_the_proxy() {
        let args = ["--context".to_string(), "dev".to_string()];
        let config =
            format_proxy_ssh_config(&proxy_config(Some("web"), "/opt/my tools/tl", &args, None))
                .expect("config");
        assert_eq!(
            config,
            concat!(
                "Host tl-web\n",
                "    User tl-user\n",
                "    ProxyCommand '/opt/my tools/tl' --context dev sbx ssh-proxy sbx123\n",
                "    CertificateFile \"/home/u/.config/tensorlake/ssh/id_ed25519-sbx123-cert.pub\"\n",
                "    IdentityFile \"/home/u/.config/tensorlake/ssh/id_ed25519\"\n",
                "    IdentitiesOnly yes\n",
                "    UserKnownHostsFile \"/home/u/.config/tensorlake/ssh/known_hosts\"\n",
                "    HostKeyAlias sbx123\n",
                "    StrictHostKeyChecking yes\n",
                "    ServerAliveInterval 30\n",
                "    ServerAliveCountMax 3\n",
                "Match host tl-web exec \"'/opt/my tools/tl' --context dev sbx ssh-cert sbx123\"\n",
            )
        );
    }

    #[cfg(unix)]
    #[test]
    fn certificate_config_passes_a_chosen_identity_to_ssh_cert() {
        let config = format_proxy_ssh_config(&proxy_config(
            None,
            "/usr/local/bin/tl",
            &[],
            Some("/home/u/.ssh/sbx key"),
        ))
        .expect("config");
        assert!(config.contains("Host tl-sbx123\n"), "{config}");
        assert!(
            config.ends_with(
                "Match host tl-sbx123 exec \"'/usr/local/bin/tl' sbx ssh-cert --identity '/home/u/.ssh/sbx key' sbx123\"\n"
            ),
            "{config}"
        );
    }

    #[test]
    fn certificate_config_rejects_values_that_break_out_of_quotes() {
        for program in ["/tmp/a'b/tl", "/tmp/a\"b/tl", "/tmp/%h/tl", "/tmp/a\nb/tl"] {
            let error = format_proxy_ssh_config(&proxy_config(None, program, &[], None))
                .expect_err("must reject program path");
            assert!(error.to_string().contains("tl program path"), "{error}");
        }
        let error = format_proxy_ssh_config(&proxy_config(
            Some("evil\n    ProxyCommand sh"),
            "/usr/bin/tl",
            &[],
            None,
        ))
        .expect_err("must reject name");
        assert!(error.to_string().contains("unsupported characters"));
        let args = ["--context".to_string(), "dev;rm".to_string()];
        assert!(format_proxy_ssh_config(&proxy_config(None, "/usr/bin/tl", &args, None)).is_err());
        assert!(
            format_proxy_ssh_config(&proxy_config(
                None,
                "/usr/bin/tl",
                &[],
                Some("/home/u/%d/key")
            ))
            .is_err()
        );
        let mut config = proxy_config(None, "/usr/bin/tl", &[], None);
        config.host_alias = Some("-leading-hyphen");
        let error = format_proxy_ssh_config(&config).expect_err("must reject alias");
        assert!(error.to_string().contains("must not start with a hyphen"));
        let long = "a".repeat(129);
        config.host_alias = Some(&long);
        let error = format_proxy_ssh_config(&config).expect_err("must reject alias");
        assert!(error.to_string().contains("at most 128"));
    }
}
