//! CLI commands for Tensorlake Sandbox Observability & Runtime Security (`tl security`).

use std::path::PathBuf;

use clap::Subcommand;
use comfy_table::Cell;
use serde_json::Value;
use tensorlake::ClientBuilder;
use tensorlake::observability::{
    AttachShellCommandOptions, BandwidthUsageParams, CreateBootstrapTokenRequest,
    CreateProxyKeyRequest, CreateSigningKeyRequest, ListAlertsParams, ObservabilityClient,
    build_attach_shell_command,
};

use crate::auth::context::CliContext;
use crate::error::{CliError, Result};
use crate::output::table::new_table;

#[derive(Subcommand)]
pub enum SecurityCommands {
    /// List monitored sandboxes
    Sandboxes {
        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },

    /// List security alerts
    Alerts {
        /// Filter by sandbox ID
        #[arg(long)]
        sandbox_id: Option<String>,

        /// Filter by severity (critical, high, medium, low)
        #[arg(long)]
        severity: Option<String>,

        /// Output format for API response (e.g. ocsf)
        #[arg(long)]
        format: Option<String>,

        /// Maximum alerts to return
        #[arg(long, default_value_t = 50)]
        limit: usize,

        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },

    /// List built-in and custom detection rules
    Rules {
        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },

    /// Inspect or manage tenant security policy
    #[command(subcommand)]
    Policy(SecurityPolicyCommands),

    /// Mint a short-lived Flow A bootstrap token (and optional proxy token) for a sandbox
    #[command(name = "bootstrap-token")]
    BootstrapToken {
        /// Target sandbox ID to bind the token to (default "*")
        #[arg(long, default_value = "*")]
        sandbox_id: String,

        /// Sandbox provider label (tensorlake, e2b, modal, daytona, docker, generic_vm)
        #[arg(long, default_value = "generic_vm")]
        provider: String,

        /// Optional template ID for behavioral baselining
        #[arg(long, default_value = "")]
        template_id: String,

        /// Single-use bootstrap token TTL in seconds
        #[arg(long, default_value_t = 120)]
        ttl: u64,

        /// Maximum session lifetime in seconds
        #[arg(long, default_value_t = 3600)]
        max_ttl: u64,

        /// Skip minting a hosted proxy token
        #[arg(long)]
        no_proxy: bool,

        /// Print a ready-to-run shell attach command instead of JSON credentials
        #[arg(long)]
        print_attach_cmd: bool,
    },

    /// Manage Flow A Ed25519 signing keys (OBSD_SEED_KEY)
    #[command(subcommand, name = "signing-keys")]
    SigningKeys(SigningKeysCommands),

    /// Manage hosted egress proxy API keys
    #[command(subcommand, name = "proxy-keys")]
    ProxyKeys(ProxyKeysCommands),

    /// Query metered hosted proxy egress bandwidth usage
    Bandwidth {
        /// Filter by sandbox ID
        #[arg(long)]
        sandbox_id: Option<String>,

        /// Grouping bucket (hour, day, sandbox)
        #[arg(long)]
        group_by: Option<String>,

        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
pub enum SecurityPolicyCommands {
    /// Print the effective tenant security policy
    Get,
    /// Replace the tenant security policy from a JSON file (or '-' for stdin)
    Set {
        /// Path to policy JSON file (or '-' to read from stdin)
        file: PathBuf,
    },
    /// Reset tenant security policy to defaults
    Delete,
}

#[derive(Subcommand)]
pub enum SigningKeysCommands {
    /// List registered Flow A signing keys
    #[command(alias = "ls")]
    List {
        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },
    /// Create a new Flow A Ed25519 signing key (displays OBSD_SEED_KEY once)
    Create {
        /// Friendly label for this signing key
        #[arg(long, default_value = "")]
        name: String,
    },
    /// Revoke a Flow A signing key by kid
    #[command(alias = "rm")]
    Revoke {
        /// Signing key ID (kid)
        kid: String,
    },
}

#[derive(Subcommand)]
pub enum ProxyKeysCommands {
    /// List per-project hosted proxy API keys
    #[command(alias = "ls")]
    List {
        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },
    /// Create a new per-project hosted proxy API key
    Create {
        /// Friendly label for this proxy key
        #[arg(long, default_value = "")]
        name: String,
        /// Optional TTL in seconds
        #[arg(long)]
        ttl: Option<u64>,
    },
    /// Revoke a hosted proxy API key by key ID
    #[command(alias = "rm")]
    Revoke {
        /// Proxy key ID
        key_id: String,
    },
}

fn observability_client(ctx: &CliContext) -> Result<ObservabilityClient> {
    let token = ctx.bearer_token()?;
    let mut builder = ClientBuilder::new(&ctx.api_url).bearer_token(&token);
    let org_id = ctx.effective_organization_id();
    let project_id = ctx.effective_project_id();
    let use_scope_headers = ctx.personal_access_token.is_some() && ctx.api_key.is_none();
    if use_scope_headers
        && let (Some(org), Some(prj)) = (org_id.as_deref(), project_id.as_deref())
    {
        builder = builder.scope(org, prj);
    }
    let http = builder.build()?;
    let ns = if ctx.namespace == "none" || ctx.namespace == "standalone" {
        String::new()
    } else {
        ctx.namespace.clone()
    };
    Ok(ObservabilityClient::new(http, ns).with_scope(org_id, project_id))
}

fn print_pretty_json(val: &Value) -> Result<()> {
    println!(
        "{}",
        serde_json::to_string_pretty(val)
            .map_err(|e| CliError::Other(anyhow::anyhow!("failed to serialize JSON: {e}")))?
    );
    Ok(())
}

pub async fn run(ctx: &CliContext, cmd: SecurityCommands) -> Result<()> {
    let client = observability_client(ctx)?;
    match cmd {
        SecurityCommands::Sandboxes { json } => {
            let res = client.list_sandboxes().await?;
            if json {
                return print_pretty_json(&res);
            }
            let sandboxes = res
                .get("sandboxes")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            if sandboxes.is_empty() {
                println!("no monitored sandboxes found");
                return Ok(());
            }
            let mut table = new_table(&["Sandbox ID", "Provider", "Tier", "Alerts", "Status"]);
            for s in &sandboxes {
                let id = s.get("sandbox_id").and_then(|v| v.as_str()).unwrap_or("-");
                let prv = s.get("provider").and_then(|v| v.as_str()).unwrap_or("-");
                let tier = s.get("sensor_tier").and_then(|v| v.as_str()).unwrap_or("-");
                let alerts = s
                    .get("alert_count")
                    .and_then(|v| v.as_i64())
                    .map(|n| n.to_string())
                    .unwrap_or_else(|| "0".to_string());
                let status = s.get("status").and_then(|v| v.as_str()).unwrap_or("active");
                table.add_row(vec![
                    Cell::new(id),
                    Cell::new(prv),
                    Cell::new(tier),
                    Cell::new(alerts),
                    Cell::new(status),
                ]);
            }
            println!("{table}");
            Ok(())
        }
        SecurityCommands::Alerts {
            sandbox_id,
            severity,
            format,
            limit,
            json,
        } => {
            let res = client
                .list_alerts(&ListAlertsParams {
                    sandbox_id,
                    severity,
                    format,
                    limit: Some(limit),
                })
                .await?;
            if json {
                return print_pretty_json(&res);
            }
            let alerts = res
                .get("alerts")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            if alerts.is_empty() {
                println!("no security alerts found");
                return Ok(());
            }
            let mut table = new_table(&["Severity", "Rule ID", "Sandbox ID", "MITRE", "Title"]);
            for a in &alerts {
                let sev = a.get("severity").and_then(|v| v.as_str()).unwrap_or("-");
                let rule = a.get("rule_id").and_then(|v| v.as_str()).unwrap_or("-");
                let sbx = a.get("sandbox_id").and_then(|v| v.as_str()).unwrap_or("-");
                let mitre = a.get("mitre_id").and_then(|v| v.as_str()).unwrap_or("-");
                let title = a.get("title").and_then(|v| v.as_str()).unwrap_or("-");
                table.add_row(vec![
                    Cell::new(sev),
                    Cell::new(rule),
                    Cell::new(sbx),
                    Cell::new(mitre),
                    Cell::new(title),
                ]);
            }
            println!("{table}");
            Ok(())
        }
        SecurityCommands::Rules { json } => {
            let res = client.list_rules().await?;
            if json {
                return print_pretty_json(&res);
            }
            let rules = res
                .get("rules")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            if rules.is_empty() {
                println!("no detection rules found");
                return Ok(());
            }
            let mut table = new_table(&["Rule ID", "Category", "Engine", "Severity", "Action"]);
            for r in &rules {
                let id = r.get("id").and_then(|v| v.as_str()).unwrap_or("-");
                let cat = r.get("category").and_then(|v| v.as_str()).unwrap_or("-");
                let eng = r.get("engine").and_then(|v| v.as_str()).unwrap_or("-");
                let sev = r
                    .get("effective_severity")
                    .or_else(|| r.get("default_severity"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("-");
                let act = r
                    .get("configured_action")
                    .and_then(|v| v.as_str())
                    .unwrap_or("alert_only");
                table.add_row(vec![
                    Cell::new(id),
                    Cell::new(cat),
                    Cell::new(eng),
                    Cell::new(sev),
                    Cell::new(act),
                ]);
            }
            println!("{table}");
            println!("{} rules", rules.len());
            Ok(())
        }
        SecurityCommands::Policy(sub) => match sub {
            SecurityPolicyCommands::Get => {
                let res = client.get_policy().await?;
                print_pretty_json(&res)
            }
            SecurityPolicyCommands::Set { file } => {
                let raw = if file.as_os_str() == "-" {
                    let mut buf = String::new();
                    std::io::Read::read_to_string(&mut std::io::stdin(), &mut buf)
                        .map_err(|e| CliError::usage(format!("failed to read stdin: {e}")))?;
                    buf
                } else {
                    std::fs::read_to_string(&file).map_err(|e| {
                        CliError::usage(format!("failed to read {}: {e}", file.display()))
                    })?
                };
                let policy: Value = serde_json::from_str(&raw)
                    .map_err(|e| CliError::usage(format!("invalid policy JSON: {e}")))?;
                let res = client.put_policy(&policy).await?;
                print_pretty_json(&res)
            }
            SecurityPolicyCommands::Delete => {
                let res = client.delete_policy().await?;
                print_pretty_json(&res)
            }
        },
        SecurityCommands::BootstrapToken {
            sandbox_id,
            provider,
            template_id,
            ttl,
            max_ttl,
            no_proxy,
            print_attach_cmd,
        } => {
            let creds = client
                .create_bootstrap_token(&CreateBootstrapTokenRequest {
                    sandbox_id: Some(sandbox_id.clone()),
                    provider: Some(provider.clone()),
                    template_id: if template_id.is_empty() {
                        None
                    } else {
                        Some(template_id.clone())
                    },
                    ttl_s: Some(ttl),
                    max_ttl_s: Some(max_ttl),
                    include_proxy_token: Some(!no_proxy),
                    ..Default::default()
                })
                .await?;
            if print_attach_cmd {
                let endpoint = creds
                    .ingest_endpoint
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        CliError::Other(anyhow::anyhow!(
                            "server did not return ingest_endpoint; omit --print-attach-cmd to inspect raw credentials"
                        ))
                    })?;
                let mut opts =
                    AttachShellCommandOptions::new(endpoint, &creds.bootstrap_token, &sandbox_id);
                opts.provider = provider;
                opts.template_id = template_id;
                let cmd = build_attach_shell_command(&opts)?;
                println!("{cmd}");
                return Ok(());
            }
            let val = serde_json::to_value(&*creds).map_err(|e| {
                CliError::Other(anyhow::anyhow!("failed to serialize credentials: {e}"))
            })?;
            print_pretty_json(&val)
        }
        SecurityCommands::SigningKeys(sub) => match sub {
            SigningKeysCommands::List { json } => {
                let res = client.list_signing_keys().await?;
                if json {
                    return print_pretty_json(&res);
                }
                let keys = res
                    .get("keys")
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_default();
                if keys.is_empty() {
                    println!("no signing keys found");
                    return Ok(());
                }
                let mut table = new_table(&["Key ID (kid)", "Name", "Revoked"]);
                for k in &keys {
                    let kid = k.get("kid").and_then(|v| v.as_str()).unwrap_or("-");
                    let name = k.get("name").and_then(|v| v.as_str()).unwrap_or("-");
                    let rev = k
                        .get("revoked")
                        .and_then(|v| v.as_bool())
                        .map(|b| if b { "yes" } else { "no" })
                        .unwrap_or("no");
                    table.add_row(vec![Cell::new(kid), Cell::new(name), Cell::new(rev)]);
                }
                println!("{table}");
                Ok(())
            }
            SigningKeysCommands::Create { name } => {
                let res = client
                    .create_signing_key(&CreateSigningKeyRequest {
                        name,
                        ..Default::default()
                    })
                    .await?;
                print_pretty_json(&res)
            }
            SigningKeysCommands::Revoke { kid } => {
                let res = client.revoke_signing_key(&kid).await?;
                print_pretty_json(&res)
            }
        },
        SecurityCommands::ProxyKeys(sub) => match sub {
            ProxyKeysCommands::List { json } => {
                let res = client.list_proxy_keys().await?;
                if json {
                    return print_pretty_json(&res);
                }
                let keys = res
                    .get("proxy_keys")
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_default();
                if keys.is_empty() {
                    println!("no proxy keys found");
                    return Ok(());
                }
                let mut table = new_table(&["Key ID", "Prefix", "Name"]);
                for k in &keys {
                    let id = k.get("key_id").and_then(|v| v.as_str()).unwrap_or("-");
                    let prefix = k.get("key_prefix").and_then(|v| v.as_str()).unwrap_or("-");
                    let name = k.get("name").and_then(|v| v.as_str()).unwrap_or("-");
                    table.add_row(vec![Cell::new(id), Cell::new(prefix), Cell::new(name)]);
                }
                println!("{table}");
                Ok(())
            }
            ProxyKeysCommands::Create { name, ttl } => {
                let res = client
                    .create_proxy_key(&CreateProxyKeyRequest {
                        name,
                        ttl_s: ttl,
                        ..Default::default()
                    })
                    .await?;
                print_pretty_json(&res)
            }
            ProxyKeysCommands::Revoke { key_id } => {
                let res = client.revoke_proxy_key(&key_id).await?;
                print_pretty_json(&res)
            }
        },
        SecurityCommands::Bandwidth {
            sandbox_id,
            group_by,
            json,
        } => {
            let res = client
                .get_bandwidth_usage(&BandwidthUsageParams {
                    sandbox_id,
                    from: None,
                    to: None,
                    group_by,
                })
                .await?;
            if json {
                return print_pretty_json(&res);
            }
            let total = res.get("total_bytes").and_then(|v| v.as_u64()).unwrap_or(0);
            let tx = res
                .get("total_bytes_tx")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let rx = res
                .get("total_bytes_rx")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let conns = res
                .get("total_connections")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let blocked = res
                .get("total_blocked_requests")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let quota = res
                .get("monthly_quota_bytes")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            println!("Total bytes:       {total} (tx={tx}, rx={rx})");
            println!("Connections:       {conns}");
            println!("Blocked requests:  {blocked}");
            if quota > 0 {
                println!("Monthly quota:     {quota} bytes");
            } else {
                println!("Monthly quota:     unlimited");
            }
            Ok(())
        }
    }
}
