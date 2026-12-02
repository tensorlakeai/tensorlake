//! CLI commands for Tensorlake Sandbox Observability & Runtime Security (`tl security`).

use std::path::PathBuf;

use clap::Subcommand;
use comfy_table::Cell;
use serde_json::Value;
use tensorlake::ClientBuilder;
use tensorlake::observability::{
    AttachShellCommandOptions, BandwidthUsageParams, CreateBootstrapTokenRequest,
    CreateProxyKeyRequest, CreateSigningKeyRequest, ListAlertsParams, ListAuditLogsParams,
    ListResponsesParams, ObservabilityClient, SearchFlowsParams, build_attach_shell_command,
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

    /// Read process, network, package delta, metric, and alert events for a sandbox
    Timeline {
        /// Sandbox ID
        sandbox_id: String,

        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },

    /// Read the CycloneDX Software Bill of Materials (SBOM) for a sandbox
    Sbom {
        /// Sandbox ID
        sandbox_id: String,

        /// Output raw CycloneDX JSON
        #[arg(long)]
        json: bool,
    },

    /// List vulnerabilities for a sandbox, optionally filtered to loaded files
    Vulns {
        /// Sandbox ID
        sandbox_id: String,

        /// Only show CVEs in packages that were loaded at runtime
        #[arg(long)]
        only_in_use: bool,

        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },

    /// Search network connections across sandboxes by domain, IP, or TLS JA4 fingerprint
    Flows {
        /// Domain or hostname substring (matches DNS, TLS SNI, or HTTP Host)
        #[arg(long)]
        domain: Option<String>,

        /// Exact destination IP address
        #[arg(long)]
        ip: Option<String>,

        /// Exact TLS JA4 client fingerprint
        #[arg(long)]
        ja4: Option<String>,

        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },

    /// Search installed packages across sandboxes by package name or purl
    Packages {
        /// Package name or purl substring (for example, openssl or urllib3)
        name: String,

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

    /// Save or inspect forensic snapshots
    #[command(subcommand)]
    Forensics(ForensicsCommands),

    /// List automatic containment actions executed for sandboxes
    Responses {
        /// Filter by sandbox ID
        #[arg(long)]
        sandbox_id: Option<String>,

        /// Maximum records to return
        #[arg(long, default_value_t = 50)]
        limit: usize,

        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },

    /// Inspect or lock learned behavioral baselines per template_id
    #[command(subcommand)]
    Baselines(BaselinesCommands),

    /// Inspect or verify administrative policy and key audit logs
    #[command(subcommand, name = "audit-logs")]
    AuditLogs(AuditLogsCommands),

    /// List built-in and custom detection rules
    Rules {
        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },

    /// Inspect or manage project security policy
    #[command(subcommand)]
    Policy(SecurityPolicyCommands),

    /// Mint a short-lived bootstrap token (and optional proxy token) for a sandbox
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

    /// Manage local signing keys (OBSD_SEED_KEY)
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
pub enum ForensicsCommands {
    /// List saved forensic snapshots
    #[command(alias = "ls")]
    List {
        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },
    /// Read the full bundle for a forensic snapshot
    Get {
        /// Snapshot ID
        snapshot_id: String,
    },
    /// Save an on-demand forensic snapshot for a sandbox
    Capture {
        /// Sandbox ID
        sandbox_id: String,
    },
}

#[derive(Subcommand)]
pub enum BaselinesCommands {
    /// List learned template baselines
    #[command(alias = "ls")]
    List {
        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },
    /// Read the learned commands and domains for a template_id
    Get {
        /// Template ID
        template_id: String,
    },
    /// Lock a template baseline into alert, enforce, or learn mode
    Lock {
        /// Template ID
        template_id: String,
        /// Mode (alert, enforce, learn)
        #[arg(long, default_value = "alert")]
        mode: String,
    },
    /// Delete a template baseline
    #[command(alias = "rm")]
    Delete {
        /// Template ID
        template_id: String,
    },
}

#[derive(Subcommand)]
pub enum AuditLogsCommands {
    /// List administrative audit log entries
    #[command(alias = "ls")]
    List {
        /// Filter by action name
        #[arg(long)]
        action: Option<String>,
        /// Filter by actor
        #[arg(long)]
        actor: Option<String>,
        /// Maximum entries to return
        #[arg(long, default_value_t = 50)]
        limit: usize,
        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },
    /// Verify the integrity of the audit log hash chain
    Verify,
}

#[derive(Subcommand)]
pub enum SecurityPolicyCommands {
    /// Print the effective project security policy
    Get,
    /// Replace the project security policy from a JSON file (or '-' for stdin)
    Set {
        /// Path to policy JSON file (or '-' to read from stdin)
        file: PathBuf,
    },
    /// Reset project security policy to defaults
    Delete,
}

#[derive(Subcommand)]
pub enum SigningKeysCommands {
    /// List registered signing keys
    #[command(alias = "ls")]
    List {
        /// Output raw JSON
        #[arg(long)]
        json: bool,
    },
    /// Create a new signing key (displays OBSD_SEED_KEY once)
    Create {
        /// Friendly label for this signing key
        #[arg(long, default_value = "")]
        name: String,
    },
    /// Revoke a signing key by kid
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

fn prop_val<'a>(comp: &'a Value, prop_name: &str) -> &'a str {
    comp.get("properties")
        .and_then(|v| v.as_array())
        .and_then(|arr| {
            arr.iter().find_map(|p| {
                if p.get("name").and_then(|n| n.as_str()) == Some(prop_name) {
                    p.get("value").and_then(|val| val.as_str())
                } else {
                    None
                }
            })
        })
        .unwrap_or("-")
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
            let mut table = new_table(&["Sandbox ID", "Provider", "OS", "Packages", "Alerts"]);
            for s in &sandboxes {
                let id = s.get("sandbox_id").and_then(|v| v.as_str()).unwrap_or("-");
                let prv = s.get("provider").and_then(|v| v.as_str()).unwrap_or("-");
                let os = s
                    .get("os_pretty_name")
                    .and_then(|v| v.as_str())
                    .filter(|v| !v.is_empty())
                    .or_else(|| s.get("kernel_release").and_then(|v| v.as_str()))
                    .unwrap_or("-");
                let pkgs = s
                    .get("sbom_item_count")
                    .and_then(|v| v.as_i64())
                    .map(|n| n.to_string())
                    .unwrap_or_else(|| "0".to_string());
                let alerts = s
                    .get("alert_count")
                    .and_then(|v| v.as_i64())
                    .map(|n| n.to_string())
                    .unwrap_or_else(|| "0".to_string());
                table.add_row(vec![
                    Cell::new(id),
                    Cell::new(prv),
                    Cell::new(os),
                    Cell::new(pkgs),
                    Cell::new(alerts),
                ]);
            }
            println!("{table}");
            Ok(())
        }
        SecurityCommands::Timeline { sandbox_id, json } => {
            let res = client.get_timeline(&sandbox_id).await?;
            if json {
                return print_pretty_json(&res);
            }
            let procs = res
                .get("proc_events")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let flows = res
                .get("net_flows")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let deltas = res
                .get("sbom_deltas")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let alerts = res
                .get("alerts")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();

            println!(
                "Sandbox {sandbox_id}: {} processes, {} connections, {} runtime package changes, {} alerts",
                procs.len(),
                flows.len(),
                deltas.len(),
                alerts.len()
            );
            if !procs.is_empty() {
                let mut table = new_table(&["PID", "Binary", "Path", "Command"]);
                for p in procs.iter().take(50) {
                    let pid = p
                        .get("pid")
                        .and_then(|v| v.as_i64())
                        .map(|n| n.to_string())
                        .unwrap_or_else(|| "-".to_string());
                    let comm = p.get("comm").and_then(|v| v.as_str()).unwrap_or("-");
                    let path = p.get("exe_path").and_then(|v| v.as_str()).unwrap_or("-");
                    let cmdline = p.get("cmdline").and_then(|v| v.as_str()).unwrap_or("-");
                    table.add_row(vec![
                        Cell::new(pid),
                        Cell::new(comm),
                        Cell::new(path),
                        Cell::new(cmdline),
                    ]);
                }
                println!("\nProcesses:");
                println!("{table}");
            }
            if !flows.is_empty() {
                let mut table = new_table(&["Process", "Proto", "Destination", "Domain / SNI", "TX/RX Bytes"]);
                for f in flows.iter().take(50) {
                    let comm = f.get("comm").and_then(|v| v.as_str()).unwrap_or("-");
                    let proto = f.get("proto").and_then(|v| v.as_str()).unwrap_or("-");
                    let ip = f.get("dst_ip").and_then(|v| v.as_str()).unwrap_or("-");
                    let port = f
                        .get("dst_port")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0);
                    let dom = f
                        .get("tls_sni")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.is_empty())
                        .or_else(|| {
                            f.get("dns_domain")
                                .and_then(|v| v.as_str())
                                .filter(|s| !s.is_empty())
                        })
                        .or_else(|| {
                            f.get("http_host")
                                .and_then(|v| v.as_str())
                                .filter(|s| !s.is_empty())
                        })
                        .unwrap_or("-");
                    let tx = f.get("bytes_tx").and_then(|v| v.as_i64()).unwrap_or(0);
                    let rx = f.get("bytes_rx").and_then(|v| v.as_i64()).unwrap_or(0);
                    table.add_row(vec![
                        Cell::new(comm),
                        Cell::new(proto),
                        Cell::new(format!("{ip}:{port}")),
                        Cell::new(dom),
                        Cell::new(format!("{tx}/{rx}")),
                    ]);
                }
                println!("\nNetwork connections:");
                println!("{table}");
            }
            Ok(())
        }
        SecurityCommands::Sbom { sandbox_id, json } => {
            let res = client.get_sbom(&sandbox_id).await?;
            if json {
                return print_pretty_json(&res);
            }
            let comps = res
                .get("components")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            if comps.is_empty() {
                println!("no SBOM components found for {sandbox_id}");
                return Ok(());
            }
            let mut table = new_table(&["Ecosystem", "Name", "Version", "Source", "In Use"]);
            for c in &comps {
                let eco = prop_val(c, "obsd:ecosystem");
                let name = c.get("name").and_then(|v| v.as_str()).unwrap_or("-");
                let ver = c.get("version").and_then(|v| v.as_str()).unwrap_or("-");
                let src = prop_val(c, "obsd:source");
                let in_use = prop_val(c, "obsd:in_use");
                table.add_row(vec![
                    Cell::new(eco),
                    Cell::new(name),
                    Cell::new(ver),
                    Cell::new(src),
                    Cell::new(in_use),
                ]);
            }
            println!("{table}");
            println!("{} total components (pass --json for full CycloneDX 1.5 output)", comps.len());
            Ok(())
        }
        SecurityCommands::Vulns {
            sandbox_id,
            only_in_use,
            json,
        } => {
            let res = client.get_sandbox_vulns(&sandbox_id, only_in_use).await?;
            if json {
                return print_pretty_json(&res);
            }
            let Some(prio) = res.get("prioritized").filter(|v| !v.is_null()) else {
                println!("vulnerability scan has not completed yet for {sandbox_id}");
                return Ok(());
            };
            let total = prio
                .get("total_vuln_count")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let reachable = prio
                .get("reachable_vuln_count")
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let findings = prio
                .get("findings")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            println!(
                "Sandbox {sandbox_id}: {reachable} in-use vulnerabilities ({total} total across image)"
            );
            if findings.is_empty() {
                return Ok(());
            }
            let mut table = new_table(&["Ecosystem", "Package", "Version", "In Use", "Advisories"]);
            for f in &findings {
                let eco = f.get("ecosystem").and_then(|v| v.as_str()).unwrap_or("-");
                let name = f.get("name").and_then(|v| v.as_str()).unwrap_or("-");
                let ver = f.get("version").and_then(|v| v.as_str()).unwrap_or("-");
                let in_use = if f.get("in_use").and_then(|v| v.as_bool()).unwrap_or(false) {
                    "yes"
                } else {
                    "no"
                };
                let adv = f
                    .get("advisories")
                    .and_then(|v| v.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|x| x.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    })
                    .unwrap_or_else(|| "-".to_string());
                table.add_row(vec![
                    Cell::new(eco),
                    Cell::new(name),
                    Cell::new(ver),
                    Cell::new(in_use),
                    Cell::new(adv),
                ]);
            }
            println!("{table}");
            Ok(())
        }
        SecurityCommands::Flows {
            domain,
            ip,
            ja4,
            json,
        } => {
            let res = client
                .search_flows(&SearchFlowsParams { domain, ip, ja4 })
                .await?;
            if json {
                return print_pretty_json(&res);
            }
            let flows = res
                .get("flows")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            if flows.is_empty() {
                println!("no matching network connections found");
                return Ok(());
            }
            let mut table =
                new_table(&["Sandbox ID", "Process", "Proto", "Destination", "Domain / SNI"]);
            for f in &flows {
                let sbx = f.get("sandbox_id").and_then(|v| v.as_str()).unwrap_or("-");
                let comm = f.get("comm").and_then(|v| v.as_str()).unwrap_or("-");
                let proto = f.get("proto").and_then(|v| v.as_str()).unwrap_or("-");
                let dst_ip = f.get("dst_ip").and_then(|v| v.as_str()).unwrap_or("-");
                let dst_port = f.get("dst_port").and_then(|v| v.as_i64()).unwrap_or(0);
                let dom = f
                    .get("tls_sni")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .or_else(|| {
                        f.get("dns_domain")
                            .and_then(|v| v.as_str())
                            .filter(|s| !s.is_empty())
                    })
                    .or_else(|| {
                        f.get("http_host")
                            .and_then(|v| v.as_str())
                            .filter(|s| !s.is_empty())
                    })
                    .unwrap_or("-");
                table.add_row(vec![
                    Cell::new(sbx),
                    Cell::new(comm),
                    Cell::new(proto),
                    Cell::new(format!("{dst_ip}:{dst_port}")),
                    Cell::new(dom),
                ]);
            }
            println!("{table}");
            Ok(())
        }
        SecurityCommands::Packages { name, json } => {
            let res = client.search_packages(&name).await?;
            if json {
                return print_pretty_json(&res);
            }
            let matches = res
                .get("matches")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            if matches.is_empty() {
                println!("no sandboxes found matching package '{name}'");
                return Ok(());
            }
            let mut table = new_table(&[
                "Sandbox ID",
                "Provider",
                "Ecosystem",
                "Package",
                "Version",
                "Source",
            ]);
            for m in &matches {
                let sbx = m.get("sandbox_id").and_then(|v| v.as_str()).unwrap_or("-");
                let prv = m.get("provider").and_then(|v| v.as_str()).unwrap_or("-");
                let eco = m.get("ecosystem").and_then(|v| v.as_str()).unwrap_or("-");
                let pkg = m.get("name").and_then(|v| v.as_str()).unwrap_or("-");
                let ver = m.get("version").and_then(|v| v.as_str()).unwrap_or("-");
                let src = m.get("source").and_then(|v| v.as_str()).unwrap_or("-");
                table.add_row(vec![
                    Cell::new(sbx),
                    Cell::new(prv),
                    Cell::new(eco),
                    Cell::new(pkg),
                    Cell::new(ver),
                    Cell::new(src),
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
                    format: format.clone(),
                    limit: Some(limit),
                })
                .await?;
            if json || format.is_some() {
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
        SecurityCommands::Forensics(sub) => match sub {
            ForensicsCommands::List { json } => {
                let res = client.list_forensics().await?;
                if json {
                    return print_pretty_json(&res);
                }
                let rows = res
                    .get("forensics")
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_default();
                if rows.is_empty() {
                    println!("no forensic snapshots found");
                    return Ok(());
                }
                let mut table = new_table(&["Snapshot ID", "Sandbox ID", "Rule", "Action"]);
                for r in &rows {
                    let id = r.get("id").and_then(|v| v.as_str()).unwrap_or("-");
                    let sbx = r.get("sandbox_id").and_then(|v| v.as_str()).unwrap_or("-");
                    let rule = r.get("trigger_rule").and_then(|v| v.as_str()).unwrap_or("-");
                    let act = r
                        .get("trigger_action")
                        .and_then(|v| v.as_str())
                        .unwrap_or("-");
                    table.add_row(vec![
                        Cell::new(id),
                        Cell::new(sbx),
                        Cell::new(rule),
                        Cell::new(act),
                    ]);
                }
                println!("{table}");
                Ok(())
            }
            ForensicsCommands::Get { snapshot_id } => {
                let res = client.get_forensic_detail(&snapshot_id).await?;
                print_pretty_json(&res)
            }
            ForensicsCommands::Capture { sandbox_id } => {
                let res = client.trigger_forensic_snapshot(&sandbox_id).await?;
                print_pretty_json(&res)
            }
        },
        SecurityCommands::Responses {
            sandbox_id,
            limit,
            json,
        } => {
            let res = client
                .list_responses(&ListResponsesParams {
                    sandbox_id,
                    limit: Some(limit),
                })
                .await?;
            if json {
                return print_pretty_json(&res);
            }
            let rows = res
                .get("responses")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            if rows.is_empty() {
                println!("no containment actions recorded");
                return Ok(());
            }
            let mut table = new_table(&["Sandbox ID", "Rule ID", "Action", "Status"]);
            for r in &rows {
                let sbx = r.get("sandbox_id").and_then(|v| v.as_str()).unwrap_or("-");
                let rule = r.get("rule_id").and_then(|v| v.as_str()).unwrap_or("-");
                let act = r.get("action").and_then(|v| v.as_str()).unwrap_or("-");
                let status = r.get("status").and_then(|v| v.as_str()).unwrap_or("-");
                table.add_row(vec![
                    Cell::new(sbx),
                    Cell::new(rule),
                    Cell::new(act),
                    Cell::new(status),
                ]);
            }
            println!("{table}");
            Ok(())
        }
        SecurityCommands::Baselines(sub) => match sub {
            BaselinesCommands::List { json } => {
                let res = client.list_baselines().await?;
                if json {
                    return print_pretty_json(&res);
                }
                let rows = res
                    .get("baselines")
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_default();
                if rows.is_empty() {
                    println!("no template baselines found");
                    return Ok(());
                }
                let mut table = new_table(&["Template ID", "Mode", "Processes", "Domains"]);
                for r in &rows {
                    let tpl = r.get("template_id").and_then(|v| v.as_str()).unwrap_or("-");
                    let mode = r.get("mode").and_then(|v| v.as_str()).unwrap_or("-");
                    let procs = r
                        .get("allowed_exe_count")
                        .or_else(|| r.get("exe_count"))
                        .and_then(|v| v.as_i64())
                        .map(|n| n.to_string())
                        .unwrap_or_else(|| "-".to_string());
                    let doms = r
                        .get("allowed_domain_count")
                        .or_else(|| r.get("domain_count"))
                        .and_then(|v| v.as_i64())
                        .map(|n| n.to_string())
                        .unwrap_or_else(|| "-".to_string());
                    table.add_row(vec![
                        Cell::new(tpl),
                        Cell::new(mode),
                        Cell::new(procs),
                        Cell::new(doms),
                    ]);
                }
                println!("{table}");
                Ok(())
            }
            BaselinesCommands::Get { template_id } => {
                let res = client.get_baseline(&template_id).await?;
                print_pretty_json(&res)
            }
            BaselinesCommands::Lock { template_id, mode } => {
                let res = client.lock_baseline(&template_id, Some(&mode)).await?;
                print_pretty_json(&res)
            }
            BaselinesCommands::Delete { template_id } => {
                let res = client.delete_baseline(&template_id).await?;
                print_pretty_json(&res)
            }
        },
        SecurityCommands::AuditLogs(sub) => match sub {
            AuditLogsCommands::List {
                action,
                actor,
                limit,
                json,
            } => {
                let res = client
                    .list_audit_logs(&ListAuditLogsParams {
                        action,
                        actor,
                        limit: Some(limit),
                    })
                    .await?;
                if json {
                    return print_pretty_json(&res);
                }
                let rows = res
                    .get("audit_logs")
                    .or_else(|| res.get("entries"))
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_default();
                if rows.is_empty() {
                    println!("no audit log entries found");
                    return Ok(());
                }
                let mut table = new_table(&["Seq", "Action", "Actor", "Resource"]);
                for r in &rows {
                    let seq = r
                        .get("seq_no")
                        .or_else(|| r.get("id"))
                        .and_then(|v| v.as_i64())
                        .map(|n| n.to_string())
                        .unwrap_or_else(|| "-".to_string());
                    let act = r.get("action").and_then(|v| v.as_str()).unwrap_or("-");
                    let who = r.get("actor").and_then(|v| v.as_str()).unwrap_or("-");
                    let res_id = r
                        .get("resource_id")
                        .and_then(|v| v.as_str())
                        .unwrap_or("-");
                    table.add_row(vec![
                        Cell::new(seq),
                        Cell::new(act),
                        Cell::new(who),
                        Cell::new(res_id),
                    ]);
                }
                println!("{table}");
                Ok(())
            }
            AuditLogsCommands::Verify => {
                let res = client.verify_audit_logs().await?;
                print_pretty_json(&res)
            }
        },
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
