use clap::{Args, Subcommand};
use comfy_table::Cell;
use serde::Serialize;
use tensorlake::sandboxes::models::{CreateNetworkRequest, NetworkConfig, NetworkMembership};

use crate::{auth::context::CliContext, error::Result, output::table::new_table};

#[derive(Args, Debug)]
pub struct CreateArgs {
    /// Join a private network when creating the sandbox
    #[arg(long, value_name = "ID")]
    network: Option<String>,
    /// Pin the sandbox's private IPv4 address (otherwise assigned automatically)
    #[arg(long, requires = "network", value_name = "IP")]
    address: Option<std::net::Ipv4Addr>,

    /// Block all outbound internet access, including DNS
    #[arg(
        short = 'N',
        long,
        conflicts_with_all = ["network_allow", "network_deny"]
    )]
    no_internet: bool,

    /// Allow this destination. Listing internet destinations restricts internet access (repeatable)
    #[arg(
        short = 'A',
        long = "network-allow",
        visible_alias = "allow-out",
        conflicts_with = "no_internet"
    )]
    network_allow: Vec<String>,

    /// Deny outbound traffic to this IP, CIDR, or hostname (can be repeated)
    #[arg(
        short = 'D',
        long = "network-deny",
        visible_alias = "deny-out",
        conflicts_with = "no_internet"
    )]
    network_deny: Vec<String>,

    /// Allow inbound connections from this peer IPv4 address or range (repeatable)
    #[arg(long)]
    allow_in: Vec<String>,

    /// Block inbound connections from this IPv4 address or range (repeatable)
    #[arg(long)]
    deny_in: Vec<String>,
}

#[derive(Serialize)]
struct CreateWithNetwork {
    #[serde(flatten)]
    sandbox: serde_json::Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    network_membership: Option<NetworkMembership>,
    #[serde(skip_serializing_if = "Option::is_none")]
    network: Option<NetworkConfig>,
}

impl CreateArgs {
    pub fn apply(self, sandbox: serde_json::Value) -> Result<serde_json::Value> {
        let network = super::build_network_config(
            self.no_internet,
            &self.network_allow,
            &self.network_deny,
            &self.allow_in,
            &self.deny_in,
        )?;
        let network_membership = self.network.map(|network| NetworkMembership {
            network,
            address: self.address.map(|ip| ip.to_string()),
        });
        if network.is_none() && network_membership.is_none() {
            return Ok(sandbox);
        }
        Ok(serde_json::to_value(CreateWithNetwork {
            sandbox,
            network,
            network_membership,
        })?)
    }
}

#[derive(Subcommand)]
pub enum Commands {
    /// Create a network. Omit the ID or CIDR to have Tensorlake assign it.
    Create {
        id: Option<String>,
        #[arg(long)]
        cidr: Option<String>,
    },
    /// List the built-in default network and private networks in this project
    #[command(alias = "list")]
    Ls,
    /// Show a network and its members’ addresses, including default virtual IPs
    #[command(alias = "get")]
    Describe { id: String },
    /// Delete an empty custom network
    #[command(alias = "delete")]
    Rm { id: String },
}

pub async fn run(ctx: &CliContext, command: Commands) -> Result<()> {
    let client = super::lifecycle_client(ctx)?;
    match command {
        Commands::Create { id, cidr } => {
            let network = client
                .create_network(&CreateNetworkRequest { id, cidr })
                .await?;
            println!("{}", network.id);
        }
        Commands::Ls => {
            let response = client.list_networks().await?;
            let mut table = new_table(&["Network", "CIDR", "Members"]);
            for network in &response.networks {
                table.add_row(vec![
                    Cell::new(if network.is_default && network.id != "default" {
                        format!("{} (built-in)", network.id)
                    } else {
                        network.id.clone()
                    }),
                    Cell::new(&network.cidr),
                    Cell::new(network.members),
                ]);
            }
            println!("{table}");
        }
        Commands::Describe { id } => {
            let details = client.get_network(&id).await?;
            println!("Network: {}", details.network.id);
            println!("CIDR: {}", details.network.cidr);
            println!("Members: {}", details.network.members);
            let address = if details.network.is_default {
                "Virtual IP"
            } else {
                "Private IP"
            };
            let mut table = new_table(&["Sandbox ID", address]);
            for member in &details.members_list {
                table.add_row(vec![
                    Cell::new(&member.sandbox_id),
                    Cell::new(&member.address),
                ]);
            }
            println!("{table}");
        }
        Commands::Rm { id } => {
            client.delete_network(&id).await?;
            println!("Deleted network {id}");
        }
    }
    Ok(())
}
