use clap::Parser;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;

/// Define configuration for the OpenRaft-SurrealKV distributed KV service.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub node: NodeConfig,
    pub http: HttpConfig,
    pub raft: RaftConfig,
    #[serde(default)]
    pub cluster: ClusterConfig,
    #[serde(default)]
    pub gossip: GossipConfig,
    pub snapshot: SnapshotConfig,
    pub storage: StorageConfig,
    pub logging: LoggingConfig,
    pub metrics: MetricsConfig,
}

/// Define node configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeConfig {
    /// Define the node ID (1, 2, 3, ...).
    pub node_id: u64,
    /// Define the gRPC listen address.
    pub listen_addr: String,
    /// Define the data directory.
    pub data_dir: PathBuf,
}

/// Define HTTP API configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpConfig {
    /// Define whether to enable the HTTP API.
    pub enabled: bool,
    /// Define the HTTP listen port.
    pub port: u16,
}

/// Define Raft configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftConfig {
    /// Define the heartbeat interval (milliseconds).
    pub heartbeat_interval_ms: u64,
    /// Define the election timeout (milliseconds).
    pub election_timeout_ms: u64,
    /// Define the maximum batched log entries per payload.
    pub max_payload_entries: u64,
}

/// Define snapshot configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotConfig {
    /// Define the checkpoint interval (seconds).
    pub checkpoint_interval_secs: u64,
    /// Define the maximum delta chain length.
    pub max_delta_chain: usize,
    /// Define the maximum cumulative delta bytes (MB).
    pub max_delta_bytes_mb: u64,
}

/// Define storage configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    /// Define whether to enable compression.
    pub enable_compression: bool,
    /// Define the flush interval (milliseconds).
    pub flush_interval_ms: u64,
}

/// Define logging configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoggingConfig {
    /// Define the log level (`trace`/`debug`/`info`/`warn`/`error`).
    pub level: String,
    /// Define the log output format (`json`/`text`).
    pub format: String,
}

/// Define metrics configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricsConfig {
    /// Define whether to enable metrics export.
    pub enabled: bool,
    /// Define the metrics listen address.
    pub listen_addr: String,
}

/// Define cluster configuration for bootstrap/join flows.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ClusterConfig {
    /// Define whether the current node performs bootstrap initialization.
    pub bootstrap: bool,
    /// Define the expected voter count (self + peers) to prevent misconfiguration.
    pub expected_voters: Option<usize>,
    /// Define known cluster peers (excluding the current node).
    #[serde(default)]
    pub peers: Vec<PeerConfig>,
}

/// Define peer node configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerConfig {
    pub node_id: u64,
    pub addr: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct GossipConfig {
    pub enabled: bool,
    pub cluster_id: String,
    pub listen_addr: SocketAddr,
    pub advertise_addr: Option<SocketAddr>,
    pub raft_advertise_addr: Option<String>,
    pub seed_nodes: Vec<String>,
    pub gossip_interval_ms: u64,
    pub reconcile_interval_ms: u64,
    pub membership_timeout_ms: u64,
    pub target_voters: usize,
}

impl Default for GossipConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            cluster_id: "openraft-surrealkv".to_string(),
            listen_addr: "127.0.0.1:60001"
                .parse()
                .expect("valid default gossip address"),
            advertise_addr: None,
            raft_advertise_addr: None,
            seed_nodes: Vec::new(),
            gossip_interval_ms: 500,
            reconcile_interval_ms: 1000,
            membership_timeout_ms: 10_000,
            target_voters: 3,
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            node: NodeConfig {
                node_id: 1,
                listen_addr: "127.0.0.1:50051".to_string(),
                data_dir: PathBuf::from("./data/node_1"),
            },
            http: HttpConfig {
                enabled: true,
                port: 8080,
            },
            raft: RaftConfig {
                heartbeat_interval_ms: 500,
                election_timeout_ms: 3000,
                max_payload_entries: 300,
            },
            cluster: ClusterConfig::default(),
            gossip: GossipConfig::default(),
            snapshot: SnapshotConfig {
                checkpoint_interval_secs: 3600,
                max_delta_chain: 5,
                max_delta_bytes_mb: 300,
            },
            storage: StorageConfig {
                enable_compression: true,
                flush_interval_ms: 1000,
            },
            logging: LoggingConfig {
                level: "info".to_string(),
                format: "text".to_string(),
            },
            metrics: MetricsConfig {
                enabled: true,
                listen_addr: "0.0.0.0:9090".to_string(),
            },
        }
    }
}

/// Define command-line arguments.
#[derive(Debug, Clone, Parser)]
#[command(name = "openraft-surrealkv")]
#[command(about = "OpenRaft + SurrealKV distributed KV service", long_about = None)]
pub struct CliArgs {
    /// Define the configuration file path.
    #[arg(short, long, value_name = "FILE")]
    pub config: Option<PathBuf>,

    /// Define the node ID override.
    #[arg(long, env = "NODE_ID")]
    pub node_id: Option<u64>,

    /// Define the listen address override.
    #[arg(long, env = "LISTEN_ADDR")]
    pub listen_addr: Option<String>,

    /// Define the data directory override.
    #[arg(long, env = "DATA_DIR")]
    pub data_dir: Option<PathBuf>,

    /// Define the HTTP port override.
    #[arg(long, env = "HTTP_PORT")]
    pub http_port: Option<u16>,

    /// Define the log level override.
    #[arg(long, env = "LOG_LEVEL")]
    pub log_level: Option<String>,

    #[arg(long, env = "CLUSTER_BOOTSTRAP", num_args = 0..=1, default_missing_value = "true")]
    pub bootstrap: Option<bool>,

    #[arg(long, env = "GOSSIP_ENABLED", num_args = 0..=1, default_missing_value = "true")]
    pub gossip: Option<bool>,

    #[arg(long, env = "CLUSTER_ID")]
    pub cluster_id: Option<String>,

    #[arg(long, env = "GOSSIP_LISTEN_ADDR")]
    pub gossip_listen_addr: Option<SocketAddr>,

    #[arg(long, env = "GOSSIP_ADVERTISE_ADDR")]
    pub gossip_advertise_addr: Option<SocketAddr>,

    #[arg(long, env = "RAFT_ADVERTISE_ADDR")]
    pub raft_advertise_addr: Option<String>,

    #[arg(long, env = "GOSSIP_SEEDS", value_delimiter = ',')]
    pub gossip_seeds: Option<Vec<String>>,

    #[arg(long, env = "TARGET_VOTERS")]
    pub target_voters: Option<usize>,

    /// Print version information and exit.
    #[arg(short = 'v', long)]
    pub version: bool,
}

impl Config {
    /// Load configuration from CLI arguments and config file.
    ///
    /// Precedence: CLI arguments > environment variables > config file > defaults.
    pub fn load() -> anyhow::Result<Self> {
        let args = CliArgs::parse();

        if args.version {
            println!("openraft-surrealkv {}", crate::VERSION);
            std::process::exit(0);
        }

        // 1. Load config file or fall back to defaults.
        let mut config = if let Some(config_path) = &args.config {
            let content = std::fs::read_to_string(config_path)?;
            toml::from_str(&content)?
        } else {
            Config::default()
        };

        // 2. Apply CLI overrides.
        if let Some(node_id) = args.node_id {
            config.node.node_id = node_id;
        }
        if let Some(listen_addr) = args.listen_addr {
            config.node.listen_addr = listen_addr;
        }
        if let Some(data_dir) = args.data_dir {
            config.node.data_dir = data_dir;
        }
        if let Some(http_port) = args.http_port {
            config.http.port = http_port;
        }
        if let Some(log_level) = args.log_level {
            config.logging.level = log_level;
        }
        if let Some(bootstrap) = args.bootstrap {
            config.cluster.bootstrap = bootstrap;
        }
        if let Some(enabled) = args.gossip {
            config.gossip.enabled = enabled;
        }
        if let Some(cluster_id) = args.cluster_id {
            config.gossip.cluster_id = cluster_id;
        }
        if let Some(addr) = args.gossip_listen_addr {
            config.gossip.listen_addr = addr;
        }
        if let Some(addr) = args.gossip_advertise_addr {
            config.gossip.advertise_addr = Some(addr);
        }
        if let Some(addr) = args.raft_advertise_addr {
            config.gossip.raft_advertise_addr = Some(addr);
        }
        if let Some(seeds) = args.gossip_seeds {
            config.gossip.seed_nodes = seeds;
        }
        if let Some(target) = args.target_voters {
            config.gossip.target_voters = target;
        }

        // 3. Validate final config.
        config.validate()?;

        Ok(config)
    }

    /// Validate configuration values.
    pub fn validate(&self) -> anyhow::Result<()> {
        if self.node.node_id == 0 {
            anyhow::bail!("node_id must be greater than 0");
        }

        if self.node.listen_addr.is_empty() {
            anyhow::bail!("listen_addr cannot be empty");
        }

        if self.raft.heartbeat_interval_ms >= self.raft.election_timeout_ms {
            anyhow::bail!("heartbeat_interval_ms must be less than election_timeout_ms");
        }

        if self.http.enabled && self.http.port == 0 {
            anyhow::bail!("HTTP port cannot be 0 when HTTP is enabled");
        }

        if self.gossip.enabled {
            if self.gossip.cluster_id.trim().is_empty() {
                anyhow::bail!("gossip.cluster_id cannot be empty");
            }
            if self.gossip.target_voters == 0
                || self.gossip.gossip_interval_ms == 0
                || self.gossip.reconcile_interval_ms == 0
                || self.gossip.membership_timeout_ms == 0
            {
                anyhow::bail!("gossip voter count and intervals must be greater than zero");
            }
            let advertise = self
                .gossip
                .advertise_addr
                .unwrap_or(self.gossip.listen_addr);
            if self.gossip.listen_addr.port() == 0
                || advertise.port() == 0
                || advertise.ip().is_unspecified()
                || advertise.ip().is_multicast()
            {
                anyhow::bail!("gossip requires a nonzero port and a concrete advertise IP");
            }
            let raft_addr: SocketAddr = self.raft_advertise_addr().parse()?;
            if raft_addr.port() == 0
                || raft_addr.ip().is_unspecified()
                || raft_addr.ip().is_multicast()
            {
                anyhow::bail!("gossip requires a concrete raft_advertise_addr with a nonzero port");
            }
            for seed in &self.gossip.seed_nodes {
                let valid = seed.rsplit_once(':').is_some_and(|(host, port)| {
                    !host.trim().is_empty() && port.parse::<u16>().is_ok_and(|port| port > 0)
                });
                if !valid {
                    anyhow::bail!("invalid gossip seed address: {seed}");
                }
            }
        }

        let mut seen_node_ids = HashSet::new();
        let mut seen_addrs = HashSet::new();
        for p in &self.cluster.peers {
            if p.node_id == 0 {
                anyhow::bail!("cluster.peers.node_id must be greater than 0");
            }
            if p.addr.trim().is_empty() {
                anyhow::bail!("cluster.peers.addr cannot be empty");
            }
            if p.node_id == self.node.node_id {
                anyhow::bail!("cluster.peers must not include current node_id");
            }
            if p.addr == self.node.listen_addr || p.addr == self.raft_advertise_addr() {
                anyhow::bail!("cluster.peers must not reuse current node listen_addr");
            }
            if !seen_node_ids.insert(p.node_id) {
                anyhow::bail!("cluster.peers contains duplicate node_id: {}", p.node_id);
            }
            if !seen_addrs.insert(p.addr.clone()) {
                anyhow::bail!("cluster.peers contains duplicate addr: {}", p.addr);
            }
        }

        if let Some(expected) = self.cluster.expected_voters {
            if expected == 0 {
                anyhow::bail!("cluster.expected_voters must be greater than 0");
            }

            let actual = 1 + self.cluster.peers.len();
            if expected != actual {
                anyhow::bail!(
                    "cluster.expected_voters mismatch: expected={}, actual={} (self + peers)",
                    expected,
                    actual
                );
            }
        }

        Ok(())
    }

    /// Build OpenRaft initial membership (self + configured peers).
    pub fn cluster_members(&self) -> BTreeMap<u64, openraft::BasicNode> {
        let mut out = BTreeMap::new();
        out.insert(
            self.node.node_id,
            openraft::BasicNode::new(self.raft_advertise_addr()),
        );
        for p in &self.cluster.peers {
            out.insert(p.node_id, openraft::BasicNode::new(&p.addr));
        }
        out
    }

    /// Build the address map for the network resolver (self + peers).
    pub fn resolver_addresses(&self) -> HashMap<u64, String> {
        let mut out = HashMap::new();
        out.insert(self.node.node_id, self.raft_advertise_addr().to_string());
        for p in &self.cluster.peers {
            out.insert(p.node_id, p.addr.clone());
        }
        out
    }

    pub fn raft_advertise_addr(&self) -> &str {
        self.gossip
            .raft_advertise_addr
            .as_deref()
            .unwrap_or(&self.node.listen_addr)
    }

    /// Create the data directory if it does not exist.
    pub fn ensure_data_dir(&self) -> anyhow::Result<()> {
        std::fs::create_dir_all(&self.node.data_dir)?;
        Ok(())
    }

    /// Run startup preflight checks for writable directory and bindable ports.
    pub fn preflight_check(&self) -> anyhow::Result<()> {
        self.ensure_data_dir()?;

        // Check data directory writability.
        let probe = self.node.data_dir.join(".write_probe");
        std::fs::write(&probe, b"ok")
            .map_err(|e| anyhow::anyhow!("data_dir is not writable: {}", e))?;
        let _ = std::fs::remove_file(&probe);

        // Check gRPC listen address availability.
        Self::check_bindable(&self.node.listen_addr)?;

        // Check HTTP port availability.
        if self.http.enabled {
            let http_addr = format!("0.0.0.0:{}", self.http.port);
            Self::check_bindable(&http_addr)?;
        }

        Ok(())
    }

    fn check_bindable(addr: &str) -> anyhow::Result<()> {
        let listener = std::net::TcpListener::bind(addr)
            .map_err(|e| anyhow::anyhow!("address not bindable ({}): {}", addr, e))?;
        drop(listener);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_gossip_defaults_preserve_static_configs() -> anyhow::Result<()> {
        let mut encoded = toml::Value::try_from(Config::default())?;
        encoded.as_table_mut().unwrap().remove("gossip");
        let decoded: Config = encoded.try_into()?;
        assert!(!decoded.gossip.enabled);
        decoded.validate()?;
        Ok(())
    }

    #[test]
    fn test_gossip_requires_concrete_advertised_addresses() {
        let mut config = Config::default();
        config.gossip.enabled = true;
        config.gossip.listen_addr = "0.0.0.0:60001".parse().unwrap();
        assert!(config.validate().is_err());
        config.gossip.advertise_addr = Some("192.0.2.1:60001".parse().unwrap());
        config.node.listen_addr = "0.0.0.0:50051".into();
        assert!(config.validate().is_err());
        config.gossip.raft_advertise_addr = Some("192.0.2.1:50051".into());
        assert!(config.validate().is_ok());
        assert_eq!(config.cluster_members()[&1].addr, "192.0.2.1:50051");
    }

    #[test]
    fn test_gossip_rejects_zero_settings_and_bad_seeds() {
        let mut config = Config::default();
        config.gossip.enabled = true;
        for setting in ["voters", "gossip", "reconcile", "timeout"] {
            let mut invalid = config.clone();
            match setting {
                "voters" => invalid.gossip.target_voters = 0,
                "gossip" => invalid.gossip.gossip_interval_ms = 0,
                "reconcile" => invalid.gossip.reconcile_interval_ms = 0,
                _ => invalid.gossip.membership_timeout_ms = 0,
            }
            assert!(invalid.validate().is_err(), "{setting}");
        }
        for seed in ["", "localhost", "localhost:0", "localhost:65536"] {
            config.gossip.seed_nodes = vec![seed.into()];
            assert!(config.validate().is_err(), "{seed}");
        }
        config.gossip.seed_nodes = vec!["seed.example:60001".into(), "[::1]:60001".into()];
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_default_config() {
        let config = Config::default();
        assert_eq!(config.node.node_id, 1);
        assert_eq!(config.http.port, 8080);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_node_id_zero() {
        let mut config = Config::default();
        config.node.node_id = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_heartbeat_interval() {
        let mut config = Config::default();
        config.raft.heartbeat_interval_ms = 5000;
        config.raft.election_timeout_ms = 3000;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_preflight_disabled_http() {
        let mut config = Config::default();
        config.http.enabled = false;
        assert!(config.preflight_check().is_ok());
    }

    #[test]
    fn test_cluster_members_contains_self() {
        let config = Config::default();
        let members = config.cluster_members();
        assert!(members.contains_key(&config.node.node_id));
    }

    #[test]
    fn test_validate_cluster_duplicate_peer_id() {
        let mut config = Config::default();
        config.cluster.peers = vec![
            PeerConfig {
                node_id: 2,
                addr: "127.0.0.1:50052".to_string(),
            },
            PeerConfig {
                node_id: 2,
                addr: "127.0.0.1:50053".to_string(),
            },
        ];
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_cluster_duplicate_peer_addr() {
        let mut config = Config::default();
        config.cluster.peers = vec![
            PeerConfig {
                node_id: 2,
                addr: "127.0.0.1:50052".to_string(),
            },
            PeerConfig {
                node_id: 3,
                addr: "127.0.0.1:50052".to_string(),
            },
        ];
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_cluster_peer_reuse_self_addr() {
        let mut config = Config::default();
        config.cluster.peers = vec![PeerConfig {
            node_id: 2,
            addr: config.node.listen_addr.clone(),
        }];
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_cluster_members_expected_count() {
        let mut config = Config::default();
        config.cluster.bootstrap = true;
        config.cluster.peers = vec![
            PeerConfig {
                node_id: 2,
                addr: "127.0.0.1:50052".to_string(),
            },
            PeerConfig {
                node_id: 3,
                addr: "127.0.0.1:50053".to_string(),
            },
        ];

        let members = config.cluster_members();
        assert_eq!(members.len(), 3);
        assert!(members.contains_key(&1));
        assert!(members.contains_key(&2));
        assert!(members.contains_key(&3));
    }

    #[test]
    fn test_resolver_addresses_mapping() {
        let mut config = Config::default();
        config.cluster.peers = vec![
            PeerConfig {
                node_id: 2,
                addr: "127.0.0.1:50052".to_string(),
            },
            PeerConfig {
                node_id: 3,
                addr: "127.0.0.1:50053".to_string(),
            },
        ];

        let addrs = config.resolver_addresses();
        assert_eq!(addrs.len(), 3);
        assert_eq!(addrs.get(&1).map(String::as_str), Some("127.0.0.1:50051"));
        assert_eq!(addrs.get(&2).map(String::as_str), Some("127.0.0.1:50052"));
        assert_eq!(addrs.get(&3).map(String::as_str), Some("127.0.0.1:50053"));
    }

    #[test]
    fn test_validate_expected_voters_match() {
        let mut config = Config::default();
        config.cluster.peers = vec![
            PeerConfig {
                node_id: 2,
                addr: "127.0.0.1:50052".to_string(),
            },
            PeerConfig {
                node_id: 3,
                addr: "127.0.0.1:50053".to_string(),
            },
        ];
        config.cluster.expected_voters = Some(3);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_expected_voters_mismatch() {
        let mut config = Config::default();
        config.cluster.peers = vec![PeerConfig {
            node_id: 2,
            addr: "127.0.0.1:50052".to_string(),
        }];
        config.cluster.expected_voters = Some(3);
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_expected_voters_zero() {
        let mut config = Config::default();
        config.cluster.expected_voters = Some(0);
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_validate_expected_voters_mismatch_even_without_bootstrap() {
        let mut config = Config::default();
        config.cluster.bootstrap = false;
        config.cluster.peers = vec![PeerConfig {
            node_id: 2,
            addr: "127.0.0.1:50052".to_string(),
        }];
        config.cluster.expected_voters = Some(3);
        assert!(config.validate().is_err());
    }
}
