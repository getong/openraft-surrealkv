use crate::app::RaftNode;
use crate::config::{Config, GossipConfig};
use crate::error::Error;
use crate::network::client::AddressResolver;
use anyhow::Context;
use chitchat::transport::UdpTransport;
use chitchat::{
    Chitchat, ChitchatConfig, ChitchatHandle, ChitchatId, ProtocolVersion, spawn_chitchat,
};
use openraft::rt::WatchReceiver;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::Write;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

const MEMBER_KEY: &str = "openraft-surrealkv/member/v1";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Member {
    pub node_id: u64,
    pub raft_addr: String,
    pub http_addr: Option<String>,
    pub target_voters: usize,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MemberStatus {
    pub node_id: u64,
    pub raft_addr: String,
    pub http_addr: Option<String>,
    pub gossip_live: bool,
    pub joined: bool,
    pub voter: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ClusterStatus {
    pub cluster_id: String,
    pub node_id: u64,
    pub leader_id: Option<u64>,
    pub target_voters: usize,
    pub members: Vec<MemberStatus>,
}

pub struct Discovery {
    chitchat: Arc<Mutex<Chitchat>>,
    config: GossipConfig,
    static_addresses: HashMap<u64, String>,
}

impl Discovery {
    pub async fn members(&self) -> anyhow::Result<BTreeMap<u64, Member>> {
        let chitchat = self.chitchat.lock().await;
        let mut members = BTreeMap::new();
        let mut incarnations = BTreeMap::<u64, &ChitchatId>::new();
        for id in chitchat.live_nodes() {
            let Some(encoded) = chitchat
                .node_state(id)
                .and_then(|state| state.get(MEMBER_KEY))
            else {
                continue;
            };
            let Ok(member) = serde_json::from_str::<Member>(encoded) else {
                continue;
            };
            let valid_addr = member.raft_addr.parse::<SocketAddr>().is_ok_and(|addr| {
                addr.port() > 0 && !addr.ip().is_unspecified() && !addr.ip().is_multicast()
            });
            if member.node_id == 0
                || id.node_id.parse::<u64>().ok() != Some(member.node_id)
                || !valid_addr
            {
                continue;
            }
            if member.target_voters != self.config.target_voters {
                tracing::warn!(
                    node_id = member.node_id,
                    "Ignoring incompatible target_voters advertisement"
                );
                continue;
            }
            if let Some(previous) = incarnations.get(&member.node_id) {
                if previous.gossip_advertise_addr != id.gossip_advertise_addr {
                    anyhow::bail!("duplicate live Raft node ID in gossip: {}", id.node_id);
                }
                if previous.generation_id >= id.generation_id {
                    continue;
                }
            }
            incarnations.insert(member.node_id, id);
            members.insert(member.node_id, member);
        }
        let mut addresses = BTreeSet::new();
        for member in members.values() {
            if !addresses.insert(&member.raft_addr) {
                anyhow::bail!(
                    "duplicate live Raft address in gossip: {}",
                    member.raft_addr
                );
            }
        }
        Ok(members)
    }

    pub async fn status(&self, node: &RaftNode) -> anyhow::Result<ClusterStatus> {
        let live = self.members().await?;
        let raft = node
            .raft_handle()
            .context("Raft is required for cluster status")?;
        let metrics = raft.metrics().borrow_watched().clone();
        let membership = &metrics.membership_config;
        let voters: BTreeSet<_> = membership.voter_ids().collect();
        let mut members: BTreeMap<_, _> = membership
            .nodes()
            .map(|(id, member)| {
                (
                    *id,
                    MemberStatus {
                        node_id: *id,
                        raft_addr: member.addr.clone(),
                        http_addr: live.get(id).and_then(|member| member.http_addr.clone()),
                        gossip_live: live.contains_key(id),
                        joined: true,
                        voter: voters.contains(id),
                    },
                )
            })
            .collect();
        for (id, member) in live {
            members.entry(id).or_insert(MemberStatus {
                node_id: id,
                raft_addr: member.raft_addr,
                http_addr: member.http_addr,
                gossip_live: true,
                joined: false,
                voter: false,
            });
        }
        Ok(ClusterStatus {
            cluster_id: self.config.cluster_id.clone(),
            node_id: node.node_id,
            leader_id: metrics.current_leader,
            target_voters: self.config.target_voters,
            members: members.into_values().collect(),
        })
    }

    async fn reconcile(&self, node: &RaftNode) -> anyhow::Result<()> {
        let raft = node
            .raft_handle()
            .context("Raft is required for membership reconciliation")?;
        let metrics = raft.metrics().borrow_watched().clone();
        if metrics.state != openraft::ServerState::Leader
            || metrics.current_leader != Some(node.node_id)
        {
            return Ok(());
        }
        let members = self.members().await?;
        let timeout = Duration::from_millis(self.config.membership_timeout_ms);
        for member in members.values() {
            if member.node_id == node.node_id {
                continue;
            }
            let metrics = raft.metrics().borrow_watched().clone();
            if metrics.state != openraft::ServerState::Leader
                || metrics.current_leader != Some(node.node_id)
            {
                return Ok(());
            }
            let membership = &metrics.membership_config;
            let voters: BTreeSet<_> = membership.voter_ids().collect();
            if let Some(known) = membership.get_node(&member.node_id) {
                if known.addr != member.raft_addr {
                    tracing::warn!(
                        node_id = member.node_id,
                        "Refusing to replace a persisted Raft address"
                    );
                    continue;
                }
                if voters.contains(&member.node_id) || voters.len() >= self.config.target_voters {
                    continue;
                }
            } else if membership
                .nodes()
                .any(|(_, known)| known.addr == member.raft_addr)
            {
                tracing::warn!(
                    node_id = member.node_id,
                    "Refusing to reuse a persisted Raft address"
                );
                continue;
            }
            let result = tokio::time::timeout(
                timeout,
                raft.add_learner(
                    member.node_id,
                    openraft::BasicNode::new(&member.raft_addr),
                    true,
                ),
            )
            .await;
            match result {
                Ok(Ok(_)) => {}
                error => {
                    tracing::warn!(
                        node_id = member.node_id,
                        ?error,
                        "Learner synchronization will be retried"
                    );
                    continue;
                }
            }
            if voters.len() < self.config.target_voters {
                let promotion =
                    openraft::ChangeMembers::AddVoterIds(BTreeSet::from([member.node_id]));
                tokio::time::timeout(timeout, raft.change_membership(promotion, true))
                    .await
                    .context("voter promotion timed out")?
                    .map_err(|error| anyhow::anyhow!("voter promotion failed: {error}"))?;
                tracing::info!(
                    node_id = member.node_id,
                    "Promoted synchronized learner to voter"
                );
            } else {
                tracing::info!(node_id = member.node_id, "Added synchronized read replica");
            }
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl AddressResolver for Discovery {
    async fn resolve(&self, node_id: u64) -> crate::error::Result<String> {
        let members = self
            .members()
            .await
            .map_err(|error| Error::Network(error.to_string()))?;
        members
            .get(&node_id)
            .map(|member| member.raft_addr.clone())
            .or_else(|| self.static_addresses.get(&node_id).cloned())
            .ok_or_else(|| Error::Network(format!("no address found for node {node_id}")))
    }
}

pub struct DiscoveryRuntime {
    pub discovery: Arc<Discovery>,
    handle: Option<ChitchatHandle>,
    reconciler: Option<JoinHandle<()>>,
}

impl DiscoveryRuntime {
    pub async fn start(config: &Config) -> anyhow::Result<Self> {
        config.validate()?;
        anyhow::ensure!(config.gossip.enabled, "gossip is disabled");
        let gossip = &config.gossip;
        let raft_addr: SocketAddr = config.raft_advertise_addr().parse()?;
        let member = Member {
            node_id: config.node.node_id,
            raft_addr: raft_addr.to_string(),
            http_addr: config
                .http
                .enabled
                .then(|| SocketAddr::new(raft_addr.ip(), config.http.port).to_string()),
            target_voters: gossip.target_voters,
        };
        let generation = next_generation(config)?;
        let handle = spawn_chitchat(
            ChitchatConfig {
                chitchat_id: ChitchatId::new(
                    config.node.node_id.to_string(),
                    generation,
                    gossip.advertise_addr.unwrap_or(gossip.listen_addr),
                ),
                cluster_id: gossip.cluster_id.clone(),
                extra_cluster_ids: Default::default(),
                gossip_interval: Duration::from_millis(gossip.gossip_interval_ms),
                listen_addr: gossip.listen_addr,
                seed_nodes: gossip.seed_nodes.clone(),
                failure_detector_config: Default::default(),
                marked_for_deletion_grace_period: Duration::from_secs(60),
                catchup_callback: None,
                extra_liveness_predicate: None,
                protocol_version: ProtocolVersion::V0,
            },
            vec![(MEMBER_KEY.to_string(), serde_json::to_string(&member)?)],
            &UdpTransport,
        )
        .await?;
        let discovery = Arc::new(Discovery {
            chitchat: handle.chitchat(),
            config: gossip.clone(),
            static_addresses: config.resolver_addresses(),
        });
        Ok(Self {
            discovery,
            handle: Some(handle),
            reconciler: None,
        })
    }

    pub fn start_reconciler(&mut self, node: Arc<RaftNode>) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.reconciler.is_none(),
            "membership reconciler already started"
        );
        anyhow::ensure!(node.is_real_raft(), "membership reconciler requires Raft");
        let discovery = self.discovery.clone();
        self.reconciler = Some(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(
                discovery.config.reconcile_interval_ms,
            ));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                if let Err(error) = discovery.reconcile(&node).await {
                    tracing::warn!(%error, "Membership reconciliation will be retried");
                }
            }
        }));
        Ok(())
    }

    pub async fn terminated(&self) -> anyhow::Result<()> {
        self.handle
            .as_ref()
            .context("gossip is stopped")?
            .termination_watcher()
            .await
    }

    pub async fn shutdown(mut self) -> anyhow::Result<()> {
        if let Some(reconciler) = self.reconciler.take() {
            reconciler.abort();
            let _ = reconciler.await;
        }
        if let Some(handle) = self.handle.take() {
            handle.shutdown().await?;
        }
        Ok(())
    }
}

impl Drop for DiscoveryRuntime {
    fn drop(&mut self) {
        if let Some(reconciler) = &self.reconciler {
            reconciler.abort();
        }
        if let Some(handle) = &self.handle {
            let _ = handle.initiate_shutdown();
        }
    }
}

fn next_generation(config: &Config) -> anyhow::Result<u64> {
    config.ensure_data_dir()?;
    let path = config.node.data_dir.join("gossip-generation");
    let previous: u64 = match std::fs::read_to_string(&path) {
        Ok(value) => value
            .parse()
            .context("invalid persisted gossip generation")?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
        Err(error) => return Err(error.into()),
    };
    let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
    let generation = previous
        .checked_add(1)
        .context("gossip generation overflow")?
        .max(now);
    let temporary = path.with_extension("tmp");
    let mut file = std::fs::File::create(&temporary)?;
    write!(file, "{generation}")?;
    file.sync_all()?;
    std::fs::rename(temporary, path)?;
    #[cfg(unix)]
    std::fs::File::open(&config.node.data_dir)?.sync_all()?;
    Ok(generation)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generation_survives_restart_and_clock_rollback() -> anyhow::Result<()> {
        let directory = tempfile::tempdir()?;
        let mut config = Config::default();
        config.node.data_dir = directory.path().into();
        let initial = next_generation(&config)?;
        assert!(next_generation(&config)? > initial);
        let future = initial + 1_000_000;
        std::fs::write(
            directory.path().join("gossip-generation"),
            future.to_string(),
        )?;
        assert_eq!(next_generation(&config)?, future + 1);
        Ok(())
    }

    #[test]
    fn corrupted_generation_is_not_silently_reset() -> anyhow::Result<()> {
        let directory = tempfile::tempdir()?;
        let mut config = Config::default();
        config.node.data_dir = directory.path().into();
        std::fs::write(directory.path().join("gossip-generation"), "invalid")?;
        assert!(next_generation(&config).is_err());
        Ok(())
    }
}
