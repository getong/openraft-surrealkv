use std::{
  collections::{BTreeMap, BTreeSet, HashMap},
  io::Write,
  net::SocketAddr,
  sync::Arc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::Context;
use libp2p::PeerId;
use openraft::rt::WatchReceiver;
use serde::{Deserialize, Serialize};
use tokio::{sync::RwLock, task::JoinHandle};

use crate::{
  app::RaftNode,
  config::{Config, P2pConfig},
  error::Error,
  network::client::AddressResolver,
  storage::SurrealStorage,
};

mod dht;
mod transport;

pub(crate) use transport::parse_seed;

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
  pub peer_id: Option<String>,
  pub p2p_live: bool,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KeyProvider {
  pub node_id: u64,
  pub peer_id: String,
  pub raft_addr: String,
  pub http_addr: Option<String>,
  pub applied_index: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct KeyLookup {
  pub key: String,
  pub providers: Vec<KeyProvider>,
  pub complete: bool,
}

pub struct Discovery {
  local: Member,
  live: transport::LiveMembers,
  peer_id: PeerId,
  config: P2pConfig,
  static_addresses: HashMap<u64, String>,
  dht: dht::Client,
}

impl Discovery {
  pub async fn index_storage(&self, storage: Arc<SurrealStorage>) -> anyhow::Result<()> {
    self.dht.index_storage(storage).await
  }

  pub async fn find_key(&self, key: &str) -> anyhow::Result<KeyLookup> {
    self.dht.find_key(key).await
  }

  pub async fn members(&self) -> anyhow::Result<BTreeMap<u64, Member>> {
    let live = self.live.read().await;
    let mut members = BTreeMap::from([(self.local.node_id, self.local.clone())]);
    for record in live.values() {
      let member = &record.member;
      if members.insert(member.node_id, member.clone()).is_some() {
        anyhow::bail!("duplicate live Raft node ID in libp2p: {}", member.node_id);
      }
    }
    let mut addresses = BTreeSet::new();
    for member in members.values() {
      if !addresses.insert(&member.raft_addr) {
        anyhow::bail!(
          "duplicate live Raft address in libp2p: {}",
          member.raft_addr
        );
      }
    }
    Ok(members)
  }

  pub fn peer_id(&self) -> PeerId {
    self.peer_id
  }

  pub async fn status(&self, node: &RaftNode) -> anyhow::Result<ClusterStatus> {
    let live = self.members().await?;
    let raft = node
      .raft_handle()
      .context("Raft is required for cluster status")?;
    let metrics = raft.metrics().borrow_watched().clone();
    let peer_ids: BTreeMap<_, _> = self
      .live
      .read()
      .await
      .iter()
      .map(|(peer, record)| (record.member.node_id, peer.to_string()))
      .chain(std::iter::once((
        self.local.node_id,
        self.peer_id.to_string(),
      )))
      .collect();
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
            peer_id: peer_ids.get(id).cloned(),
            p2p_live: live.contains_key(id),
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
        peer_id: peer_ids.get(&id).cloned(),
        p2p_live: true,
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
        let promotion = openraft::ChangeMembers::AddVoterIds(BTreeSet::from([member.node_id]));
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
  transport: Option<transport::TransportRuntime>,
  reconciler: Option<JoinHandle<()>>,
}

impl DiscoveryRuntime {
  pub async fn start(config: &Config) -> anyhow::Result<Self> {
    config.validate()?;
    anyhow::ensure!(config.p2p.enabled, "libp2p is disabled");
    let raft_addr: SocketAddr = config.raft_advertise_addr().parse()?;
    let member = Member {
      node_id: config.node.node_id,
      raft_addr: raft_addr.to_string(),
      http_addr: config
        .http
        .enabled
        .then(|| SocketAddr::new(raft_addr.ip(), config.http.port).to_string()),
      target_voters: config.p2p.target_voters,
    };
    let generation = next_generation(config)?;
    let live = Arc::new(RwLock::new(HashMap::new()));
    let (peer_id, dht, transport) =
      transport::start(config, member.clone(), generation, live.clone()).await?;
    let discovery = Arc::new(Discovery {
      local: member,
      live,
      peer_id,
      config: config.p2p.clone(),
      static_addresses: config.resolver_addresses(),
      dht,
    });
    Ok(Self {
      discovery,
      transport: Some(transport),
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
    self
      .transport
      .as_ref()
      .context("libp2p is stopped")?
      .terminated()
      .await
  }

  pub async fn shutdown(mut self) -> anyhow::Result<()> {
    if let Some(reconciler) = self.reconciler.take() {
      reconciler.abort();
      let _ = reconciler.await;
    }
    if let Some(transport) = self.transport.take() {
      transport.shutdown().await?;
    }
    Ok(())
  }
}

impl Drop for DiscoveryRuntime {
  fn drop(&mut self) {
    if let Some(reconciler) = &self.reconciler {
      reconciler.abort();
    }
  }
}

fn next_generation(config: &Config) -> anyhow::Result<u64> {
  config.ensure_data_dir()?;
  let path = config.node.data_dir.join("p2p-generation");
  let previous: u64 = match std::fs::read_to_string(&path) {
    Ok(value) => value
      .parse()
      .context("invalid persisted libp2p generation")?,
    Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
    Err(error) => return Err(error.into()),
  };
  let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
  let generation = previous
    .checked_add(1)
    .context("libp2p generation overflow")?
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
    std::fs::write(directory.path().join("p2p-generation"), future.to_string())?;
    assert_eq!(next_generation(&config)?, future + 1);
    Ok(())
  }

  #[test]
  fn corrupted_generation_is_not_silently_reset() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let mut config = Config::default();
    config.node.data_dir = directory.path().into();
    std::fs::write(directory.path().join("p2p-generation"), "invalid")?;
    assert!(next_generation(&config).is_err());
    Ok(())
  }
}
