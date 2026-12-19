use std::{
  collections::{BTreeMap, HashMap, HashSet, VecDeque},
  sync::Arc,
  time::{Duration, Instant},
};

use anyhow::Context;
pub(super) use behaviour::{Behaviour, BehaviourEvent};
use futures::StreamExt;
use libp2p::{
  Multiaddr, PeerId, Swarm, identify, kad, mdns, request_response,
  swarm::{
    SwarmEvent,
    dial_opts::{DialOpts, PeerCondition},
  },
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{broadcast, mpsc, oneshot};

use super::{
  KeyLookup, KeyProvider,
  transport::{
    Announcement, LiveMember, LiveMembers, socket_multiaddr, valid_announcement, valid_tcp_address,
    without_peer_id,
  },
};
use crate::{
  config::P2pConfig,
  storage::{KeyChange, SurrealStorage},
};

#[allow(
  unreachable_code,
  reason = "libp2p derives a mapping for the uninhabited mDNS handler event"
)]
mod behaviour {
  use libp2p::{
    identify, kad, mdns, request_response,
    swarm::{NetworkBehaviour, behaviour::toggle::Toggle},
  };

  use super::{Request, Response};

  #[derive(NetworkBehaviour)]
  pub(crate) struct Behaviour {
    pub kad: kad::Behaviour<kad::store::MemoryStore>,
    pub rpc: request_response::json::Behaviour<Request, Response>,
    pub identify: identify::Behaviour,
    pub mdns: Toggle<mdns::tokio::Behaviour>,
  }
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Request {
  Member,
  Key(String),
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Response {
  announcement: Announcement,
  key_state: Option<(bool, u64)>,
}

pub(super) enum Command {
  Attach {
    storage: Arc<SurrealStorage>,
    reply: oneshot::Sender<anyhow::Result<()>>,
  },
  Lookup {
    key: String,
    reply: oneshot::Sender<anyhow::Result<KeyLookup>>,
  },
}

pub(super) struct Client {
  commands: mpsc::Sender<Command>,
  timeout: Duration,
}

pub(super) fn client(timeout_ms: u64) -> (Client, mpsc::Receiver<Command>) {
  let (commands, receiver) = mpsc::channel(64);
  (
    Client {
      commands,
      timeout: Duration::from_millis(timeout_ms).saturating_mul(2) + Duration::from_secs(1),
    },
    receiver,
  )
}

impl Client {
  pub async fn index_storage(&self, storage: Arc<SurrealStorage>) -> anyhow::Result<()> {
    let (reply, result) = oneshot::channel();
    tokio::time::timeout(self.timeout, async {
      self
        .commands
        .send(Command::Attach { storage, reply })
        .await
        .context("Kademlia service stopped")?;
      result
        .await
        .context("Kademlia storage attachment cancelled")?
    })
    .await
    .context("Kademlia storage attachment timed out")?
  }

  pub async fn find_key(&self, key: &str) -> anyhow::Result<KeyLookup> {
    let (reply, result) = oneshot::channel();
    tokio::time::timeout(self.timeout, async {
      self
        .commands
        .send(Command::Lookup {
          key: key.to_string(),
          reply,
        })
        .await
        .context("Kademlia service stopped")?;
      result.await.context("Kademlia key lookup cancelled")?
    })
    .await
    .context("Kademlia key lookup timed out")?
  }
}

struct Lookup {
  key: String,
  reply: oneshot::Sender<anyhow::Result<KeyLookup>>,
  providers: BTreeMap<PeerId, KeyProvider>,
  candidates: HashSet<PeerId>,
  pending: usize,
  dht_done: bool,
  complete: bool,
  started: Instant,
}

enum PendingRequest {
  Member,
  Key(kad::QueryId),
}

pub(super) struct Dht {
  config: P2pConfig,
  announcement: Announcement,
  live: LiveMembers,
  commands: mpsc::Receiver<Command>,
  storage: Option<Arc<SurrealStorage>>,
  changes: Option<broadcast::Receiver<KeyChange>>,
  routes: HashMap<PeerId, Multiaddr>,
  pending_members: HashSet<PeerId>,
  requests: HashMap<request_response::OutboundRequestId, PendingRequest>,
  lookups: HashMap<kad::QueryId, Lookup>,
  service_query: Option<kad::QueryId>,
  service_publication: Option<kad::QueryId>,
  desired: HashSet<kad::RecordKey>,
  announced: HashSet<kad::RecordKey>,
  publications: HashMap<kad::QueryId, kad::RecordKey>,
  queue: VecDeque<kad::RecordKey>,
}

impl Dht {
  pub fn new(
    config: P2pConfig,
    announcement: Announcement,
    live: LiveMembers,
    commands: mpsc::Receiver<Command>,
  ) -> Self {
    Self {
      config,
      announcement,
      live,
      commands,
      storage: None,
      changes: None,
      routes: HashMap::new(),
      pending_members: HashSet::new(),
      requests: HashMap::new(),
      lookups: HashMap::new(),
      service_query: None,
      service_publication: None,
      desired: HashSet::new(),
      announced: HashSet::new(),
      publications: HashMap::new(),
      queue: VecDeque::new(),
    }
  }

  pub async fn run(
    mut self,
    mut swarm: Swarm<Behaviour>,
    mut stop: oneshot::Receiver<()>,
  ) -> anyhow::Result<()> {
    self.service_publication = Some(swarm.behaviour_mut().kad.start_providing(record_key(
      &self.config.cluster_id,
      "raft",
      "",
    ))?);
    let seeds = self
      .config
      .seed_nodes
      .iter()
      .map(|seed| super::parse_seed(seed))
      .collect::<anyhow::Result<Vec<_>>>()?;
    let mut connections = HashMap::new();
    let mut pending_seeds = HashMap::new();
    let mut heartbeat =
      tokio::time::interval(Duration::from_millis(self.config.announce_interval_ms));
    let mut discovery =
      tokio::time::interval(Duration::from_millis(self.config.kad_discovery_interval_ms));
    let mut indexing = tokio::time::interval(Duration::from_millis(100));
    for interval in [&mut heartbeat, &mut discovery, &mut indexing] {
      interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    }
    loop {
      tokio::select! {
        _ = &mut stop => return Ok(()),
        _ = heartbeat.tick() => {
          self.announcement.sequence = self.announcement.sequence.checked_add(1).context("libp2p announcement sequence overflow")?;
          self.live.write().await.retain(|_, record| record.last_seen.elapsed() < Duration::from_millis(self.config.peer_timeout_ms));
          for seed in &seeds {
            let address = without_peer_id(seed.clone());
            if address != socket_multiaddr(self.announcement.p2p_addr)
              && !connections.values().any(|connected| connected == &address)
              && !pending_seeds.values().any(|pending| pending == &address)
            {
              let options = DialOpts::from(seed.clone());
              let connection_id = options.connection_id();
              if swarm.dial(options).is_ok() { pending_seeds.insert(connection_id, address); }
            }
          }
          for (peer, address) in &self.routes {
            if !swarm.is_connected(peer) {
              let _ = swarm.dial(DialOpts::peer_id(*peer).condition(PeerCondition::DisconnectedAndNotDialing).addresses(vec![address.clone()]).build());
            }
          }
          let live_peers = self.live.read().await.keys().copied().collect::<Vec<_>>();
          for peer in live_peers { self.request_member(&mut swarm, peer); }
          self.expire_lookups(&mut swarm);
        }
        _ = discovery.tick() => {
          let service = record_key(&self.config.cluster_id, "raft", "");
          if self.service_publication.is_none() {
            self.service_publication = Some(swarm.behaviour_mut().kad.start_providing(service.clone())?);
          }
          if self.service_query.is_none() {
            self.service_query = Some(swarm.behaviour_mut().kad.get_providers(service));
          }
        }
        _ = indexing.tick() => self.publish_batch(&mut swarm),
        command = self.commands.recv() => match command {
          Some(command) => self.command(&mut swarm, command).await,
          None => return Ok(()),
        },
        change = next_change(&mut self.changes) => match change {
          Ok(KeyChange::Set(key)) => self.queue_key(&key),
          Ok(KeyChange::Delete(key)) => self.remove_key(&mut swarm, &key),
          Ok(KeyChange::Reset) | Err(broadcast::error::RecvError::Lagged(_)) => self.rebuild(&mut swarm).await,
          Err(broadcast::error::RecvError::Closed) => self.changes = None,
        },
        event = swarm.select_next_some() => match event {
          SwarmEvent::ConnectionEstablished { peer_id: _, connection_id, endpoint, .. } => {
            let address = pending_seeds.remove(&connection_id).unwrap_or_else(|| without_peer_id(endpoint.get_remote_address().clone()));
            connections.insert(connection_id, address);
          }
          SwarmEvent::ConnectionClosed { connection_id, .. } => { connections.remove(&connection_id); }
          SwarmEvent::OutgoingConnectionError { connection_id, error, .. } => {
            pending_seeds.remove(&connection_id);
            tracing::debug!(%error, "libp2p connection will be retried");
          }
          SwarmEvent::Behaviour(BehaviourEvent::Kad(event)) => self.kad_event(&mut swarm, event).await,
          SwarmEvent::Behaviour(BehaviourEvent::Rpc(event)) => self.rpc_event(&mut swarm, event).await,
          SwarmEvent::Behaviour(BehaviourEvent::Identify(identify::Event::Received { peer_id, info, .. })) => {
            if info.protocol_version == format!("/openraft-surrealkv/{}/1.0.0", self.config.cluster_id) {
              for address in info.listen_addrs.into_iter().filter(valid_tcp_address) {
                self.routes.entry(peer_id).or_insert_with(|| address.clone());
                swarm.add_peer_address(peer_id, address);
              }
            }
          }
          SwarmEvent::Behaviour(BehaviourEvent::Mdns(mdns::Event::Discovered(peers))) => {
            for (peer, address) in peers {
              if peer != *swarm.local_peer_id() { self.routes.insert(peer, address); }
            }
          }
          SwarmEvent::Behaviour(BehaviourEvent::Mdns(mdns::Event::Expired(peers))) => {
            for (peer, _) in peers {
              if !self.live.read().await.contains_key(&peer) { self.routes.remove(&peer); }
            }
          }
          SwarmEvent::ListenerError { error, .. } => return Err(error.into()),
          SwarmEvent::ListenerClosed { reason, .. } => { reason?; anyhow::bail!("libp2p listener closed unexpectedly"); }
          _ => {}
        },
      }
    }
  }

  async fn command(&mut self, swarm: &mut Swarm<Behaviour>, command: Command) {
    match command {
      Command::Attach { storage, reply } => {
        if self.storage.is_some() {
          let _ = reply.send(Err(anyhow::anyhow!("key index storage already attached")));
          return;
        }
        self.changes = Some(storage.subscribe_key_changes());
        self.storage = Some(storage);
        self.rebuild(swarm).await;
        let _ = reply.send(Ok(()));
      }
      Command::Lookup { key, reply } => {
        if self.lookups.len() >= 64 {
          let _ = reply.send(Err(anyhow::anyhow!(
            "too many concurrent Kademlia key lookups"
          )));
          return;
        }
        let id =
          swarm
            .behaviour_mut()
            .kad
            .get_providers(record_key(&self.config.cluster_id, "key", &key));
        self.lookups.insert(
          id,
          Lookup {
            key,
            reply,
            providers: BTreeMap::new(),
            candidates: HashSet::new(),
            pending: 0,
            dht_done: false,
            complete: true,
            started: Instant::now(),
          },
        );
      }
    }
  }

  fn request_member(&mut self, swarm: &mut Swarm<Behaviour>, peer: PeerId) {
    if peer != *swarm.local_peer_id() && self.pending_members.insert(peer) {
      let id = swarm
        .behaviour_mut()
        .rpc
        .send_request(&peer, Request::Member);
      self.requests.insert(id, PendingRequest::Member);
    }
  }

  async fn accept_member(
    &mut self,
    swarm: &mut Swarm<Behaviour>,
    peer: PeerId,
    announcement: &Announcement,
  ) -> bool {
    if !valid_announcement(announcement, self.config.target_voters) {
      return false;
    }
    let address = socket_multiaddr(announcement.p2p_addr);
    self.routes.insert(peer, address.clone());
    swarm.add_peer_address(peer, address);
    let mut live = self.live.write().await;
    if !live.get(&peer).is_some_and(|previous| {
      (previous.generation, previous.sequence) >= (announcement.generation, announcement.sequence)
    }) {
      live.insert(
        peer,
        LiveMember {
          member: announcement.member.clone(),
          generation: announcement.generation,
          sequence: announcement.sequence,
          last_seen: Instant::now(),
        },
      );
    }
    true
  }

  async fn kad_event(&mut self, swarm: &mut Swarm<Behaviour>, event: kad::Event) {
    match event {
      kad::Event::RoutingUpdated {
        peer, addresses, ..
      } => {
        for address in addresses
          .iter()
          .filter(|address| valid_tcp_address(address))
        {
          self.routes.entry(peer).or_insert_with(|| address.clone());
          swarm.add_peer_address(peer, address.clone());
        }
      }
      kad::Event::OutboundQueryProgressed {
        id, result, step, ..
      } => {
        if let kad::QueryResult::GetProviders(result) = result {
          let is_service = self.service_query == Some(id);
          match result {
            Ok(kad::GetProvidersOk::FoundProviders { providers, .. }) => {
              for peer in providers {
                if is_service {
                  self.request_member(swarm, peer);
                } else {
                  self.verify_provider(swarm, id, peer).await;
                }
              }
            }
            Err(error) => {
              tracing::debug!(%error, "Kademlia provider lookup incomplete");
              if let Some(lookup) = self.lookups.get_mut(&id) {
                lookup.complete = false;
              }
            }
            _ => {}
          }
          if step.last {
            if is_service {
              self.service_query = None;
            }
            if let Some(lookup) = self.lookups.get_mut(&id) {
              lookup.dht_done = true;
            }
            self.finish_lookup(id);
          }
        } else if step.last {
          if self.service_publication == Some(id) {
            self.service_publication = None;
          }
          if let Some(key) = self.publications.remove(&id)
            && matches!(result, kad::QueryResult::StartProviding(Err(_)))
          {
            self.announced.remove(&key);
            if self.desired.contains(&key) {
              self.queue.push_back(key);
            }
          }
        }
      }
      _ => {}
    }
  }

  async fn verify_provider(
    &mut self,
    swarm: &mut Swarm<Behaviour>,
    id: kad::QueryId,
    peer: PeerId,
  ) {
    let Some(lookup) = self.lookups.get_mut(&id) else {
      return;
    };
    if !lookup.candidates.insert(peer) {
      return;
    }
    if peer == *swarm.local_peer_id() {
      if let Some(storage) = &self.storage {
        let (present, index) = storage.key_index_state(&lookup.key).await;
        if present {
          lookup
            .providers
            .insert(peer, provider(peer, &self.announcement, index));
        }
      }
    } else {
      lookup.pending += 1;
      let request = swarm
        .behaviour_mut()
        .rpc
        .send_request(&peer, Request::Key(lookup.key.clone()));
      self.requests.insert(request, PendingRequest::Key(id));
    }
  }

  async fn rpc_event(
    &mut self,
    swarm: &mut Swarm<Behaviour>,
    event: request_response::Event<Request, Response>,
  ) {
    match event {
      request_response::Event::Message { peer, message, .. } => match message {
        request_response::Message::Request {
          request, channel, ..
        } => {
          let key_state = match (request, &self.storage) {
            (Request::Key(key), Some(storage)) => Some(storage.key_index_state(&key).await),
            _ => None,
          };
          let _ = swarm.behaviour_mut().rpc.send_response(
            channel,
            Response {
              announcement: self.announcement.clone(),
              key_state,
            },
          );
        }
        request_response::Message::Response {
          request_id,
          response,
        } => {
          let Some(pending) = self.requests.remove(&request_id) else {
            return;
          };
          let valid = self
            .accept_member(swarm, peer, &response.announcement)
            .await;
          match pending {
            PendingRequest::Member => {
              self.pending_members.remove(&peer);
            }
            PendingRequest::Key(id) => {
              if let Some(lookup) = self.lookups.get_mut(&id) {
                lookup.pending -= 1;
                if valid {
                  match response.key_state {
                    Some((true, index)) => {
                      lookup
                        .providers
                        .insert(peer, provider(peer, &response.announcement, index));
                    }
                    Some((false, _)) => {}
                    None => lookup.complete = false,
                  }
                } else {
                  lookup.complete = false;
                }
              }
              self.finish_lookup(id);
            }
          }
        }
      },
      request_response::Event::OutboundFailure {
        peer,
        request_id,
        error,
        ..
      } => {
        tracing::debug!(%peer, %error, "Kademlia provider verification failed");
        match self.requests.remove(&request_id) {
          Some(PendingRequest::Member) => {
            self.pending_members.remove(&peer);
          }
          Some(PendingRequest::Key(id)) => {
            if let Some(lookup) = self.lookups.get_mut(&id) {
              lookup.pending -= 1;
              lookup.complete = false;
            }
            self.finish_lookup(id);
          }
          None => {}
        }
      }
      _ => {}
    }
  }

  fn finish_lookup(&mut self, id: kad::QueryId) {
    if self
      .lookups
      .get(&id)
      .is_some_and(|lookup| lookup.dht_done && lookup.pending == 0)
      && let Some(lookup) = self.lookups.remove(&id)
    {
      let _ = lookup.reply.send(Ok(KeyLookup {
        key: lookup.key,
        providers: lookup.providers.into_values().collect(),
        complete: lookup.complete,
      }));
    }
  }

  fn expire_lookups(&mut self, swarm: &mut Swarm<Behaviour>) {
    let timeout = Duration::from_millis(self.config.kad_query_timeout_ms).saturating_mul(2);
    let expired = self
      .lookups
      .iter()
      .filter_map(|(id, lookup)| {
        (lookup.reply.is_closed() || lookup.started.elapsed() > timeout).then_some(*id)
      })
      .collect::<Vec<_>>();
    for id in expired {
      if let Some(mut query) = swarm.behaviour_mut().kad.query_mut(&id) {
        query.finish();
      }
      if let Some(lookup) = self.lookups.get_mut(&id) {
        lookup.dht_done = true;
        lookup.pending = 0;
        lookup.complete = false;
      }
      self
        .requests
        .retain(|_, request| !matches!(request, PendingRequest::Key(query) if *query == id));
      self.finish_lookup(id);
    }
  }

  fn queue_key(&mut self, key: &str) {
    let key = record_key(&self.config.cluster_id, "key", key);
    if self.desired.insert(key.clone()) {
      self.queue.push_back(key);
    }
  }

  fn remove_key(&mut self, swarm: &mut Swarm<Behaviour>, key: &str) {
    let key = record_key(&self.config.cluster_id, "key", key);
    self.desired.remove(&key);
    self.announced.remove(&key);
    swarm.behaviour_mut().kad.stop_providing(&key);
  }

  async fn rebuild(&mut self, swarm: &mut Swarm<Behaviour>) {
    let Some(storage) = &self.storage else {
      return;
    };
    let desired = storage
      .application_keys()
      .await
      .into_iter()
      .map(|key| record_key(&self.config.cluster_id, "key", &key))
      .collect::<HashSet<_>>();
    for key in self.announced.difference(&desired) {
      swarm.behaviour_mut().kad.stop_providing(key);
    }
    self.announced.retain(|key| desired.contains(key));
    self.queue = desired.difference(&self.announced).cloned().collect();
    self.desired = desired;
  }

  fn publish_batch(&mut self, swarm: &mut Swarm<Behaviour>) {
    for _ in self.publications.len() .. self.config.key_index_batch_size {
      let Some(key) = self.queue.pop_front() else {
        break;
      };
      if !self.desired.contains(&key) || self.announced.contains(&key) {
        continue;
      }
      match swarm.behaviour_mut().kad.start_providing(key.clone()) {
        Ok(id) => {
          self.announced.insert(key.clone());
          self.publications.insert(id, key);
        }
        Err(error) => {
          tracing::warn!(%error, "Kademlia key index capacity reached; publication will retry");
          self.queue.push_front(key);
          break;
        }
      }
    }
  }
}

fn provider(peer: PeerId, announcement: &Announcement, applied_index: u64) -> KeyProvider {
  KeyProvider {
    node_id: announcement.member.node_id,
    peer_id: peer.to_string(),
    raft_addr: announcement.member.raft_addr.clone(),
    http_addr: announcement.member.http_addr.clone(),
    applied_index,
  }
}

async fn next_change(
  receiver: &mut Option<broadcast::Receiver<KeyChange>>,
) -> Result<KeyChange, broadcast::error::RecvError> {
  match receiver {
    Some(receiver) => receiver.recv().await,
    None => std::future::pending().await,
  }
}

fn record_key(cluster: &str, kind: &str, key: &str) -> kad::RecordKey {
  let mut digest = Sha256::new();
  digest.update(b"openraft-surrealkv/kad/v1");
  for component in [cluster, kind, key] {
    digest.update((component.len() as u64).to_be_bytes());
    digest.update(component.as_bytes());
  }
  kad::RecordKey::new(&digest.finalize())
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn record_keys_separate_clusters_services_and_application_keys() {
    let key = record_key("cluster", "key", "user:1");
    assert_eq!(key, record_key("cluster", "key", "user:1"));
    assert_eq!(key.as_ref().len(), 32);
    assert_ne!(key, record_key("other", "key", "user:1"));
    assert_ne!(key, record_key("cluster", "raft", "user:1"));
    assert_ne!(record_key("ab", "key", "c"), record_key("a", "key", "bc"));
    assert_eq!(
      record_key("cluster", "key", &"键".repeat(10_000))
        .as_ref()
        .len(),
      32
    );
  }
}
