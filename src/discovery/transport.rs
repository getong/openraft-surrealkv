use std::{
  collections::HashMap,
  io::Write,
  net::SocketAddr,
  sync::Arc,
  time::{Duration, Instant},
};

use anyhow::Context;
use futures::StreamExt;
use libp2p::{
  Multiaddr, PeerId, StreamProtocol, SwarmBuilder, identify, identity, kad, mdns,
  multiaddr::Protocol, noise, request_response, swarm::SwarmEvent, tcp, yamux,
};
use serde::{Deserialize, Serialize};
use tokio::{
  sync::{RwLock, oneshot, watch},
  task::JoinHandle,
};

use super::{
  Member,
  dht::{self, Behaviour, Client, Dht},
};
use crate::config::Config;

pub(super) type LiveMembers = Arc<RwLock<HashMap<PeerId, LiveMember>>>;

pub(super) struct LiveMember {
  pub member: Member,
  pub generation: u64,
  pub sequence: u64,
  pub last_seen: Instant,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct Announcement {
  pub member: Member,
  pub p2p_addr: SocketAddr,
  pub generation: u64,
  pub sequence: u64,
}

pub(super) struct TransportRuntime {
  task: Option<JoinHandle<anyhow::Result<()>>>,
  stop: Option<oneshot::Sender<()>>,
  finished: watch::Receiver<Option<String>>,
}

impl TransportRuntime {
  pub async fn terminated(&self) -> anyhow::Result<()> {
    let mut finished = self.finished.clone();
    loop {
      if let Some(reason) = finished.borrow_and_update().clone() {
        anyhow::bail!(reason);
      }
      finished.changed().await.context("libp2p task terminated")?;
    }
  }

  pub async fn shutdown(mut self) -> anyhow::Result<()> {
    if let Some(stop) = self.stop.take() {
      let _ = stop.send(());
    }
    if let Some(task) = self.task.take() {
      task.await.context("libp2p task failed")??;
    }
    Ok(())
  }
}

impl Drop for TransportRuntime {
  fn drop(&mut self) {
    if let Some(task) = &self.task {
      task.abort();
    }
  }
}

pub(super) async fn start(
  config: &Config,
  member: Member,
  generation: u64,
  live: LiveMembers,
) -> anyhow::Result<(PeerId, Client, TransportRuntime)> {
  let identity = load_identity(config)?;
  let peer_id = identity.public().to_peer_id();
  let settings = config.p2p.clone();
  let protocol = StreamProtocol::try_from_owned(format!(
    "/openraft-surrealkv/{}/kad/1.0.0",
    settings.cluster_id
  ))?;
  let mut kad_config = kad::Config::new(protocol);
  kad_config
    .set_query_timeout(Duration::from_millis(settings.kad_query_timeout_ms))
    .set_provider_record_ttl(Some(Duration::from_secs(settings.kad_provider_ttl_secs)))
    .set_provider_publication_interval(Some(Duration::from_secs(
      settings.kad_provider_refresh_secs,
    )));
  let store = kad::store::MemoryStore::with_config(
    peer_id,
    kad::store::MemoryStoreConfig {
      max_provided_keys: settings.key_index_max_keys + 1,
      max_records: 0,
      ..Default::default()
    },
  );
  let mut kad = kad::Behaviour::with_config(peer_id, store, kad_config);
  kad.set_mode(Some(kad::Mode::Server));
  let rpc = request_response::json::Behaviour::new(
    [(
      StreamProtocol::try_from_owned(format!(
        "/openraft-surrealkv/{}/discovery/1.0.0",
        settings.cluster_id
      ))?,
      request_response::ProtocolSupport::Full,
    )],
    request_response::Config::default()
      .with_request_timeout(Duration::from_millis(settings.kad_query_timeout_ms)),
  );
  let mdns = if settings.mdns_enabled {
    Some(mdns::tokio::Behaviour::new(
      mdns::Config::default(),
      peer_id,
    )?)
  } else {
    None
  };
  let identify = identify::Behaviour::new(identify::Config::new(
    format!("/openraft-surrealkv/{}/1.0.0", settings.cluster_id),
    identity.public(),
  ));
  let mut swarm = SwarmBuilder::with_existing_identity(identity)
    .with_tokio()
    .with_tcp(
      tcp::Config::default().nodelay(true),
      noise::Config::new,
      yamux::Config::default,
    )?
    .with_dns()?
    .with_behaviour(|_| Behaviour {
      kad,
      rpc,
      identify,
      mdns: mdns.into(),
    })?
    .with_swarm_config(|config| config.with_idle_connection_timeout(Duration::from_secs(60)))
    .build();
  let advertised = socket_multiaddr(settings.advertise_addr.unwrap_or(settings.listen_addr));
  swarm.add_external_address(advertised.clone());
  swarm.listen_on(socket_multiaddr(settings.listen_addr))?;
  tokio::time::timeout(Duration::from_secs(5), async {
    loop {
      match swarm.select_next_some().await {
        SwarmEvent::NewListenAddr { address, .. } => {
          tracing::info!(%peer_id, %address, "libp2p discovery listening");
          return Ok::<_, anyhow::Error>(());
        }
        SwarmEvent::ListenerError { error, .. } => return Err(error.into()),
        SwarmEvent::ListenerClosed { reason, .. } => {
          reason?;
          anyhow::bail!("libp2p listener closed during startup");
        }
        _ => {}
      }
    }
  })
  .await
  .context("libp2p listen timed out")??;
  let (stop, receiver) = oneshot::channel();
  let (finished, finished_receiver) = watch::channel(None);
  let (client, commands) = dht::client(settings.kad_query_timeout_ms);
  let announcement = Announcement {
    member,
    p2p_addr: settings.advertise_addr.unwrap_or(settings.listen_addr),
    generation,
    sequence: 1,
  };
  let task = tokio::spawn(async move {
    let actor = Dht::new(settings, announcement, live, commands);
    let result = actor.run(swarm, receiver).await;
    let reason = match &result {
      Ok(()) => "libp2p service stopped".to_string(),
      Err(error) => format!("libp2p service failed: {error:#}"),
    };
    let _ = finished.send(Some(reason));
    result
  });
  Ok((
    peer_id,
    client,
    TransportRuntime {
      task: Some(task),
      stop: Some(stop),
      finished: finished_receiver,
    },
  ))
}

pub(super) fn valid_announcement(announcement: &Announcement, target_voters: usize) -> bool {
  announcement.member.node_id > 0
    && announcement.member.target_voters == target_voters
    && announcement.generation > 0
    && announcement.sequence > 0
    && concrete_address(announcement.p2p_addr)
    && announcement
      .member
      .raft_addr
      .parse::<SocketAddr>()
      .is_ok_and(concrete_address)
}

fn concrete_address(address: SocketAddr) -> bool {
  address.port() > 0 && !address.ip().is_unspecified() && !address.ip().is_multicast()
}

pub(super) fn socket_multiaddr(address: SocketAddr) -> Multiaddr {
  Multiaddr::from(address.ip()).with(Protocol::Tcp(address.port()))
}

pub(super) fn without_peer_id(mut address: Multiaddr) -> Multiaddr {
  if matches!(address.iter().last(), Some(Protocol::P2p(_))) {
    address.pop();
  }
  address
}

pub(super) fn valid_tcp_address(address: &Multiaddr) -> bool {
  let mut protocols = address.iter();
  let valid_host = match protocols.next() {
    Some(Protocol::Ip4(ip)) => !ip.is_unspecified() && !ip.is_multicast(),
    Some(Protocol::Ip6(ip)) => !ip.is_unspecified() && !ip.is_multicast(),
    Some(Protocol::Dns(host) | Protocol::Dns4(host) | Protocol::Dns6(host)) => !host.is_empty(),
    _ => false,
  };
  valid_host
    && matches!(protocols.next(), Some(Protocol::Tcp(1 ..)))
    && match protocols.next() {
      None => true,
      Some(Protocol::P2p(_)) => protocols.next().is_none(),
      _ => false,
    }
}

pub(crate) fn parse_seed(seed: &str) -> anyhow::Result<Multiaddr> {
  let address = if seed.starts_with('/') {
    seed.parse::<Multiaddr>()?
  } else if let Ok(socket) = seed.parse::<SocketAddr>() {
    socket_multiaddr(socket)
  } else {
    let (host, port) = seed
      .rsplit_once(':')
      .context("libp2p seed must be host:port or a TCP multiaddr")?;
    anyhow::ensure!(
      !host.is_empty()
        && host
          .bytes()
          .all(|byte| byte.is_ascii_alphanumeric() || byte == b'.' || byte == b'-'),
      "invalid libp2p seed host: {seed}"
    );
    format!("/dns/{host}/tcp/{}", port.parse::<u16>()?).parse()?
  };
  anyhow::ensure!(
    valid_tcp_address(&address),
    "invalid libp2p TCP seed address: {seed}"
  );
  Ok(address)
}

fn load_identity(config: &Config) -> anyhow::Result<identity::Keypair> {
  config.ensure_data_dir()?;
  let identity_path = config.node.data_dir.join("p2p-identity.key");
  match std::fs::read(&identity_path) {
    Ok(encoded) => {
      return identity::Keypair::from_protobuf_encoding(&encoded)
        .context("invalid persisted libp2p identity");
    }
    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
    Err(error) => return Err(error.into()),
  }
  let identity = identity::Keypair::generate_ed25519();
  let mut options = std::fs::OpenOptions::new();
  options.write(true).create_new(true);
  #[cfg(unix)]
  {
    use std::os::unix::fs::OpenOptionsExt;
    options.mode(0o600);
  }
  let mut file = options.open(identity_path)?;
  file.write_all(&identity.to_protobuf_encoding()?)?;
  file.sync_all()?;
  #[cfg(unix)]
  std::fs::File::open(&config.node.data_dir)?.sync_all()?;
  Ok(identity)
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn identity_survives_restart_and_rejects_corruption() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let mut config = Config::default();
    config.node.data_dir = directory.path().into();
    let peer = load_identity(&config)?.public().to_peer_id();
    assert_eq!(peer, load_identity(&config)?.public().to_peer_id());
    std::fs::write(directory.path().join("p2p-identity.key"), b"invalid")?;
    assert!(load_identity(&config).is_err());
    Ok(())
  }

  #[test]
  fn seeds_accept_tcp_multiaddrs_dns_and_ipv6() -> anyhow::Result<()> {
    for seed in [
      "127.0.0.1:60001",
      "localhost:60001",
      "[::1]:60001",
      "/ip4/127.0.0.1/tcp/60001",
      "/dns4/seed.example/tcp/60001",
    ] {
      assert!(parse_seed(seed).is_ok(), "{seed}");
    }
    let peer = identity::Keypair::generate_ed25519().public().to_peer_id();
    assert!(parse_seed(&format!("/ip4/127.0.0.1/tcp/60001/p2p/{peer}")).is_ok());
    for seed in [
      "",
      "localhost",
      "localhost:0",
      "localhost:65536",
      "0.0.0.0:60001",
      "/ip4/127.0.0.1/udp/60001/quic-v1",
      "/ip4/127.0.0.1/tcp/60001/http",
      "bad host:60001",
    ] {
      assert!(parse_seed(seed).is_err(), "{seed}");
    }
    Ok(())
  }
}
