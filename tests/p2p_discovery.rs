#![cfg(feature = "integration-cluster")]

use std::{future::Future, net::TcpListener, path::Path, time::Duration};

use anyhow::Context;
use openraft_surrealkv::{config::Config, discovery::DiscoveryRuntime};

fn config(base: &Path, name: &str, node_id: u64) -> anyhow::Result<Config> {
  let mut config = Config::default();
  config.node.node_id = node_id;
  config.node.data_dir = base.join(name);
  config.node.listen_addr = TcpListener::bind("127.0.0.1:0")?.local_addr()?.to_string();
  config.http.enabled = false;
  config.p2p.enabled = true;
  config.p2p.cluster_id = base.display().to_string();
  config.p2p.listen_addr = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
  config.p2p.announce_interval_ms = 50;
  config.p2p.peer_timeout_ms = 500;
  config.p2p.kad_discovery_interval_ms = 100;
  config.p2p.kad_query_timeout_ms = 1000;
  Ok(config)
}

async fn eventually<Check, CheckFuture>(mut check: Check) -> anyhow::Result<()>
where
  Check: FnMut() -> CheckFuture,
  CheckFuture: Future<Output = anyhow::Result<bool>>,
{
  tokio::time::timeout(Duration::from_secs(10), async {
    loop {
      if check().await? {
        return Ok(());
      }
      tokio::time::sleep(Duration::from_millis(25)).await;
    }
  })
  .await
  .context("libp2p discovery condition timed out")?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_unavailable_seed_expire_and_reconnect_with_same_peer_id() -> anyhow::Result<()> {
  let directory = tempfile::tempdir()?;
  let first_config = config(directory.path(), "first", 1)?;
  let mut second_config = config(directory.path(), "second", 2)?;
  second_config.p2p.seed_nodes = vec![format!("localhost:{}", first_config.p2p.listen_addr.port())];
  let second = DiscoveryRuntime::start(&second_config).await?;
  tokio::time::sleep(Duration::from_millis(150)).await;
  let first = DiscoveryRuntime::start(&first_config).await?;
  let original_peer = first.discovery.peer_id();
  eventually(|| async {
    Ok(first.discovery.members().await?.len() == 2 && second.discovery.members().await?.len() == 2)
  })
  .await?;
  first.shutdown().await?;
  eventually(|| async { Ok(second.discovery.members().await?.len() == 1) }).await?;
  let first = DiscoveryRuntime::start(&first_config).await?;
  assert_eq!(original_peer, first.discovery.peer_id());
  eventually(|| async {
    Ok(first.discovery.members().await?.len() == 2 && second.discovery.members().await?.len() == 2)
  })
  .await?;
  first.shutdown().await?;
  second.shutdown().await?;
  Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicate_node_ids_and_raft_addresses_are_rejected() -> anyhow::Result<()> {
  for duplicate_id in [true, false] {
    let directory = tempfile::tempdir()?;
    let first_config = config(directory.path(), "first", 1)?;
    let mut second_config = config(directory.path(), "second", if duplicate_id { 1 } else { 2 })?;
    if !duplicate_id {
      second_config.node.listen_addr = first_config.node.listen_addr.clone();
    }
    second_config.p2p.seed_nodes = vec![first_config.p2p.listen_addr.to_string()];
    let first = DiscoveryRuntime::start(&first_config).await?;
    let second = DiscoveryRuntime::start(&second_config).await?;
    eventually(|| async {
      let expected = if duplicate_id {
        "duplicate live Raft node ID"
      } else {
        "duplicate live Raft address"
      };
      Ok(
        first
          .discovery
          .members()
          .await
          .is_err_and(|error| error.to_string().contains(expected)),
      )
    })
    .await?;
    second.shutdown().await?;
    first.shutdown().await?;
  }
  Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incompatible_voter_targets_do_not_enter_discovery() -> anyhow::Result<()> {
  let directory = tempfile::tempdir()?;
  let first_config = config(directory.path(), "first", 1)?;
  let mut second_config = config(directory.path(), "second", 2)?;
  let mut third_config = config(directory.path(), "third", 3)?;
  second_config.p2p.seed_nodes = vec![first_config.p2p.listen_addr.to_string()];
  second_config.p2p.target_voters = 5;
  third_config.p2p.seed_nodes = second_config.p2p.seed_nodes.clone();
  let first = DiscoveryRuntime::start(&first_config).await?;
  let second = DiscoveryRuntime::start(&second_config).await?;
  let third = DiscoveryRuntime::start(&third_config).await?;
  eventually(|| async {
    Ok(
      first.discovery.members().await?.contains_key(&3)
        && third.discovery.members().await?.contains_key(&1),
    )
  })
  .await?;
  tokio::time::sleep(Duration::from_millis(300)).await;
  assert!(!first.discovery.members().await?.contains_key(&2));
  assert!(!third.discovery.members().await?.contains_key(&2));
  assert_eq!(second.discovery.members().await?.len(), 1);
  third.shutdown().await?;
  second.shutdown().await?;
  first.shutdown().await?;
  Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn occupied_listener_fails_startup_and_drop_releases_listener() -> anyhow::Result<()> {
  let directory = tempfile::tempdir()?;
  let mut settings = config(directory.path(), "first", 1)?;
  let occupied = TcpListener::bind("127.0.0.1:0")?;
  settings.p2p.listen_addr = occupied.local_addr()?;
  assert!(DiscoveryRuntime::start(&settings).await.is_err());
  drop(occupied);
  let runtime = DiscoveryRuntime::start(&settings).await?;
  assert!(TcpListener::bind(settings.p2p.listen_addr).is_err());
  drop(runtime);
  eventually(|| async { Ok(TcpListener::bind(settings.p2p.listen_addr).is_ok()) }).await?;
  Ok(())
}
