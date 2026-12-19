#![cfg(feature = "integration-cluster")]

use std::{future::Future, net::TcpListener, path::Path, sync::Arc, time::Duration};

use anyhow::Context;
use openraft_surrealkv::{
  config::Config, discovery::DiscoveryRuntime, storage::SurrealStorage, types::KVRequest,
};

struct Node {
  tree: Arc<surrealkv::Tree>,
  storage: Arc<SurrealStorage>,
  discovery: DiscoveryRuntime,
}

impl Node {
  async fn start(config: &Config) -> anyhow::Result<Self> {
    let tree = Arc::new(
      surrealkv::TreeBuilder::new()
        .with_path(config.node.data_dir.join("kv"))
        .build()?,
    );
    let storage = Arc::new(SurrealStorage::new(tree.clone()).await?);
    let discovery = DiscoveryRuntime::start(config).await?;
    discovery.discovery.index_storage(storage.clone()).await?;
    Ok(Self {
      tree,
      storage,
      discovery,
    })
  }

  async fn set(&self, key: &str, value: &[u8]) -> anyhow::Result<()> {
    self
      .storage
      .apply_request(&KVRequest::Set {
        key: key.into(),
        value: value.into(),
      })
      .await?;
    Ok(())
  }

  async fn shutdown(self) -> anyhow::Result<()> {
    self.discovery.shutdown().await?;
    self.tree.close().await?;
    Ok(())
  }
}

fn config(
  base: &Path,
  node_id: u64,
  cluster: &str,
  seed: Option<String>,
) -> anyhow::Result<Config> {
  let mut config = Config::default();
  config.node.node_id = node_id;
  config.node.data_dir = base.join(node_id.to_string());
  config.node.listen_addr = TcpListener::bind("127.0.0.1:0")?.local_addr()?.to_string();
  config.http.enabled = false;
  config.p2p.enabled = true;
  config.p2p.cluster_id = cluster.into();
  config.p2p.listen_addr = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
  config.p2p.seed_nodes = seed.into_iter().collect();
  config.p2p.announce_interval_ms = 50;
  config.p2p.peer_timeout_ms = 1000;
  config.p2p.kad_query_timeout_ms = 1000;
  config.p2p.kad_discovery_interval_ms = 100;
  config.p2p.kad_provider_refresh_secs = 1;
  config.p2p.kad_provider_ttl_secs = 5;
  Ok(config)
}

async fn eventually<Check, CheckFuture>(mut check: Check) -> anyhow::Result<()>
where
  Check: FnMut() -> CheckFuture,
  CheckFuture: Future<Output = anyhow::Result<bool>>,
{
  tokio::time::timeout(Duration::from_secs(20), async {
    loop {
      if check().await? {
        return Ok(());
      }
      tokio::time::sleep(Duration::from_millis(50)).await;
    }
  })
  .await
  .context("Kademlia key index condition timed out")?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn discover_remote_keys_filter_stale_providers_and_rebuild_after_restart()
-> anyhow::Result<()> {
  let directory = tempfile::tempdir()?;
  let first_config = config(directory.path(), 1, "index", None)?;
  let second_config = config(
    directory.path(),
    2,
    "index",
    Some(first_config.p2p.listen_addr.to_string()),
  )?;
  let first = Node::start(&first_config).await?;
  let peer = first.discovery.discovery.peer_id();
  let second = Node::start(&second_config).await?;
  let key = "用户/a?x=1";
  first.set(key, b"value").await?;
  eventually(|| async {
    let lookup = second.discovery.discovery.find_key(key).await?;
    Ok(
      lookup.complete
        && lookup.providers.len() == 1
        && lookup.providers[0].node_id == 1
        && lookup.providers[0].peer_id == peer.to_string(),
    )
  })
  .await?;
  first.set(key, b"updated").await?;
  assert_eq!(
    first.storage.read(key).await?.as_deref(),
    Some(b"updated".as_slice())
  );
  first
    .storage
    .apply_request(&KVRequest::Delete { key: key.into() })
    .await?;
  let lookup = second.discovery.discovery.find_key(key).await?;
  assert!(
    lookup.providers.is_empty(),
    "remote existence verification must filter cached provider records"
  );
  assert!(lookup.complete);
  first.set(key, &[]).await?;
  eventually(|| async {
    Ok(
      second
        .discovery
        .discovery
        .find_key(key)
        .await?
        .providers
        .len()
        == 1,
    )
  })
  .await?;
  first.shutdown().await?;
  let first = Node::start(&first_config).await?;
  assert_eq!(peer, first.discovery.discovery.peer_id());
  eventually(|| async {
    let lookup = second.discovery.discovery.find_key(key).await?;
    Ok(lookup.providers.len() == 1 && lookup.providers[0].node_id == 1)
  })
  .await?;
  assert_eq!(first.storage.read(key).await?, Some(Vec::new()));
  for extra_key in [String::new(), "长 key /".repeat(1000)] {
    first.set(&extra_key, b"indexed").await?;
    eventually(|| async {
      Ok(
        second
          .discovery
          .discovery
          .find_key(&extra_key)
          .await?
          .providers
          .len()
          == 1,
      )
    })
    .await?;
  }
  let missing = second.discovery.discovery.find_key("absent").await?;
  assert!(missing.complete && missing.providers.is_empty());
  second.shutdown().await?;
  first.shutdown().await?;
  Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn key_namespaces_isolate_clusters_and_only_index_application_data() -> anyhow::Result<()> {
  let directory = tempfile::tempdir()?;
  let first_config = config(directory.path(), 1, "cluster-a", None)?;
  let second_config = config(
    directory.path(),
    2,
    "cluster-b",
    Some(first_config.p2p.listen_addr.to_string()),
  )?;
  let third_config = config(
    directory.path(),
    3,
    "cluster-a",
    Some(first_config.p2p.listen_addr.to_string()),
  )?;
  let first = Node::start(&first_config).await?;
  let second = Node::start(&second_config).await?;
  let third = Node::start(&third_config).await?;
  first.set("shared-name", b"a").await?;
  second.set("shared-name", b"b").await?;
  {
    let mut transaction = first.tree.begin()?;
    transaction.set(b"internal-only", b"metadata")?;
    transaction.commit().await?;
  }
  first.shutdown().await?;
  let first = Node::start(&first_config).await?;
  eventually(|| async {
    let lookup = third.discovery.discovery.find_key("shared-name").await?;
    Ok(lookup.complete && lookup.providers.len() == 1 && lookup.providers[0].node_id == 1)
  })
  .await?;
  eventually(|| async {
    let lookup = second.discovery.discovery.find_key("shared-name").await?;
    Ok(lookup.complete && lookup.providers.len() == 1 && lookup.providers[0].node_id == 2)
  })
  .await?;
  assert!(
    third
      .discovery
      .discovery
      .find_key("internal-only")
      .await?
      .providers
      .is_empty()
  );
  third.shutdown().await?;
  second.shutdown().await?;
  first.shutdown().await?;
  Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn index_capacity_retries_after_delete_and_preserves_node_discovery() -> anyhow::Result<()> {
  let directory = tempfile::tempdir()?;
  let mut first_config = config(directory.path(), 1, "capacity", None)?;
  first_config.p2p.key_index_max_keys = 1;
  let second_config = config(
    directory.path(),
    2,
    "capacity",
    Some(first_config.p2p.listen_addr.to_string()),
  )?;
  let first = Node::start(&first_config).await?;
  let second = Node::start(&second_config).await?;
  first.set("first", b"one").await?;
  eventually(|| async {
    Ok(
      second
        .discovery
        .discovery
        .find_key("first")
        .await?
        .providers
        .len()
        == 1,
    )
  })
  .await?;
  first.set("second", b"two").await?;
  assert!(
    second
      .discovery
      .discovery
      .find_key("second")
      .await?
      .providers
      .is_empty()
  );
  eventually(|| async { Ok(first.discovery.discovery.members().await?.len() == 2) }).await?;
  first
    .storage
    .apply_request(&KVRequest::Delete {
      key: "first".into(),
    })
    .await?;
  eventually(|| async {
    Ok(
      second
        .discovery
        .discovery
        .find_key("second")
        .await?
        .providers
        .len()
        == 1,
    )
  })
  .await?;
  second.shutdown().await?;
  first.shutdown().await?;
  Ok(())
}
