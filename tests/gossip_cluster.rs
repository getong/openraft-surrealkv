#![cfg(feature = "integration-cluster")]

use anyhow::Context;
use openraft::rt::WatchReceiver;
use openraft_surrealkv::app::RaftNode;
use openraft_surrealkv::config::Config;
use openraft_surrealkv::discovery::DiscoveryRuntime;
use openraft_surrealkv::network::GrpcRaftNetworkFactory;
use openraft_surrealkv::network::server::{ServerConfig, start_server_with_shutdown};
use openraft_surrealkv::storage::SurrealStorage;
use openraft_surrealkv::types::KVRequest;
use std::future::Future;
use std::net::{TcpListener, UdpSocket};
use std::sync::Arc;
use std::time::Duration;
use surrealkv::TreeBuilder;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

struct Node {
    tree: Arc<surrealkv::Tree>,
    raft: Arc<RaftNode>,
    gossip: DiscoveryRuntime,
    stop: oneshot::Sender<()>,
    server: JoinHandle<openraft_surrealkv::error::Result<()>>,
}

impl Node {
    async fn start(config: &Config) -> anyhow::Result<Self> {
        let mut gossip = DiscoveryRuntime::start(config).await?;
        let tree = Arc::new(
            TreeBuilder::new()
                .with_path(config.node.data_dir.join("kv"))
                .build()?,
        );
        let storage = Arc::new(SurrealStorage::new(tree.clone()).await?);
        let network = Arc::new(GrpcRaftNetworkFactory::new(gossip.discovery.clone()));
        let raft = Arc::new(RaftNode::new(config, storage, network).await?);
        let (stop, receiver) = oneshot::channel();
        let handle = Arc::new(raft.raft_handle().context("missing Raft handle")?);
        let server_config = ServerConfig {
            addr: config.node.listen_addr.clone(),
            ..Default::default()
        };
        let server = tokio::spawn(start_server_with_shutdown(
            server_config,
            handle,
            async move {
                let _ = receiver.await;
            },
        ));
        eventually("gRPC server", || async {
            Ok(tokio::net::TcpStream::connect(&config.node.listen_addr)
                .await
                .is_ok())
        })
        .await?;
        if config.cluster.bootstrap {
            raft.initialize_cluster(config.cluster_members()).await?;
        }
        gossip.start_reconciler(raft.clone())?;
        Ok(Self {
            tree,
            raft,
            gossip,
            stop,
            server,
        })
    }

    async fn shutdown(self) -> anyhow::Result<()> {
        self.gossip.shutdown().await?;
        self.raft.shutdown().await?;
        let _ = self.stop.send(());
        self.server.await??;
        self.tree.close().await?;
        Ok(())
    }
}

async fn eventually<Check, CheckFuture>(description: &str, mut check: Check) -> anyhow::Result<()>
where
    Check: FnMut() -> CheckFuture,
    CheckFuture: Future<Output = anyhow::Result<bool>>,
{
    tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            if check().await? {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .with_context(|| format!("timed out waiting for {description}"))?
}

fn config(
    base: &std::path::Path,
    node_id: u64,
    cluster_id: &str,
    seed: Option<String>,
) -> anyhow::Result<Config> {
    let mut config = Config::default();
    config.node.node_id = node_id;
    config.node.data_dir = base.join(node_id.to_string());
    config.node.listen_addr = TcpListener::bind("127.0.0.1:0")?.local_addr()?.to_string();
    config.http.enabled = false;
    config.raft.heartbeat_interval_ms = 50;
    config.raft.election_timeout_ms = 300;
    config.gossip.enabled = true;
    config.gossip.cluster_id = cluster_id.into();
    config.gossip.listen_addr = UdpSocket::bind("127.0.0.1:0")?.local_addr()?;
    config.gossip.seed_nodes = seed.into_iter().collect();
    config.gossip.gossip_interval_ms = 50;
    config.gossip.reconcile_interval_ms = 50;
    config.gossip.membership_timeout_ms = 2000;
    Ok(config)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn discover_expand_replicate_restart_and_failover() -> anyhow::Result<()> {
    let base = tempfile::tempdir()?;
    let mut first_config = config(base.path(), 1, "expansion", None)?;
    first_config.cluster.bootstrap = true;
    let first = Node::start(&first_config).await?;
    eventually("bootstrap leader", || async {
        Ok(first.raft.current_role().await == "Leader")
    })
    .await?;
    eventually("bootstrap write", || async {
        Ok(first
            .raft
            .client_write(KVRequest::Set {
                key: "before-join".into(),
                value: b"committed".to_vec(),
            })
            .await
            .is_ok())
    })
    .await?;

    let seed = first_config.gossip.listen_addr.to_string();
    let second_config = config(base.path(), 2, "expansion", Some(seed.clone()))?;
    let third_config = config(base.path(), 3, "expansion", Some(seed.clone()))?;
    let second = Node::start(&second_config).await?;
    let third = Node::start(&third_config).await?;
    eventually("three voters", || async {
        let status = first.gossip.discovery.status(&first.raft).await?;
        Ok(status.members.iter().filter(|member| member.voter).count() == 3)
    })
    .await?;

    let initial_leader = if first.raft.current_role().await == "Leader" {
        &first
    } else if second.raft.current_role().await == "Leader" {
        &second
    } else {
        &third
    };
    let snapshot_index = initial_leader.raft.applied_index().await;
    let handle = initial_leader.raft.raft_handle().unwrap();
    handle.trigger().snapshot().await?;
    eventually("durable snapshot", || async {
        Ok(handle
            .metrics()
            .borrow_watched()
            .snapshot
            .is_some_and(|last| last.index >= snapshot_index))
    })
    .await?;
    handle.trigger().purge_log(snapshot_index).await?;
    eventually("purged logs before replica joins", || async {
        Ok(handle
            .metrics()
            .borrow_watched()
            .purged
            .is_some_and(|last| last.index >= snapshot_index))
    })
    .await?;
    drop(handle);

    let fourth_config = config(base.path(), 4, "expansion", Some(seed))?;
    let fourth = Node::start(&fourth_config).await?;
    eventually("fourth replica catchup", || async {
        let status = first.gossip.discovery.status(&first.raft).await?;
        Ok(status.members.len() == 4
            && status.members.iter().filter(|member| member.voter).count() == 3
            && status
                .members
                .iter()
                .any(|member| member.node_id == 4 && member.joined && !member.voter)
            && fourth.raft.read_key("before-join").await?.as_deref() == Some(b"committed"))
    })
    .await?;

    let rejected = fourth
        .raft
        .client_write(KVRequest::Set {
            key: "uncommitted".into(),
            value: b"must-not-appear".to_vec(),
        })
        .await;
    assert!(rejected.is_err());
    assert_eq!(fourth.raft.read_key("uncommitted").await?, None);

    fourth.shutdown().await?;
    let fourth = Node::start(&fourth_config).await?;
    eventually("restarted gossip incarnation", || async {
        Ok(first.gossip.discovery.members().await?.contains_key(&4))
    })
    .await?;
    first.shutdown().await?;
    eventually("new leader after bootstrap stops", || async {
        Ok(second.raft.current_role().await == "Leader"
            || third.raft.current_role().await == "Leader")
    })
    .await?;
    eventually("committed write after failover", || async {
        let leader = if second.raft.current_role().await == "Leader" {
            &second
        } else {
            &third
        };
        Ok(leader
            .raft
            .client_write(KVRequest::Set {
                key: "after-failover".into(),
                value: b"replicated".to_vec(),
            })
            .await
            .is_ok())
    })
    .await?;
    eventually("replication after leader failover", || async {
        Ok(fourth.raft.read_key("after-failover").await?.as_deref() == Some(b"replicated"))
    })
    .await?;
    let status = second.gossip.discovery.status(&second.raft).await?;
    assert_eq!(
        status.members.iter().filter(|member| member.voter).count(),
        3
    );
    assert!(
        status
            .members
            .iter()
            .any(|member| member.node_id == 1 && member.voter)
    );
    fourth.shutdown().await?;
    second.shutdown().await?;
    third.shutdown().await?;

    let first = Node::start(&first_config).await?;
    let second = Node::start(&second_config).await?;
    let third = Node::start(&third_config).await?;
    let fourth = Node::start(&fourth_config).await?;
    eventually("full cluster restart and catchup", || async {
        let status = first.gossip.discovery.status(&first.raft).await?;
        Ok(status.leader_id.is_some()
            && status.members.iter().filter(|member| member.voter).count() == 3
            && first.raft.read_key("after-failover").await?.as_deref() == Some(b"replicated")
            && fourth.raft.read_key("before-join").await?.as_deref() == Some(b"committed"))
    })
    .await?;
    fourth.shutdown().await?;
    third.shutdown().await?;
    second.shutdown().await?;
    first.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seeds_do_not_bootstrap_or_cross_cluster_ids() -> anyhow::Result<()> {
    let base = tempfile::tempdir()?;
    let first_config = config(base.path(), 1, "cluster-a", None)?;
    let second_config = config(
        base.path(),
        2,
        "cluster-b",
        Some(first_config.gossip.listen_addr.to_string()),
    )?;
    let first = Node::start(&first_config).await?;
    let second = Node::start(&second_config).await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(first.gossip.discovery.members().await?.len(), 1);
    assert_eq!(second.gossip.discovery.members().await?.len(), 1);
    assert!(!first.raft.raft_handle().unwrap().is_initialized().await?);
    assert!(!second.raft.raft_handle().unwrap().is_initialized().await?);
    second.shutdown().await?;
    first.shutdown().await?;
    Ok(())
}
