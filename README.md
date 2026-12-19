# OpenRaft-SurrealKV

A distributed key-value project built with `OpenRaft 0.10.0-alpha.15` and `SurrealKV`.

[![Build](https://github.com/houseme/openraft-surrealkv/workflows/Build/badge.svg)](https://github.com/houseme/openraft-surrealkv/actions?query=workflow%3ABuild)
[![crates.io](https://img.shields.io/crates/v/openraft-surrealkv.svg)](https://crates.io/crates/openraft-surrealkv)
[![docs.rs](https://docs.rs/openraft-surrealkv/badge.svg)](https://docs.rs/openraft-surrealkv/)
[![License](https://img.shields.io/crates/l/openraft-surrealkv)](./LICENSE-APACHE)
[![Downloads](https://img.shields.io/crates/d/openraft-surrealkv)](https://crates.io/crates/openraft-surrealkv)

English | [简体中文](README_CN.md)

## Status

- Real `openraft::Raft` runtime is wired in.
- OpenRaft storage traits are implemented:
    - `RaftLogStorage`
    - `RaftLogReader`
    - `RaftStateMachine`
    - `RaftSnapshotBuilder`
- Config-driven multi-node bootstrap is available.
- 3-node election and replication integration tests are available behind a feature flag for CI stability.

## Documentation

- English Usage Guide: `docs/USAGE_GUIDE.md`
- 中文使用指南：`docs/USAGE_GUIDE_CN.md`

## Key Layout

```text
src/
  app.rs                       # RaftNode wrapper (startup/write/read/shutdown)
  config.rs                    # Config model + strict validation
  main.rs                      # Process entrypoint
  storage.rs                   # SurrealStorage core
  storage_raft_impl.rs         # OpenRaft trait implementations
  network/                     # gRPC client/server

tests/
  common/cluster_harness.rs    # Shared 3-node integration harness
  cluster_observability.rs     # Election + replication visibility integration tests
```

## Cluster Configuration

See `config.toml.example`.

Important fields in `[cluster]`:

- `bootstrap`: whether this node performs `initialize`
- `expected_voters`: expected voter count (`self + peers`)
- `peers`: peer list (`node_id`, `addr`)

Strict validation rules in `src/config.rs`:

- duplicate peer `node_id` is rejected
- duplicate peer `addr` is rejected
- local node must not appear in `peers`
- peer `addr` must not equal local `listen_addr`
- `expected_voters` must be `> 0` (if set)
- `expected_voters` must equal `1 + peers.len()` (strict, regardless of `bootstrap`)

## Run

Single node:

```bash
cargo run -- --config config.toml.example
```

Multi-node:

1. Prepare one config file per node.
2. Set `cluster.bootstrap = true` on exactly one node.
3. Keep `cluster.expected_voters` consistent across all nodes.
4. Ensure all peer addresses are reachable.

## libp2p discovery and horizontal replica scaling

Storage remains **SurrealKV**, rather than a full SurrealDB server or SQL endpoint.
The cluster combines libp2p TCP + Noise + Yamux connections and Kademlia provider discovery,
OpenRaft gRPC replication and membership changes,
and a persistent SurrealKV store per node.

```bash
bash scripts/start_p2p_cluster.sh 3
curl http://127.0.0.1:8080/cluster
```

Add a fourth node from another terminal without restarting the cluster:

```bash
target/debug/openraft-surrealkv \
  --node-id 4 --listen-addr 127.0.0.1:50054 --http-port 8083 \
  --data-dir data/p2p/node_4 \
  --p2p --cluster-id local-p2p \
  --p2p-listen-addr 127.0.0.1:60004 \
  --p2p-seeds 127.0.0.1:60001,127.0.0.1:60002 \
  --target-voters 3
```

Use one bootstrap node only when creating the cluster. Joining nodes must leave bootstrap disabled.
Seeds alone never initialize a Raft cluster. Each node needs a unique ID, persistent data directory,
and matching `cluster_id` and `target_voters`. Dynamic discovery needs no static `cluster.peers`;
`cluster.expected_voters` continues to validate the static bootstrap list only.

The Leader serially adds discovered nodes as learners, waits for replication, and promotes them
until `target_voters` (default 3) is reached. Additional nodes remain replicated learners for local reads.
Reconciliation resumes after Leader changes. Membership operations time out and retry.
Discovery failure detection never removes voters or reduces quorum. Lowering the target does not demote
existing voters; permanent retirement requires an explicit Raft membership management procedure.
Restart nodes with their original IDs, data directories and advertised addresses. Bootstrap skips
initialization on existing Raft data; libp2p PeerIds persist in `data_dir/p2p-identity.key`, and announcement generations increase across restarts.

Votes, complete Raft entries, applied positions and membership are durable. Application mutations
and their applied positions commit in one transaction. OpenRaft uses transferable full application
snapshots with membership to catch up replicas after log purging; the explicit checkpoint/delta/merge
utilities remain available. Legacy Raft directories without complete durable state are rejected;
restore a validated backup into a separate directory before joining instead of treating legacy data
as a safe Raft restart.

`GET /cluster` reports the Leader, advertised Raft/HTTP addresses, libp2p liveness (`p2p_live`) and PeerIds (`peer_id`) and local effective
Raft membership (`joined` and `voter`). Membership observations can briefly lag. Send writes to the
Leader's HTTP endpoint; rejected Raft writes return HTTP 503 and never apply directly to local storage.
A timeout can have an uncertain outcome. Local `GET /kv/{key}` reads may be stale; they are not
linearizable. `/ready` remains a process/storage probe, rather than proof of cluster membership.

For multiple hosts, expose TCP libp2p and TCP gRPC/HTTP ports. When binding wildcard addresses,
set `--p2p-advertise-addr` and `--raft-advertise-addr` to reachable `IP:port` addresses.
Seed addresses accept `host:port`, IPv6 and TCP multiaddrs, optionally ending in `/p2p/<PeerId>`. Add `--p2p-mdns` for LAN discovery without seeds. HTTP advertisements reuse the Raft IP and local HTTP port;
clients behind NAT or reverse proxies must configure the external HTTP endpoint separately.
See `[p2p]` in `config.toml.example` for configuration and interval settings.
Noise authenticates PeerIds. Nodes register a cluster-scoped OpenRaft service provider record,
discover peers with Kademlia `get_providers`, and fetch node metadata over an authenticated
libp2p request-response protocol. Identify feeds reachable addresses into Kademlia's routing table.
Live peers are probed periodically; an expired observation never removes a Raft voter.
Cluster IDs provide logical isolation; there is no membership allowlist. Use a trusted network for Raft gRPC/HTTP.

The old `[gossip]` table and `--gossip*` flags remain configuration aliases; all discovery now uses libp2p TCP. Update `GOSSIP_*` environment variables to `P2P_*`. The cluster status field is now `p2p_live`, with an additional `peer_id` field.

This scales replicas and eventual-consistency reads. A single Raft group fully replicates data;
write throughput and total storage capacity do not grow linearly with the node count.
Sharding write load or total capacity requires multiple Raft groups and a separate routing layer.

```bash
cargo test --features integration-cluster --test p2p_cluster --test p2p_discovery --test kad_key_index
```

## Kademlia key provider index

Each replica advertises the application keys it currently stores as Kademlia provider records.
The index maps a SHA-256 digest of the cluster namespace and application key to provider PeerIds.
It stores neither values nor Raft metadata. Application values continue to use the Raft write path.

```bash
curl -X POST http://127.0.0.1:8080/kv/example --data-binary 'hello'
curl --get http://127.0.0.1:8081/cluster/keys --data-urlencode 'key=example'
```

Send the write to the current Leader's HTTP endpoint. The lookup response includes `key`,
`complete`, and `providers`; each provider includes `node_id`, `peer_id`, `raft_addr`,
`http_addr` and `applied_index`. Library users call `Discovery::find_key`.
Results are obtained with Kademlia `get_providers`; each discovered provider is then contacted
over libp2p to confirm the key exists in its local state machine and obtain its applied index.

Index updates follow successful state-machine commits on every replica, including learners.
Startup and Raft snapshot installation rebuild the derived in-memory provider index from application keys.
Updates use a bounded publication batch. A lagged notification receiver rebuilds from current state.
Deletes stop local providing immediately when processed. Remote provider records can survive until
their TTL expires; existence checks filter those stale entries. Provider records renew automatically.
`key_index_max_keys` bounds advertised local keys; reaching capacity leaves remaining keys queued
with a warning and retries as space becomes available.

This is an eventually consistent key-to-replica routing index. `complete=false` indicates a partial
DHT lookup or a provider that could not be verified. Even `complete=true` with no providers does
not establish that a key is absent: indexing may still be pending or capacity may be exhausted.
Existence checks describe the provider's local replica at response time; they do not give a
linearizable read or guarantee the key will still exist when a subsequent read occurs.
The current single Raft group fully replicates data, so synchronized replicas advertise the same keys.
This avoids probing every node to locate a usable replica; it does not speed up local hash-map reads
or implement secondary indexes on application value fields.

## Test

Regular tests:

```bash
cargo test
```

Feature-gated 3-node integration tests:

```bash
cargo test --features integration-cluster --test cluster_observability
```

Run one integration case:

```bash
cargo test --features integration-cluster --test cluster_observability test_three_node_election_observability
cargo test --features integration-cluster --test cluster_observability test_three_node_replication_visibility
```

## Merge Error Codes and Metrics Labels (SRE)

The merge pipeline uses stable `MERGE_*` codes from `src/merge/error_codes.rs`.

| Error Code                     | Meaning                                                 | Typical Trigger                           |
|--------------------------------|---------------------------------------------------------|-------------------------------------------|
| `MERGE_BASELINE_MISSING`       | No baseline checkpoint metadata in snapshot state       | merge starts before baseline is persisted |
| `MERGE_BASELINE_PATH_REQUIRED` | Strict mode requires explicit `checkpoint_path`         | legacy/incomplete metadata without path   |
| `MERGE_BASELINE_PATH_MISSING`  | `checkpoint_path` is set but directory does not exist   | checkpoint files removed/corrupted        |
| `MERGE_INJECTED_FAILURE`       | Test-only injected backend failure                      | integration/unit fault injection          |
| `MERGE_UNKNOWN`                | Fallback code when parser cannot extract a known prefix | non-standard merge error format           |

`raft_snapshot_merge_failed_total` and failed `raft_snapshot_merge_duration_ms` samples carry:

- `trigger`: merge trigger reason (`chain_length`, `delta_bytes`, `checkpoint_interval`)
- `error_code`: stable merge failure code (from table above)
- `node_id`, `retries`, `result=failed`

Example query dimensions for dashboards/alerts:

- high rate of `error_code="MERGE_BASELINE_PATH_MISSING"`
- repeated failures on same `node_id` with increasing `retries`
- spike on a specific `trigger`

## License

`MIT OR Apache-2.0`
