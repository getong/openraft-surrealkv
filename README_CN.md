# OpenRaft-SurrealKV

基于 `OpenRaft 0.10.0-alpha.15` 与 `SurrealKV` 的分布式 KV 项目。

[![Build](https://github.com/houseme/openraft-surrealkv/workflows/Build/badge.svg)](https://github.com/houseme/openraft-surrealkv/actions?query=workflow%3ABuild)
[![crates.io](https://img.shields.io/crates/v/openraft-surrealkv.svg)](https://crates.io/crates/openraft-surrealkv)
[![docs.rs](https://docs.rs/openraft-surrealkv/badge.svg)](https://docs.rs/openraft-surrealkv/)
[![License](https://img.shields.io/crates/l/openraft-surrealkv)](./LICENSE-APACHE)
[![Downloads](https://img.shields.io/crates/d/openraft-surrealkv)](https://crates.io/crates/openraft-surrealkv)

[English](README.md) | 简体中文

## 当前状态

- 已接入真实 `openraft::Raft` 运行时。
- 已实现 OpenRaft 存储 trait：
    - `RaftLogStorage`
    - `RaftLogReader`
    - `RaftStateMachine`
    - `RaftSnapshotBuilder`
- 支持配置驱动的多节点 bootstrap。
- 三节点选主与复制集成测试已具备，并通过 feature 开关控制执行，提升 CI 稳定性。

## 文档

- 中文使用指南：`docs/USAGE_GUIDE_CN.md`
- English Usage Guide: `docs/USAGE_GUIDE.md`

## 关键目录

```text
src/
  app.rs                       # RaftNode 封装（启动/写入/读取/关闭）
  config.rs                    # 配置模型与严格校验
  main.rs                      # 进程入口
  storage.rs                   # SurrealStorage 核心
  storage_raft_impl.rs         # OpenRaft trait 实现
  network/                     # gRPC 客户端/服务端

tests/
  common/cluster_harness.rs    # 三节点集成测试公共启动/关闭工具
  cluster_observability.rs     # 选主观测 + 复制可见测试
```

## 集群配置

参考 `config.toml.example`。

`[cluster]` 关键字段：

- `bootstrap`：当前节点是否执行 `initialize`
- `expected_voters`：期望 voter 数量（`self + peers`）
- `peers`：对端节点列表（`node_id`、`addr`）

`src/config.rs` 中的严格校验规则：

- `peers` 不允许重复 `node_id`
- `peers` 不允许重复 `addr`
- `peers` 中不能包含当前节点
- `peers.addr` 不能等于本地 `listen_addr`
- `expected_voters`（若设置）必须 `> 0`
- `expected_voters` 必须等于 `1 + peers.len()`（严格执行，与 `bootstrap` 无关）

## 运行方式

单节点：

```bash
cargo run -- --config config.toml.example
```

多节点：

1. 为每个节点准备独立配置。
2. 仅一个节点设置 `cluster.bootstrap = true`。
3. 所有节点的 `cluster.expected_voters` 保持一致。
4. 保证 peer 地址可达。

## libp2p 动态发现与水平扩容

本项目的持久化引擎是 **SurrealKV**，不是完整的 SurrealDB 服务或 SQL 接口。
集群采用 `libp2p + OpenRaft + SurrealKV`：libp2p 通过 TCP + Noise + Yamux 建立连接，使用 Kademlia provider records 发现节点，
OpenRaft 通过 gRPC 复制日志并提交成员变更，SurrealKV 保存每个节点的日志和状态机。

启动本地三节点集群（独立数据目录、一次编译，Ctrl+C 停止并保留数据）：

```bash
bash scripts/start_p2p_cluster.sh 3
curl http://127.0.0.1:8080/cluster
```

在另一个终端添加第四个节点，无需修改或重启已有节点：

```bash
target/debug/openraft-surrealkv \
  --node-id 4 --listen-addr 127.0.0.1:50054 --http-port 8083 \
  --data-dir data/p2p/node_4 \
  --p2p --cluster-id local-p2p \
  --p2p-listen-addr 127.0.0.1:60004 \
  --p2p-seeds 127.0.0.1:60001,127.0.0.1:60002 \
  --target-voters 3
```

也可直接运行 `bash scripts/start_p2p_cluster.sh 4`。所有节点必须使用一致的
`cluster_id` 和 `target_voters`，唯一的 `node_id`，独立且持久的 `data_dir`。
动态模式无需列举 `cluster.peers` 或设置 `cluster.expected_voters`；后者仍用于校验静态 bootstrap 列表。
种子支持 `host:port`（含 DNS 名称）、IPv6 和 TCP multiaddr，可附带 `/p2p/<PeerId>`。
添加 `--p2p-mdns` 可启用局域网自动发现；gRPC 发布地址使用 `IP:port`。

扩容流程由当前 Leader 串行执行：先 `add_learner(..., true)` 追赶日志，
再通过 Raft 提交成员变更，直到补足 `target_voters`（默认 3）。更多节点作为 learner 持续复制，
可分担读请求。新 Leader 会继续协调入群；单个节点不可达时会超时重试。
只允许一个节点在首次创建集群时设置 `cluster.bootstrap=true` 或 `--bootstrap`。
其他节点依靠 seeds 加入，禁止为加入节点开启 bootstrap；seeds 本身不会创建新 Raft 集群。
已有数据重启时跳过 initialize，并递增持久化的 libp2p generation。
PeerId 保存在 `data_dir/p2p-identity.key`，节点重启后保持不变；请保留该文件且勿在节点间复制。

Raft 投票、完整日志条目、已应用位置和 membership 均持久化；应用数据与已应用位置在同一事务提交。
OpenRaft 运行时使用包含完整应用数据和 membership 的可传输全量快照，支持日志清理后的新副本追赶，
原有显式调用的 checkpoint / delta / merge 工具仍保留。旧实现未持久化完整 Raft 状态，
检测到这类历史 Raft 数据时启动会报错，需从已验证备份恢复到独立目录，不能把旧目录直接作为安全重启依据。

`GET /cluster` 返回 `leader_id`、节点的 Raft/HTTP 地址、`peer_id`、`p2p_live`、`joined` 和 `voter`。
`joined`、`voter` 来源于本节点当前有效的 Raft membership，可能短暂滞后。
客户端应根据此接口选择 Leader 的 HTTP 地址执行写操作。Follower 写入、选举中或无 quorum 时不会
绕过 Raft 写本地数据；写入失败返回 HTTP 503。超时结果可能不确定，客户端应按业务语义重试。
`GET /kv/{key}` 读取本地副本，可能滞后，不提供线性一致性读保证；`/ready` 仍只是进程和存储探针。

跨主机部署时分别开放 TCP libp2p 端口与 TCP gRPC/HTTP 端口。监听 `0.0.0.0` 时显式设置
`p2p.advertise_addr` / `--p2p-advertise-addr` 和
`p2p.raft_advertise_addr` / `--raft-advertise-addr`；发布地址必须能被其他节点访问。
Raft 地址写入 membership 后保持稳定；重启需复用节点 ID、数据目录及发布地址。
发布的 HTTP 地址沿用 Raft 发布 IP 和本地 HTTP 端口，NAT / 反向代理部署需由客户端配置外部入口。

节点发布当前集群的 OpenRaft 服务 provider record，其他节点通过 Kademlia `get_providers` 查找，
再通过绑定 PeerId 的 libp2p request-response 协议获取节点 ID、Raft/HTTP 地址等信息。
Identify 把可达地址交给 Kademlia 路由表；种子仅作为进入 DHT 的初始连接入口。
周期性探测刷新存活状态；超时只代表故障怀疑，不会自动删除 voter 或降低 quorum，避免网络分区造成错误缩容。
降低 `target_voters` 不会删除已有 voter，永久退役需通过 Raft 成员管理流程处理。
`cluster_id` 用于逻辑隔离，不是认证机制，应部署在受信网络内。
此实现扩展副本数与最终一致性读能力；单个 Raft 组仍然全量复制，写吞吐和存储容量不会随节点数线性增加。
按数据分片扩展写入或总容量需要额外的多 Raft 组与分片路由设计。

端到端验证覆盖动态扩到 4 节点、日志清理后通过快照追赶、learner 与整集群重启、Leader 故障接管、
拒绝 follower 本地写入，以及不同 cluster ID 的隔离：

```bash
cargo test --features integration-cluster --test p2p_cluster --test p2p_discovery --test kad_key_index
```

旧 `[gossip]` 配置表和 `--gossip*` 参数仍作为别名接受，底层发现统一使用 libp2p TCP。
环境变量由 `GOSSIP_*` 改为 `P2P_*`；`/cluster` 的存活字段改为 `p2p_live`，并新增 `peer_id`。
Noise 验证对端 PeerId；尚未配置成员白名单，Raft gRPC/HTTP 应部署在可信网络中。

## Kademlia key 位置索引

每个副本通过 Kademlia provider records 发布自己持有的应用 key。
索引将“集群命名空间 + 应用 key”的 SHA-256 摘要映射到 provider PeerId，
只索引状态机应用数据；value、Raft 日志和内部元数据继续由原有存储及共识路径管理。

```bash
# 将写请求发往 /cluster 返回的当前 Leader HTTP 地址。
curl -X POST http://127.0.0.1:8080/kv/example --data-binary 'hello'
# 任一节点都可发起 DHT key 查询。
curl --get http://127.0.0.1:8081/cluster/keys --data-urlencode 'key=example'
```

返回 `key`、`complete` 和 `providers`。每个 provider 包含 `node_id`、`peer_id`、
`raft_addr`、`http_addr` 及 `applied_index`，供客户端选择本地副本进行读取。
Rust 调用入口为 `Discovery::find_key`。查询先执行 Kademlia `get_providers`，
再通过 libp2p 向 provider 确认该 key 仍存在，并读取其已应用位置。

索引通知在状态机事务提交后发送，Leader、Follower 和 learner 都会维护自己的 provider records。
启动及安装 Raft 快照后从应用 key 重建内存索引；通知积压溢出时重新扫描当前状态。
后台有界批量发布，provider 自动续期。删除通知处理后停止本机提供该 key；
其他 DHT 节点缓存的 provider record 会等 TTL 过期，查询时的实际存在性检查会过滤已删除的 key。
`key_index_max_keys` 限制本机发布的应用 key 数，达到容量后会告警并保留待发布队列，空间释放后继续发布。

这是最终一致的“key → 副本位置”辅助索引。`complete=false` 表示 DHT 查询或 provider 验证未完整完成。
即使 `complete=true` 且 provider 为空，也不能证明 key 不存在：发布可能尚未完成或索引容量已满。
存在性验证反映 provider 回复时的本地副本状态，后续读取仍可能遇到删除或副本滞后，不提供线性一致性保证。
当前单 Raft 组全量复制，追赶完成的副本会发布相同的 key；该索引用于减少逐节点探测和辅助读路由，
不会加速本地内存哈希表点查，也不实现按 value 字段检索的数据库二级索引。

## 常规测试

常规测试：

```bash
cargo test
```

开启 feature 后运行三节点集成测试：

```bash
cargo test --features integration-cluster --test cluster_observability
```

运行单个集成用例：

```bash
cargo test --features integration-cluster --test cluster_observability test_three_node_election_observability
cargo test --features integration-cluster --test cluster_observability test_three_node_replication_visibility
```

## Merge 错误码与指标标签说明（SRE）

合并链路统一使用 `src/merge/error_codes.rs` 中的稳定 `MERGE_*` 错误码。

| 错误码                            | 含义                              | 常见触发场景              |
|--------------------------------|---------------------------------|---------------------|
| `MERGE_BASELINE_MISSING`       | 快照状态中没有 baseline checkpoint 元数据 | merge 启动时基线尚未写入     |
| `MERGE_BASELINE_PATH_REQUIRED` | 严格模式要求显式 `checkpoint_path`      | 旧/不完整元数据未携带路径       |
| `MERGE_BASELINE_PATH_MISSING`  | `checkpoint_path` 存在但目录不存在      | checkpoint 文件被清理或损坏 |
| `MERGE_INJECTED_FAILURE`       | 测试注入故障                          | 单元/集成测试故障注入         |
| `MERGE_UNKNOWN`                | 无法解析出已知错误码时的兜底值                 | 非标准 merge 错误文本      |

`raft_snapshot_merge_failed_total` 与失败样本 `raft_snapshot_merge_duration_ms` 的关键标签：

- `trigger`：触发原因（`chain_length` / `delta_bytes` / `checkpoint_interval`）
- `error_code`：稳定错误码（见上表）
- `node_id`、`retries`、`result=failed`

建议告警/看板维度：

- `error_code="MERGE_BASELINE_PATH_MISSING"` 的突增
- 同一 `node_id` 的失败重试次数持续升高
- 某一 `trigger` 触发路径异常集中

## 许可证

`MIT OR Apache-2.0`
