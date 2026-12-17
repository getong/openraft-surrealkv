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

## chitchat 动态发现与水平扩容

本项目的持久化引擎是 **SurrealKV**，不是完整的 SurrealDB 服务或 SQL 接口。
集群采用 `chitchat + OpenRaft + SurrealKV`：chitchat 通过 UDP 交换节点信息，
OpenRaft 通过 gRPC 复制日志并提交成员变更，SurrealKV 保存每个节点的日志和状态机。

启动本地三节点集群（独立数据目录、一次编译，Ctrl+C 停止并保留数据）：

```bash
bash scripts/start_gossip_cluster.sh 3
curl http://127.0.0.1:8080/cluster
```

在另一个终端添加第四个节点，无需修改或重启已有节点：

```bash
target/debug/openraft-surrealkv \
  --node-id 4 --listen-addr 127.0.0.1:50054 --http-port 8083 \
  --data-dir data/gossip/node_4 \
  --gossip --cluster-id local-gossip \
  --gossip-listen-addr 127.0.0.1:60004 \
  --gossip-seeds 127.0.0.1:60001,127.0.0.1:60002 \
  --target-voters 3
```

也可直接运行 `bash scripts/start_gossip_cluster.sh 4`。所有节点必须使用一致的
`cluster_id` 和 `target_voters`，唯一的 `node_id`，独立且持久的 `data_dir`。
动态模式无需列举 `cluster.peers` 或设置 `cluster.expected_voters`；后者仍用于校验静态 bootstrap 列表。
种子支持 `host:port`（含 DNS 名称）；gRPC 发布地址使用 `IP:port`。

扩容流程由当前 Leader 串行执行：先 `add_learner(..., true)` 追赶日志，
再通过 Raft 提交成员变更，直到补足 `target_voters`（默认 3）。更多节点作为 learner 持续复制，
可分担读请求。新 Leader 会继续协调入群；单个节点不可达时会超时重试。
只允许一个节点在首次创建集群时设置 `cluster.bootstrap=true` 或 `--bootstrap`。
其他节点依靠 seeds 加入，禁止为加入节点开启 bootstrap；seeds 本身不会创建新 Raft 集群。
已有数据重启时跳过 initialize，并递增持久化的 gossip generation。

Raft 投票、完整日志条目、已应用位置和 membership 均持久化；应用数据与已应用位置在同一事务提交。
OpenRaft 运行时使用包含完整应用数据和 membership 的可传输全量快照，支持日志清理后的新副本追赶，
原有显式调用的 checkpoint / delta / merge 工具仍保留。旧实现未持久化完整 Raft 状态，
检测到这类历史 Raft 数据时启动会报错，需从已验证备份恢复到独立目录，不能把旧目录直接作为安全重启依据。

`GET /cluster` 返回 `leader_id`、节点的 Raft/HTTP 地址、`gossip_live`、`joined` 和 `voter`。
`joined`、`voter` 来源于本节点当前有效的 Raft membership，可能短暂滞后。
客户端应根据此接口选择 Leader 的 HTTP 地址执行写操作。Follower 写入、选举中或无 quorum 时不会
绕过 Raft 写本地数据；写入失败返回 HTTP 503。超时结果可能不确定，客户端应按业务语义重试。
`GET /kv/{key}` 读取本地副本，可能滞后，不提供线性一致性读保证；`/ready` 仍只是进程和存储探针。

跨主机部署时分别开放 UDP gossip 端口与 TCP gRPC/HTTP 端口。监听 `0.0.0.0` 时显式设置
`gossip.advertise_addr` / `--gossip-advertise-addr` 和
`gossip.raft_advertise_addr` / `--raft-advertise-addr`；发布地址必须能被其他节点访问。
Raft 地址写入 membership 后保持稳定；重启需复用节点 ID、数据目录及发布地址。
发布的 HTTP 地址沿用 Raft 发布 IP 和本地 HTTP 端口，NAT / 反向代理部署需由客户端配置外部入口。

Gossip 失联只代表故障怀疑，不会自动删除 voter 或降低 quorum，避免网络分区造成错误缩容。
降低 `target_voters` 不会删除已有 voter，永久退役需通过 Raft 成员管理流程处理。
`cluster_id` 用于逻辑隔离，不是认证机制，应部署在受信网络内。
此实现扩展副本数与最终一致性读能力；单个 Raft 组仍然全量复制，写吞吐和存储容量不会随节点数线性增加。
按数据分片扩展写入或总容量需要额外的多 Raft 组与分片路由设计。

端到端验证覆盖动态扩到 4 节点、日志清理后通过快照追赶、learner 与整集群重启、Leader 故障接管、
拒绝 follower 本地写入，以及不同 cluster ID 的隔离：

```bash
cargo test --features integration-cluster --test gossip_cluster
```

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
