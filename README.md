# KVstorageBaseRaft-Golang

一个基于 Raft 共识协议的分布式 KV 存储教学项目。项目使用 Go 标准库实现，从客户端、KV 状态机到 Raft 日志复制和快照持久化，展示一个可容错 KV 服务的完整主干流程。

这是 `KVstorageBaseRaft-cpp` 的 Go 版本重写，重点是代码结构清晰、依赖少、便于阅读和实验。它适合学习 Raft、线性一致性、状态机复制和故障恢复，不是面向生产环境的数据库。

## 当前已实现

### Raft 共识层

- Leader 选举、任期管理和心跳。
- `RequestVote`、`AppendEntries`、`InstallSnapshot` RPC。
- 日志追加、日志冲突检测和冲突位置回退。
- 多数派复制后推进 `commitIndex`，并按日志顺序应用已提交命令。
- Leader 变更时通过任期检查拒绝旧 Leader 的请求。
- Raft 状态持久化到节点本地文件，节点重启后可以恢复任期、投票信息和日志。

### KV 服务层

- `Get`、`Put`、`Append` 三种操作。
- 每个节点都有一份 `kvraft.Server` 状态机；Raft 只复制 opaque 的 `[]byte` 命令，KV 层负责解码并修改 `map[string]string`。
- `Get` 也会进入 Raft 日志，确认提交并应用后才读取本地状态，从而保持与写请求一致的顺序。
- 使用 `ClientID + RequestID` 进行请求去重，客户端因超时重试时不会重复执行 `Put` 或 `Append`。
- KV 状态和请求去重表支持快照，快照达到阈值后会截断已经持久化的旧日志。

### 客户端和运行工具

- `Clerk` 会自动尝试节点、记住最近一次成功的 Leader，并在收到 `ErrWrongLeader` 或网络错误后重试。
- `cmd/kvctl` 提供命令行客户端。
- `cmd/localcluster` 可以在一个进程内启动多个 TCP 节点，适合本地快速验证。
- `cmd/kvserver` 用于按进程分别启动节点。
- 集群地址通过 JSON 配置，节点 ID 必须从 `0` 开始连续递增。

## 工作流程

一次写请求的主路径如下：

~~~text
Clerk
  -> KVServer.PutAppend
  -> 编码 Op{Put/Append, key, value, ClientID, RequestID}
  -> Leader 调用 Raft.Start
  -> AppendEntries 复制到多数节点
  -> 多数派确认，推进 commitIndex
  -> 每个节点的 applier 发出 ApplyMsg
  -> 每个 KVServer 应用自己的状态机
  -> Leader 唤醒等待该日志 index 的 RPC
  -> 返回 OK
~~~

`Get` 使用同一条共识路径，但应用命令时不修改 KV map，提交后再从本节点的状态机读取值。不存在的 key 返回 `ErrNoKey`。如果请求节点不是当前 Leader，服务端返回 `ErrWrongLeader`，客户端会换节点重试。

更详细的源码导读见 [docs/raft-tutorial.md](docs/raft-tutorial.md)，其中包含从一次 `Put` 到日志提交、状态机应用和快照的逐步推演。

## 项目结构

~~~text
.
├── README.md
├── go.mod
├── config
│   └── cluster.example.json     # 示例集群配置
├── cmd
│   ├── kvctl                    # 命令行客户端
│   ├── kvserver                 # 单节点服务进程
│   └── localcluster             # 本地多节点集群
├── docs
│   ├── architecture.md          # 分层架构说明
│   ├── directory.md             # 目录导览
│   └── raft-tutorial.md         # Raft/KV 源码导读
├── internal
│   └── config                   # JSON 配置读取和校验
└── pkg
    ├── kvraft                   # KV 状态机、服务 RPC、Clerk
    └── raft                     # Raft 共识核心和持久化
~~~

## 环境要求

- Go 1.23 或更高版本。
- 本地运行多节点时，需要为节点监听地址和数据目录提供读写权限。

## 构建和测试

~~~bash
go test ./...
go build ./cmd/kvserver
go build ./cmd/kvctl
go build ./cmd/localcluster
~~~

当前测试包括配置校验，以及通过真实 TCP RPC 启动三节点集群并验证：

~~~text
Put -> Get -> Append -> Get
~~~

## 快速运行：单进程三节点集群

启动本地集群。默认监听 `127.0.0.1:19000` 到 `:19002`，并生成 `cluster.json`：

~~~bash
go run ./cmd/localcluster \
  -n 3 \
  -base-port 19000 \
  -data-dir ./data \
  -config-out ./cluster.json
~~~

另开终端执行客户端命令：

~~~bash
go run ./cmd/kvctl -config ./cluster.json put x 1
go run ./cmd/kvctl -config ./cluster.json get x
go run ./cmd/kvctl -config ./cluster.json append x 2
go run ./cmd/kvctl -config ./cluster.json get x
~~~

预期结果类似：

~~~text
OK
1
OK
12
~~~

`kvctl` 支持的命令为：

~~~text
kvctl -config cluster.json get <key>
kvctl -config cluster.json put <key> <value>
kvctl -config cluster.json append <key> <value>
~~~

可以通过 `-timeout` 设置单次客户端操作的超时时间，例如 `-timeout 20s`。

## 快速运行：分别启动多个节点

使用 [config/cluster.example.json](config/cluster.example.json) 作为配置，在三个终端分别启动：

~~~bash
go run ./cmd/kvserver -id 0 -config ./config/cluster.example.json -data-dir ./data
go run ./cmd/kvserver -id 1 -config ./config/cluster.example.json -data-dir ./data
go run ./cmd/kvserver -id 2 -config ./config/cluster.example.json -data-dir ./data
~~~

主要参数：

| 程序 | 参数 | 说明 |
| --- | --- | --- |
| `kvserver` | `-id` | 当前节点 ID |
| `kvserver` | `-config` | 集群 JSON 配置路径 |
| `kvserver` | `-data-dir` | Raft 状态和快照目录 |
| `kvserver` | `-max-raft-state` | Raft 状态大小达到该字节数后生成快照；小于等于 0 表示禁用 |
| `kvctl` | `-timeout` | 客户端操作超时 |
| `localcluster` | `-n` | 节点数量 |
| `localcluster` | `-base-port` | 第一个节点的 TCP 端口 |

## 配置格式

~~~json
{
  "nodes": [
    { "id": 0, "addr": "127.0.0.1:19000" },
    { "id": 1, "addr": "127.0.0.1:19001" },
    { "id": 2, "addr": "127.0.0.1:19002" }
  ]
}
~~~

配置加载时会校验：节点列表不能为空、节点 ID 必须从 `0` 开始连续递增、节点地址不能为空。Raft 使用节点 ID 直接索引 peer 地址，因此不能跳号。

## 数据和持久化

每个节点使用独立的数据目录，例如：

~~~text
data/
├── node-0/
│   ├── raft-state.gob
│   └── snapshot.bin
├── node-1/
└── node-2/
~~~

- `raft-state.gob` 保存 Raft 任期、投票信息、日志和快照边界。
- `snapshot.bin` 保存 KV map、客户端最新请求号和快照对应的日志 index。
- 节点重启时先恢复快照，再恢复 Raft 状态。
- 快照由 KV 层生成，Raft 层只负责持久化、复制和安装，不解析 KV 业务内容。

## 一致性和容错说明

- 三节点集群在一个节点不可用时，剩余两个节点仍可形成多数派并继续提交请求；五节点集群需要至少三个节点可用。
- 客户端收到 `ErrWrongLeader`、连接失败或 RPC 超时后会继续尝试其他节点。
- `Raft.Start` 返回成功只表示当前节点接受了本地日志，不表示请求已经提交；只有日志复制到多数节点并被 `applier` 应用后，操作才对 KV 状态机可见。
- Leader 变更可能导致旧请求所在日志位置被覆盖，KV RPC 会比较提交后的 `ClientID/RequestID`，不匹配时返回 `ErrWrongLeader`，由客户端重新提交。
- 同一个客户端请求重复到达时，去重表保证 `Put` 和 `Append` 最多只产生一次状态变更。

## 已知限制

这是一个用于学习和实验的实现，当前还有以下边界：

- 尚未实现成员变更、联合共识、动态扩缩容。
- `Get` 也进入 Raft 日志，读取路径简单且具有一致性，但吞吐量和延迟不如 ReadIndex 或租约读。
- `pkg/raft` 目前缺少覆盖选举、日志冲突、网络分区、快照安装和重启恢复的独立单元测试。
- 持久化和 RPC 错误处理仍较简化，尚未提供 WAL 分段、校验和、磁盘空间回收等生产级存储能力。
- 当前实现主要验证三节点场景；单节点集群的提交路径需要进一步补充和测试。
- 不包含 TLS、身份认证、授权、限流、监控指标、日志追踪和管理 API。
- 没有实现成员故障注入、自动化网络分区测试和长时间压力测试。

## 后续优化方向

可以按下面的顺序逐步增强：

1. **先补齐正确性测试**：为 Raft 选举、日志冲突回退、重复请求、快照恢复、Leader 切换和单节点集群补充单元测试与故障注入测试。
2. **完善持久化协议**：实现更明确的 WAL/分段日志、校验和、崩溃恢复和 Raft 状态与快照的一致提交，处理磁盘写入错误而不是静默忽略。
3. **实现成员变更**：引入 joint consensus，支持安全地增加、删除节点以及动态扩缩容。
4. **优化读路径**：在保持线性一致性的前提下加入 ReadIndex、租约读或只读请求批处理，减少每次 `Get` 写入日志的成本。
5. **提升复制性能**：支持日志批量发送、并发 pipeline、连接复用和更高效的冲突索引回退。
6. **增强运维能力**：增加 Prometheus 指标、结构化日志、健康检查、Leader 查询、管理接口和可观测的请求耗时。
7. **完善安全和部署**：增加 TLS、节点身份认证、客户端认证授权、配置热加载以及容器化部署示例。
8. **建立基准和压力测试**：测试不同节点数、请求大小、快照阈值和故障模式下的吞吐量、延迟与恢复时间。

## 与 C++ 版本的主要差异

- 使用 goroutine、channel 和标准库锁替代 C++ 版本的协程库。
- 使用标准库 `net/rpc` 和 `encoding/gob`，不依赖 protobuf、muduo 或自研 RPC 框架。
- KV 底层存储从跳表改为 `map[string]string`，快照采用 gob 编码。
- 代码按 `cmd`、`internal`、`pkg/kvraft`、`pkg/raft` 分层，便于分别阅读入口、配置、业务状态机和共识实现。

## 相关文档

- [docs/architecture.md](docs/architecture.md)：模块职责和 KV 提交流程。
- [docs/directory.md](docs/directory.md)：目录与关键包导览。
- [docs/raft-tutorial.md](docs/raft-tutorial.md)：从启动集群到一次 `Put` 请求的源码级教程。

## 许可证

当前仓库未声明正式开源许可证。如果计划公开发布或允许他人基于本项目分发，请补充合适的 `LICENSE` 文件。

