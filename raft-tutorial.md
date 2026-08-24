# KVstorageBaseRaft-Golang：面向初学者的 Raft + KV 教程

> 本文以仓库当前代码为准，目标是让第一次接触 Raft 的读者能够从“如何启动”一路读到“一个 Put 是怎样在多数节点上达成共识并最终写入 map”。文中的文件和行号链接指向源码，代码变更后行号可能会变化。

## 1. 先建立整体认识

这个项目实现了一个小型的、可容错的分布式键值存储。它把职责拆成三层：

1. pkg/raft 只关心共识：谁是 leader、日志如何复制、何时提交、如何恢复和传递快照。
2. pkg/kvraft 把 KV 操作编码为 Raft 日志命令，并在日志应用时修改内存中的 map。
3. cmd/* 负责读取配置、监听 TCP、启动服务或发送命令，不把命令行逻辑塞进核心包。

最重要的一句话是：**客户端不能直接修改某个节点的 map，所有会影响状态的操作都必须先成为 Raft 日志，再由所有节点按相同顺序应用。** 这样即使某个节点宕机，剩余节点仍能从同一条已提交日志得到相同的 KV 状态。

~~~mermaid
flowchart LR
    C["kvctl 或其他 Clerk"] -->|net/rpc: Get / PutAppend| K1["KVServer 节点 0"]
    C -->|失败或 ErrWrongLeader 时重试| K2["KVServer 节点 1"]
    C --> K3["KVServer 节点 2"]
    K1 --- R1["Raft 0"]
    K2 --- R2["Raft 1"]
    K3 --- R3["Raft 2"]
    R1 <-->|RequestVote / AppendEntries / InstallSnapshot| R2
    R2 <-->|Raft RPC| R3
    R1 <-->|Raft RPC| R3
    R1 -->|ApplyMsg| S1["KV 状态机 map"]
    R2 -->|ApplyMsg| S2["KV 状态机 map"]
    R3 -->|ApplyMsg| S3["KV 状态机 map"]
    R1 --> P1["raft-state.gob + snapshot.bin"]
    R2 --> P2["raft-state.gob + snapshot.bin"]
    R3 --> P3["raft-state.gob + snapshot.bin"]
~~~

图中每个 KVServer 都包着一个 Raft，但两者不是同一个状态机：Raft 复制的是 []byte 命令，KV 层才知道这些字节代表 Get、Put 还是 Append。

## 2. 运行环境与快速体验

### 2.1 前置条件

- Go 1.23 或兼容版本（见 [go.mod](../go.mod)）。
- 本机可使用多个 TCP 端口。
- 运行目录对数据目录和配置文件有写权限。

先在仓库根目录执行：

~~~bash
go test ./...
go build ./cmd/kvserver
go build ./cmd/kvctl
go build ./cmd/localcluster
~~~

### 2.2 一条命令启动本地三节点集群

~~~bash
go run ./cmd/localcluster -n 3 -base-port 19000 -data-dir ./data -config-out ./cluster.json
~~~

[cmd/localcluster/main.go](../cmd/localcluster/main.go) 会完成以下工作：

1. 用 127.0.0.1:19000、:19001、:19002 生成三个节点配置。
2. 把配置写入 cluster.json。
3. 在同一进程中创建三个 kvraft.Server，每个节点仍有自己的 Raft、goroutine、监听器和数据目录。
4. 等待 Ctrl+C，收到中断后关闭监听器并调用每个 server 的 Kill。

然后在另一个终端执行客户端命令：

~~~bash
go run ./cmd/kvctl -config ./cluster.json put x 1
go run ./cmd/kvctl -config ./cluster.json get x
go run ./cmd/kvctl -config ./cluster.json append x 2
go run ./cmd/kvctl -config ./cluster.json get x
~~~

预期输出依次类似于 OK、1、OK、12。get 不存在的键时，kvctl 打印 ErrNoKey。

### 2.3 多进程启动

要模拟更接近真实部署的方式，先准备配置（示例见 [config/cluster.example.json](../config/cluster.example.json)），然后分别启动：

~~~bash
go run ./cmd/kvserver -id 0 -config ./config/cluster.example.json -data-dir ./data
go run ./cmd/kvserver -id 1 -config ./config/cluster.example.json -data-dir ./data
go run ./cmd/kvserver -id 2 -config ./config/cluster.example.json -data-dir ./data
~~~

三个进程必须使用同一份节点地址配置，但每个节点会使用 data/node-0、data/node-1、data/node-2，因此不会互相覆盖状态文件。

配置由 [internal/config/config.go](../internal/config/config.go) 读取和校验。节点 ID 必须从 0 开始连续递增，原因是代码直接把 ID 当作 peers 切片下标使用；地址为空、节点列表为空或 ID 不连续都会导致启动失败。

## 3. 项目目录与阅读顺序

~~~text
KVstorageBaseRaft-Golang/
├── cmd/
│   ├── kvctl/          # 命令行客户端
│   ├── kvserver/       # 单个节点进程
│   └── localcluster/   # 单进程启动多节点，适合学习和调试
├── config/             # JSON 配置示例
├── internal/config/    # 配置读取、排序、校验
├── pkg/raft/           # Raft 共识核心和持久化
├── pkg/kvraft/         # KV RPC、Clerk、状态机、快照
└── docs/               # 设计说明和本教程
~~~

推荐阅读路径：

1. [pkg/kvraft/types.go](../pkg/kvraft/types.go)：先认识业务命令和 RPC 参数。
2. [pkg/raft/types.go](../pkg/raft/types.go)：认识 Raft 状态、日志和三种 RPC。
3. [pkg/kvraft/client.go](../pkg/kvraft/client.go)：看客户端如何找到 leader 和重试。
4. [pkg/kvraft/server.go](../pkg/kvraft/server.go)：看业务请求如何进入 Raft，以及如何应用。
5. [pkg/raft/raft.go](../pkg/raft/raft.go)：最后读选举、日志复制、提交和快照。
6. [pkg/raft/persister.go](../pkg/raft/persister.go) 与 [pkg/kvraft/codec.go](../pkg/kvraft/codec.go)：补上磁盘格式。

## 4. Raft 基础概念和代码对应关系

Raft 把集群中的节点分成三种角色，定义在 [pkg/raft/types.go](../pkg/raft/types.go) 的 State：

| Raft 概念 | 代码字段/函数 | 初学者理解 |
| --- | --- | --- |
| Follower | state == Follower | 平时接收 leader 的心跳和日志，也能投票 |
| Candidate | startElection | 选举超时后给自己投票并拉票 |
| Leader | state == Leader | 接收客户端命令，负责向其他节点复制 |
| 任期 term | currentTerm | 逻辑时钟；看到更大的任期必须承认对方更“新” |
| 投票记录 | votedFor | 每个任期最多投一票，重启后也要保留 |
| 日志 | logs []LogEntry | 按 Index、Term 排序的命令序列 |
| 已提交位置 | commitIndex | 已被多数节点确认、可以执行的位置 |
| 已应用位置 | lastApplied | 已经交给 KV 状态机的位置 |
| leader 复制进度 | nextIndex、matchIndex | 每个 follower 下一条要发什么、已确认到哪里 |

LogEntry 的 Command 是任意字节；Raft 不解析它。ApplyMsg 是 Raft 和上层 KV 的边界：CommandValid 表示普通日志命令，SnapshotValid 表示需要安装快照。

### 4.1 为什么需要多数派

三节点集群的多数派是 2，五节点集群的多数派是 3。任意两个多数派必然相交，所以一个已经提交的日志位置不会被另一届 leader 随意替换。代码中使用 replicas > len(peers)/2 判断多数派，见 [updateCommitIndexLocked](../pkg/raft/raft.go#L527)。

### 4.2 持久状态、易失状态和 leader 状态

[persistentState](../pkg/raft/raft.go#L11) 会编码到磁盘：

- CurrentTerm、VotedFor：防止重启后重复投票或忘记已经见过的高任期。
- Logs：恢复尚未被快照截断的日志。
- LastIncludedIndex、LastIncludedTerm：说明快照已经覆盖到哪一条日志。

commitIndex、lastApplied 是运行中的易失状态；leader 的 nextIndex、matchIndex 在成为 leader 时重新初始化，不需要写盘。

## 5. 一个节点是如何创建出来的

从 [kvraft.NewServer](../pkg/kvraft/server.go#L32) 开始：

1. 根据 dataDir/node-ID 创建 [raft.Persister](../pkg/raft/persister.go#L18)。它尝试读取 raft-state.gob 和 snapshot.bin。
2. 创建有缓冲的 applyCh，作为 Raft 到 KV 的单向通道。
3. 如果磁盘上已有快照，先由 KV 解码恢复 store、lastRequest 和 lastSnapshotIndex。
4. 调用 [raft.New](../pkg/raft/raft.go#L48)，恢复 Raft 状态，并启动三个后台 goroutine：选举 ticker、心跳 ticker、applier。
5. 启动 applyLoop，持续读取 ApplyMsg。
6. ServeOn 注册两个 RPC 名称：Raft（共识 RPC）和 KVServer（客户端 RPC）。

~~~mermaid
flowchart TD
    A["NewServer(peers, me, dataDir, maxRaftState)"] --> B["创建 data/node-ID Persister"]
    B --> C["读取 snapshot.bin"]
    C --> D["恢复 KV map 和去重表"]
    D --> E["创建 applyCh"]
    E --> F["raft.New"]
    F --> G["读取 raft-state.gob"]
    G --> H["启动 electionTicker"]
    G --> I["启动 heartbeatTicker"]
    G --> J["启动 applier"]
    E --> K["启动 KV applyLoop"]
    K --> L["ServeOn 注册 Raft / KVServer RPC"]
~~~

注意：Raft.New 只恢复 Raft 自己的持久字段；KV 的 map 不在 Raft gob 里，而是在独立快照中恢复。这是分层设计的关键。

## 6. 领导者选举：从超时到多数票

### 6.1 触发条件

常量位于 [pkg/raft/types.go](../pkg/raft/types.go#L5)：心跳间隔 80ms，选举超时随机落在 300ms 到 500ms。每次收到合法的 AppendEntries、投票或快照，节点都会更新 electionReset。

选举 ticker 不使用固定的“到点一次”计时器，而是反复检查：节点不是 leader，且 time.Since(electionReset) 已经超过本轮随机超时，就调用 startElection。随机化的作用是减少多个节点同时发起选举造成的平票。

### 6.2 startElection 做了什么

[startElection](../pkg/raft/raft.go#L364) 在锁内完成状态转换：

1. Follower/Candidate -> Candidate。
2. currentTerm++，自己给自己投票。
3. 记录本地最后一条日志的 index 和 term。
4. 立即持久化任期和投票。
5. 并行向其他节点发送 Raft.RequestVote。

候选人的日志必须至少和投票者一样新。upToDateLocked 先比较最后日志任期，任期相同时再比较最后日志下标；因此“日志更长但任期更旧”并不算更新。

~~~mermaid
sequenceDiagram
    participant F as Follower
    participant C as Candidate
    participant P1 as Peer 1
    participant P2 as Peer 2
    F->>C: 选举超时
    C->>C: term++, votedFor=me, 持久化
    par 请求投票
        C->>P1: RequestVote(term, lastLogIndex, lastLogTerm)
        P1-->>C: VoteGranted / 更大 Term
    and
        C->>P2: RequestVote(term, lastLogIndex, lastLogTerm)
        P2-->>C: VoteGranted / 拒绝
    end
    alt 获得多数票
        C->>C: becomeLeader，初始化 nextIndex/matchIndex
        C->>P1: 立即发送 AppendEntries（心跳）
        C->>P2: 立即发送 AppendEntries（心跳）
    else 看到更大任期
        C->>F: 降级为 Follower
    else 平票或本轮结束
        C->>C: 等待下一次选举超时
    end
~~~

RequestVote 的处理逻辑在 [raft.go](../pkg/raft/raft.go#L113)：参数任期小于本地任期时拒绝；参数任期更大时先降级并更新任期；只有“本任期尚未投票给别人且候选日志足够新”才投票，并重置选举计时。

### 6.3 看到更大任期时为什么必须降级

RequestVote、AppendEntries 和 InstallSnapshot 的回复都可能携带更大的 Term。leader 或 candidate 发现它后调用 becomeFollowerLocked，清空 votedFor、持久化新任期并停止以旧身份工作。任期是 Raft 防止旧 leader 继续写入的核心护栏。

## 7. 日志复制：Start、AppendEntries 与冲突回退

### 7.1 客户端命令进入 leader

KVServer 最终调用 [Raft.Start](../pkg/raft/raft.go#L94)：

1. 非 leader 直接返回 isLeader=false。
2. leader 在最后日志 index 后追加一条 LogEntry，term 使用当前任期。
3. 更新自己的 matchIndex 和 nextIndex。
4. 持久化日志。
5. 异步广播 AppendEntries。

Start 返回 (index, term, isLeader)。index 只是“日志位置”，不表示已经提交；只有后续多数派确认后，才会推进 commitIndex。

### 7.2 leader 给每个 follower 维护什么

成为 leader 时，nextIndex[peer] 全部设为本地最后日志位置加一，matchIndex[peer] 表示已经确认复制到的位置。每轮复制时：

- PrevLogIndex = nextIndex - 1。
- PrevLogTerm 是该位置的任期。
- Entries 是从 nextIndex 开始的剩余日志。
- LeaderCommit 带上 leader 当前的 commitIndex。

如果 follower 落后到快照覆盖范围之前，leader 改发 InstallSnapshot，而不是引用已经截断的日志。

### 7.3 follower 如何检查和修复日志

[AppendEntries](../pkg/raft/raft.go#L139) 按以下顺序处理：

1. 拒绝更旧任期。
2. 接受当前或更大任期，并转成 follower、重置选举计时。
3. PrevLogIndex 小于快照边界时，返回 lastIncludedIndex + 1。
4. PrevLogIndex 超出本地末尾时，返回本地末尾加一。
5. 前置位置任期不一致时，找到该冲突任期的第一个位置，作为更快的 NextIndex。
6. 前置匹配后，逐条检查新日志；同 index 不同 term 就截断本地冲突后缀，再追加 leader 的后缀。
7. LeaderCommit 更大时，把本地提交位置推进到 min(LeaderCommit, 本地最后日志)。

leader 收到失败回复后使用 reply.NextIndex 回退，再次复制；成功后把 follower 的 matchIndex 推进到本轮最后一条日志。

~~~mermaid
flowchart TD
    A["leader 选择 nextIndex"] --> B{"PrevLogIndex 在 follower 可见范围内?"}
    B -- 否，已被快照截断 --> C["发送 InstallSnapshot"]
    B -- 否，超过 follower 末尾 --> D["follower 返回末尾+1"]
    B -- 是 --> E{"PrevLogTerm 是否相同?"}
    E -- 否 --> F["返回冲突任期的起点"]
    E -- 是 --> G["比较 Entries"]
    G --> H{"同 index 的 term 冲突?"}
    H -- 是 --> I["截断冲突后缀并追加 leader 后缀"]
    H -- 否 --> J["保留相同部分并追加缺失部分"]
    I --> K["更新 commitIndex，唤醒 applier"]
    J --> K
    C --> L["follower 安装快照并返回"]
    D --> A
    F --> A
    L --> A
~~~

### 7.4 何时提交，何时应用

[updateCommitIndexLocked](../pkg/raft/raft.go#L527) 从后往前找一个满足条件的 index：本任期日志、复制到多数节点。找到后广播 applyCond。这里特意要求日志任期等于当前任期，这是 Raft 的安全规则：新 leader 不能仅凭旧任期日志的多数复制就直接把它当成已提交。

applier 在 [raft.go](../pkg/raft/raft.go#L333) 中等待 commitIndex > lastApplied，每次只取下一条，构造 ApplyMsg 后在解锁状态机之前发送到 applyCh。因此日志应用是有序的，KV 层能够按同样顺序执行命令。

## 8. KV 层：从 RPC 到确定性状态机

### 8.1 命令结构

[Op](../pkg/kvraft/types.go#L38) 包含：

- Operation：Get、Put 或 Append。
- Key、Value：业务数据。
- ClientID、RequestID：请求去重身份。

通过 [codec.go](../pkg/kvraft/codec.go) 使用 gob 编码成字节后，Raft 完全不需要理解其内容。

### 8.2 Put/Append 的完整请求链路

~~~mermaid
sequenceDiagram
    participant C as Clerk
    participant L as 当前尝试的 KVServer
    participant R as Raft leader
    participant F1 as follower 1
    participant F2 as follower 2
    participant A as applyLoop
    participant M as store map
    C->>L: PutAppend(key, value, ClientID, RequestID)
    L->>R: Start(gob(Op))
    alt L 不是 leader
        R-->>L: isLeader=false
        L-->>C: ErrWrongLeader
        C->>C: 换下一个节点并重试同一 RequestID
    else L 是 leader
        R->>F1: AppendEntries
        R->>F2: AppendEntries
        F1-->>R: Success
        F2-->>R: Success
        R->>A: ApplyMsg(CommandValid=true)
        A->>M: Put 或 Append
        A-->>L: 通过 index 对应的 wait channel 回传 Op
        L-->>C: OK
    end
~~~

KVServer.propose 的关键点是先调用 Start，再用返回的日志 index 创建等待 channel。收到 ApplyMsg 后，applyCommand 会把已提交命令应用到 map，并向该 index 的 channel 发送实际提交的 Op。RPC handler 最后用 sameRequest 比较 ClientID + RequestID：如果 leader 变更导致同一个 index 最终提交成了别的客户端请求，原 handler 返回 ErrWrongLeader，Clerk 会重试。

### 8.3 为什么 Get 也要走 Raft

这个实现没有单独的 read index 或租约机制。Get 也被编码为 OpGet 并提交到日志，等它应用后再读取 map。这样读操作会排在之前已提交的写操作之后，避免直接读取一个可能已经过时的 follower。代价是每次读取也要经过共识，吞吐量和延迟都比本地读高。

### 8.4 请求去重

lastRequest[ClientID] 记录每个客户端已经应用过的最大请求号：

- Put/Append 只有在 requestID 大于已记录值时才修改 map。
- 重试到达时，旧请求不会再次执行。
- Get 不修改 map，但也会更新最大请求号，保证快照能保留去重信息。

Clerk 在 [client.go](../pkg/kvraft/client.go#L32) 和 [client.go](../pkg/kvraft/client.go#L74) 中为一次逻辑操作只分配一个 RequestID，遇到网络错误、ErrWrongLeader 或节点尚未选出 leader 时，循环尝试节点并等待 50ms。调用方通过 context.WithTimeout 给整个操作设置上限。

## 9. 快照与重启恢复

### 9.1 为什么要快照

如果日志无限增长，重启时需要恢复和复制越来越多的数据。KV 层在每次应用命令后检查 rf.RaftStateSize()；当大于 max-raft-state 时，创建包含以下内容的快照：

- 完整的 store map。
- 完整的 lastRequest 去重表。
- 该快照覆盖的最后日志 index。

然后调用 rf.Snapshot(index, snapshot)。Raft 保留快照边界之后的日志，删除更早日志，并把 lastIncludedIndex/Term 与 Raft 状态一起保存。

~~~mermaid
flowchart LR
    A["ApplyMsg 到达 KV"] --> B["应用 Op 到 map，并更新去重表"]
    B --> C{"raft-state.gob 大小 >= max-raft-state?"}
    C -- 否 --> D["继续处理下一条"]
    C -- 是 --> E["gob 编码 store + lastRequest + LastIndex"]
    E --> F["Raft.Snapshot(index, bytes)"]
    F --> G["保留快照后的日志，持久化两份文件"]
    H["落后 follower 的 nextIndex"] --> I{"早于快照边界?"}
    I -- 是 --> J["leader InstallSnapshot"]
    J --> K["follower 持久化并向 KV 发送 SnapshotValid"]
    K --> L["KV restoreSnapshotLocked"]
~~~

### 9.2 两种快照入口

- leader 或本地 KV 在应用后主动调用 Snapshot。
- follower 收到 leader 的 InstallSnapshot 后，由 Raft 发送 SnapshotValid 的 ApplyMsg，KV 调用 restoreSnapshotLocked。

CondInstallSnapshot 在 Raft 中也实现了，但当前 kvraft.Server 的 apply loop 没有调用它；当前路径是 InstallSnapshot 直接产生 ApplyMsg，然后由 KV 根据 SnapshotIndex 丢弃旧快照。阅读代码时要区分“接口存在”和“上层实际使用”。

### 9.3 磁盘文件

[Persister](../pkg/raft/persister.go) 为每个节点维护：

| 文件 | 内容 |
| --- | --- |
| raft-state.gob | 任期、投票、尚未被快照截断的日志、快照边界元数据 |
| snapshot.bin | KV 层 gob 编码的 snapshotData |

写文件时先写 *.tmp，再替换目标文件；内存中的字节也会复制，避免调用方修改持久化缓冲区。该实现没有 WAL、校验和、版本迁移或跨文件事务，属于教学级持久化。

## 10. 网络和并发模型

项目使用标准库 net/rpc 和 encoding/gob：

1. KVServer.ServeOn 为每个 TCP 连接启动 rpc.Server.ServeConn。
2. Raft 内部通过 net.DialTimeout 连接 peer，RPC 调用最多等待约 180ms。
3. Clerk 的 KV RPC 连接建立超时约 200ms，调用最多等待 800ms，同时服从调用方 context。
4. Raft 的共享字段由 rf.mu 保护；KV 的 map、等待表和去重表由 kv.mu 保护。
5. applyCond 让 applier 在没有新提交时休眠；dead channel 和 sync.Once 用于安全停止后台 goroutine。

锁的一个重要原则是：Raft 在构造 ApplyMsg 时持有 rf.mu，但发送到 applyCh 前会解锁；否则当 KV 应用命令又触发 Raft 操作时，容易形成锁等待。KV 在 applyCommand 中也先解锁，再调用 rf.Snapshot。

## 11. 从一次 Put x=1 推演状态变化

假设三节点当前任期为 4，节点 0 是 leader，日志最后 index 为 7：

1. Clerk 给节点 0 发送 PutAppend，请求号为 12。
2. 节点 0 编码 Op{Operation:"Put", Key:"x", Value:"1", ...}，Start 返回 index 8、term 4。
3. leader 先把 index 8 写入本地 raft-state.gob，再向节点 1、2 发送包含 index 8 的 AppendEntries。
4. 任意一个 follower 成功后，已有 2/3 节点持有 index 8；leader 将 commitIndex 推进到 8。
5. applier 依次产生 ApplyMsg{CommandIndex:8}；三个 KVServer 各自解码并执行 store["x"] = "1"。
6. 节点 0 的等待 channel 收到相同的 ClientID/RequestID，RPC 返回 OK。

注意第 2 步的返回不等于成功，第 4 步才是 Raft 意义上的提交，第 5 步才是状态机可见。把这三个时刻混为一谈，是阅读 Raft 实现时最常见的误区。

## 12. 测试、调试与建议实验

当前仓库的自动化测试包括：

- [internal/config/config_test.go](../internal/config/config_test.go)：验证无序节点配置会按 ID 排序。
- [pkg/kvraft/cluster_test.go](../pkg/kvraft/cluster_test.go)：启动三个真实 TCP 节点，验证 Put -> Get -> Append -> Get。
- pkg/raft 当前没有独立的 _test.go 文件，因此选举、冲突回退和快照主要通过 KV 集群测试间接覆盖。

适合初学者的实验顺序：

1. 把 -n 3 改为 -n 5，观察多数派从 2 变为 3。
2. 运行集群后停止一个节点，再执行 put 和 get，验证剩余 2 个节点仍能工作；恢复节点后，它会通过日志或快照追平。
3. 把 -max-raft-state 调小（例如 2000），连续执行多次 append，检查 data/node-* 下是否出现并更新 snapshot.bin。
4. 在 [raft.go](../pkg/raft/raft.go) 的 replicateOneRound 和 AppendEntries 附近加日志，观察 nextIndex 如何因冲突回退。
5. 让 Clerk 从一个非 leader 地址开始，观察 ErrWrongLeader 后如何循环尝试并记住成功节点。

单节点是一个值得特别注意的边界：当前 Start 在单节点 leader 上追加日志后没有再次调用 updateCommitIndexLocked，而又没有 follower 回复来触发它，因此单节点集群的写请求可能不会被应用。项目默认的三节点示例和测试不受此问题影响；若要把代码扩展为支持 -n 1，应在单节点追加后立即检查并推进提交位置，并补充对应测试。

## 13. 当前实现的边界

这是一份适合学习 Raft 和分布式 KV 基础的实现，不是生产数据库。根据源码，尚未覆盖或仍较简化的能力包括：

- 成员变更、联合共识和动态扩缩容。
- 日志压缩以外的高阶存储设计，例如 WAL、校验和、分段日志、磁盘空间回收。
- 更高效的线性一致读路径（当前 Get 也进入 Raft 日志）。
- TLS、身份认证、授权、限流、监控和指标。
- 完善的故障注入、网络分区测试、Raft 单元测试和持久化错误传播。
- RPC 连接池、批量复制和更精细的冲突优化。

因此，阅读时应把它看成一条清晰的教学主线：**leader 选举 -> 日志复制 -> 多数提交 -> 有序应用 -> KV 去重和快照**。想继续增强项目，可以为每一条边界逐步增加测试，再修改对应层，而不要把业务判断直接塞进 Raft 包。

## 14. 一页式总结

~~~mermaid
flowchart TD
    T["客户端请求"] --> L{"请求节点是 leader?"}
    L -- 否 --> R["ErrWrongLeader，Clerk 换节点重试"]
    R --> T
    L -- 是 --> S["Raft.Start：追加并持久化日志"]
    S --> V["AppendEntries 复制到 followers"]
    V --> Q{"多数节点确认?"}
    Q -- 否 --> V
    Q -- 是 --> C["推进 commitIndex"]
    C --> A["applier 依次发送 ApplyMsg"]
    A --> K["KV 解码 Op，去重并更新 map"]
    K --> W["唤醒 index 对应等待者"]
    W --> O["返回 OK / Value / ErrNoKey"]
    K --> Z{"状态是否超过快照阈值?"}
    Z -- 是 --> SS["保存 KV 快照并截断 Raft 日志"]
    Z -- 否 --> O
    SS --> O
~~~

只要能解释这张图，并能在源码中找到每个箭头对应的函数，基本就已经掌握了这个项目的主干。

