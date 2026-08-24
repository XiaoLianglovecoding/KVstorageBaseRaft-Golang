# 架构说明

## 分层

Go 版本分为三层：

1. `pkg/raft`：只负责共识，不理解 KV 业务。状态机命令用 `[]byte` 传入，提交后通过 `ApplyMsg` 发送给上层。
2. `pkg/kvraft`：实现 KV 状态机、客户端请求去重、等待 Raft 提交后的 RPC 回复、快照生成和安装。
3. `cmd/*`：提供运行入口，不把命令行逻辑混入核心包。

## Raft 核心

每个 Raft 节点维护：

- 持久状态：`currentTerm`、`votedFor`、日志、最后快照下标和任期
- 易失状态：`commitIndex`、`lastApplied`
- leader 状态：`nextIndex`、`matchIndex`

后台 goroutine 分工：

- election ticker：随机超时后发起选举
- heartbeat ticker：leader 周期性发送 AppendEntries
- applier：把已提交日志按顺序推给 KV 状态机

## KV 提交流程

1. Clerk 调用 `KVServer.Get` 或 `KVServer.PutAppend`。
2. KVServer 将请求编码成 `Op`，调用 `Raft.Start`。
3. 如果当前节点不是 leader，立即返回 `ErrWrongLeader`。
4. 如果是 leader，KVServer 为日志 index 创建等待 channel。
5. Raft 日志达成多数派提交后，applier 将命令推给 KVServer。
6. KVServer 应用状态机，唤醒等待该 index 的 RPC handler。
7. handler 校验提交的命令是否仍然是当前请求，再回复客户端。

这种方式可以处理 leader 变更导致的日志覆盖：如果同一个 index 最终提交的是别的客户端请求，原 handler 会返回 `ErrWrongLeader`，Clerk 会自动重试。

## 快照

当持久化的 Raft 状态超过 `max-raft-state` 阈值时，KVServer 会生成快照并调用 `Raft.Snapshot`。快照包含：

- KV map
- 每个客户端的最大已处理请求号
- 快照对应的 Raft 日志下标

Raft 只负责保存和传播快照字节，不解析 KV 内容。
