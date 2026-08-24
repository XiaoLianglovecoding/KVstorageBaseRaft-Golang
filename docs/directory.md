# 目录导览

```text
KVstorageBaseRaft-Golang
├── README.md
├── go.mod
├── config
│   └── cluster.example.json
├── cmd
│   ├── kvctl
│   │   └── main.go
│   ├── kvserver
│   │   └── main.go
│   └── localcluster
│       └── main.go
├── docs
│   ├── architecture.md
│   └── directory.md
├── internal
│   └── config
│       ├── config.go
│       └── config_test.go
└── pkg
    ├── kvraft
    │   ├── client.go
    │   ├── cluster_test.go
    │   ├── codec.go
    │   ├── server.go
    │   └── types.go
    └── raft
        ├── persister.go
        ├── raft.go
        ├── rpc.go
        └── types.go
```

## 关键包

`pkg/raft`

Raft 共识层。提供 `Start`、`GetState`、`Snapshot` 等接口，并通过 `net/rpc` 暴露 `RequestVote`、`AppendEntries`、`InstallSnapshot`。

`pkg/kvraft`

KV 服务层。封装 Raft，提供客户端 RPC，维护 KV map、请求去重表和等待提交的 channel。

`internal/config`

读取和校验 JSON 集群配置。节点 ID 必须连续，便于直接映射到 Raft peer 数组。

`cmd/localcluster`

开发调试入口，会在一个进程里启动多个 RPC 监听器和多个 KV/Raft 节点。
