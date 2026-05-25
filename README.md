# Snowflake HTTP Service

基于 Snowflake 算法的分布式全局唯一 ID 生成 HTTP 服务，使用 Etcd 选主实现高可用。

## 架构说明

- **ID 算法**：Snowflake（41 bit 毫秒时间戳 + 5 bit 数据中心 + 5 bit 机器 ID + 12 bit 序列号）
- **选主机制**：基于 Etcd `concurrency.Election`，所有节点抢占同一个 key，抢到的为 **Leader**，其余为 **Follower**
- **高可用**：只有 Leader 节点对外提供 `/id` 接口；Follower 返回 `503 Service Unavailable`
- **自动故障转移**：Leader 宕机后，Etcd 租约过期（默认 5s），Follower 会重新抢主
- **时钟回拨容错**：NTP 同步导致的小幅时钟回拨（≤ `max-backward-ms`，默认 5ms）会自动等待时钟追平；大幅回拨直接返回错误，确保 ID 绝不重复
- **可观测性**：内置 `/metrics` 接口，暴露 Prometheus 格式的节点角色、ID 生成数、时钟回拨次数等指标

## 配置

所有配置均可通过命令行参数或环境变量指定（命令行优先）：

| 参数 | 环境变量 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `-machine-id` | `MACHINE_ID` | `1` | 机器 ID (0-31) |
| `-datacenter-id` | `DATACENTER_ID` | `1` | 数据中心 ID (0-31) |
| `-max-backward-ms` | `MAX_BACKWARD_MS` | `5` | 允许的最大时钟回拨毫秒数，超出则报错 |
| `-http-addr` | `HTTP_ADDR` | `:8080` | HTTP 监听地址 |
| `-etcd-endpoints` | `ETCD_ENDPOINTS` | `127.0.0.1:2379` | Etcd 集群地址，逗号分隔 |
| `-election-key` | `ELECTION_KEY` | `/snowflake/leader` | Etcd 选主 key |
| `-lease-ttl` | `LEASE_TTL` | `5` | Etcd 租约 TTL（秒） |
| `-node-id` | `NODE_ID` | 主机名 | 当前节点标识 |

## 运行

```bash
# 拉取依赖
go mod tidy

# 启动节点 1（Leader 候选）
MACHINE_ID=1 DATACENTER_ID=1 NODE_ID=node-1 HTTP_ADDR=:8081 go run .

# 启动节点 2（Follower 候选，需另开终端）
MACHINE_ID=2 DATACENTER_ID=1 NODE_ID=node-2 HTTP_ADDR=:8082 go run .
```

## HTTP 接口

### `GET /id` 生成 ID

仅 Leader 节点可用：

```bash
$ curl http://127.0.0.1:8081/id
{"id":1900000000000000000,"node_id":"node-1","is_leader":true}
```

Follower 返回：

```
HTTP/1.1 503 Service Unavailable
not leader
```

### `GET /status` 查询节点状态

```bash
$ curl http://127.0.0.1:8082/status
{"node_id":"node-2","is_leader":false,"current_leader":"node-1","datacenter_id":1,"machine_id":2}
```

## 目录结构

```
.
├── main.go         # HTTP 服务入口、路由、优雅关闭
├── snowflake.go    # Snowflake ID 算法实现
├── election.go     # Etcd 选主封装
├── metrics.go      # Prometheus 指标定义与注册
├── config.go       # 配置加载（命令行 + 环境变量）
└── go.mod
```
