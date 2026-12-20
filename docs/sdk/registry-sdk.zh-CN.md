[English](registry-sdk.md)

# Registry SDK 接入指南

本文档说明如何使用 Java、Python、TypeScript、Go SDK 把非 Rust 应用注册到 rinfra main 节点。

## 适用范围

- Java：`io.rinfra:rinfra-registry-sdk`（Netty + Maven）
- Python：`rinfra-registry-sdk`
- TypeScript：`@rinfra/registry-sdk`（Node.js）
- Go：`github.com/rinfra/rinfra/sdks/registry-go/registrysdk`
- TypeScript Browser SDK 不在 V1 范围内（仅支持 Node.js）。

## 最小配置

所有 SDK 共享相同语义配置：

- `mainAddress`: main 节点的 TCP 注册地址，例如 `10.0.1.10:7946`
- `clusterToken`: 集群 token（V1 唯一认证方式）
- `nodeId`: 当前实例 ID
- `endpoints`: 服务暴露地址列表
- `metadata`: 业务元信息

## endpoint 暴露规则

多语言 SDK 没有 `plugins.net.listeners`，必须显式配置 `endpoints`，与 rinfra 的 `Endpoint { protocol, address }` 保持一致。

示例：

```json
{
  "endpoints": [
    { "protocol": "http", "address": "10.0.1.23:8080" }
  ]
}
```

注意：

- 不要把 `127.0.0.1` 作为对外服务地址上报。
- `0.0.0.0` 仅用于 bind，不应作为最终 advertised address。
- 推荐使用可被 main/worker 访问的 IP、Pod DNS 或 Service DNS。

## metadata contract v1

建议至少包含：

- `meta.schema = rinfra.meta.v1`
- `service.name`
- `service.instance_id`
- `service.version`
- `service.env`

可选键：

- `service.zone`
- `service.region`
- `service.weight`
- `service.tags`

其中三个键被约定为「发现过滤键」，拼写必须与下表完全一致：

| 键 | 对应过滤参数 |
| --- | --- |
| `service.name` | `ResolveOptions.service`（SDK）/ `DiscoveryFilter::service()`（Rust） |
| `service.version` | `ResolveOptions.serviceVersion` / `DiscoveryFilter::with_version()` |
| `service.zone` | `ResolveOptions.zone` / `DiscoveryFilter::with_zone()` |

Rust 侧在 `rinfra_core::cluster` 中以 `METADATA_SERVICE_NAME`、
`METADATA_SERVICE_VERSION`、`METADATA_SERVICE_ZONE` 三个常量导出这些键，保证 Rust
调用方与四个 SDK 使用同一套键名。若注册时改用其他键（例如 `service_type`），该服务在
所有调用方的带条件发现中都不可见。

## 部署场景示例

### 裸机

- 服务监听：`0.0.0.0:8080`
- 注册上报：`10.0.1.23:8080`

### Docker（bridge 网络）

- 服务监听：`0.0.0.0:8080`
- 注册上报：容器可达地址或宿主机映射地址
- 如跨主机访问，建议通过内网 DNS 名称上报

### Kubernetes

- 服务监听：`0.0.0.0:8080`
- 注册上报：`<svc-name>.<ns>.svc.cluster.local:8080`（推荐）

## 生命周期

- `start()`：连接 main、发送 Register、进入心跳。
- `stop()`：发送 Deregister、关闭连接。
- `listNodes()`/`list_nodes()`：主动拉取当前节点列表。

Java、Python 和 TypeScript 客户端发出三次心跳后仍未收到网关消息，会在下一次心跳时断开并重连。Go 客户端等待一次心跳响应的时限为一个心跳间隔。Go 的 `RegisterTimeout` 覆盖连接和注册确认。调用 `ListNodes` 时，若调用方未设置截止时间，默认等待 5 秒。

## 统一 RPC API（V1）

四语言 SDK 对齐以下 RPC 抽象：

- `Resolver`：从 registry 数据中解析可调用 endpoint。
  - 节点状态过滤：仅 `Online` 节点参与候选
  - 默认协议过滤：`grpc`
  - 元数据过滤：`service.name`、`service.version`、`service.zone`
- `RpcInvoker`：支持按 endpoint 调用 Unary，也支持按服务名（resolve + invoke）
- `CallOptions`：统一超时、重试策略、调用元数据
- `RpcError` / `RpcErrorCode`：统一错误模型

### 节点状态过滤

每个节点都带有生命周期状态：`Online`、`Draining`（正在关闭，仍在处理在途请求）、
`Offline`（已断连，为便于排障保留一段时间）。四个 SDK 的 `Resolver` 采用完全一致的规则：

- 仅 `Online` 节点进入候选集；`Draining` 与 `Offline` 节点一律跳过，避免向即将下线的
  节点发起注定失败的调用。
- 状态比较大小写不敏感，`Online` / `online` / `ONLINE` 均视为健康。
- `status` 字段缺失、为 `null` 或为空字符串时按 `Online` 处理，保证新 SDK 连接尚未升级的
  旧版 Main 时依然可用（向后兼容）。
- 候选集为空时 `Resolver` 抛出 `not_found`（Java 为 `NOT_FOUND`）。滚动重启期间出现该错误
  属于预期行为，应配合 `CallOptions.retry` 处理，而不是当作硬失败。

各语言的状态字段：

| SDK | 字段 |
| --- | --- |
| Go | `NodeInfo.Status string` |
| Python | `NodeInfo.status: str`（默认 `"Online"`） |
| TypeScript | `RpcNodeInfo.status?: string` |
| Java | `NodeInfo.status()`（三参数构造器默认 `NodeInfo.STATUS_ONLINE`） |

未过滤的完整节点列表仍可通过 `listNodes()` / `list_nodes()` 获取，它会返回所有状态的节点。
监控面板与排障场景用它；路由决策请一律走 `Resolver`。

### TypeScript 仅 Node.js

- TypeScript SDK 仅支持 Node.js 运行时。
- V1 显式不支持 Browser 运行时。

### gRPC 错误码映射

- `DEADLINE_EXCEEDED` -> `timeout`
- `UNAVAILABLE` -> `unavailable`
- `NOT_FOUND` -> `not_found`
- `INVALID_ARGUMENT` -> `invalid_argument`
- `INTERNAL` -> `internal`
- `UNAUTHENTICATED` -> `unauthenticated`
- `PERMISSION_DENIED` -> `permission_denied`
- `CANCELLED` -> `cancelled`
- 其他 -> `unknown`

## 兼容性

- 协议：4-byte big-endian length + JSON（externally tagged enum）
- 网关接收的注册和控制请求上限仍为 64 KiB，完整节点列表的 JSON 上限为 8 MiB。如果节点列表可能超过 64 KiB，请先升级 Rust Worker 以及 Go 和 Java 客户端，再升级网关。旧客户端无法读取超出原上限的帧。
- 列表超过 8 MiB 或后端读取失败时，网关会记录警告并保持注册，不发送空列表或部分列表。SDK 查询可能超时，Rust Worker 会保留上一次快照。请检查后端或缩减注册元数据，下一次成功查询即可恢复同步。
- Rust 不拆独立 SDK，现有 runtime 实现是参考实现。
- `NodeInfo.status` 在协议层是可选字段：新 SDK 连旧 Main（不返回 `status`）时所有节点按
  `Online` 处理；旧 SDK 连新 Main 时会忽略这个多出来的字段。两种组合都能正常工作，区别在于
  只有新 SDK 会跳过 `Draining` 与 `Offline` 节点。
