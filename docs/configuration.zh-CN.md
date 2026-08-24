[English](configuration.md)

# 配置参考

rinfra 使用 YAML 配置文件驱动所有行为。默认路径 `config/standalone.example.yaml`，可通过 `--config` 参数指定。

支持三种部署模式的配置模板：

| 文件 | 模式 | 说明 |
|------|------|------|
| `config/standalone.example.yaml` | 单机 | 不加入集群，独立运行 |
| `config/main.example.yaml` | 集群主节点 | 管理 worker 注册和任务分发 |
| `config/worker.example.yaml` | 集群工作节点 | 连接 main 节点接收指令 |

---

## 顶层结构

```yaml
app:                    # 应用元数据
runtime:                # 运行时行为
plugins:                # 插件配置（所有能力在此声明）
business:               # 业务自定义配置（任意 key-value）
```

---

## app — 应用元数据

```yaml
app:
  name: "my-server"     # 应用名称，显示在日志和 Admin 面板
  version: "0.1.0"      # 应用版本
```

---

## runtime — 运行时

```yaml
runtime:
  shutdown:
    grace_period_secs: 30       # 优雅关闭总超时（秒）
    component_timeout_secs: 10  # 单个组件关闭超时（秒）
```

---

## plugins — 插件配置

### plugins.log — 日志

```yaml
plugins:
  log:
    stdout:
      enabled: true          # 启用控制台日志
      level: "info"          # trace | debug | info | warn | error
      format: "pretty"       # pretty | json | compact
    file:
      enabled: false         # 启用文件日志
      path: "logs"           # 日志目录
      filename: "app.log"    # 文件名
      rotation: "daily"      # daily | hourly | never
      max_files: 7           # 保留文件数
      level: "info"
      format: "json"
```

### plugins.net — 网络监听器

```yaml
plugins:
  net:
    listeners:
      - name: "main"             # 监听器名称（唯一标识）
        protocol: "http"         # http | tcp | grpc | trpc
        bind: "0.0.0.0:8080"     # 绑定地址
        http:                    # HTTP 专属配置
          middleware:            # 中间件（声明式）
            cors:
              enabled: true
              allow_origins: ["*"]
            request_id:
              enabled: true      # 自动生成 X-Request-Id
            timeout:
              enabled: true
              timeout_secs: 30   # 请求超时
            auth:
              enabled: false
              jwt_secret_env: "RINFRA_JWT_SECRET"
              exclude_paths: ["/healthz", "/readyz", "/metrics"]
            rate_limit:
              enabled: false
              key_strategy: "ip"  # ip | header
          ws:                    # WebSocket 配置
            enabled: false
            ping_interval_secs: 30
            ping_timeout_secs: 10

      - name: "game-tcp"         # TCP 监听器
        protocol: "tcp"
        bind: "0.0.0.0:9100"
        tcp:
          max_frame_size: 65536   # 最大帧大小（字节）
          pipeline:               # 字节变换管道（可选）
            - transform: "lz4"   # 内置 LZ4 压缩

      - name: "game-grpc"        # gRPC 监听器
        protocol: "grpc"
        bind: "0.0.0.0:9090"
```

### plugins.cluster — 集群

```yaml
plugins:
  cluster:
    mode: cluster              # standalone | cluster
    role: main                 # main | worker（仅 mode=cluster 时生效）
    node_id: ""                # Worker 节点 ID，留空则自动生成 UUID
    main_address: "0.0.0.0:7946"  # Main 为监听地址；Worker 为要连接的 Main 地址
    cluster_token: "change-me" # 集群共享密钥，Main 与 Worker 必须一致
    ping_interval_secs: 10     # 心跳间隔（秒）
    offline_ttl_secs: 60       # 仅 Main：Offline 节点被驱逐前的保留时长（秒）
    drain_wait_secs: 10        # 仅 Worker：注销前的 Draining 排空时长（秒）
    backend: embedded          # 服务发现后端：embedded（默认）| etcd
```

| 字段 | 适用角色 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `offline_ttl_secs` | main | `60` | 节点断连后在注册表中以 `Offline` 状态保留的时长，超过后由后台驱逐任务清除。设为 `0` 表示断连即刻移除。Offline 节点仍可通过 `list_nodes()` 与管理面板看到（便于排障），但 `discover()` 永远不会返回它们。`etcd` 后端下该项无效。 |
| `drain_wait_secs` | worker | `10` | 关闭时 Worker 先向 Main 上报 `Draining` 状态，等待该时长让调用方停止向本节点分发新流量、同时让在途请求处理完毕，之后才发送 `Deregister`。设为 `0` 表示跳过排空，直接注销。 |
| `backend` | main、worker | `embedded` | 由哪个后端持有节点列表，取值见下文。未知取值会以 `CLUSTER_BACKEND_UNSUPPORTED` 启动失败。 |

关于关闭时长：启用 `drain_wait_secs` 会让 Worker 的关闭过程相应变长。在容器编排环境中，需把
`terminationGracePeriodSeconds` 设置为大于 `drain_wait_secs + runtime.shutdown.grace_period_secs`，
否则平台会在节点仍在排空时发送 `SIGKILL`，关闭流程走不到 `Deregister` 这一步。

#### plugins.cluster.etcd — etcd 后端

仅当 `backend: etcd` 时读取。`etcd` 后端属于可选 feature `cluster-etcd`，未启用该 feature
的二进制不会静默回退，而是直接以 `CLUSTER_BACKEND_UNSUPPORTED` 拒绝启动：

```bash
cargo build --features cluster-etcd
```

```yaml
plugins:
  cluster:
    mode: cluster
    role: worker
    backend: etcd
    etcd:
      endpoints:                 # 必填，为空则启动失败
        - "http://127.0.0.1:2379"
      namespace: "/rinfra"       # 键前缀，集群内所有节点必须一致
      lease_ttl_secs: 15         # 存活判定 TTL
      connect_timeout_secs: 5    # 单次连接超时
      username: ""               # etcd RBAC 用户名，未开启认证时留空
      password: ""
      tls:
        enabled: false
        ca_cert_path: ""
        client_cert_path: ""
        client_key_path: ""
        domain_name: ""
```

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `endpoints` | `[]` | etcd 客户端地址列表。不得为空，且至少一个地址要在 `connect_timeout_secs` 内响应，否则以 `CLUSTER_ETCD_UNREACHABLE` 启动失败。带着空节点列表启动只会让进程对编排系统报告健康、实际什么都发现不到，比拒绝启动更难排查。 |
| `namespace` | `/rinfra` | 键前缀，用于隔离共用同一套 etcd 的多个集群。节点条目位于 `<namespace>/nodes/<node_id>`。缺失的开头 `/` 会补齐、结尾 `/` 会去掉，因此 `rinfra/` 与 `/rinfra` 等价。 |
| `lease_ttl_secs` | `15` | 每个节点 etcd 租约的存活 TTL。节点被 `SIGKILL` 强杀后，最多经过该时长就会从所有对端视野中消失。续租间隔为 `lease_ttl_secs / 3`（下限 1 秒），因此单次续租丢包不会导致租约过期。 |
| `connect_timeout_secs` | `5` | etcd 客户端连接超时。 |
| `username` / `password` | `""` | etcd RBAC 凭据。未开启 etcd 认证时两项都留空。不会写入日志，也不会出现在任何管理 API 响应中。etcd 只在内存中保存已签发的 auth token，重启后这些 token 全部失效；客户端会识别被拒的 token 并自动重新认证一次、重放该请求，读取、写入、租约与 watch 因此都能自行恢复。 |
| `tls.enabled` | `false` | 是否对 etcd 连接启用 TLS。 |
| `tls.ca_cert_path` | `""` | 校验 etcd 服务端证书所用的 CA 证书。 |
| `tls.client_cert_path` / `tls.client_key_path` | `""` | 客户端证书与私钥，两者都配置即启用 mTLS。 |
| `tls.domain_name` | `""` | 覆盖证书校验时使用的域名，供以 IP 直连的部署使用。 |

在 `backend: etcd` 下语义发生变化的字段：

| 字段 | etcd 模式下的行为 |
| --- | --- |
| `main_address` | Main 仍然监听该地址、继续以无状态网关的形式提供 TCP 协议服务，因此四种语言 SDK 无需改动。Rust Worker 不再连接它；Worker 上配置了非空值会被忽略，并在启动时记录 `warn`。 |
| `offline_ttl_secs` | 无效。存活判定改由 etcd 租约负责，节点消失后可见时长由 `etcd.lease_ttl_secs` 决定，也不存在 Offline 驱逐任务。配置了该项会在启动时记录 `warn`。 |
| `ping_interval_secs` | 仍然决定网关对 SDK 客户端的 TCP ping 间隔。Rust 节点之间的存活判定改为租约续租。 |

两种后端的能力对比与选型：

| | `embedded` | `etcd` |
| --- | --- | --- |
| 事实源 | Main 节点的内存注册表 | etcd 键空间 |
| 外部依赖 | 无 | 一套 etcd 集群 |
| Main 节点故障 | 服务发现中断，Worker 重连后重新注册 | 服务发现不受影响，只影响 SDK 网关 |
| 多个 Main 节点 | 各自持有私有注册表，视图会不一致 | 读取同一份键空间，视图一致 |
| 存活信号 | TCP 连接 + 心跳，随后按 `offline_ttl_secs` 驱逐 | etcd 租约，按 `lease_ttl_secs` 过期 |
| 发现读取开销 | 缓存的节点列表 | 由 etcd watch 持续更新的本地镜像 |
| 注册中心故障 | 不适用 | 读取继续返回最后一份镜像并标记为 stale，见 `GET /api/admin/cluster/backend` |
| 编译 | 默认 | 需 `--features cluster-etcd` |

单 Main 节点部署、开发环境、以及不希望引入额外依赖的场景选 `embedded`；要求服务发现能在
Main 节点挂掉后继续可用，或需要多个 Main 节点对外给出一致节点列表的场景选 `etcd`。

关于切换后端：不支持混合模式——`embedded` 节点看不到 `etcd` 节点，因为两者的节点列表存放在
不同的地方。切换方式是修改所有节点的 `backend` 配置，然后滚动重启整个集群。

### plugins.store — 数据库

```yaml
plugins:
  store:
    postgres:
      enabled: false
      url: "postgres://user:pass@localhost:5432/mydb"
      max_connections: 10
      idle_timeout_secs: 300
      required: false          # true = 连接失败则启动失败
    # mysql:                   # 需要 feature = "mysql"
    #   enabled: false
    #   url: "mysql://user:pass@localhost:3306/mydb"
    # sqlite:                  # 需要 feature = "sqlite"
    #   enabled: false
    #   path: "data/app.db"
```

### plugins.cache — 缓存

```yaml
plugins:
  cache:
    memory:
      enabled: true
      max_capacity: 10000      # 最大条目数
      ttl_secs: 300            # 默认 TTL（秒）
    redis:
      enabled: false
      url: "redis://127.0.0.1:6379"
      required: false
    multilevel:
      enabled: false           # 需要 memory + redis 同时启用
      l1_max_capacity: 10000
      l1_ttl_secs: 60
```

### plugins.mq — 消息队列

```yaml
plugins:
  mq:
    backend: memory            # memory | nats | redis_streams | none
    memory:
      channel_capacity: 1024
    nats:                      # 需要 feature = "nats"
      url: "nats://localhost:4222"
      stream_name: rinfra
      consumer_group: rinfra-workers
    redis_streams:             # 需要 feature = "redis-mq"
      url: "redis://localhost:6379"
      group_name: rinfra-workers
```

### plugins.ratelimit — 限流

```yaml
plugins:
  ratelimit:
    memory:
      enabled: false
      requests_per_second: 100
      burst_size: 200
      max_keys: 100000         # 内存中保留的令牌桶数量上限
      idle_ttl_secs: 300       # 超过该秒数未被访问的桶可被回收
    redis:
      enabled: false
      url: "redis://127.0.0.1:6379"
      requests_per_second: 100
      burst_size: 200
      window_secs: 1
```

### plugins.crypto — 加密

```yaml
plugins:
  crypto:
    aesgcm:
      enabled: false
      key_env_var: "RINFRA_CRYPTO_KEY"   # 从环境变量读取密钥
    rotating:
      enabled: false
      rotation_interval_secs: 86400
      max_key_versions: 5
    file:
      enabled: false
      path: "keys/main.key"
```

### plugins.lock — 分布式锁

```yaml
plugins:
  lock:
    enabled: false
    backend: memory            # memory | redis
    redis:
      url: "redis://127.0.0.1:6379"
      key_prefix: "rinfra:lock:"
```

### plugins.timer — 定时器

```yaml
plugins:
  timer:
    enabled: false
    engine: simple
    simple:
      max_concurrent: 4        # 最大并发定时任务数
```

### plugins.file_store — 文件存储

```yaml
plugins:
  file_store:
    enabled: false
    backend: local
    local:
      root_dir: "data/files"
```

### plugins.http_client — HTTP 客户端

```yaml
plugins:
  http_client:
    enabled: false
    timeout_secs: 30
    user_agent: "rinfra/0.1.0"
    max_retries: 0             # 自动重试次数
    retry_delay_ms: 500        # 重试间隔（毫秒）
```

### plugins.config_watch — 配置热更新

```yaml
plugins:
  config_watch:
    enabled: false
    poll_interval_secs: 5      # 轮询间隔
```

### plugins.audit — 审计日志

```yaml
plugins:
  audit:
    enabled: false
    backend: file
    file:
      path: "logs/audit.jsonl"  # JSON Lines 格式
```

### plugins.i18n — 国际化

```yaml
plugins:
  i18n:
    enabled: false
    dir: "i18n"                # YAML 翻译文件目录
    default_locale: "en"       # 默认语言
```

### plugins.metrics — Prometheus 指标

```yaml
plugins:
  metrics:
    enabled: false
    endpoint: "/metrics"       # 指标暴露端点
```

### plugins.health — 健康检查

```yaml
plugins:
  health:
    enabled: true              # 提供 /healthz 和 /readyz 端点
```

### plugins.telemetry — OpenTelemetry

```yaml
plugins:
  telemetry:
    enabled: false             # 需要 feature = "telemetry"
    otlp_endpoint: "http://localhost:4317"
    sample_ratio: 1.0
    export_timeout_secs: 10
```

### plugins.admin — 管理面板

```yaml
plugins:
  admin:
    enabled: true
    static_dir: "rinfra-admin/frontend/dist"
    auth:
      enabled: false           # 生产环境务必开启
      token_file: "data/admin_tokens.json"
      root_token_env: "RINFRA_ROOT_TOKEN"
      exclude_paths:
        - "/api/admin/health"
```

### plugins.script — 脚本引擎

```yaml
plugins:
  script:
    wasm:
      enabled: false
      timeout_secs: 30
      fuel_limit: 1000000
    python:
      enabled: false
      timeout_secs: 30
      venv_path: ""            # 为空表示使用系统 Python
    js:
      enabled: false
      timeout_secs: 30
      max_heap_mb: 64          # JS 运行时堆上限（MB）
```

---

## business — 业务自定义配置

```yaml
business:
  jwt_secret: "my-secret-key"
  token_expire_secs: 3600
  # 任意 key-value，通过 state.config.business 访问
```

在代码中读取：

```rust
let secret = state.config.business
    .get("jwt_secret")
    .and_then(|v| v.as_str())
    .unwrap_or("default");
```

---

## 环境变量覆盖

配置文件中的值可以被环境变量覆盖：

```bash
RINFRA_APP_NAME=prod-server cargo run
RINFRA_JWT_SECRET=xxx cargo run
RINFRA_CRYPTO_KEY=base64-encoded-key cargo run
RINFRA_ROOT_TOKEN=admin-token cargo run
```

---

## 启动校验与未知配置键

配置加载过程中会执行两项检查。

**数值校验。** `ApplicationBuilder::build()` 在初始化可观测性之前校验合并后的
配置。对于取 `0` 没有可用语义的字段（间隔、超时、容量、连接池大小），只要其所属
区块处于启用状态，就必须大于 0；`enabled: false` 的区块直接跳过。所有违规项会一
次性收集，合并成一个 `CONFIG_VALIDATION_FAILED` 错误返回，每条都给出完整配置路径
与被拒绝的值：

```text
CONFIG_VALIDATION_FAILED: plugins.mq.memory.channel_capacity must be greater than 0, got 0
```

受校验的路径：

| 路径 | 生效条件 |
|------|----------|
| `plugins.net.listeners[<name>].ws.ping_interval_secs` / `ping_timeout_secs` | http 监听器且 `ws.enabled: true` |
| `plugins.cluster.ping_interval_secs` | `mode: cluster` |
| `plugins.cluster.etcd.lease_ttl_secs` | `backend: etcd` |
| `plugins.mq.memory.channel_capacity` | `backend: memory` |
| `plugins.timer.simple.max_concurrent` | `timer.enabled: true` |
| `plugins.store.{postgres,mysql,sqlite}.max_connections` | 对应后端已启用 |
| `plugins.ratelimit.memory.requests_per_second` / `burst_size` / `max_keys` / `idle_ttl_secs` | `memory.enabled: true` |
| `plugins.ratelimit.redis.window_secs` | `redis.enabled: true` |

**未知配置键。** serde 会静默丢弃无法映射到字段的键，因此拼写错误此前完全不可见。
现在加载时会将原始文档与解析后的模型对比，并输出一条 `WARN` 列出被忽略的路径：

```text
WARN unknown config keys ignored (they have no effect) count=1 keys=plugins.net.listeners[0].http.middleware.cors.allow_methods
```

日志只记录路径、不记录取值，因为配置中可能包含敏感信息。`business` 区块下的任意
键均豁免，该区块本身就是自由形态的业务扩展点。这里只告警而不直接失败，这样为更新
版本编写的配置仍能启动。

---

## Feature Flags

某些插件需要开启对应的 Cargo feature：

| Feature | 启用的能力 |
|---------|----------|
| `mysql` | MySQL Store |
| `sqlite` | SQLite Store |
| `nats` | NATS JetStream MQ |
| `redis-mq` | Redis Streams MQ |
| `telemetry` | OpenTelemetry tracing |
| `cluster-etcd` | etcd 服务发现后端（`plugins.cluster.backend: etcd`） |
