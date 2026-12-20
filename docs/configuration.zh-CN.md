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
    grace_period_secs: 30       # 在途请求和服务注销共用的等待时间（秒）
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
              fail_open: false    # 限流器故障时返回 503，设为 true 则放行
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
    backend: embedded          # 服务发现后端：embedded（默认）| etcd | external
```

| 字段 | 适用角色 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `offline_ttl_secs` | main | `60` | 节点断连后在注册表中以 `Offline` 状态保留的时长，超过后由后台驱逐任务清除。设为 `0` 表示断连即刻移除。Offline 节点仍可通过 `list_nodes()` 与管理面板看到（便于排障），但 `discover()` 永远不会返回它们。`etcd` 后端下该项无效。 |
| `drain_wait_secs` | worker | `10` | 关闭时 Worker 先向 Main 上报 `Draining` 状态，等待该时长让调用方停止向本节点分发新流量、同时让在途请求处理完毕，之后才发送 `Deregister`。设为 `0` 表示跳过排空，直接注销。 |
| `backend` | main、worker | `embedded` | 由哪个后端持有节点列表，取值见下文。未知取值会以 `CLUSTER_BACKEND_UNSUPPORTED` 启动失败。 |

业务监听器的端口配置为 `0`（例如 `bind: "0.0.0.0:0"`）时，embedded Worker 和 etcd 节点按 `plugins.net.listeners` 的顺序上报各监听器实际分配到的端口。原始配置中的端口仍为 `0`。

embedded Worker 每次注册成功后立即请求节点列表。连续三次心跳都未收到网关消息时，Worker 会在下一次心跳时重连。新列表到达前保留上一次快照。

同一集群 TCP 网关上，重复注册相同的 `node_id` 时，最近一次成功注册的连接持有该节点。旧连接可以完成退出流程，其心跳、状态更新、注销或断开都不会改变新注册的节点。并行运行且需要各自接收流量的实例应使用不同的 ID。

关闭期间 `/readyz` 返回 503。Runtime 停止接收新请求，等待 HTTP、TCP、tRPC、gRPC 和 WebSocket 在途工作结束，同时执行集群注销。它们共用 `runtime.shutdown.grace_period_secs`。超过期限时剩余服务任务会被取消。框架会等待 HTTP 连接、处理器、流式响应和 WebSocket 回调退出，再等待后台任务结束，最后按逆序清理插件。每个异步等待或清理回调单独受 `component_timeout_secs` 限制。建议将 `drain_wait_secs` 设得比宽限期短，容器的 `terminationGracePeriodSeconds` 还应留出插件清理时间。自定义插件可通过 `add_stop_hook` 和 `add_drain_hook` 管理后台任务。

在 `mode: cluster` 下使用 `backend: external` 时，由插件调用 `ctx.set_node_registry(...)` 提供服务发现。该模式不要求 `cluster` 功能，不监听集群端口，注册、心跳与注销交给提供方。缺少注册表会导致启动失败。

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

管理员设置的 `Draining` 和 `Offline` 按节点 ID 保存在 `<namespace>/desired-status/<node_id>`，独立于存活租约。将该节点设为 `Online` 会删除对应设置。启用了 etcd RBAC 且仅授权 `nodes/` 的部署，升级前请给注册节点增加对 `<namespace>/desired-status/` 的读取权限，给执行管理操作的节点增加该前缀的读写权限。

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

可以同时启用多个数据库。单库自动作为默认库。多库可设置 `plugins.store.default: postgres`，也可保留空缺并通过 `state.db_named("postgres")` 按名访问。多库未指定默认库时，`db()` 和 `store()` 返回 `None`，即使只有一个库连接成功也不会切换写入目标。自定义插件可以注册更多同类型数据源。

数据库、缓存和限流的 `default` 都可以填写自定义插件注册的名称。显式指定的实例在全部插件构建后仍不可用时，启动会失败，包括可选后端连接失败的情况。

应用启动时会在插件注册完成后检查所有启用且标记为 `required` 的数据库、Redis 缓存和 Redis 限流器，以及选中的消息总线。即使构建时缺少对应 feature，只要自定义插件注册了指定名称的服务或提供了 `MessageBus`，检查仍可通过。静态配置检查无法确认运行时注册结果。

PostgreSQL、SQLite 和 MySQL 通用仓储的 `create` 和 `update` 会在同一事务内写入、读回并转换实体。解码或实体转换失败时回滚。MySQL 通过同一连接的 `LAST_INSERT_ID()` 读取自增主键。网络中断导致提交结果未知时，重试仍需业务幂等保护。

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

内存和 Redis 可以独立使用。开启 multilevel 默认复用内存和 Redis 作为 L1 和 L2，直接修改某一层会绕过另一层。可用 `plugins.cache.default` 指定实例，省略时依次选取可用的 multilevel、redis、memory。Redis 可选且连接失败时不会注册 redis 或 multilevel。

通过同一 `MultilevelCache` 写入、删除或清空后，先前的并发读取无法把旧数据重新写回 L1。已经开始的读取仍可能返回旧值。其他进程的 L1 和直接通过原生 SDK 写入的单层缓存需自行协调。

管理接口只清理默认缓存。清缓存需要 Root 管理令牌，CLI 通过 RINFRA_ADMIN_TOKEN 读取。Redis 只允许清理专用 namespace 下的键。设置 namespace 会使用新键名，已有的无前缀键保留。清理范围包括目标实例的 L1 和共享 L2，其他实例的 L1 仍按 TTL 过期。

```yaml
plugins:
  cache:
    memory:
      enabled: true
      max_capacity: 10000      # 最大条目数
      ttl_secs: 300            # 默认 TTL（秒）
    redis:
      enabled: false
      namespace: ""
      url: "redis://127.0.0.1:6379"
      required: false
    multilevel:
      enabled: false
      isolated_l1: false
      l1_max_capacity: 10000
      l1_ttl_secs: 60
```

`isolated_l1: true` 为多级缓存单独创建 L1，此时可以关闭 `memory.enabled`。容量和 TTL 使用 `multilevel.l1_*`，独立内存缓存保留自己的设置。两种模式都需要编译 `memory-cache` 和 `redis` 并启用 Redis。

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
      subject_prefix: rinfra
      create_stream: true
      create_consumer: true
      consumer_group: rinfra-workers
      max_pending_acks: 4096
      pending_ack_ttl_secs: 300
    redis_streams:             # 需要 feature = "redis-streams" / "redis-mq"
      batch_size: 10           # 每个接收端按需拉取的单批消息数上限
      claim_idle_ms: 60000     # Redis 6.2+，应大于排队和处理总时长，消费端需幂等
      url: "redis://localhost:6379"
      group_name: rinfra-workers
```

JetStream 发布时会将 `Nats-Expected-Stream` 设为配置的 `stream_name`，覆盖转发消息携带的旧值。通用接口接收消息时会移除该内部头。如果业务消息头无法由 SDK 解析，发布会返回 `MqPublishFailed`。若 subject 属于其他流，JetStream 会拒绝写入。

持久拉取消费者须使用 `AckPolicy::Explicit` 逐条确认，并设置 `headers_only: false`。遇到 `All`、`None` 或仅返回消息头的消费者时，`subscribe` 会在拉取前返回 `MqSubscribeFailed`。拉取请求遵守消费者的 `max_batch`、`max_bytes` 和 `max_expires` 限制，复用时保留原配置和消费进度。仅需消息头或需要其他确认策略时可通过 `NatsBus::jetstream()` 使用原生 SDK。

默认 WorkQueue 的 `Message.id` 仍为 `流名:流序号`。Limits 和 Interest 流会追加 `/消费者名`，避免重叠订阅相互确认。同一消费者收到重投时 ID 保持不变。每个总线最多保存 `max_pending_acks` 个确认句柄，达到上限时新消息等待空位。收到服务端确认后释放句柄，确认失败可在 `pending_ack_ttl_secs` 内重试。未知或过期的 ID 会返回错误。此 TTL 控制本地句柄的保留时间，JetStream 的 `AckWait` 独立控制重投。

默认将 `events` 映射为 `rinfra.events`。`subject_prefix` 不带末尾的点，设为空字符串可直接使用原 subject，此时必须关闭 `create_stream`。两个创建开关可分别关闭。查不到既有 Stream 时启动失败，查不到兼容的持久拉取消费者或过滤条件不符时订阅失败。复用旧消费者时，名称为 `<consumer_group>-<topic>`，其中 topic 的点替换成短横线，过滤条件必须匹配完整 subject。自定义消息队列可设 `backend: none` 后由插件调用 `ctx.set_message_bus(...)`。

### plugins.ratelimit — 限流

内存和 Redis 限流器可以同时启用。HTTP 中间件使用 `plugins.ratelimit.default` 指定的实例，未指定时优先使用可用的 Redis，其次是内存。可用 `ratelimiter_named()` 手动组合两层限流。Redis 默认固定窗口沿用原键名，通过 MULTI/EXEC 设置计数和过期时间。令牌桶使用独立的键、Redis 服务器时间和 Lua 脚本。切换算法时计数不共享。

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
      algorithm: fixed_window  # fixed_window | token_bucket
      window_secs: 1           # 固定窗口长度或令牌桶最短保留时间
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

内置定时器使用 `engine: simple`。自定义插件可以在 `TimerEngineRegistry` 中按 `engine_name()` 注册自己的引擎并通过 `ctx.set(registry)` 发布。`state.timer()` 返回配置指定的实例。启用文件存储和审计时，`backend` 也必须匹配实际注册的 `store_name()` 和 `logger_name()`。

内置定时器注册集群任务时会检查共享锁，`standalone` 模式也一样。使用 Redis 时，各实例应连接同一数据库并使用相同的键前缀。自定义共享锁需覆写 `DistributedLock::supports_cluster()` 并返回 `true`，默认值为 `false`。缺少锁或只配置了本地锁时，`schedule` 返回 `TimerInvalidSchedule`。节点任务无需配置锁。

默认 ID 为任务名，可通过 `.cluster_id(...)` 指定稳定 ID。集群 Interval 按 Unix 时间对齐，Cron 和 Once 使用计划触发时间去重，Delay 按任务 ID 去重。每轮领取记录保留到 `lock_ttl` 到期，默认 300 秒。处理失败或节点崩溃后，这段时间内其他节点也会跳过该轮。TTL 应覆盖任务运行时长和节点延迟，业务处理器仍需保证幂等。同一引擎重复注册相同 ID 会取消旧任务。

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
    circuit_breaker: {failure_threshold: 5, success_threshold: 2, open_duration_secs: 30}
    timeout_secs: 30
    user_agent: "rinfra/0.1.0"
    max_retries: 0             # 自动重试次数
    max_response_bytes: 16777216  # 0 关闭限制，仍会完整缓冲响应
    retry_delay_ms: 500        # 重试间隔（毫秒）
```

POST 和 PATCH 仅在请求携带非空 Idempotency-Key 时自动重试。上游需按该键去重。

内置 HTTP 客户端默认按源站隔离熔断状态。可仅覆盖某个阈值，或用 `circuit_breaker: null` 关闭熔断。直接调用原生 `reqwest::Client` 时由宿主控制请求策略。

### plugins.config_watch — 配置变更通知

监听器应用环境变量覆盖并校验配置，然后通知注册的处理器。数据库、监听端口和鉴权等组件需重启才能应用新配置。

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
    enabled: true
    path: /health
    liveness_path: /healthz
    readiness_path: /readyz
    listeners: []
```

空列表表示全部 HTTP 监听器。设置 `listeners: [internal]` 可限制在指定监听器。`enabled: false` 释放上述三个路径。启用时路径必须互不相同，监听器名称必须存在且协议为 HTTP。修改探针地址时同步更新认证白名单和部署探针。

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

内置 Python 和 JavaScript 需要 `script`。WASM 需提供自定义实现。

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

见[功能表](plugins.zh-CN.md#cargo-features)和[宿主接入指南](embedding.zh-CN.md)。配置只控制已编译插件的启用状态。内置插件被替换后，由实际实现校验其专用设置。`Infrastructure` 跳过应用监听器与集群配置校验。
