[中文文档](configuration.zh-CN.md)

# Configuration Reference

rinfra is driven by YAML configuration files. The default path is `config/standalone.example.yaml`; override it with the `--config` flag.

Configuration templates for three deployment modes:

| File | Mode | Description |
|------|------|-------------|
| `config/standalone.example.yaml` | Standalone | Not in a cluster; runs independently |
| `config/main.example.yaml` | Cluster main | Manages worker registration and task dispatch |
| `config/worker.example.yaml` | Cluster worker | Connects to the main node to receive commands |

---

## Top-level structure

```yaml
app:                    # Application metadata
runtime:                # Runtime behavior
plugins:                # Plugin configuration (all capabilities declared here)
business:               # Business-specific custom config (arbitrary key-value)
```

---

## app — Application metadata

```yaml
app:
  name: "my-server"     # Application name, shown in logs and the Admin panel
  version: "0.1.0"      # Application version
```

---

## runtime — Runtime

```yaml
runtime:
  shutdown:
    grace_period_secs: 30       # Shared drain deadline for servers and discovery (seconds)
    component_timeout_secs: 10  # Per-component shutdown timeout (seconds)
```

---

## plugins — Plugin configuration

### plugins.log — Logging

```yaml
plugins:
  log:
    stdout:
      enabled: true          # Enable console logging
      level: "info"          # trace | debug | info | warn | error
      format: "pretty"       # pretty | json | compact
    file:
      enabled: false         # Enable file logging
      path: "logs"           # Log directory
      filename: "app.log"    # Filename
      rotation: "daily"      # daily | hourly | never
      max_files: 7           # Number of retained files
      level: "info"
      format: "json"
```

### plugins.net — Network listeners

```yaml
plugins:
  net:
    listeners:
      - name: "main"             # Listener name (unique identifier)
        protocol: "http"         # http | tcp | grpc | trpc
        bind: "0.0.0.0:8080"     # Bind address
        http:                    # HTTP-specific settings
          middleware:            # Middleware (declarative)
            cors:
              enabled: true
              allow_origins: ["*"]
            request_id:
              enabled: true      # Auto-generate X-Request-Id
            timeout:
              enabled: true
              timeout_secs: 30   # Request timeout
            auth:
              enabled: false
              jwt_secret_env: "RINFRA_JWT_SECRET"
              exclude_paths: ["/healthz", "/readyz", "/metrics"]
            rate_limit:
              enabled: false
              key_strategy: "ip"  # ip | header
              fail_open: false    # Return 503 on limiter errors. Set true to allow requests.
          ws:                    # WebSocket settings
            enabled: false
            ping_interval_secs: 30
            ping_timeout_secs: 10

      - name: "game-tcp"         # TCP listener
        protocol: "tcp"
        bind: "0.0.0.0:9100"
        tcp:
          max_frame_size: 65536   # Maximum frame size (bytes)
          pipeline:               # Byte transformation pipeline (optional)
            - transform: "lz4"   # Built-in LZ4 compression

      - name: "game-grpc"        # gRPC listener
        protocol: "grpc"
        bind: "0.0.0.0:9090"
```

### plugins.cluster — Cluster

```yaml
plugins:
  cluster:
    mode: cluster              # standalone | cluster
    role: main                 # main | worker (only used when mode=cluster)
    node_id: ""                # Worker node ID; auto-generated UUID if empty
    main_address: "0.0.0.0:7946"  # Main: bind address; worker: main node to connect to
    cluster_token: "change-me" # Shared secret; must match on main and workers
    ping_interval_secs: 10     # Heartbeat interval (seconds)
    offline_ttl_secs: 60       # Main only: Offline retention before eviction (seconds)
    drain_wait_secs: 10        # Worker only: Draining duration before deregistering (seconds)
    backend: embedded          # Discovery backend: embedded (default) | etcd | external
```

| Field | Applies to | Default | Description |
| --- | --- | --- | --- |
| `offline_ttl_secs` | main | `60` | How long a disconnected node is kept in the registry with status `Offline` before the background reaper evicts it. `0` removes the entry immediately on disconnect. Offline nodes remain visible through `list_nodes()` and the admin panel for troubleshooting, but `discover()` never returns them. Ignored by the `etcd` backend. |
| `drain_wait_secs` | worker | `10` | On shutdown, the worker reports status `Draining` to the main node, waits this long so peers stop routing new traffic to it while in-flight requests finish, and only then sends `Deregister`. `0` skips draining and deregisters immediately. |
| `backend` | main, worker | `embedded` | Which discovery backend owns the node list. See below. Unknown values fail startup with `CLUSTER_BACKEND_UNSUPPORTED`. |

When a service listener uses port `0` (for example, `bind: "0.0.0.0:0"`), embedded workers and etcd nodes register the port assigned by the operating system. Each endpoint follows the order in `plugins.net.listeners`. The original configuration keeps port `0`.

An embedded worker asks for a fresh node list after each registration. If the gateway stays silent for three consecutive heartbeat requests, the worker reconnects on the next heartbeat. It keeps the last snapshot until a new one arrives.

For a given `node_id` on one TCP gateway, the last successful registration owns the node. Earlier connections can finish draining. Their heartbeats, status updates, deregistration and disconnects leave the new registration intact. Give concurrently serving replicas distinct IDs.

During shutdown, `/readyz` returns 503. The runtime stops accepting requests and waits for HTTP, TCP, tRPC, gRPC and WebSocket work while deregistering the node. These share `runtime.shutdown.grace_period_secs`. At the deadline, the runtime cancels remaining server tasks and waits for HTTP connections, handlers, streaming responses and WebSocket callbacks to exit. The registry then drains background work before cleaning up plugins in reverse order. Each async drain or cleanup hook has its own `component_timeout_secs` budget. Keep `drain_wait_secs` shorter than the grace period and allow extra time for cleanup in the container's `terminationGracePeriodSeconds`. Plugins can manage background tasks through `add_stop_hook` and `add_drain_hook`.

With `mode: cluster` and `backend: external`, a plugin supplies discovery through `ctx.set_node_registry(...)`. This mode needs no `cluster` feature or cluster socket. The provider owns registration, heartbeats and removal. A missing registry fails startup.

#### plugins.cluster.etcd — etcd backend

Only read when `backend: etcd`. The `etcd` backend needs the optional
`cluster-etcd` feature; a binary built without it refuses to start with
`CLUSTER_BACKEND_UNSUPPORTED` rather than silently falling back:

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
      endpoints:                 # Required; empty fails startup
        - "http://127.0.0.1:2379"
      namespace: "/rinfra"       # Key prefix; must match on every node
      lease_ttl_secs: 15         # Liveness TTL
      connect_timeout_secs: 5    # Per-connection timeout
      username: ""               # etcd RBAC user; empty when auth is disabled
      password: ""
      tls:
        enabled: false
        ca_cert_path: ""
        client_cert_path: ""
        client_key_path: ""
        domain_name: ""
```

| Field | Default | Description |
| --- | --- | --- |
| `endpoints` | `[]` | etcd client URLs. Must not be empty, and at least one must answer within `connect_timeout_secs`, or startup fails with `CLUSTER_ETCD_UNREACHABLE`. Starting with an empty node list would make the process report itself healthy while discovering nothing. |
| `namespace` | `/rinfra` | Key prefix isolating clusters that share one etcd. Nodes live under `<namespace>/nodes/<node_id>`. A missing leading `/` is added and a trailing `/` is stripped, so `rinfra/` and `/rinfra` are the same namespace. |
| `lease_ttl_secs` | `15` | Liveness TTL of each node's etcd lease. A node killed with `SIGKILL` disappears from every peer within this long. Keep-alive runs every `lease_ttl_secs / 3` (minimum 1 second), so a single lost round trip cannot expire the lease. |
| `connect_timeout_secs` | `5` | Connect timeout for the etcd client. |
| `username` / `password` | `""` | Credentials for etcd RBAC. Leave both empty when etcd auth is disabled. Never logged and never included in any admin API response. etcd keeps issued auth tokens in memory only, so restarting etcd invalidates them; the client detects the rejected token, re-authenticates once and replays the request, which keeps reads, writes, leases and watches recovering on their own. |
| `tls.enabled` | `false` | Enables TLS for the etcd connection. |
| `tls.ca_cert_path` | `""` | CA certificate used to verify the etcd server. |
| `tls.client_cert_path` / `tls.client_key_path` | `""` | Client certificate and key; set both to use mTLS. |
| `tls.domain_name` | `""` | Overrides the domain name verified against the server certificate, for deployments that connect by IP. |

Administrative `Draining` and `Offline` overrides live under `<namespace>/desired-status/<node_id>` independently of the liveness lease. Setting that node to `Online` deletes the override. If etcd RBAC currently grants access only to `nodes/`, grant registering nodes read access to `<namespace>/desired-status/` and nodes performing administrative changes read/write access to this prefix before upgrading.

Fields whose meaning changes under `backend: etcd`:

| Field | Behaviour in etcd mode |
| --- | --- |
| `main_address` | Main keeps binding it and keeps serving the TCP protocol as a stateless gateway, so the language SDKs need no changes. Rust workers no longer connect to it; a non-empty value on a worker is ignored with a startup `warn`. |
| `offline_ttl_secs` | Ignored. Liveness is the etcd lease, so `etcd.lease_ttl_secs` decides how long a vanished node stays visible, and there is no Offline reaper. Setting it produces a startup `warn`. |
| `ping_interval_secs` | Still governs the gateway's TCP ping to SDK clients. Rust-to-Rust liveness is the lease keep-alive instead. |

Backend comparison and when to pick which:

| | `embedded` | `etcd` |
| --- | --- | --- |
| Source of truth | Main node's in-memory registry | etcd keyspace |
| External dependency | None | An etcd cluster |
| Main node failure | Discovery stops; workers reconnect and re-register | Discovery keeps working; only the SDK gateway is affected |
| Multiple main nodes | Each owns a private registry, so views diverge | All read the same keyspace and agree |
| Liveness signal | TCP connection + heartbeat, then `offline_ttl_secs` | etcd lease, `lease_ttl_secs` |
| Discovery read cost | Cached node list | Local mirror kept current by an etcd watch |
| Registry outage | Not applicable | Reads keep serving the last known mirror and it is flagged stale; see `GET /api/admin/cluster/backend` |
| Build | Default | `--features cluster-etcd` |

Choose `embedded` for a single main node, development, and deployments that
should not carry an extra dependency. Choose `etcd` when discovery must survive
the loss of the main node, or when more than one main node has to answer with
the same node list.

Switching backends: mixed clusters are not supported — a node on `embedded`
cannot see a node on `etcd`, because the two keep their node lists in different
places. Change `backend` on every node and roll-restart the cluster.

### plugins.store — Database

Multiple stores can run together. A sole store becomes the default. With multiple stores, set `plugins.store.default: postgres` or use `state.db_named("postgres")` directly. Without a selection, `db()` and `store()` return `None` for multiple stores even when only one connects. Custom plugins can register more instances of the same driver.

The store, cache and rate limiter `default` fields also accept names supplied by custom plugins. Startup fails if an explicit selection is unavailable after plugin initialization, including when an optional connection fails.

Startup verifies enabled, required databases, Redis cache and Redis limiter instances and the selected message bus after plugin registration. A custom provider can register the requested name or supply `MessageBus` even when the built-in feature is absent. Static configuration validation cannot verify registrations.

PostgreSQL, SQLite and MySQL repositories perform `create` and `update` in a transaction and roll back if row decoding or entity mapping fails. MySQL uses the same connection for `LAST_INSERT_ID()`. A lost commit response can still leave the outcome unknown. Make retries idempotent.

```yaml
plugins:
  store:
    postgres:
      enabled: false
      url: "postgres://user:pass@localhost:5432/mydb"
      max_connections: 10
      idle_timeout_secs: 300
      required: false          # true = startup fails if connection fails
    # mysql:                   # requires feature = "mysql"
    #   enabled: false
    #   url: "mysql://user:pass@localhost:3306/mydb"
    # sqlite:                  # requires feature = "sqlite"
    #   enabled: false
    #   path: "data/app.db"
```

### plugins.cache — Cache

Memory and Redis can run independently. Multilevel mode reuses them as L1 and L2 by default. Writes directly to one layer bypass the other. Set `plugins.cache.default` to select one. Otherwise the first available of multilevel, redis and memory wins. An optional Redis connection failure leaves redis and multilevel unregistered.

Within a `MultilevelCache` instance, a concurrent read that started before a write, deletion or clear can still return its snapshot. It cannot repopulate L1 with that stale value. Coordinate separate processes and direct SDK writes independently.

Admin flush targets the default cache. Clearing it requires a root admin token, read from RINFRA_ADMIN_TOKEN by the CLI. Redis only clears a dedicated namespace. Setting it changes the key prefix and leaves legacy keys untouched. Flush covers the target instance and shared L2. Other L1 instances expire independently.

```yaml
plugins:
  cache:
    memory:
      enabled: true
      max_capacity: 10000      # Maximum number of entries
      ttl_secs: 300            # Default TTL (seconds)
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

`isolated_l1: true` creates a private L1, allowing `memory.enabled` to be false. Its limits come from `multilevel.l1_*` and the standalone memory cache retains its own settings. Both modes require `memory-cache` and `redis` features and an enabled Redis backend.

### plugins.mq — Message queue

```yaml
plugins:
  mq:
    backend: memory            # memory | nats | redis_streams | none
    memory:
      channel_capacity: 1024
    nats:                      # requires feature = "nats"
      url: "nats://localhost:4222"
      stream_name: rinfra
      subject_prefix: rinfra
      create_stream: true
      create_consumer: true
      consumer_group: rinfra-workers
      max_pending_acks: 4096
      pending_ack_ttl_secs: 300
    redis_streams:             # requires feature = "redis-streams" / "redis-mq"
      batch_size: 10           # Maximum messages per on-demand batch per receiver
      claim_idle_ms: 60000     # Redis 6.2+. Allow for queue and handler time. Consumers must tolerate redelivery.
      url: "redis://localhost:6379"
      group_name: rinfra-workers
```

Publishing sets `Nats-Expected-Stream` to the configured `stream_name`, overriding any value forwarded from another message. The bus omits this internal header on delivery and returns `MqPublishFailed` if the SDK cannot parse application headers. JetStream rejects writes to a different stream.

The durable pull consumer must use `AckPolicy::Explicit` and `headers_only: false`. With `All`, `None` or header-only delivery, `subscribe` returns `MqSubscribeFailed` before pulling any messages. Pull requests respect the consumer’s `max_batch`, `max_bytes` and `max_expires` limits. The adapter leaves the consumer configuration and cursor intact. Use the native SDK via `NatsBus::jetstream()` for header-only delivery or other acknowledgement policies.

The default WorkQueue keeps `Message.id` in the form `stream:sequence`. Limits and Interest streams append `/consumer` to isolate acknowledgements for overlapping subscriptions. The ID stays stable on redelivery to the same consumer. Each bus retains up to `max_pending_acks` acknowledgement handles. New deliveries wait for capacity. Successful server confirmation releases a handle. Failed acknowledgements can be retried within `pending_ack_ttl_secs`. Unknown or expired IDs return an error. JetStream's `AckWait` controls redelivery independently.

The default maps `events` to `rinfra.events`. Omit the final dot from `subject_prefix`. An empty prefix preserves the raw subject and requires `create_stream: false`. Disable either creation switch independently. A missing pre-provisioned stream fails startup. A missing or incompatible durable pull consumer fails subscription. Legacy names use `<consumer_group>-<topic>` with dots in the topic replaced by hyphens. The filter must match the full subject. For custom messaging set `backend: none` and call `ctx.set_message_bus(...)` in a plugin.

### plugins.ratelimit — Rate limiting

Memory and Redis limiters can coexist. HTTP middleware uses `plugins.ratelimit.default` or the first available of Redis and memory. Use `ratelimiter_named()` to apply multiple limiters yourself. Fixed windows retain the existing Redis keys and use MULTI/EXEC for counting and expiration. Token buckets use separate keys, Redis server time and Lua. Switching algorithms starts a separate counter.

```yaml
plugins:
  ratelimit:
    memory:
      enabled: false
      requests_per_second: 100
      burst_size: 200
      max_keys: 100000         # Max distinct token buckets kept in memory
      idle_ttl_secs: 300       # Buckets untouched for this long are reclaimed
    redis:
      enabled: false
      url: "redis://127.0.0.1:6379"
      requests_per_second: 100
      burst_size: 200
      algorithm: fixed_window  # fixed_window | token_bucket
      window_secs: 1           # Window size or minimum bucket lifetime
```

### plugins.crypto — Cryptography

```yaml
plugins:
  crypto:
    aesgcm:
      enabled: false
      key_env_var: "RINFRA_CRYPTO_KEY"   # Read key from environment variable
    rotating:
      enabled: false
      rotation_interval_secs: 86400
      max_key_versions: 5
    file:
      enabled: false
      path: "keys/main.key"
```

### plugins.lock — Distributed lock

```yaml
plugins:
  lock:
    enabled: false
    backend: memory            # memory | redis
    redis:
      url: "redis://127.0.0.1:6379"
      key_prefix: "rinfra:lock:"
```

### plugins.timer — Timer

The built-in timer uses `engine: simple`. A plugin can register its engine by `engine_name()` in `TimerEngineRegistry` and publish it with `ctx.set(registry)`. `state.timer()` returns the configured engine. Enabled file storage and audit backends must also match the registered `store_name()` and `logger_name()`.

The built-in timer checks for a shared lock when scheduling a cluster task, even in `standalone` mode. Use the same Redis database and key prefix on every instance. Custom shared locks must return `true` from `DistributedLock::supports_cluster()`, which defaults to `false`. A missing or local lock causes `schedule` to return `TimerInvalidSchedule`. Node tasks work without a lock.

The task name is the default cluster ID. Set a stable ID with `.cluster_id(...)`. Cluster intervals align to Unix time boundaries. Cron and Once use scheduled timestamps. Delay deduplicates by task ID. Claims last for `lock_ttl` (300 seconds by default), even after handler failure or a node crash. Size this window for execution and peer delays. Keep handlers idempotent. Reusing an ID on one engine cancels the previous task.

```yaml
plugins:
  timer:
    enabled: false
    engine: simple
    simple:
      max_concurrent: 4        # Maximum concurrent scheduled tasks
```

### plugins.file_store — File storage

```yaml
plugins:
  file_store:
    enabled: false
    backend: local
    local:
      root_dir: "data/files"
```

### plugins.http_client — HTTP client

```yaml
plugins:
  http_client:
    enabled: false
    circuit_breaker: {failure_threshold: 5, success_threshold: 2, open_duration_secs: 30}
    timeout_secs: 30
    user_agent: "rinfra/0.1.0"
    max_retries: 0             # Automatic retry count
    max_response_bytes: 16777216  # 0 removes the limit, responses are still buffered
    retry_delay_ms: 500        # Retry interval (milliseconds)
```

POST and PATCH retries require a nonempty Idempotency-Key and upstream deduplication.

The built-in HTTP client isolates breakers per origin. Override individual thresholds or set `circuit_breaker: null` to disable the breaker. The host controls policy when calling the raw `reqwest::Client`.

### plugins.config_watch — Configuration change notifications

The watcher applies environment overrides and validates configuration before notifying registered handlers. Restart the process to apply changes to databases, listeners and authentication.

```yaml
plugins:
  config_watch:
    enabled: false
    poll_interval_secs: 5      # Polling interval
```

### plugins.audit — Audit log

```yaml
plugins:
  audit:
    enabled: false
    backend: file
    file:
      path: "logs/audit.jsonl"  # JSON Lines format
```

### plugins.i18n — Internationalization

```yaml
plugins:
  i18n:
    enabled: false
    dir: "i18n"                # Directory of YAML translation files
    default_locale: "en"       # Default locale
```

### plugins.metrics — Prometheus metrics

```yaml
plugins:
  metrics:
    enabled: false
    endpoint: "/metrics"       # Metrics exposure endpoint
```

### plugins.health — Health checks

```yaml
plugins:
  health:
    enabled: true
    path: /health
    liveness_path: /healthz
    readiness_path: /readyz
    listeners: []
```

An empty list selects all HTTP listeners. Use `listeners: [internal]` to restrict probes. `enabled: false` frees all three paths. Enabled paths must be distinct and selected listeners must exist and use HTTP. Update authentication exclusions and deployment probes when changing paths.

### plugins.telemetry — OpenTelemetry

```yaml
plugins:
  telemetry:
    enabled: false             # requires feature = "telemetry"
    otlp_endpoint: "http://localhost:4317"
    sample_ratio: 1.0
    export_timeout_secs: 10
```

### plugins.admin — Admin panel

```yaml
plugins:
  admin:
    enabled: true
    static_dir: "rinfra-admin/frontend/dist"
    auth:
      enabled: false           # Enable in production
      token_file: "data/admin_tokens.json"
      root_token_env: "RINFRA_ROOT_TOKEN"
      exclude_paths:
        - "/api/admin/health"
```

### plugins.script — Script engine

Built-in Python and JavaScript require `script`. WASM requires a custom implementation.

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
      venv_path: ""            # Empty means the system Python
    js:
      enabled: false
      timeout_secs: 30
      max_heap_mb: 64          # JS runtime heap cap, in MB
```

---

## business — Business-specific configuration

```yaml
business:
  jwt_secret: "my-secret-key"
  token_expire_secs: 3600
  # Arbitrary key-value; access via state.config.business
```

Reading in code:

```rust
let secret = state.config.business
    .get("jwt_secret")
    .and_then(|v| v.as_str())
    .unwrap_or("default");
```

---

## Environment variable overrides

Values in the configuration file can be overridden by environment variables:

```bash
RINFRA_APP_NAME=prod-server cargo run
RINFRA_JWT_SECRET=xxx cargo run
RINFRA_CRYPTO_KEY=base64-encoded-key cargo run
RINFRA_ROOT_TOKEN=admin-token cargo run
```

---

## Startup validation and unknown keys

Two checks run while the configuration is loaded.

**Numeric validation.** `ApplicationBuilder::build()` validates the merged
configuration before telemetry is initialised. Fields where `0` has no usable
meaning — intervals, timeouts, capacities, pool sizes — must be greater than
zero whenever the section owning them is enabled; a section with
`enabled: false` is skipped. All violations are collected and reported as one
`CONFIG_VALIDATION_FAILED` error, each entry naming the full config path and
the rejected value:

```text
CONFIG_VALIDATION_FAILED: plugins.mq.memory.channel_capacity must be greater than 0, got 0
```

Validated paths:

| Path | Checked when |
|------|--------------|
| `plugins.net.listeners[<name>].ws.ping_interval_secs` / `ping_timeout_secs` | http listener with `ws.enabled: true` |
| `plugins.cluster.ping_interval_secs` | `mode: cluster` |
| `plugins.cluster.etcd.lease_ttl_secs` | `backend: etcd` |
| `plugins.mq.memory.channel_capacity` | `backend: memory` |
| `plugins.timer.simple.max_concurrent` | `timer.enabled: true` |
| `plugins.store.{postgres,mysql,sqlite}.max_connections` | that backend is enabled |
| `plugins.ratelimit.memory.requests_per_second` / `burst_size` / `max_keys` / `idle_ttl_secs` | `memory.enabled: true` |
| `plugins.ratelimit.redis.window_secs` | `redis.enabled: true` |

**Unknown keys.** serde silently drops keys that map to no field, so a typo
used to be invisible. Loading now compares the raw document against the parsed
model and logs a single `WARN` naming the ignored paths:

```text
WARN unknown config keys ignored (they have no effect) count=1 keys=plugins.net.listeners[0].http.middleware.cors.allow_methods
```

Only paths are logged, never values, because configuration can hold secrets.
Anything under `business` is exempt, since that section is a free-form
extension point. This stays a warning rather than a hard failure so a config
written for a newer build still boots.

---

## Feature Flags

See the [feature table](plugins.md#cargo-features) and [embedding guide](embedding.md). Configuration controls plugins available in the build. A replacement plugin validates its own implementation settings. `Infrastructure` skips application listener and cluster validation.
