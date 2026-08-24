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
    grace_period_secs: 30       # Total graceful shutdown timeout (seconds)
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
    backend: embedded          # Discovery backend: embedded (default) | etcd
```

| Field | Applies to | Default | Description |
| --- | --- | --- | --- |
| `offline_ttl_secs` | main | `60` | How long a disconnected node is kept in the registry with status `Offline` before the background reaper evicts it. `0` removes the entry immediately on disconnect. Offline nodes remain visible through `list_nodes()` and the admin panel for troubleshooting, but `discover()` never returns them. Ignored by the `etcd` backend. |
| `drain_wait_secs` | worker | `10` | On shutdown, the worker reports status `Draining` to the main node, waits this long so peers stop routing new traffic to it while in-flight requests finish, and only then sends `Deregister`. `0` skips draining and deregisters immediately. |
| `backend` | main, worker | `embedded` | Which discovery backend owns the node list. See below. Unknown values fail startup with `CLUSTER_BACKEND_UNSUPPORTED`. |

Shutdown duration: enabling `drain_wait_secs` makes worker shutdown take that
much longer. In container orchestration, set
`terminationGracePeriodSeconds` greater than
`drain_wait_secs + runtime.shutdown.grace_period_secs`, otherwise the
platform sends `SIGKILL` while the node is still draining and the shutdown
sequence never reaches `Deregister`.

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

```yaml
plugins:
  cache:
    memory:
      enabled: true
      max_capacity: 10000      # Maximum number of entries
      ttl_secs: 300            # Default TTL (seconds)
    redis:
      enabled: false
      url: "redis://127.0.0.1:6379"
      required: false
    multilevel:
      enabled: false           # Requires both memory and redis enabled
      l1_max_capacity: 10000
      l1_ttl_secs: 60
```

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
      consumer_group: rinfra-workers
    redis_streams:             # requires feature = "redis-mq"
      url: "redis://localhost:6379"
      group_name: rinfra-workers
```

### plugins.ratelimit — Rate limiting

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
      window_secs: 1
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
    timeout_secs: 30
    user_agent: "rinfra/0.1.0"
    max_retries: 0             # Automatic retry count
    retry_delay_ms: 500        # Retry interval (milliseconds)
```

### plugins.config_watch — Hot config reload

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
    enabled: true              # Exposes /healthz and /readyz
```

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

Some plugins require the corresponding Cargo feature to be enabled:

| Feature | Enabled capability |
|---------|-------------------|
| `mysql` | MySQL Store |
| `sqlite` | SQLite Store |
| `nats` | NATS JetStream MQ |
| `redis-mq` | Redis Streams MQ |
| `telemetry` | OpenTelemetry tracing |
| `cluster-etcd` | etcd service-discovery backend (`plugins.cluster.backend: etcd`) |
