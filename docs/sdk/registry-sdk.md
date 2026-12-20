[简体中文](registry-sdk.zh-CN.md)

# Registry SDK Integration Guide

This guide explains how Java, Python, TypeScript, and Go applications can register to an rinfra main node.

## Scope

- Java: `io.rinfra:rinfra-registry-sdk` (Netty + Maven)
- Python: `rinfra-registry-sdk`
- TypeScript: `@rinfra/registry-sdk` (Node.js)
- Go: `github.com/rinfra/rinfra/sdks/registry-go/registrysdk`
- TypeScript Browser SDK is out of scope in V1 (Node.js only).

## Minimal Configuration

All SDKs share the same semantic configuration:

- `mainAddress`: cluster TCP address, for example `10.0.1.10:7946`
- `clusterToken`: cluster token (the only auth model in V1)
- `nodeId`: current instance id
- `endpoints`: advertised service endpoints
- `metadata`: service metadata

## Endpoint Advertising

Multi-language SDKs do not have `plugins.net.listeners`, so `endpoints` must be explicitly provided and map directly to `Endpoint { protocol, address }`.

Example:

```json
{
  "endpoints": [
    { "protocol": "http", "address": "10.0.1.23:8080" }
  ]
}
```

Notes:

- Do not advertise `127.0.0.1` as a service endpoint.
- `0.0.0.0` is for bind only, not for final advertised address.
- Prefer addresses reachable by main/workers: internal IP, Pod DNS, or Service DNS.

## Metadata Contract v1

Recommended minimum keys:

- `meta.schema = rinfra.meta.v1`
- `service.name`
- `service.instance_id`
- `service.version`
- `service.env`

Optional keys:

- `service.zone`
- `service.region`
- `service.weight`
- `service.tags`

Three of these keys are reserved as discovery filter keys and must be spelled
exactly as shown:

| Key | Filtered by |
| --- | --- |
| `service.name` | `ResolveOptions.service` (SDKs) / `DiscoveryFilter::service()` (Rust) |
| `service.version` | `ResolveOptions.serviceVersion` / `DiscoveryFilter::with_version()` |
| `service.zone` | `ResolveOptions.zone` / `DiscoveryFilter::with_zone()` |

The Rust side exports them as `METADATA_SERVICE_NAME`,
`METADATA_SERVICE_VERSION` and `METADATA_SERVICE_ZONE` in
`rinfra_core::cluster`, so Rust callers and the four SDKs resolve against the
same keys. Registering a service under a different key (for example
`service_type`) makes it invisible to every consumer's filtered discovery.

## Deployment Examples

### Bare Metal

- Bind: `0.0.0.0:8080`
- Advertise: `10.0.1.23:8080`

### Docker (bridge network)

- Bind: `0.0.0.0:8080`
- Advertise: container-reachable or host-mapped address
- For multi-host access, prefer internal DNS names

### Kubernetes

- Bind: `0.0.0.0:8080`
- Advertise: `<svc-name>.<ns>.svc.cluster.local:8080` (recommended)

## Lifecycle

- `start()`: connect to main, send `Register`, enter heartbeat loop
- `stop()`: send `Deregister`, close connection
- `listNodes()`/`list_nodes()`: fetch node list from main

Java, Python and TypeScript clients reconnect on the next heartbeat after three unanswered pings. Go waits one ping interval for a pong. Go's `RegisterTimeout` covers both connection and registration acknowledgement. Go's `ListNodes` uses a five-second timeout when the caller supplies no deadline.

## Unified RPC API (V1)

All four SDKs expose aligned RPC concepts:

- `Resolver`: resolve callable endpoints from registry data.
  - node status filter: only `Online` nodes are candidates
  - default protocol filter: `grpc`
  - metadata filters: `service.name`, `service.version`, `service.zone`
- `RpcInvoker`: unary RPC by endpoint or by service (resolve + invoke)
- `CallOptions`: timeout, retry policy, metadata headers
- `RpcError` / `RpcErrorCode`: normalized error model

### Node Status Filtering

Every node carries a lifecycle status: `Online`, `Draining` (shutting down, still
serving in-flight requests) or `Offline` (disconnected, retained for a while for
troubleshooting). `Resolver` in all four SDKs applies the same rules:

- Only `Online` nodes become candidates. `Draining` and `Offline` nodes are
  skipped so the SDK never dials a node that is going away.
- Comparison is case-insensitive: `Online`, `online` and `ONLINE` are all
  treated as healthy.
- A missing, `null` or empty `status` field is treated as `Online`. This keeps a
  new SDK working against an older main node that does not report the field.
- When no candidate remains, `Resolver` fails with `not_found` (`NOT_FOUND` in
  Java). This is expected during a rolling restart; combine it with
  `CallOptions.retry` rather than treating it as a hard failure.

The status field name per language:

| SDK | Field |
| --- | --- |
| Go | `NodeInfo.Status string` |
| Python | `NodeInfo.status: str` (defaults to `"Online"`) |
| TypeScript | `RpcNodeInfo.status?: string` |
| Java | `NodeInfo.status()` (three-argument constructor defaults to `NodeInfo.STATUS_ONLINE`) |

The unfiltered node list is still available through `listNodes()` /
`list_nodes()`, which returns every node regardless of status. Use it for
dashboards and diagnostics; use `Resolver` for routing decisions.

### Node.js Only (TypeScript)

- TypeScript SDK supports Node.js runtime only.
- Browser runtime is explicitly unsupported in V1.

### gRPC Error Mapping

- `DEADLINE_EXCEEDED` -> `timeout`
- `UNAVAILABLE` -> `unavailable`
- `NOT_FOUND` -> `not_found`
- `INVALID_ARGUMENT` -> `invalid_argument`
- `INTERNAL` -> `internal`
- `UNAUTHENTICATED` -> `unauthenticated`
- `PERMISSION_DENIED` -> `permission_denied`
- `CANCELLED` -> `cancelled`
- others -> `unknown`

## Compatibility

- Protocol: 4-byte big-endian length prefix + JSON (`ClusterMessage`)
- The gateway accepts registration and control requests up to 64 KiB. A combined node list can carry up to 8 MiB of JSON. Upgrade Rust workers and Go and Java clients before the gateway if lists may exceed 64 KiB. Older clients cannot read larger frames.
- If the list exceeds 8 MiB or the backend read fails, the gateway logs a warning and keeps the registration active. It skips the response to avoid sending an empty or partial list. SDK calls can time out and Rust workers retain the last snapshot. Check the backend or reduce registration metadata to restore synchronization on the next successful query.
- Rust SDK is not split; the built-in runtime implementation is the reference implementation
- `NodeInfo.status` is optional on the wire: a new SDK against an old main node
  (no `status` field) treats every node as `Online`, and an old SDK against a new
  main node simply ignores the extra field. Both combinations keep working, but
  only the new SDK skips `Draining` and `Offline` nodes.
