# rinfra-registry-sdk (Python)

Async Python SDK for registering non-Rust services into rinfra cluster main nodes and resolving RPC endpoints.

## Install

```bash
pip install rinfra-registry-sdk
```

## Quick Start

```python
from rinfra_registry_sdk import Endpoint, Registration, RegistryClientConfig, RegistryClient
```

## Unified RPC API (V1)

Python SDK now exposes:

- `Resolver`: endpoint filtering by node status, protocol (`grpc` default) and metadata (`service.name`, `service.version`, `service.zone`)
- `RpcInvoker`: unary RPC invocation by endpoint or by service (resolve + invoke)
- `RpcError` / `RpcErrorCode`: normalized error model

### Discovery Filtering

`Resolver` applies three filters, in order:

1. **Node status** — only `Online` nodes are candidates. `Offline` and `Draining` nodes are skipped so the SDK never dials a node that is shutting down or already gone. Comparison is case-insensitive (`casefold`), and a node whose `status` is missing or empty is treated as `Online` (keeps compatibility with older main nodes that do not report the field).
2. **Metadata** — `ResolveOptions.service`, `service_version` and `zone` are matched against the reserved metadata keys `service.name`, `service.version` and `service.zone`. Use exactly these keys when registering, since the Rust side and all four SDKs agree on them.
3. **Protocol** — `ResolveOptions.protocol` is matched against `Endpoint.protocol`, case-insensitively, defaulting to `grpc`.

When nothing matches, `list()` and `resolve()` raise `RpcError` with code `not_found`.

Example:

```python
from rinfra_registry_sdk import (
    RegistryNodeProvider,
    Resolver,
    ResolveOptions,
    RpcInvoker,
)

provider = RegistryNodeProvider(registry_client)
resolver = Resolver(provider)

async def unary_call(endpoint, method, request, options):
    # Plug in grpc.aio call implementation here.
    ...

invoker = RpcInvoker(resolver, unary_call)
resp = await invoker.invoke_unary_by_service(
    ResolveOptions(service="order-api"),
    "/order.v1.OrderService/GetOrder",
    {"id": "1"},
)
```

## gRPC Status Mapping

- `DEADLINE_EXCEEDED` -> `timeout`
- `UNAVAILABLE` -> `unavailable`
- `NOT_FOUND` -> `not_found`
- `INVALID_ARGUMENT` -> `invalid_argument`
- `INTERNAL` -> `internal`
- `UNAUTHENTICATED` -> `unauthenticated`
- `PERMISSION_DENIED` -> `permission_denied`
- `CANCELLED` -> `cancelled`
- others -> `unknown`
