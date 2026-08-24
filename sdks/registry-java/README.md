# rinfra-registry-sdk (Java)

Java SDK for registering non-Rust services into rinfra cluster and resolving RPC endpoints.

## Requirements

- Java 17+
- Maven 3.9+

## Unified RPC API (V1)

The SDK includes:

- `Resolver`: endpoint filtering by node status, protocol (`grpc` default) and metadata
- `RpcInvoker`: unary invocation by endpoint or by service (resolve + invoke)
- `RpcError` / `RpcErrorCode`: normalized SDK error model

### Discovery Filtering

`Resolver` applies three filters, in order:

1. **Node status** — only `Online` nodes are candidates. `Offline` and `Draining` nodes are skipped so the SDK never dials a node that is shutting down or already gone. Comparison is case-insensitive (`equalsIgnoreCase`), and a node whose `status` is `null` or blank is treated as `Online` (keeps compatibility with older main nodes that do not report the field). The three-argument `NodeInfo` constructor still exists and defaults the status to `NodeInfo.STATUS_ONLINE`.
2. **Metadata** — `ResolveOptions.service()`, `serviceVersion()` and `zone()` are matched against the reserved metadata keys `service.name`, `service.version` and `service.zone`. Use exactly these keys when registering, since the Rust side and all four SDKs agree on them.
3. **Protocol** — `ResolveOptions.protocol()` is matched against `Endpoint.protocol()`, case-insensitively, defaulting to `grpc`.

When nothing matches, `list()` and `resolve()` throw `RpcError` with code `NOT_FOUND`.

Example:

```java
Resolver resolver = new Resolver(new RegistryNodeProvider(registryClient));
RpcInvoker invoker = new RpcInvoker(
        resolver,
        (endpoint, method, request, options) -> {
            // Plug in grpc-java unary call here.
            return Map.of();
        }
);

Object response = invoker.invokeUnaryByService(
        new ResolveOptions("order-api"),
        "/order.v1.OrderService/GetOrder",
        Map.of("id", "1"),
        CallOptions.defaults()
);
```

## gRPC Status Mapping (Common Contract)

- `DEADLINE_EXCEEDED` -> `TIMEOUT`
- `UNAVAILABLE` -> `UNAVAILABLE`
- `NOT_FOUND` -> `NOT_FOUND`
- `INVALID_ARGUMENT` -> `INVALID_ARGUMENT`
- `INTERNAL` -> `INTERNAL`
- `UNAUTHENTICATED` -> `UNAUTHENTICATED`
- `PERMISSION_DENIED` -> `PERMISSION_DENIED`
- `CANCELLED` -> `CANCELLED`
- others -> `UNKNOWN`
