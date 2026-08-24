# @rinfra/registry-sdk

TypeScript/Node.js SDK for registering services into rinfra cluster and resolving RPC endpoints.

## Install

```bash
npm i @rinfra/registry-sdk
```

## Runtime Scope

- Supported: Node.js runtime
- Not supported in V1: Browser runtime

The package throws a clear runtime error for non-Node environments.

## Unified RPC API (V1)

Exports:

- `Resolver`: filters endpoints by node status, `protocol` (default `grpc`) and metadata
- `RpcInvoker`: unary invocation by endpoint and by service
- `RpcError` / `RpcErrorCode`: normalized errors (`not_found`, `timeout`, etc.)

### Discovery Filtering

`Resolver` applies three filters, in order:

1. **Node status** — only `Online` nodes are candidates. `Offline` and `Draining` nodes are skipped so the SDK never dials a node that is shutting down or already gone. Comparison is case-insensitive, and a node whose `status` is missing or empty is treated as `Online` (keeps compatibility with older main nodes that do not report the field).
2. **Metadata** — `ResolveOptions.service`, `serviceVersion` and `zone` are matched against the reserved metadata keys `service.name`, `service.version` and `service.zone`. Use exactly these keys when registering, since the Rust side and all four SDKs agree on them.
3. **Protocol** — `ResolveOptions.protocol` is matched against `RpcEndpoint.protocol`, case-insensitively, defaulting to `grpc`.

When nothing matches, `list()` and `resolve()` reject with an `RpcError` whose code is `not_found`.

Example:

```ts
import { Resolver, RpcInvoker } from "@rinfra/registry-sdk";

const resolver = new Resolver({
  async listNodes() {
    return nodes;
  }
});

const invoker = new RpcInvoker(resolver, async (endpoint, method, request, options) => {
  // Plug in @grpc/grpc-js unary call here.
  return {};
});

const resp = await invoker.invokeUnaryByService(
  { service: "order-api" },
  "/order.v1.OrderService/GetOrder",
  { id: "1" }
);
```
