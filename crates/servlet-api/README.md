# Servlet API

Axum helpers for validated input, cursor pagination, OpenAPI 3.1, and tenant rate limiting.

| Helper | Use |
| --- | --- |
| `ValidatedQuery<T, D>`, `ValidatedJson<T, D>` | Implement `Validate` on the input. A registered Recourse diagnostic `D` renders bounded field violations. |
| `PageLimit`, `Page<T>` | Bound the page size, fetch one extra row, and return `data` with `meta.limit` and `meta.next_cursor`. |
| `encode_cursor`, `decode_cursor` | Encode a versioned position scoped to the collection, ordering, and normalized filters. |
| `openapi::Components` | Generate schemas from Rust types and group selected Recourse errors by HTTP status. |
| `rate_limit::LocalRateLimiter` | Cap requests per authorized tenant with a bounded table and fixed windows. |

Register the validation diagnostic in your Recourse layer. `ValidatedJson` reports JSON type errors with a bounded field pointer when available. Media and body limit errors retain their HTTP status with an empty response by default.

To keep an existing API's problem responses, implement `JsonErrorPolicy` and pass it as the third type parameter to `ValidatedJson`. The policy sees the failure kind, status or pointer, and Recourse context. It can map failures to the application's catalog or fall back to the default. Existing application extractors can call `decode_json` directly and keep their own rejection type.

Authorize each request and include the authorized collection scope in the cursor scope. Use an explicit stable sort with a unique tiebreaker, and query strictly after the decoded position.

## Checks API pilot

```sh
SERVLET_BIND=127.0.0.1:8080 cargo run --locked -p servlet-api --example checks
```

```sh
curl 'http://127.0.0.1:8080/v1/checks?q=api&limit=1'
curl 'http://127.0.0.1:8080/openapi.json'
```

The example follows Chimlet’s checks listing and uses synthetic data. Pass `meta.next_cursor` to continue the same search. Invalid queries and invalid cursors use distinct problem codes under HTTP 422. The live contract tests validate responses against the generated schemas.

## Workspace rate limiting

Authenticate the caller, authorize access to the workspace, then insert its canonical `TenantKey` into the request extensions. Apply `limit_tenant` with `from_fn_with_state` inside that authorization layer. With chained Axum `route_layer` calls, add authorization last so it runs first.

Each limiter instance tracks a bounded number of tenants within one process. Clones share counters. Each tenant's window starts with its first accepted request, and expired entries are reclaimed on subsequent requests.

| Condition | Response |
| --- | --- |
| Tenant budget exhausted | `429` with `Retry-After` |
| Table full for a new tenant | `503` with `Retry-After` |

Register both Recourse diagnostics in the enclosing Recourse layer. Enforce plan quotas in the application transaction that changes resource usage.

The synthetic workspace pilot allows two requests per workspace per minute.

```sh
SERVLET_BIND=127.0.0.1:8080 cargo run --locked -p servlet-api --example workspace_checks
```

```sh
curl -i -H 'Authorization: Bearer demo-alice' \
  'http://127.0.0.1:8080/v1/workspaces/redwood/checks'
```

Send three requests within one minute to see the `429` response.

```sh
cargo test --locked -p servlet-api
```
