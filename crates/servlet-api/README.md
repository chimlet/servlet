# Servlet API

Axum helpers for validated input, cursor pagination, and OpenAPI 3.1 with Recourse errors.

| Helper | Use |
| --- | --- |
| `ValidatedQuery<T, D>`, `ValidatedJson<T, D>` | Implement `Validate` on the input. A registered Recourse diagnostic `D` renders bounded field violations. |
| `PageLimit`, `Page<T>` | Bound the page size, fetch one extra row, and return `data` with `meta.limit` and `meta.next_cursor`. |
| `encode_cursor`, `decode_cursor` | Encode a versioned position scoped to the collection, ordering, and normalized filters. |
| `openapi::Components` | Generate schemas from Rust types and group selected Recourse errors by HTTP status. |

Register the validation diagnostic in your Recourse layer. JSON media and body limit errors retain their HTTP status. Authorize each request and include the authorized collection scope in the cursor scope. Use an explicit stable sort with a unique tiebreaker, and query strictly after the decoded position.

## Checks API pilot

```sh
SERVLET_BIND=127.0.0.1:8080 cargo run --locked -p servlet-api --example checks
```

```sh
curl 'http://127.0.0.1:8080/v1/checks?q=api&limit=1'
curl 'http://127.0.0.1:8080/openapi.json'
```

The example follows Chimlet’s checks listing and uses synthetic data. Pass `meta.next_cursor` to continue the same search. Invalid queries and invalid cursors use distinct problem codes under HTTP 422. The live contract tests validate responses against the generated schemas.

```sh
cargo test --locked -p servlet-api
```
