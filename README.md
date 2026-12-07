<p align="center">
  <img src="docs/assets/servlet-banner.png" alt="Servlet">
</p>

<p align="center">Run HTTP APIs and background tasks on Axum and Tokio.</p>

<p align="center">
  <a href="https://docs.rs/servlet">API docs</a> ·
  <a href="https://crates.io/crates/servlet">crates.io</a> ·
  <a href="https://github.com/tautonym/servlet/releases">Releases</a>
</p>

## Quick start

Create a project with Rust 1.97 or later.

```sh
cargo new hello-servlet
cd hello-servlet
cargo add servlet@2.1.0
```

Save this as `src/main.rs`.

```rust
use servlet::{App, Result};

#[servlet::main]
async fn main() -> Result<()> {
    App::new("hello-servlet")
        .get("/", async || "hello\n")
        .run()
        .await
}
```

Run `cargo run`, then send a request from another terminal.

```console
$ curl http://127.0.0.1:8080/
hello
```

Use `App::http` to mount an existing Axum router. Set `SERVLET_BIND` to change the app address.

For validated inputs, cursor pagination, OpenAPI, and tenant rate limiting, see [Servlet API](crates/servlet-api/README.md).

## Roles and components

Use `App::with_role` to choose what the process runs. Register named factories with `Components::component` and choose one with `Components::select`.

| Role | HTTP routes | Workers |
| --- | --- | --- |
| `All` (default) | Yes | Yes |
| `Api` | Yes | No |
| `Worker` | No | Yes |

Services run in every role. Tasks start after setup and signal readiness with `ctx.ready()`.

<details>
<summary>Stateful workers and services</summary>

Register `worker_with_state` and `service_with_state` before `setup` or `state`. Each selected task receives a clone of the initialized state.

```rust
use servlet::{App, Result};

#[servlet::main]
async fn main() -> Result<()> {
    App::<String>::new("background")
        .worker_with_state("report", |message, ctx| async move {
            println!("{message}");
            ctx.ready();
            ctx.shutdown().cancelled().await;
            Ok(())
        })
        .setup(|_| async { Ok(String::from("worker initialized")) })
        .run()
        .await
}
```

`WorkerContext::poll` handles readiness, progress, and shutdown for recurring work.

</details>

## Admin listener

Set `SERVLET_ADMIN_BIND=127.0.0.1:9090` to enable the admin listener in any role.

| Endpoint | Purpose |
| --- | --- |
| `/live` | Process liveness |
| `/ready` | Readiness for traffic |
| `/metrics` | Prometheus metrics |
| `/about` | Application and build metadata |

<details>
<summary>About response</summary>

`/about` reports the app name, role, Servlet version, and selected component. Supply optional build metadata and capabilities when assembling the app.

```rust
let app = servlet::App::<()>::new("example")
    .build_info(env!("CARGO_PKG_VERSION"), option_env!("GIT_SHA"))
    .capabilities(["api", "sync"]);
```

Set `GIT_SHA` at build time to include the commit. `/about` is available while the admin listener is up, even during startup.

</details>

<details>
<summary>Configuration and lifecycle</summary>

- `App::configure` applies overrides after `SERVLET_*` settings load.
- `App::config` supplies the complete configuration and bypasses environment loading.
- `AppConfig::from_env_for_role` loads environment settings for a selected role.
- `SetupContext::status` exposes read-only readiness to application routes.
- `App::run_once` runs setup and managed cleanup for finite commands.

</details>

## Test an HTTP app

Let the OS choose a free port and await startup before sending requests.

```rust
use std::net::Ipv4Addr;

use servlet::{App, AppConfig};

let mut config = AppConfig::default();
config.bind =
    (Ipv4Addr::LOCALHOST, 0).into();

let running = App::new("fixture")
    .config(config)
    .get("/", async || "hello")
    .start()
    .await?;

let address = running
    .local_addr()
    .expect("HTTP listener");
// Send test requests to `address`.

running.handle().shutdown();
running.wait().await?;
```

## Optional features

| Feature | Adds |
| --- | --- |
| `client` | Pooled HTTP requests with deadlines and body limits |
| `postgres` | SQLx connection pools, readiness checks, and managed listeners |
| `otel` | OpenTelemetry trace export over OTLP/HTTP |
| `recourse` | Typed HTTP errors with request IDs |

For durable PostgreSQL work, see [Servlet Jobs](crates/servlet-jobs/README.md).

<details>
<summary>Dependency versions</summary>

[Cargo.toml](Cargo.toml) declares the requirements. [Cargo.lock](Cargo.lock) records the tested versions.

| Crate | Cargo requirement | Tested version |
| --- | --- | --- |
| `axum` | `0.8` | `0.8.9` |
| `tokio` | `1.53.3` | `1.54.1` |
| `tokio-util` | `0.7` | `0.7.20` |
| `hyper` | `1` | `1.12.0` |
| `hyper-util` | `0.1` | `0.1.21` |
| `tower` | `0.5` | `0.5.3` |
| `tracing` | `0.1` | `0.1.44` |
| `tracing-subscriber` | `0.3` | `0.3.23` |
| `prometheus` | `0.14` | `0.14.0` |
| `reqwest` | `0.13` | `0.13.5` |
| `sqlx` | `=0.9.1` | `0.9.1` |
| `tokio-postgres` | `0.7.18` | `0.7.19` |
| `tokio-postgres-rustls` | `0.14` | `0.14.0` |
| `opentelemetry` | `0.33` | `0.33.1` |
| `recourse` | `1` | `1.0.0` |
| `recourse-axum` | `1` | `1.0.0` |
| `zlid` | `1` | `1.0.0` |

Build the full API reference with `cargo doc --locked -p servlet --all-features --no-deps --open`.

</details>

---

Licensed under [MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE).
