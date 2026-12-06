//! Administrative handlers read local state and bounded-cardinality metrics.
use crate::{Phase, Role, app::Registration, lifecycle::Shared};
use axum::{
    Json, Router,
    extract::State,
    http::{StatusCode, header},
    response::IntoResponse,
    routing::get,
};
use serde::Serialize;
use std::sync::Arc;

#[derive(Serialize)]
struct About {
    name: String,
    role: &'static str,
    servlet_version: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    component: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    capabilities: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    git_sha: Option<&'static str>,
}

pub(crate) fn router(shared: Arc<Shared>, registration: &Registration) -> Router {
    let about = Arc::new(About {
        name: registration.name.clone(),
        role: match registration.role {
            Role::All => "all",
            Role::Api => "api",
            Role::Worker => "worker",
        },
        servlet_version: env!("CARGO_PKG_VERSION"),
        component: registration.component_name.clone(),
        capabilities: registration.capabilities.clone(),
        version: registration.version,
        git_sha: registration.git_sha,
    });
    Router::new()
        .route(
            "/about",
            get(move || async move {
                ([(header::CACHE_CONTROL, "no-store")], Json(about.as_ref())).into_response()
            }),
        )
        .route("/live", get(live))
        .route("/ready", get(ready))
        .route("/metrics", get(metrics))
        .with_state(shared)
}
async fn live(State(shared): State<Arc<Shared>>) -> StatusCode {
    if shared.phase() == Phase::Stopped {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::OK
    }
}
async fn ready(State(shared): State<Arc<Shared>>) -> StatusCode {
    if shared.ready() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}
async fn metrics(
    State(shared): State<Arc<Shared>>,
) -> Result<([(header::HeaderName, &'static str); 1], String), StatusCode> {
    let output = format!(
        "{}# TYPE servlet_process_log_dropped_total counter\nservlet_process_log_dropped_total {}\n",
        shared.metrics.render(),
        crate::telemetry::dropped_log_events()
    );
    #[cfg(feature = "otel")]
    let output = output + &crate::telemetry::render_traces();
    let output = output
        + &shared
            .app_metrics
            .encode()
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok((
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        output,
    ))
}
