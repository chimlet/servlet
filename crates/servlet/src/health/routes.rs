//! Administrative handlers read local state and bounded-cardinality metrics.
use crate::{Phase, lifecycle::Shared};
use axum::{
    Router,
    extract::State,
    http::{StatusCode, header},
    routing::get,
};
use std::sync::Arc;

pub(crate) fn router(shared: Arc<Shared>) -> Router {
    Router::new()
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
