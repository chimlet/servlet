//! Body completion, cancellation, and timeout produce distinct terminal outcomes.
use super::ObservedBody;
use crate::{telemetry::Metrics, web::body::ExchangeBody};
use axum::{
    body::{Body, Bytes},
    http::StatusCode,
};
use http_body::{Body as HttpBody, Frame};
use http_body_util::BodyExt;
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{sync::Semaphore, time::Instant};

struct Pending;
impl HttpBody for Pending {
    type Data = Bytes;
    type Error = std::convert::Infallible;
    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        Poll::Pending
    }
}
fn body(metrics: &Arc<Metrics>, body: Body, status: StatusCode) -> ObservedBody {
    let permit = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
    ObservedBody::new(
        ExchangeBody::new(body, permit, Instant::now() + Duration::from_secs(1)),
        metrics.begin(),
        status,
    )
}

#[tokio::test(start_paused = true)]
async fn terminal_outcomes_distinguish_consumed_failed_timed_out_and_dropped_bodies() {
    let metrics = Arc::new(Metrics::new());
    body(&metrics, Body::from("okay"), StatusCode::OK)
        .collect()
        .await
        .unwrap();
    body(
        &metrics,
        Body::from("failed"),
        StatusCode::INTERNAL_SERVER_ERROR,
    )
    .collect()
    .await
    .unwrap();
    assert!(
        body(&metrics, Body::new(Pending), StatusCode::OK)
            .collect()
            .await
            .is_err()
    );
    drop(body(&metrics, Body::new(Pending), StatusCode::OK));
    let rendered = metrics.render();
    for outcome in ["completed", "failed", "timed_out", "cancelled"] {
        assert!(
            rendered.contains(&format!("outcome=\"{outcome}\"}} 1\n")),
            "{rendered}"
        );
    }
    assert!(rendered.contains("servlet_exchanges_active 0\n"));
    assert!(rendered.contains("servlet_exchanges_admitted_total 4\n"));
}
