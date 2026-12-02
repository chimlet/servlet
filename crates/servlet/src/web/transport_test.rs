//! Exported transport errors remain distinct from ordinary HTTP error statuses.
use super::Transport;
use crate::telemetry::{Metrics, OutcomeSlot};
use opentelemetry::trace::{Status, TracerProvider};
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{Sampler, SdkTracerProvider, SpanData, SpanExporter},
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::io::{AsyncWriteExt, duplex};
use tracing::instrument::WithSubscriber;
use tracing_subscriber::{layer::SubscriberExt, registry};

#[derive(Debug)]
struct Export(Arc<Mutex<Vec<SpanData>>>);
impl SpanExporter for Export {
    async fn export(&self, spans: Vec<SpanData>) -> OTelSdkResult {
        self.0.lock().unwrap().extend(spans);
        Ok(())
    }
}
#[tokio::test(start_paused = true)]
async fn socket_failure_and_write_idle_timeout_reach_the_retained_server_span() {
    for (disconnect, error_type, outcome) in [
        (true, "http.transport_error", "failed"),
        (false, "timeout", "timed_out"),
    ] {
        let exported = Arc::new(Mutex::new(Vec::new()));
        let provider = SdkTracerProvider::builder()
            .with_sampler(Sampler::ParentBased(Box::new(Sampler::AlwaysOn)))
            .with_simple_exporter(Export(exported.clone()))
            .build();
        let subscriber = registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("transport-test")));
        let metrics = Arc::new(Metrics::new());
        async {
            let span = tracing::info_span!(
                "server",
                otel.kind = "server",
                http.response.status_code = 200_i64
            );
            let exchange = span.in_scope(|| metrics.begin());
            let slot = OutcomeSlot::default();
            *slot.lock().unwrap() = Some(exchange.token());
            let (peer, socket) = duplex(1);
            let mut peer = Some(peer);
            if disconnect {
                peer.take();
            }
            let (transfer, _) = tokio::sync::watch::channel(Default::default());
            let mut transport =
                Transport::new(socket, Duration::from_secs(1), slot.clone(), transfer);
            let error = transport.write_all(&[1, 2]).await.unwrap_err();
            assert_eq!(
                error.kind(),
                if disconnect {
                    std::io::ErrorKind::BrokenPipe
                } else {
                    std::io::ErrorKind::TimedOut
                }
            );
            drop(exchange);
            drop(span);
            provider.force_flush().unwrap();
            // The retained connection token must not retain the tracing span.
            assert_eq!(exported.lock().unwrap().len(), 1);
            drop(peer);
        }
        .with_subscriber(subscriber)
        .await;
        let spans = exported.lock().unwrap();
        let span = &spans[0];
        assert!(matches!(span.status, Status::Error { .. }));
        assert!(
            span.attributes
                .iter()
                .any(|a| a.key.as_str() == "error.type" && a.value.as_str() == error_type)
        );
        assert!(
            span.attributes
                .iter()
                .any(|a| a.key.as_str() == "http.response.status_code"
                    && a.value.to_string() == "200")
        );
        assert!(metrics.render().contains(&format!(
            "servlet_exchanges_outcomes_total{{outcome=\"{outcome}\"}} 1\n"
        )));
        provider.shutdown().unwrap();
    }
}
