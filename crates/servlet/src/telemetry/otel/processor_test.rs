//! A stalled export cannot occupy more queue slots or renew the shutdown budget.
use super::*;
use opentelemetry::trace::{Span as _, Tracer, TracerProvider};
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
#[derive(Debug)]
struct Stalled(mpsc::SyncSender<()>);
impl SpanExporter for Stalled {
    async fn export(&self, _spans: Vec<SpanData>) -> OTelSdkResult {
        let _ = self.0.send(());
        std::future::pending().await
    }
}
#[test]
fn capacity_is_exact_and_shutdown_interrupts_inflight_export() {
    let (started, wait) = mpsc::sync_channel(1);
    let counts = Arc::new(Counters::default());
    let limits = Arc::new(TraceLimits {
        queue: 2,
        batch: 1,
        export_timeout: Duration::from_secs(5),
        ..TraceLimits::default()
    });
    let processor = Processor::new(Stalled(started), limits, counts.clone()).unwrap();
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::AlwaysOn)))
        .with_span_processor(processor)
        .build();
    let tracer = provider.tracer("queue-test");
    tracer.start("first").end();
    wait.recv_timeout(Duration::from_secs(2)).unwrap();
    for _ in 0..6 {
        tracer.start("waiting").end();
    }
    assert_eq!(counts.snapshot().queued_spans, 2);
    assert_eq!(counts.snapshot().dropped_spans, 4);
    let start = std::time::Instant::now();
    let _ = provider.shutdown_with_timeout(Duration::from_millis(40));
    assert!(start.elapsed() < Duration::from_millis(500));
    while (counts.snapshot().queued_spans != 0 || counts.snapshot().shutdown_dropped_spans != 2)
        && start.elapsed() < Duration::from_secs(1)
    {
        std::thread::yield_now();
    }
    let stats = counts.snapshot();
    assert_eq!(stats.queued_spans, 0);
    assert_eq!(stats.failed_spans, 1);
    assert_eq!(stats.shutdown_dropped_spans, 2);
    assert_eq!(stats.exported_spans, 0);
}
