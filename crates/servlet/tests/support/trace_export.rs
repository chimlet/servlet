//! Per-test SDK provider and in-memory capture for exported spans.
use servlet::ecosystem::opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{Sampler, SdkTracerProvider, SpanData, SpanExporter},
};
use std::sync::{Arc, Mutex};

pub(crate) fn capture_spans() -> (SdkTracerProvider, Arc<Mutex<Vec<SpanData>>>) {
    let spans = Arc::new(Mutex::new(Vec::new()));
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::AlwaysOn)))
        .with_simple_exporter(Export(spans.clone()))
        .build();
    (provider, spans)
}

#[derive(Debug)]
struct Export(Arc<Mutex<Vec<SpanData>>>);
impl SpanExporter for Export {
    async fn export(&self, spans: Vec<SpanData>) -> OTelSdkResult {
        self.0.lock().unwrap().extend(spans);
        Ok(())
    }
}
