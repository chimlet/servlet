//! Process trace pipeline: native identity and encoding, explicit bounded ownership.
mod bounds;
mod config;
mod processor;
mod stats;
mod tracer;
mod transport;
mod worker;
use crate::Result;
pub use config::{TraceConfig, TraceLimits};
use opentelemetry::{KeyValue, trace::TracerProvider};
use opentelemetry_sdk::{
    Resource,
    trace::{Sampler, SdkTracerProvider, SpanExporter, SpanLimits},
};
use stats::Counters;
pub(crate) use stats::render;
pub use stats::{TraceStats, trace_stats};
use std::{sync::Arc, time::Duration};

pub(crate) fn filter(config: &TraceConfig) -> tracing_subscriber::filter::Targets {
    config.filter.clone()
}

pub(crate) struct TraceGuard {
    provider: SdkTracerProvider,
    counters: Arc<Counters>,
    timeout: Duration,
}
impl TraceGuard {
    pub(crate) fn build(config: TraceConfig) -> Result<(tracer::BoundedTracer, Self)> {
        config.limits.validate()?;
        let limits = Arc::new(config.limits.clone());
        let counters = Arc::new(Counters::default());
        let resource = Resource::builder_empty()
            .with_attributes([
                KeyValue::new("service.name", config.service.clone()),
                KeyValue::new("service.version", config.version.clone()),
                KeyValue::new("deployment.environment.name", config.environment.clone()),
            ])
            .build();
        let mut exporter = transport::build(&config)?;
        exporter.set_resource(&resource);
        let processor = processor::Processor::new(exporter, limits.clone(), counters.clone())?;
        let provider = SdkTracerProvider::builder()
            .with_span_processor(processor)
            .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
                config.ratio,
            ))))
            .with_span_limits(SpanLimits {
                max_attributes_per_span: limits.attributes,
                max_events_per_span: limits.events,
                max_links_per_span: limits.links,
                max_attributes_per_event: limits.nested_attributes,
                max_attributes_per_link: limits.nested_attributes,
            })
            .with_resource(resource)
            .build();
        let tracer = tracer::BoundedTracer {
            inner: provider.tracer("servlet"),
            limits: limits.clone(),
        };
        Ok((
            tracer,
            Self {
                provider,
                counters,
                timeout: limits.flush_timeout,
            },
        ))
    }
    pub(crate) fn register(&self) {
        stats::register(self.counters.clone());
    }
}
impl Drop for TraceGuard {
    fn drop(&mut self) {
        let _ = self.provider.shutdown_with_timeout(self.timeout);
    }
}
