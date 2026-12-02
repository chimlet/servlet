//! Assemble every process-owned layer before installing the one global subscriber.

use tracing_subscriber::{Layer, layer::SubscriberExt, registry::LookupSpan};

use super::{
    LogFormat, TelemetryConfig,
    logging::{self, LogGuard, Sink},
};
use crate::{Error, Result};

pub(crate) fn install(config: TelemetryConfig) -> Result<LogGuard> {
    let (sink, guard) = logging::start_sink()?;
    #[cfg(feature = "otel")]
    if let Some(traces) = config.traces {
        let logs = log_layer(config.log_format, sink);
        let filter = super::otel::filter(&traces);
        let (tracer, trace_guard) = super::otel::TraceGuard::build(traces)?;
        let mut guard = guard;
        guard.traces = Some(trace_guard);
        let subscriber = tracing_subscriber::registry()
            .with(logs.with_filter(config.log_filter))
            .with(
                tracing_opentelemetry::layer()
                    .with_tracer(tracer)
                    .with_filter(filter),
            );
        tracing::subscriber::set_global_default(subscriber)
            .map_err(|_| Error::Telemetry("a process subscriber is already installed"))?;
        guard.traces.as_ref().expect("owned trace guard").register();
        logging::record_process_counter(&guard);
        return Ok(guard);
    }
    let logs = log_layer(config.log_format, sink);
    // With only a log sink, filter at the registry boundary so disabled callsites
    // and span lookups avoid per-layer filter bookkeeping. A future trace layer
    // needs independent filtering only when it is explicitly registered.
    let subscriber = tracing_subscriber::registry()
        .with(config.log_filter)
        .with(logs);
    tracing::subscriber::set_global_default(subscriber)
        .map_err(|_| Error::Telemetry("a process subscriber is already installed"))?;
    logging::record_process_counter(&guard);
    Ok(guard)
}

fn log_layer<S>(format: LogFormat, sink: Sink) -> Box<dyn Layer<S> + Send + Sync>
where
    S: tracing::Subscriber + for<'a> LookupSpan<'a>,
{
    match format {
        LogFormat::Json => {
            #[cfg(feature = "otel")]
            {
                super::TraceJson::layer(sink).boxed()
            }
            #[cfg(not(feature = "otel"))]
            {
                tracing_subscriber::fmt::layer()
                    .json()
                    .with_writer(sink)
                    .boxed()
            }
        }
        LogFormat::Human { ansi } => tracing_subscriber::fmt::layer()
            .compact()
            .with_writer(sink)
            .with_ansi(ansi)
            .boxed(),
    }
}
