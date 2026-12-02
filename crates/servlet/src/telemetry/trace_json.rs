//! Correlate the native JSON formatter without allocating another event buffer.

use opentelemetry::trace::{SpanContext, TraceContextExt};
use std::fmt::{self, Write};
use tracing::{Event, Subscriber};
use tracing_subscriber::{
    fmt::{FmtContext, FormatEvent, FormatFields, format::Writer},
    registry::LookupSpan,
};

/// Native Tracing JSON with top-level trace_id/span_id when a trace layer exists.
/// Keeps native fields, span ancestry, escaping, and bounded sink behavior intact.
/// Hosts may use `.json().event_format(TraceJson)` on their own formatting layer.
#[derive(Debug, Default)]
pub struct TraceJson;

impl<S, N> FormatEvent<S, N> for TraceJson
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let format = tracing_subscriber::fmt::format().json();
        if let Some(context) = event_context(ctx, event) {
            write!(
                writer,
                "{{\"trace_id\":\"{}\",\"span_id\":\"{}\",",
                context.trace_id(),
                context.span_id()
            )?;
            let mut tail = JsonTail {
                writer,
                first: true,
            };
            format.format_event(ctx, Writer::new(&mut tail), event)
        } else {
            format.format_event(ctx, writer, event)
        }
    }
}

fn event_context<S, N>(ctx: &FmtContext<'_, S, N>, event: &Event<'_>) -> Option<SpanContext>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    if event.is_contextual() {
        return super::current_trace_context();
    }
    let parent = event.parent()?;
    // Look up ancestry without entering the event's explicit parent.
    tracing::dispatcher::get_default(|dispatch| {
        if let Some(registry) = dispatch.downcast_ref::<tracing_subscriber::Registry>() {
            registry.span(parent)?;
        } else {
            ctx.span(parent)?;
        }
        super::propagation::span_context(parent, dispatch)
            .map(|context| context.span().span_context().clone())
    })
}

struct JsonTail<'a> {
    writer: Writer<'a>,
    first: bool,
}
impl Write for JsonTail<'_> {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        let value = if self.first && !value.is_empty() {
            self.first = false;
            value.strip_prefix('{').ok_or(fmt::Error)?
        } else {
            value
        };
        self.writer.write_str(value)
    }
}
