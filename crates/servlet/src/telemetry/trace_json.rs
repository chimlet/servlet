//! Correlate the native JSON formatter without allocating another event buffer.

use opentelemetry::trace::SpanContext;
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
    ctx.span(parent)?;
    // An explicit event parent need not be the currently entered span. Enter it
    // only while obtaining its native context, then restore the original scope.
    tracing::dispatcher::get_default(|dispatch| {
        dispatch.enter(parent);
        let _scope = ParentScope {
            dispatch,
            id: parent,
        };
        super::current_trace_context()
    })
}

struct ParentScope<'a> {
    dispatch: &'a tracing::Dispatch,
    id: &'a tracing::span::Id,
}
impl Drop for ParentScope<'_> {
    fn drop(&mut self) {
        self.dispatch.exit(self.id);
    }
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
