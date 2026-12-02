//! Correlate the native JSON formatter without allocating another event buffer.

use opentelemetry::trace::{SpanContext, TraceContextExt};
use std::{
    fmt::{self, Write},
    sync::{Arc, OnceLock},
};
use tracing::{Dispatch, Event, Subscriber, dispatcher::WeakDispatch, span::Id};
use tracing_subscriber::{
    Layer, Registry,
    fmt::{FmtContext, FormatEvent, FormatFields, MakeWriter, format::Writer},
    layer::Context,
    registry::{LookupSpan, SpanRef},
};

/// Native Tracing JSON with top-level trace_id/span_id when a trace layer exists.
/// Keeps native fields, span ancestry, escaping, and bounded sink behavior intact.
///
/// Use [`TraceJson::layer`] for both global and scoped subscribers. Direct
/// `.event_format(TraceJson)` supports a process-global subscriber.
#[derive(Debug, Default)]
pub struct TraceJson;

impl TraceJson {
    /// Build a JSON formatting layer that obtains trace context from its own subscriber.
    ///
    /// Add a tracing OpenTelemetry layer to the same subscriber to correlate its events.
    /// Share the [`Dispatch`] created from the owned subscriber across scopes and
    /// threads and install it with [`tracing::dispatcher::with_default`].
    /// When installed directly as an `Arc<Subscriber>`, the layer discovers
    /// the dispatcher on entry to a span visible to the layer. For correlation
    /// before any visible span entry, share the `Dispatch` as shown below.
    ///
    /// ```
    /// use servlet::{
    ///     ecosystem::{
    ///         tracing,
    ///         tracing_subscriber::{self, Layer, filter::LevelFilter, layer::SubscriberExt},
    ///     },
    ///     telemetry::TraceJson,
    /// };
    ///
    /// let subscriber = tracing_subscriber::registry()
    ///     .with(TraceJson::layer(std::io::stderr).with_filter(LevelFilter::INFO));
    /// let dispatch = tracing::Dispatch::new(subscriber);
    /// tracing::dispatcher::with_default(&dispatch, || tracing::info!("running"));
    /// ```
    pub fn layer<S, W>(writer: W) -> impl Layer<S>
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
        W: for<'a> MakeWriter<'a> + 'static,
    {
        let dispatch = TraceJsonDispatch::default();
        let logs = tracing_subscriber::fmt::layer()
            .json()
            .event_format(dispatch.clone())
            .with_writer(writer);
        dispatch.and_then(logs)
    }
}

impl<S, N> FormatEvent<S, N> for TraceJson
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        // Preserve direct event_format(TraceJson) usage with global subscribers.
        let context =
            tracing::dispatcher::get_default(|dispatch| event_context(ctx, event, dispatch));
        format_event(ctx, writer, event, context)
    }
}

#[derive(Clone, Default)]
struct TraceJsonDispatch(Arc<OnceLock<WeakDispatch>>);

#[derive(Default)]
struct EnteredDispatch {
    identity: Arc<()>,
    dispatch: Option<WeakDispatch>,
}

impl EnteredDispatch {
    fn dispatch(&self) -> Option<Dispatch> {
        self.dispatch.as_ref().and_then(WeakDispatch::upgrade)
    }
}

impl<S> Layer<S> for TraceJsonDispatch
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_register_dispatch(&self, dispatch: &Dispatch) {
        let _ = self.0.set(dispatch.downgrade());
    }

    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        if self.0.get().is_some() {
            return;
        }
        let Some(span) = ctx.span(id) else {
            return;
        };
        // Arc<Subscriber> omits the registration callback. Span::enter calls
        // its dispatcher directly, so we can check the scoped default here.
        let identity = {
            let mut extensions = span.extensions_mut();
            if let Some(entered) = extensions.get_mut::<EnteredDispatch>() {
                if entered.dispatch().is_some() {
                    return;
                }
                entered.identity.clone()
            } else {
                let entered = EnteredDispatch::default();
                let identity = entered.identity.clone();
                extensions.insert(entered);
                identity
            }
        };

        let dispatch = tracing::dispatcher::get_default(|dispatch| {
            // The marker belongs to the span storage shared by all layers.
            // Distinct subscribers can assign the same numeric span ID.
            let candidate = dispatch.downcast_ref::<S>()?.span(id)?;
            let extensions = candidate.extensions();
            let entered = extensions.get::<EnteredDispatch>()?;
            Arc::ptr_eq(&identity, &entered.identity).then(|| dispatch.downgrade())
        });
        if let Some(dispatch) = dispatch {
            let mut extensions = span.extensions_mut();
            let entered = extensions
                .get_mut::<EnteredDispatch>()
                .expect("span retains its dispatcher marker");
            if entered.dispatch().is_none() {
                entered.dispatch = Some(dispatch);
            }
        }
    }
}

impl<S, N> FormatEvent<S, N> for TraceJsonDispatch
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let context = self
            .0
            .get()
            .and_then(WeakDispatch::upgrade)
            .or_else(|| {
                // Release the extensions read guard before looking up OpenTelemetry.
                let entered =
                    |span: SpanRef<'_, S>| span.extensions().get::<EnteredDispatch>()?.dispatch();
                ctx.event_scope()
                    .and_then(|mut scope| scope.find_map(entered))
                    .or_else(|| {
                        // An explicit parent may never have been entered.
                        event.parent()?;
                        ctx.lookup_current()?.scope().find_map(entered)
                    })
            })
            .and_then(|dispatch| event_context(ctx, event, &dispatch));
        format_event(ctx, writer, event, context)
    }
}

fn format_event<S, N>(
    ctx: &FmtContext<'_, S, N>,
    mut writer: Writer<'_>,
    event: &Event<'_>,
    context: Option<SpanContext>,
) -> fmt::Result
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    let format = tracing_subscriber::fmt::format().json();
    if let Some(context) = context {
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

fn event_context<S, N>(
    ctx: &FmtContext<'_, S, N>,
    event: &Event<'_>,
    dispatch: &Dispatch,
) -> Option<SpanContext>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    let current = ctx.current_span();
    let parent = if event.is_contextual() {
        current.id()
    } else {
        event.parent()
    }?;
    // A log filter can hide spans that still hold valid trace context.
    if let Some(registry) = dispatch.downcast_ref::<Registry>() {
        registry.span(parent)?;
    } else if !ctx.exists(parent) {
        return None;
    }
    super::propagation::span_context(parent, dispatch)
        .map(|context| context.span().span_context().clone())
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
