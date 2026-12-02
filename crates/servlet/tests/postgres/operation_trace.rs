//! Exported operation spans inherit parent context and exclude SQL/binds/errors.
use super::{
    operations::{outcome, start, stop},
    trace_export::capture_spans,
};
use servlet::{
    Instrument,
    ecosystem::{
        opentelemetry::trace::{SpanKind, Status, TracerProvider},
        tokio,
        tracing::instrument::WithSubscriber,
        tracing_subscriber::{self, layer::SubscriberExt},
    },
    sql::query_scalar,
    time::Instant,
};
use std::time::Duration;

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn operation_spans_keep_parentage_and_safe_outcomes_across_awaits() {
    let (running, operations, metrics) = start("lookup").await;
    let (provider, spans) = capture_spans();
    let subscriber = tracing_subscriber::registry().with(
        servlet::ecosystem::tracing_opentelemetry::layer().with_tracer(provider.tracer("sql-test")),
    );
    let operation = operations.get("lookup").unwrap();
    async {
        let parent = servlet::info_span!("request-parent");
        async {
            let result = operation
                .run(Instant::now() + Duration::from_secs(1), |connection| {
                    Box::pin(async move {
                        tokio::task::yield_now().await;
                        query_scalar::<_, String>("SELECT $1::text")
                            .bind("private-bind-value")
                            .fetch_one(connection)
                            .await
                    })
                })
                .await
                .unwrap();
            assert_eq!(result, "private-bind-value");
            let value = operation
                .run(Instant::now() + Duration::from_secs(1), |connection| {
                    Box::pin(async move {
                        use servlet::ecosystem::tracing_opentelemetry::OpenTelemetrySpanExt;
                        servlet::Span::current().set_status(Status::error("application.rejected"));
                        query_scalar::<_, i32>("SELECT 1")
                            .fetch_one(connection)
                            .await
                    })
                })
                .await
                .unwrap();
            assert_eq!(value, 1);
            assert!(
                operation
                    .run(Instant::now() + Duration::from_secs(1), |connection| {
                        Box::pin(
                            query_scalar::<_, i32>(
                                "SELECT private_sql_column FROM private_sql_table",
                            )
                            .fetch_one(connection),
                        )
                    })
                    .await
                    .is_err()
            );
        }
        .instrument(parent)
        .await;
    }
    .with_subscriber(subscriber)
    .await;
    provider.force_flush().unwrap();
    {
        let spans = spans.lock().unwrap();
        let parent = spans
            .iter()
            .find(|span| span.name == "request-parent")
            .unwrap();
        let children: Vec<_> = spans
            .iter()
            .filter(|span| span.name == "postgresql.operation")
            .collect();
        assert_eq!(children.len(), 3);
        let ok: Vec<_> = children
            .iter()
            .filter(|s| {
                s.attributes
                    .iter()
                    .any(|a| a.key.as_str() == "outcome" && a.value.as_str() == "ok")
            })
            .collect();
        assert_eq!(ok.len(), 2);
        assert!(ok.iter().any(|s| s.status == Status::Unset));
        assert!(
            ok.iter()
                .any(|s| s.status == Status::error("application.rejected"))
        );
        let failed = children
            .iter()
            .find(|s| {
                s.attributes
                    .iter()
                    .any(|a| a.key.as_str() == "outcome" && a.value.as_str() == "query_error")
            })
            .unwrap();
        assert!(matches!(failed.status, Status::Error { .. }));
        for child in &children {
            assert_eq!(child.parent_span_id, parent.span_context.span_id());
            assert_eq!(
                child.span_context.trace_id(),
                parent.span_context.trace_id()
            );
            assert_eq!(child.span_kind, SpanKind::Client);
            assert!(
                child
                    .attributes
                    .iter()
                    .any(|attribute| attribute.key.as_str() == "operation"
                        && attribute.value.as_str() == "lookup")
            );
        }
        for outcome in ["ok", "query_error"] {
            assert!(children.iter().any(|child| {
                child.attributes.iter().any(|attribute| {
                    attribute.key.as_str() == "outcome" && attribute.value.as_str() == outcome
                })
            }));
        }
        let rendered = format!("{spans:?}");
        for secret in [
            "private-bind-value",
            "private_sql_column",
            "private_sql_table",
            "SELECT",
        ] {
            assert!(!rendered.contains(secret), "{rendered}");
        }
    }
    outcome(&metrics, "lookup", "ok", 2);
    outcome(&metrics, "lookup", "query_error", 1);
    provider.shutdown().unwrap();
    stop(running, operations).await;
}
