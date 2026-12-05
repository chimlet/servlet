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
        tracing::{Dispatch, instrument::WithSubscriber},
        tracing_opentelemetry::OpenTelemetrySpanExt,
        tracing_subscriber::{self, layer::SubscriberExt},
    },
    sql::query_scalar,
    sync::oneshot,
    time::{Instant, timeout},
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
            assert!(
                operation
                    .run_fallible(Instant::now() + Duration::from_secs(1), |_| {
                        Box::pin(async { Err::<(), _>("private-application-detail") })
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
        assert_eq!(children.len(), 4);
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
        let failed: Vec<_> = children
            .iter()
            .filter(|s| {
                s.attributes
                    .iter()
                    .any(|a| a.key.as_str() == "outcome" && a.value.as_str() == "query_error")
            })
            .collect();
        assert_eq!(failed.len(), 2);
        assert!(
            failed
                .iter()
                .all(|s| matches!(s.status, Status::Error { .. }))
        );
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
            "private-application-detail",
            "private_sql_column",
            "private_sql_table",
            "SELECT",
        ] {
            assert!(!rendered.contains(secret), "{rendered}");
        }
    }
    outcome(&metrics, "lookup", "ok", 2);
    outcome(&metrics, "lookup", "query_error", 2);
    provider.shutdown().unwrap();
    stop(running, operations).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn operation_spans_distinguish_ordinary_cancellation_from_errors() {
    let (running, operations, metrics) = start("interruptible").await;
    let (provider, spans) = capture_spans();
    let dispatch = Dispatch::new(
        tracing_subscriber::registry().with(
            servlet::ecosystem::tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("sql-cancellation"))
                .with_context_activation(false),
        ),
    );

    let cases = [
        (false, None, Status::Unset),
        (
            false,
            Some("application.rejected"),
            Status::error("application.rejected"),
        ),
        (true, None, Status::error("")),
        (
            true,
            Some("application.rejected"),
            Status::error("application.rejected"),
        ),
    ];
    for (panics, application_error, _) in &cases {
        let (panics, application_error) = (*panics, *application_error);
        let operation = operations.get("interruptible").unwrap();
        let (ready, started) = oneshot::channel();
        let task = tokio::spawn(
            async move {
                operation
                    .run::<(), _>(Instant::now() + Duration::from_secs(5), |_| {
                        Box::pin(async move {
                            if let Some(description) = application_error {
                                servlet::Span::current().set_status(Status::error(description));
                            }
                            ready.send(()).unwrap();
                            if panics {
                                tokio::task::yield_now().await;
                                panic!("intentional SQL callback panic");
                            }
                            std::future::pending().await
                        })
                    })
                    .await
            }
            .with_subscriber(dispatch.clone()),
        );
        timeout(Duration::from_secs(2), started)
            .await
            .expect("operation should start")
            .unwrap();
        if !panics {
            task.abort();
        }
        let error = task.await.unwrap_err();
        assert_eq!(error.is_panic(), panics);
        assert_eq!(error.is_cancelled(), !panics);
    }

    provider.force_flush().unwrap();
    {
        let spans = spans.lock().unwrap();
        assert_eq!(spans.len(), cases.len());
        for (span, (panics, application_error, expected)) in spans.iter().zip(cases) {
            assert_eq!(span.name, "postgresql.operation");
            assert!(span.attributes.iter().any(|attribute| {
                attribute.key.as_str() == "outcome" && attribute.value.as_str() == "cancelled"
            }));
            assert_eq!(
                span.status, expected,
                "panics={panics}, application_error={application_error:?}",
            );
        }
    }
    outcome(&metrics, "interruptible", "cancelled", 4);
    provider.shutdown().unwrap();
    stop(running, operations).await;
}
