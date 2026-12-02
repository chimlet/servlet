//! Native instruments stay isolated across embedded applications and lifecycle phases.
use super::support::{config, get};
use servlet::{
    App,
    ecosystem::tokio,
    metrics::{Counter, Labels, MetricError, Registry},
    web::State,
};

#[tokio::test]
async fn registries_are_app_owned_sealed_and_visible_beside_runtime_metrics() {
    let first = Registry::new();
    let second = Registry::new();
    let first_counter = first.counter("orders_total", "Created orders").unwrap();
    let second_counter = second.counter("orders_total", "Created orders").unwrap();
    second_counter.inc_by(7);
    let mut settings = config();
    settings.admin_bind = Some(settings.bind);
    let first_app = App::new("first")
        .config(settings.clone())
        .metrics(first.clone())
        .get("/", |State(counter): State<Counter>| async move {
            counter.inc();
            "created"
        })
        .state(first_counter.clone())
        .start()
        .await
        .unwrap();
    let (registered, registry) = servlet::sync::oneshot::channel();
    let second_app = App::new("second")
        .config(settings)
        .metrics(second.clone())
        .setup(move |mut ctx| async move {
            let metrics = ctx.metrics();
            let latency = metrics.histogram("job_seconds", "Job duration", &[0.1, 1.0])?;
            latency.observe(0.5);
            let ok = Labels::new(&[("outcome", "ok")])?;
            metrics
                .counter_family("jobs_total", "Completed jobs", std::slice::from_ref(&ok))?
                .get(&ok)
                .unwrap()
                .inc_by(2);
            ctx.cleanup("record-close", move || async move {
                second_counter.inc();
                Ok(())
            })?;
            registered.send(metrics).unwrap();
            Ok(())
        })
        .start()
        .await
        .unwrap();
    assert!(
        get(first_app.local_addr().unwrap(), "/")
            .await
            .contains("created")
    );
    let output = get(first_app.handle().admin_addr().unwrap(), "/metrics").await;
    assert!(output.starts_with("HTTP/1.1 200"));
    assert!(output.contains("text/plain; version=0.0.4"));
    assert!(output.contains("orders_total 1\n"));
    assert!(output.contains("servlet_exchanges_active 0\n"));
    assert!(!output.contains("jobs_total"));
    let output = get(second_app.handle().admin_addr().unwrap(), "/metrics").await;
    assert!(output.contains("orders_total 7\n"));
    assert!(output.contains("jobs_total{outcome=\"ok\"} 2\n"));
    assert!(output.contains("job_seconds_count 1\n"));
    for metrics in [first.clone(), registry.await.unwrap()] {
        assert_eq!(
            metrics.counter("late", "late").unwrap_err(),
            MetricError::Sealed
        );
    }
    let reuse = App::new("reuse")
        .config(config())
        .metrics(first.clone())
        .start()
        .await;
    assert!(reuse.is_err());
    first_counter.inc();
    assert!(
        get(first_app.handle().admin_addr().unwrap(), "/metrics")
            .await
            .contains("orders_total 2\n")
    );
    first_app.handle().shutdown();
    second_app.handle().shutdown();
    first_app.wait().await.unwrap();
    second_app.wait().await.unwrap();
    assert!(second.encode().unwrap().contains("orders_total 8\n"));
}

#[tokio::test]
async fn rejected_attachment_cannot_seal_the_original_builders_registry() {
    let metrics = Registry::new();
    let first = App::new("first").config(config()).metrics(metrics.clone());
    assert!(
        App::new("second")
            .config(config())
            .metrics(metrics.clone())
            .start()
            .await
            .is_err()
    );
    let counter = metrics
        .counter("still_registering", "available until first setup ends")
        .unwrap();
    let running = first.start().await.unwrap();
    counter.inc();
    running.handle().shutdown();
    running.wait().await.unwrap();
}

#[tokio::test]
async fn definition_failure_rolls_back_and_seals_retained_registry() {
    let registry = Registry::new();
    let counter = registry.counter("initial", "initial").unwrap();
    let cleaned = counter.clone();
    let result = App::new("rollback")
        .config(config())
        .metrics(registry.clone())
        .setup(move |mut ctx| async move {
            ctx.cleanup("owned", move || async move {
                cleaned.inc();
                Ok(())
            })?;
            ctx.metrics().counter("initial", "conflict")?;
            Ok(())
        })
        .start()
        .await;
    assert!(result.is_err());
    assert_eq!(counter.get(), 1);
    assert_eq!(
        registry.counter("late", "late").unwrap_err(),
        MetricError::Sealed
    );
}

#[tokio::test]
async fn startup_timeout_seals_retained_definitions_after_managed_rollback() {
    let registry = Registry::new();
    let counter = registry.counter("closed_total", "closed").unwrap();
    let mut settings = config();
    settings.startup_timeout = std::time::Duration::from_millis(40);
    let result = App::new("timeout")
        .config(settings)
        .metrics(registry.clone())
        .setup(move |mut ctx| async move {
            ctx.cleanup("owned", move || async move {
                counter.inc();
                Ok(())
            })?;
            std::future::pending::<servlet::task::Result>().await
        })
        .start()
        .await;
    assert!(result.is_err());
    assert!(registry.encode().unwrap().contains("closed_total 1\n"));
    assert_eq!(
        registry.counter("late", "late").unwrap_err(),
        MetricError::Sealed
    );
}
