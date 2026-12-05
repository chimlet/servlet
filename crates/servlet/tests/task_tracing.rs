//! Verifies tracing across supervised task boundaries with a scoped subscriber.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use servlet::{App, AppConfig, ecosystem::tokio};

#[tokio::test]
async fn worker_events_inherit_the_registered_task_span() {
    use tracing::{
        Event, Id, Subscriber,
        field::{Field, Visit},
        span::Attributes,
    };
    use tracing_subscriber::{Layer, layer::Context, prelude::*, registry::LookupSpan};

    struct TaskName(String);
    struct Capture(Arc<AtomicBool>);

    impl Visit for TaskName {
        fn record_str(&mut self, field: &Field, value: &str) {
            if field.name() == "task.name" {
                self.0 = value.to_owned();
            }
        }

        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "task.name" {
                self.0 = format!("{value:?}");
            }
        }
    }

    impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for Capture {
        fn on_new_span(&self, attributes: &Attributes<'_>, id: &Id, context: Context<'_, S>) {
            if attributes.metadata().name() == "servlet.task" {
                let mut name = TaskName(String::new());
                attributes.record(&mut name);
                context.span(id).unwrap().extensions_mut().insert(name);
            }
        }

        fn on_event(&self, event: &Event<'_>, context: Context<'_, S>) {
            if event.metadata().target() == "task-span-proof" {
                self.0.store(
                    context.event_scope(event).is_some_and(|mut scope| {
                        scope.any(|span| {
                            span.extensions()
                                .get::<TaskName>()
                                .is_some_and(|name| name.0 == "inventory-refresh")
                        })
                    }),
                    Ordering::Relaxed,
                );
            }
        }
    }

    let observed = Arc::new(AtomicBool::new(false));
    let _subscriber = tracing::subscriber::set_default(
        tracing_subscriber::registry().with(Capture(observed.clone())),
    );
    let mut config = AppConfig::default();
    config.bind = "127.0.0.1:0".parse().unwrap();
    let running = App::new("task-spans")
        .config(config)
        .service("inventory-refresh", |context| async move {
            assert_eq!(context.name(), "inventory-refresh");
            tracing::info!(target: "task-span-proof", "worker performed work");
            context.ready();
            context.shutdown().cancelled().await;
            Ok(())
        })
        .start()
        .await
        .unwrap();
    assert!(observed.load(Ordering::Relaxed));
    running.handle().shutdown();
    running.wait().await.unwrap();
}
