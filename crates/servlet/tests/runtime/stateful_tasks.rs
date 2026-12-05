//! Typed state follows the same role, startup, and shutdown rules as ordinary tasks.

use super::support::{config, failures, get};
use servlet::{App, FailureKind, Role, ecosystem::tokio, sync::oneshot, web::State};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU8, Ordering},
};

#[derive(Clone)]
struct TaskState {
    value: String,
    drained: Arc<AtomicU8>,
}

#[tokio::test]
async fn selected_tasks_and_routes_share_setup_state_and_drain_before_cleanup() {
    for (role, expect_drained) in [(Role::All, 3), (Role::Api, 1), (Role::Worker, 3)] {
        let drained = Arc::new(AtomicU8::new(0));
        let task_drained = drained.clone();
        let running = App::<TaskState>::new("stateful-tasks")
            .config(config())
            .with_role(role)
            .get(
                "/",
                |State(state): State<TaskState>| async move { state.value },
            )
            .service_with_state("service", |state, context| async move {
                assert_eq!(state.value, "initialized");
                context.ready();
                context.shutdown().cancelled().await;
                state.drained.fetch_or(1, Ordering::SeqCst);
                Ok(())
            })
            .worker_with_state("worker", move |state, context| async move {
                assert_ne!(role, Role::Api);
                assert_eq!(state.value, "initialized");
                context.ready();
                context.shutdown().cancelled().await;
                state.drained.fetch_or(2, Ordering::SeqCst);
                Ok(())
            })
            .setup(move |mut context| async move {
                let cleanup_drained = task_drained.clone();
                context.cleanup("state", move || async move {
                    assert_eq!(cleanup_drained.load(Ordering::SeqCst), expect_drained);
                    Ok(())
                })?;
                Ok(TaskState {
                    value: String::from("initialized"),
                    drained: task_drained,
                })
            })
            .start()
            .await
            .unwrap();

        if role.includes_api() {
            assert!(
                get(running.local_addr().unwrap(), "/")
                    .await
                    .ends_with("initialized")
            );
        } else {
            assert!(running.local_addr().is_none());
        }
        running.handle().shutdown();
        running.wait().await.unwrap();
        assert_eq!(drained.load(Ordering::SeqCst), expect_drained);
    }
}

#[tokio::test]
async fn a_stateful_factory_is_not_called_when_setup_fails() {
    let (setup_entered, entered) = oneshot::channel();
    let (release_setup, released) = oneshot::channel();
    let called = Arc::new(AtomicBool::new(false));
    let service_called = called.clone();
    let worker_called = called.clone();
    let starting = tokio::spawn(
        App::<String>::new("failed-stateful-setup")
            .config(config())
            .service_with_state("service", move |_, _| {
                service_called.store(true, Ordering::SeqCst);
                async { Ok(()) }
            })
            .worker_with_state("worker", move |_, _| {
                worker_called.store(true, Ordering::SeqCst);
                async { Ok(()) }
            })
            .setup(move |_| async move {
                setup_entered.send(()).unwrap();
                released.await.unwrap();
                Err(std::io::Error::other("failed to initialize state").into())
            })
            .start(),
    );

    entered.await.unwrap();
    assert!(!called.load(Ordering::SeqCst));
    assert!(!starting.is_finished());
    release_setup.send(()).unwrap();

    let observed = failures(starting.await.unwrap().err().unwrap());
    assert!(!called.load(Ordering::SeqCst));
    assert_eq!(observed.len(), 1);
    assert_eq!(observed[0].component, "setup");
    assert_eq!(
        observed[0].kind,
        FailureKind::Error("failed to initialize state".into())
    );
}

#[tokio::test]
async fn stateful_tasks_accept_prebuilt_and_unit_state() {
    let running = App::<String>::new("prebuilt-stateful-tasks")
        .config(config())
        .worker_with_state("typed", |state, context| async move {
            assert_eq!(state, "prebuilt");
            context.ready();
            context.shutdown().cancelled().await;
            Ok(())
        })
        .state(String::from("prebuilt"))
        .service_with_state("unit", |(), context| async move {
            context.ready();
            context.shutdown().cancelled().await;
            Ok(())
        })
        .start()
        .await
        .unwrap();
    running.handle().shutdown();
    running.wait().await.unwrap();
}
