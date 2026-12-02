//! Readiness, partial-start rollback, and cancellation before readiness.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use servlet::{App, FailureKind, ecosystem::tokio, net::TcpListener, sync::oneshot, time::timeout};

use super::support::{config, failures};

#[tokio::test]
async fn startup_waits_for_a_required_workers_ready_acknowledgement() {
    let (began, beginning) = oneshot::channel();
    let (release, ready) = oneshot::channel();
    let startup = tokio::spawn(
        App::new("readiness")
            .config(config())
            .worker("required", |ctx| async move {
                began.send(()).unwrap();
                ready.await.unwrap();
                ctx.ready();
                ctx.ready();
                ctx.shutdown().cancelled().await;
                Ok(())
            })
            .start(),
    );
    beginning.await.unwrap();
    assert!(!startup.is_finished());
    release.send(()).unwrap();
    let running = startup.await.unwrap().unwrap();
    assert!(running.handle().is_ready());
    assert_eq!(running.local_addr(), None);
    running.handle().shutdown();
    running.wait().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_missing_ready_ack_names_the_worker_and_attempts_cleanup() {
    let cleaned = Arc::new(AtomicBool::new(false));
    let observed = cleaned.clone();
    let error = App::new("timeout")
        .config(config())
        .worker("missing-ready", |ctx| async move {
            ctx.shutdown().cancelled().await;
            Ok(())
        })
        .cleanup("resource", move || async move {
            observed.store(true, Ordering::SeqCst);
            Ok(())
        })
        .start()
        .await
        .err()
        .unwrap();
    assert!(
        failures(error)
            .iter()
            .any(|failure| failure.component == "missing-ready"
                && failure.kind == FailureKind::StartupTimeout)
    );
    assert!(cleaned.load(Ordering::SeqCst));
}

#[tokio::test]
async fn bind_failure_runs_cleanup_without_starting_workers() {
    let listener = TcpListener::bind(config().bind).await.unwrap();
    let mut settings = config();
    settings.bind = listener.local_addr().unwrap();
    let cleaned = Arc::new(AtomicBool::new(false));
    let observed = cleaned.clone();
    let started = Arc::new(AtomicBool::new(false));
    let worker_started = started.clone();
    let error = App::new("occupied")
        .config(settings)
        .get("/", || async { "hello" })
        .worker("unused", move |_| async move {
            worker_started.store(true, Ordering::SeqCst);
            Ok(())
        })
        .cleanup("resource", move || async move {
            observed.store(true, Ordering::SeqCst);
            Ok(())
        })
        .start()
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("bind application listener"));
    assert!(cleaned.load(Ordering::SeqCst));
    assert!(!started.load(Ordering::SeqCst));
}

#[tokio::test]
async fn cancelling_start_requests_rollback_and_cleanup() {
    let (began, beginning) = oneshot::channel();
    let (cleaned, cleanup) = oneshot::channel();
    let startup = tokio::spawn(
        App::new("cancelled")
            .config(config())
            .worker("waiting", |ctx| async move {
                began.send(()).unwrap();
                ctx.shutdown().cancelled().await;
                Ok(())
            })
            .cleanup("resource", || async move {
                let _ = cleaned.send(());
                Ok(())
            })
            .start(),
    );
    beginning.await.unwrap();
    startup.abort();
    assert!(startup.await.err().unwrap().is_cancelled());
    timeout(Duration::from_secs(2), cleanup)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn duplicate_names_fail_before_any_worker_starts() {
    let error = App::new("duplicates")
        .config(config())
        .worker("same", |_| async { Ok(()) })
        .worker("same", |_| async { Ok(()) })
        .start()
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("unique"));
}

#[tokio::test]
async fn an_exhausted_startup_budget_cannot_succeed_without_workers() {
    let mut settings = config();
    settings.startup_timeout = Duration::from_nanos(1);
    let result = App::new("expired-startup").config(settings).start().await;
    assert!(
        failures(result.err().unwrap())
            .iter()
            .any(|failure| failure.kind == FailureKind::StartupTimeout)
    );
}
