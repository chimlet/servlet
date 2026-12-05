//! Drain is distinct from cancellation, and cleanup shares one final deadline.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Waker},
    time::Duration,
};

use servlet::{
    App, FailureKind,
    ecosystem::tokio,
    sync::oneshot,
    task::{PollPolicy, PollShutdown},
    time::{Instant, timeout},
};

use super::support::{OnDrop, config, failures};

#[tokio::test]
async fn shutdown_notifies_but_does_not_abort_accepted_worker_work() {
    let (notified, notification) = oneshot::channel();
    let (finish, finishing) = oneshot::channel();
    let running = App::new("drain")
        .config(config())
        .worker("in-flight", |ctx| async move {
            ctx.ready();
            ctx.shutdown().cancelled().await;
            notified.send(()).unwrap();
            finishing.await.unwrap();
            Ok(())
        })
        .start()
        .await
        .unwrap();
    let handle = running.handle();
    handle.shutdown();
    handle.shutdown();
    assert!(!handle.is_ready());
    let completion = tokio::spawn(running.wait());
    notification.await.unwrap();
    assert!(!completion.is_finished());
    finish.send(()).unwrap();
    completion.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn stuck_work_is_cancelled_and_observed_before_cleanup() {
    let dropped = Arc::new(AtomicBool::new(false));
    let owned = dropped.clone();
    let observed = dropped.clone();
    let running = App::new("stuck")
        .config(config())
        .worker("stuck-worker", |ctx| async move {
            let _guard = OnDrop(owned);
            ctx.ready();
            std::future::pending().await
        })
        .cleanup("verify-cancellation", move || async move {
            assert!(observed.load(Ordering::SeqCst));
            Ok(())
        })
        .start()
        .await
        .unwrap();
    running.handle().shutdown();
    let failures = failures(running.wait().await.unwrap_err());
    assert!(
        failures
            .iter()
            .any(|failure| failure.component == "stuck-worker"
                && failure.kind == FailureKind::DrainTimeout)
    );
    assert!(
        !failures
            .iter()
            .any(|failure| failure.kind == FailureKind::CancellationIncomplete)
    );
    assert!(dropped.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn finish_attempt_is_aborted_at_the_drain_deadline_before_cleanup() {
    let (entered, attempt) = oneshot::channel();
    let (cleaned, cleanup) = oneshot::channel();
    let dropped = Arc::new(AtomicBool::new(false));
    let attempt_dropped = dropped.clone();
    let settings = config();
    let drain_budget = settings.shutdown_timeout - settings.cleanup_reserve;
    let running = App::new("poll-drain")
        .config(settings)
        .worker("poller", |ctx| async move {
            let mut entered = Some(entered);
            ctx.poll(
                PollPolicy {
                    idle_interval: Duration::from_secs(1),
                    shutdown: PollShutdown::FinishAttempt,
                },
                None,
                || {
                    let entered = entered.take().expect("attempt must not restart");
                    let dropped = attempt_dropped.clone();
                    async move {
                        let _guard = OnDrop(dropped);
                        entered.send(()).unwrap();
                        std::future::pending().await
                    }
                },
            )
            .await
        })
        .cleanup("resource", move || async move {
            assert!(dropped.load(Ordering::SeqCst));
            cleaned.send(Instant::now()).unwrap();
            Ok(())
        })
        .start()
        .await
        .unwrap();

    timeout(Duration::from_secs(1), attempt)
        .await
        .unwrap()
        .unwrap();
    let requested = Instant::now();
    running.handle().shutdown();
    let result = timeout(Duration::from_secs(1), running.wait())
        .await
        .unwrap();
    let failures = failures(result.unwrap_err());
    let [failure] = failures.as_slice() else {
        panic!("expected one drain timeout, got {failures:?}");
    };
    assert_eq!(failure.component, "poller");
    assert_eq!(failure.kind, FailureKind::DrainTimeout);
    assert_eq!(
        cleanup.await.unwrap().duration_since(requested),
        drain_budget
    );
}

#[tokio::test]
async fn cleanup_runs_in_reverse_order_and_continues_after_error_and_panic() {
    let order = Arc::new(Mutex::new(Vec::new()));
    let mut app = App::new("cleanup").config(config());
    for name in ["first", "error", "panic"] {
        let order = order.clone();
        app = app.cleanup(name, move || async move {
            order.lock().unwrap().push(name);
            if name == "panic" {
                panic!("cleanup panic");
            }
            if name == "error" {
                return Err(std::io::Error::other("cleanup error").into());
            }
            Ok(())
        });
    }
    let running = app.start().await.unwrap();
    running.handle().shutdown();
    let failures = failures(running.wait().await.unwrap_err());
    assert_eq!(*order.lock().unwrap(), ["panic", "error", "first"]);
    assert_eq!(failures.len(), 2);
}

#[tokio::test(start_paused = true)]
async fn cleanup_timeout_does_not_refresh_the_shutdown_budget() {
    let started = servlet::time::Instant::now();
    let running = App::new("cleanup-budget")
        .config(config())
        .cleanup("skipped", || async { Ok(()) })
        .cleanup("stuck", std::future::pending)
        .start()
        .await
        .unwrap();
    running.handle().shutdown();
    let failures = failures(running.wait().await.unwrap_err());
    assert_eq!(started.elapsed(), config().shutdown_timeout);
    assert!(
        failures
            .iter()
            .any(|failure| failure.component == "stuck"
                && failure.kind == FailureKind::CleanupTimeout)
    );
    assert!(failures.iter().any(
        |failure| failure.component == "skipped" && failure.kind == FailureKind::CleanupTimeout
    ));
}

#[tokio::test]
async fn dropping_running_requests_shutdown_and_cleanup() {
    let (cleaned, cleanup) = oneshot::channel();
    let running = App::new("drop")
        .config(config())
        .cleanup("resource", || async move {
            cleaned.send(()).unwrap();
            Ok(())
        })
        .start()
        .await
        .unwrap();
    let handle = running.handle();
    drop(running);
    timeout(Duration::from_secs(2), handle.stopped())
        .await
        .unwrap();
    cleanup.await.unwrap();
}

#[tokio::test]
async fn cancelling_wait_requests_shutdown_and_cleanup() {
    let (cleaned, cleanup) = oneshot::channel();
    let running = App::new("wait-cancel")
        .config(config())
        .cleanup("resource", || async move {
            cleaned.send(()).unwrap();
            Ok(())
        })
        .start()
        .await
        .unwrap();
    let handle = running.handle();
    let mut wait = Box::pin(running.wait());
    let mut context = Context::from_waker(Waker::noop());
    assert!(wait.as_mut().poll(&mut context).is_pending());
    drop(wait);
    timeout(Duration::from_secs(2), handle.stopped())
        .await
        .unwrap();
    cleanup.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn drain_and_cleanup_use_one_absolute_budget() {
    let running = App::new("shared-budget")
        .config(config())
        .worker("drain", |ctx| async move {
            ctx.ready();
            ctx.shutdown().cancelled().await;
            tokio::time::sleep(Duration::from_millis(150)).await;
            Ok(())
        })
        .cleanup("stuck", std::future::pending)
        .start()
        .await
        .unwrap();
    let started = tokio::time::Instant::now();
    running.handle().shutdown();
    assert!(running.wait().await.is_err());
    assert_eq!(started.elapsed(), config().shutdown_timeout);
}
