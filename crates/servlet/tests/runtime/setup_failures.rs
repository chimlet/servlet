//! Partial initialization, setup cancellation, panic, and shared budget failures.

use super::support::{OnDrop, config, failures};
use servlet::{
    App, FailureKind,
    ecosystem::tokio,
    sync::oneshot,
    time::{Instant, sleep, timeout},
};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

#[tokio::test]
async fn partial_setup_failure_rolls_back_in_reverse_order_and_retains_errors() {
    let order = Arc::new(Mutex::new(Vec::new()));
    let managed_order = order.clone();
    let app_order = order.clone();
    let error = App::<()>::new("partial")
        .config(config())
        .cleanup("application", move || async move {
            app_order.lock().unwrap().push("application");
            Ok(())
        })
        .setup(move |mut ctx| async move {
            let first = managed_order.clone();
            ctx.cleanup("first", move || async move {
                first.lock().unwrap().push("first");
                Ok(())
            })?;
            ctx.cleanup("second", move || async move {
                managed_order.lock().unwrap().push("second");
                Err(std::io::Error::other("close failed").into())
            })?;
            Err(std::io::Error::other("next resource failed").into())
        })
        .start()
        .await
        .err()
        .unwrap();
    assert_eq!(*order.lock().unwrap(), ["application", "second", "first"]);
    let observed = failures(error);
    assert_eq!(observed.len(), 2);
    assert!(
        observed.iter().any(|f| f.component == "setup"
            && f.kind == FailureKind::Error("next resource failed".into()))
    );
    assert!(
        observed.iter().any(|f| f.component == "managed:second"
            && f.kind == FailureKind::Error("close failed".into()))
    );
}

#[tokio::test]
async fn setup_factory_and_future_panics_preserve_registered_cleanup() {
    for factory_panic in [false, true] {
        let closed = Arc::new(AtomicBool::new(false));
        let observe = closed.clone();
        let error = App::<()>::new("panicking-setup")
            .config(config())
            .setup(move |mut ctx| {
                ctx.cleanup("resource", move || async move {
                    observe.store(true, Ordering::SeqCst);
                    Ok(())
                })
                .unwrap();
                assert!(!factory_panic, "factory panic");
                async {
                    panic!("future panic");
                }
            })
            .start()
            .await
            .err()
            .unwrap();
        assert!(closed.load(Ordering::SeqCst));
        assert!(
            failures(error)
                .iter()
                .any(|f| f.component == "setup" && f.kind == FailureKind::Panicked)
        );
    }
}

#[tokio::test]
async fn cancelling_start_drops_setup_before_closing_registered_resources() {
    let (started, beginning) = oneshot::channel();
    let (closed, closure) = oneshot::channel();
    let dropped = Arc::new(AtomicBool::new(false));
    let guard = OnDrop(dropped.clone());
    let startup = tokio::spawn(
        App::new("cancelled-setup")
            .config(config())
            .setup(move |mut ctx| async move {
                let _guard = guard;
                ctx.cleanup("resource", move || async move {
                    assert!(dropped.load(Ordering::SeqCst));
                    let _ = closed.send(());
                    Ok(())
                })?;
                let _ = started.send(());
                std::future::pending::<()>().await;
                Ok(())
            })
            .start(),
    );
    beginning.await.unwrap();
    startup.abort();
    assert!(startup.await.err().unwrap().is_cancelled());
    timeout(Duration::from_secs(1), closure)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn setup_timeout_reports_its_identity_and_runs_cleanup() {
    let began = Instant::now();
    let closed = Arc::new(AtomicBool::new(false));
    let observe = closed.clone();
    let error = App::new("setup-timeout")
        .config(config())
        .setup(move |mut ctx| async move {
            assert_eq!(ctx.deadline(), began + config().startup_timeout);
            ctx.cleanup("resource", move || async move {
                observe.store(true, Ordering::SeqCst);
                Ok(())
            })?;
            std::future::pending::<()>().await;
            Ok(())
        })
        .start()
        .await
        .err()
        .unwrap();
    assert_eq!(Instant::now() - began, config().startup_timeout);
    assert!(closed.load(Ordering::SeqCst));
    assert!(
        failures(error)
            .iter()
            .any(|f| f.component == "setup" && f.kind == FailureKind::StartupTimeout)
    );
}

#[tokio::test(start_paused = true)]
async fn setup_does_not_renew_the_worker_startup_budget() {
    let began = Instant::now();
    let error = App::new("shared-startup-budget")
        .config(config())
        .setup(|_| async {
            sleep(Duration::from_millis(1500)).await;
            Ok(())
        })
        .worker("waiting", |ctx| async move {
            ctx.shutdown().cancelled().await;
            Ok(())
        })
        .start()
        .await
        .err()
        .unwrap();
    assert_eq!(Instant::now() - began, config().startup_timeout);
    assert!(
        failures(error)
            .iter()
            .any(|f| f.component == "waiting" && f.kind == FailureKind::StartupTimeout)
    );
}

#[tokio::test(start_paused = true)]
async fn managed_cleanup_uses_only_the_remaining_shutdown_budget() {
    let running = App::new("shared-cleanup-budget")
        .config(config())
        .cleanup("application", || async {
            sleep(Duration::from_millis(350)).await;
            Ok(())
        })
        .setup(|mut ctx| async move {
            ctx.cleanup("skipped", || async {
                panic!("expired cleanup must not run");
            })?;
            ctx.cleanup("waiting", || async {
                sleep(Duration::from_millis(100)).await;
                Ok(())
            })?;
            Ok(())
        })
        .start()
        .await
        .unwrap();
    let began = Instant::now();
    running.handle().shutdown();
    let observed = failures(running.wait().await.unwrap_err());
    assert_eq!(Instant::now() - began, config().shutdown_timeout);
    for component in ["managed:waiting", "managed:skipped"] {
        assert!(
            observed
                .iter()
                .any(|f| f.component == component && f.kind == FailureKind::CleanupTimeout)
        );
    }
}

#[tokio::test]
async fn http_wrapper_startup_failure_rolls_back_before_workers_start() {
    for panic_wrapper in [false, true] {
        let closed = Arc::new(AtomicBool::new(false));
        let observe = closed.clone();
        let error = App::<()>::new("failing-http-wrapper")
            .config(config())
            .get("/", async || "application")
            .worker("worker", |_| async {
                panic!("worker started during failed startup")
            })
            .setup(move |mut ctx| async move {
                ctx.cleanup("resource", move || async move {
                    observe.store(true, Ordering::SeqCst);
                    Ok(())
                })?;
                Ok(())
            })
            .wrap_http(move |_| {
                assert!(!panic_wrapper, "wrapper panicked");
                Err(std::io::Error::other("wrapper failed").into())
            })
            .start()
            .await
            .err()
            .unwrap();
        assert!(closed.load(Ordering::SeqCst));
        let observed = failures(error);
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].component, "http wrapper");
        assert_eq!(
            observed[0].kind,
            if panic_wrapper {
                FailureKind::Panicked
            } else {
                FailureKind::Error("wrapper failed".into())
            }
        );
    }
}
