//! Probes stay independent of application load and never execute checks inline.
use super::support::{config, failures, get};
use servlet::{
    App, Components, Role,
    ecosystem::tokio,
    health::CheckPolicy,
    sync::{Notify, oneshot},
    time::{sleep, timeout},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

#[tokio::test]
async fn about_reports_the_selected_worker_component_and_build() {
    let mut settings = config();
    settings.admin_bind = Some(settings.bind);
    let running = Components::new()
        .component("sync", move |_| {
            App::<()>::new("example")
                .config(settings)
                .build_info("2.4.0", Some("506f741a779896a769566613eb81486b25329d7a"))
                .capabilities(["worker", "queue-history"])
        })
        .select("sync", Role::Worker)
        .unwrap()
        .start()
        .await
        .unwrap();
    let handle = running.handle();
    assert!(running.local_addr().is_none());
    let response = get(handle.admin_addr().unwrap(), "/about").await;
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.starts_with("HTTP/1.1 200"));
    assert!(
        headers
            .lines()
            .any(|line| line == "content-type: application/json")
    );
    assert!(
        headers
            .lines()
            .any(|line| line == "cache-control: no-store")
    );
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(body).unwrap(),
        serde_json::json!({
            "name": "example",
            "role": "worker",
            "component": "sync",
            "capabilities": ["worker", "queue-history"],
            "version": "2.4.0",
            "git_sha": "506f741a779896a769566613eb81486b25329d7a",
            "servlet_version": env!("CARGO_PKG_VERSION"),
        }),
    );
    handle.shutdown();
    running.wait().await.unwrap();
}

#[tokio::test]
async fn about_omits_unknown_build_metadata_and_stays_on_the_admin_listener() {
    let mut settings = config();
    settings.admin_bind = Some(settings.bind);
    let running = App::new("example")
        .config(settings)
        .with_role(Role::Api)
        .capabilities(["api"])
        .capabilities(std::iter::empty::<&str>())
        .get("/", async || "hello")
        .start()
        .await
        .unwrap();
    let handle = running.handle();
    let response = get(handle.admin_addr().unwrap(), "/about").await;
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.starts_with("HTTP/1.1 200"));
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(body).unwrap(),
        serde_json::json!({
            "name": "example",
            "role": "api",
            "servlet_version": env!("CARGO_PKG_VERSION"),
        }),
    );
    assert!(
        get(running.local_addr().unwrap(), "/about")
            .await
            .starts_with("HTTP/1.1 404")
    );
    handle.shutdown();
    running.wait().await.unwrap();
}

#[tokio::test]
async fn readiness_is_cached_and_admin_survives_application_overload() {
    let healthy = Arc::new(AtomicBool::new(true));
    let check_health = healthy.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let check_attempts = attempts.clone();
    let hold = Arc::new(Notify::new());
    let handler_hold = hold.clone();
    let (started, start) = oneshot::channel();
    let started = Arc::new(std::sync::Mutex::new(Some(started)));
    let mut settings = config();
    settings.admin_bind = Some(settings.bind);
    settings.max_in_flight = 1;
    let running = App::new("health")
        .config(settings)
        .readiness(
            "database",
            CheckPolicy {
                interval: Duration::from_millis(20),
                timeout: Duration::from_millis(10),
            },
            move || {
                let healthy = check_health.clone();
                let attempts = check_attempts.clone();
                async move {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    if healthy.load(Ordering::SeqCst) {
                        Ok(())
                    } else {
                        Err("dependency unavailable".into())
                    }
                }
            },
        )
        .get("/hold", move || {
            let hold = handler_hold.clone();
            let started = started.lock().unwrap().take().unwrap();
            async move {
                started.send(()).unwrap();
                hold.notified().await;
                "done"
            }
        })
        .start()
        .await
        .unwrap();
    let handle = running.handle();
    let admin = handle.admin_addr().unwrap();
    let address = running.local_addr().unwrap();
    let request = tokio::spawn(async move { get(address, "/hold").await });
    start.await.unwrap();
    assert!(get(address, "/other").await.starts_with("HTTP/1.1 503"));
    assert!(get(admin, "/live").await.starts_with("HTTP/1.1 200"));
    assert!(get(admin, "/ready").await.starts_with("HTTP/1.1 200"));
    let metrics = get(admin, "/metrics").await;
    assert!(metrics.contains("servlet_exchanges_active 1"));
    assert!(metrics.contains("servlet_admission_rejections_total 1"));
    healthy.store(false, Ordering::SeqCst);
    timeout(Duration::from_secs(1), async {
        while handle.is_ready() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(get(admin, "/ready").await.starts_with("HTTP/1.1 503"));
    assert!(get(admin, "/live").await.starts_with("HTTP/1.1 200"));
    healthy.store(true, Ordering::SeqCst);
    timeout(Duration::from_secs(1), async {
        while !handle.is_ready() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(attempts.load(Ordering::SeqCst) >= 3);
    hold.notify_one();
    assert!(request.await.unwrap().contains("done"));
    handle.shutdown();
    assert!(!handle.is_ready());
    running.wait().await.unwrap();
}

#[tokio::test]
async fn timed_out_checks_never_overlap_and_failed_initial_check_rolls_back() {
    let active = Arc::new(AtomicUsize::new(0));
    let in_check = active.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let check_calls = calls.clone();
    let mut settings = config();
    settings.startup_timeout = Duration::from_millis(100);
    let (cleaned, cleanup) = oneshot::channel();
    let result = App::new("failed-check")
        .config(settings)
        .readiness(
            "stuck",
            CheckPolicy {
                interval: Duration::from_millis(5),
                timeout: Duration::from_millis(10),
            },
            move || {
                let active = in_check.clone();
                let calls = check_calls.clone();
                async move {
                    assert_eq!(active.fetch_add(1, Ordering::SeqCst), 0);
                    let _active = Active(active);
                    calls.fetch_add(1, Ordering::SeqCst);
                    std::future::pending().await
                }
            },
        )
        .cleanup("resource", move || async move {
            cleaned.send(()).unwrap();
            Ok(())
        })
        .start()
        .await;
    let errors = failures(result.err().unwrap());
    assert!(
        errors
            .iter()
            .any(|failure| failure.component == "readiness:stuck"
                && failure.kind == servlet::FailureKind::StartupTimeout)
    );
    cleanup.await.unwrap();
    assert_eq!(active.load(Ordering::SeqCst), 0);
    assert!(calls.load(Ordering::SeqCst) > 1);
}
struct Active(Arc<AtomicUsize>);
impl Drop for Active {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn probes_during_startup_are_live_but_not_ready_and_do_not_call_checks() {
    let reservation = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = reservation.local_addr().unwrap();
    drop(reservation);
    let mut settings = config();
    settings.admin_bind = Some(address);
    let (began, started) = oneshot::channel();
    let began = Arc::new(std::sync::Mutex::new(Some(began)));
    let release = Arc::new(Notify::new());
    let check_release = release.clone();
    let startup = tokio::spawn(
        App::new("starting")
            .config(settings)
            .readiness("initial", CheckPolicy::default(), move || {
                let began = began.lock().unwrap().take().unwrap();
                let release = check_release.clone();
                async move {
                    began.send(()).unwrap();
                    release.notified().await;
                    Ok(())
                }
            })
            .start(),
    );
    started.await.unwrap();
    assert!(get(address, "/about").await.starts_with("HTTP/1.1 200"));
    for _ in 0..10 {
        assert!(get(address, "/live").await.starts_with("HTTP/1.1 200"));
        assert!(get(address, "/ready").await.starts_with("HTTP/1.1 503"));
    }
    assert!(!startup.is_finished());
    release.notify_one();
    let running = startup.await.unwrap().unwrap();
    running.handle().shutdown();
    running.wait().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn application_requests_progress_under_sustained_admin_connection_pressure() {
    let mut settings = config();
    settings.admin_bind = Some(settings.bind);
    let running = App::new("admin-pressure")
        .config(settings)
        .get("/", || async { "progress" })
        .start()
        .await
        .unwrap();
    let admin = running.handle().admin_addr().unwrap();
    let address = running.local_addr().unwrap();
    let active = Arc::new(AtomicBool::new(true));
    let barrier = Arc::new(tokio::sync::Barrier::new(17));
    let mut clients = Vec::new();
    for _ in 0..16 {
        let active = active.clone();
        let barrier = barrier.clone();
        clients.push(tokio::spawn(async move {
            barrier.wait().await;
            while active.load(Ordering::SeqCst) {
                let _ = timeout(
                    Duration::from_millis(100),
                    tokio::net::TcpStream::connect(admin),
                )
                .await;
                tokio::task::yield_now().await;
            }
        }));
    }
    barrier.wait().await;
    let result = timeout(Duration::from_secs(3), async {
        for _ in 0..30 {
            assert!(get(address, "/").await.contains("progress"));
        }
    })
    .await;
    active.store(false, Ordering::SeqCst);
    for client in clients {
        client.await.unwrap();
    }
    result.unwrap();
    running.handle().shutdown();
    running.wait().await.unwrap();
}
