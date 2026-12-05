//! Worker listener suppression and rollback share the configured role and budgets.

use super::support::{config, failures, get};
use servlet::{
    App, AppConfig, FailureKind, Role,
    ecosystem::tokio,
    net::TcpListener,
    sync::oneshot,
    time::{Instant, timeout},
};
use std::time::Duration;

async fn worker_config_with_shared_port() -> AppConfig {
    let reservation = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = reservation.local_addr().unwrap().to_string();
    AppConfig::from_env_pairs_for_role(
        [
            ("SERVLET_BIND", address.as_str()),
            ("SERVLET_ADMIN_BIND", address.as_str()),
            ("SERVLET_STARTUP_TIMEOUT", "2s"),
            ("SERVLET_SHUTDOWN_TIMEOUT", "400ms"),
            ("SERVLET_CLEANUP_RESERVE", "200ms"),
        ],
        Role::Worker,
    )
    .unwrap()
}

#[tokio::test]
async fn worker_starts_while_application_address_is_occupied() {
    let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let application_address = occupied.local_addr().unwrap();
    let mut settings = config();
    settings.admin_bind = Some(settings.bind);
    settings.bind = application_address;
    let running = App::new("worker-with-occupied-api")
        .config(settings)
        .with_role(Role::Worker)
        .get("/application", async || "application")
        .wrap_http(|_| panic!("worker role has no application listener"))
        .worker("background", |ctx| async move {
            ctx.ready();
            ctx.shutdown().cancelled().await;
            Ok(())
        })
        .start()
        .await
        .unwrap();

    let handle = running.handle();
    let admin = handle.admin_addr().unwrap();
    assert_eq!(running.local_addr(), None);
    assert_ne!(admin, application_address);
    assert!(get(admin, "/ready").await.starts_with("HTTP/1.1 200"));
    // The occupied socket must stay open through startup.
    assert_eq!(occupied.local_addr().unwrap(), application_address);
    handle.shutdown();
    running.wait().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn worker_setup_failure_awaits_cleanup_and_releases_shared_port() {
    let settings = worker_config_with_shared_port().await;
    let admin = settings.admin_bind.unwrap();
    let (cleaning, cleanup_started) = oneshot::channel();
    let (finish, finish_cleanup) = oneshot::channel();
    let startup = tokio::spawn(
        App::<()>::new("worker-setup-rollback")
            .config(settings)
            .with_role(Role::Worker)
            .get("/application", async || "application")
            .setup(move |mut ctx| async move {
                let bind_error = TcpListener::bind(admin).await.unwrap_err();
                assert_eq!(bind_error.kind(), std::io::ErrorKind::AddrInUse);
                ctx.cleanup("partially-initialized", move || async move {
                    cleaning.send(()).unwrap();
                    finish_cleanup.await.unwrap();
                    Ok(())
                })?;
                Err(std::io::Error::other("worker setup failed").into())
            })
            .start(),
    );

    timeout(Duration::from_secs(1), cleanup_started)
        .await
        .expect("managed cleanup did not start")
        .unwrap();
    assert!(!startup.is_finished());
    finish.send(()).unwrap();

    let error = startup.await.unwrap().err().unwrap();
    let observed = failures(error);
    assert_eq!(observed.len(), 1);
    assert_eq!(observed[0].component, "setup");
    assert_eq!(
        observed[0].kind,
        FailureKind::Error("worker setup failed".into())
    );
    let rebound = TcpListener::bind(admin)
        .await
        .expect("startup rollback must release the admin listener");
    assert_eq!(rebound.local_addr().unwrap(), admin);
}

#[tokio::test(start_paused = true)]
async fn worker_with_shared_port_honors_its_custom_shutdown_budget() {
    let mut settings = worker_config_with_shared_port().await;
    let budget = Duration::from_millis(240);
    settings.shutdown_timeout = budget;
    settings.cleanup_reserve = Duration::from_millis(120);
    let running = App::new("worker-shutdown-budget")
        .config(settings)
        .with_role(Role::Worker)
        .get("/application", async || "application")
        .setup(|mut ctx| async move {
            ctx.cleanup("stuck-resource", std::future::pending)?;
            Ok(())
        })
        .worker("background", |ctx| async move {
            ctx.ready();
            ctx.shutdown().cancelled().await;
            Ok(())
        })
        .start()
        .await
        .unwrap();

    let began = Instant::now();
    running.handle().shutdown();
    let observed = failures(running.wait().await.unwrap_err());
    assert_eq!(began.elapsed(), budget);
    assert!(observed.iter().any(|failure| {
        failure.kind == FailureKind::CleanupTimeout && failure.component == "managed:stuck-resource"
    }));
}
