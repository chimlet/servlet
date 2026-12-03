//! A selected component owns startup, with independent application and admin listeners.

use super::support::{config, get};
use servlet::{App, Components, Role, ecosystem::tokio, sync::oneshot, web::State};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

#[tokio::test]
async fn selected_component_starts_only_the_requested_role() {
    for (role, has_api, has_workers) in [
        (Role::All, true, true),
        (Role::Api, true, false),
        (Role::Worker, false, true),
    ] {
        let mut settings = config();
        settings.admin_bind = Some(settings.bind);
        let worker_started = Arc::new(AtomicBool::new(false));
        let started = worker_started.clone();
        let resource_closed = Arc::new(AtomicBool::new(false));
        let closed = resource_closed.clone();
        let app = Components::new()
            .component("mcp", |_| {
                panic!("an unselected component must not be assembled")
            })
            .component("sync", move |selected_role| {
                assert_eq!(selected_role, role);
                App::new("component-test")
                    .config(settings)
                    .get(
                        "/application",
                        |State(message): State<&'static str>| async move { message },
                    )
                    .worker("replicate", |ctx| async move {
                        started.store(true, Ordering::SeqCst);
                        ctx.ready();
                        ctx.shutdown().cancelled().await;
                        Ok(())
                    })
                    .setup(move |mut ctx| async move {
                        assert_eq!(ctx.component_name(), Some("sync"));
                        assert_eq!(ctx.role(), role);
                        ctx.cleanup("selected-resource", move || async move {
                            closed.store(true, Ordering::SeqCst);
                            Ok(())
                        })?;
                        Ok("selected component")
                    })
            })
            .select("sync", role)
            .unwrap();

        let running = app.start().await.unwrap();
        let handle = running.handle();
        let admin = handle.admin_addr().unwrap();
        assert!(handle.is_ready());
        assert_eq!(worker_started.load(Ordering::SeqCst), has_workers);
        assert_eq!(running.local_addr().is_some(), has_api);
        if let Some(address) = running.local_addr() {
            assert_ne!(address, admin);
            assert!(
                get(address, "/application")
                    .await
                    .ends_with("selected component")
            );
        }
        assert!(get(admin, "/live").await.starts_with("HTTP/1.1 200"));
        assert!(get(admin, "/ready").await.starts_with("HTTP/1.1 200"));
        assert!(
            get(admin, "/metrics")
                .await
                .contains("servlet_exchanges_active")
        );
        assert!(get(admin, "/application").await.starts_with("HTTP/1.1 404"));

        handle.shutdown();
        running.wait().await.unwrap();
        assert!(resource_closed.load(Ordering::SeqCst));
    }
}

#[tokio::test]
async fn direct_worker_role_serves_admin_probes_on_the_inactive_application_port() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);

    let mut settings = config();
    settings.bind = address;
    settings.admin_bind = Some(address);
    let (worker_started, started) = oneshot::channel();
    let (allow_ready, ready) = oneshot::channel();
    let starting = tokio::spawn(
        App::new("standalone-worker")
            .config(settings)
            .with_role(Role::Worker)
            .get("/application", async || "inactive")
            .setup(|ctx| async move {
                assert_eq!(ctx.role(), Role::Worker);
                assert_eq!(ctx.component_name(), None);
                Ok(())
            })
            .worker("gated", |ctx| async move {
                worker_started.send(()).unwrap();
                ready.await.unwrap();
                ctx.ready();
                ctx.shutdown().cancelled().await;
                Ok(())
            })
            .start(),
    );

    started.await.unwrap();
    assert!(get(address, "/live").await.starts_with("HTTP/1.1 200"));
    assert!(get(address, "/ready").await.starts_with("HTTP/1.1 503"));
    allow_ready.send(()).unwrap();
    let running = starting.await.unwrap().unwrap();
    let handle = running.handle();
    assert_eq!(running.local_addr(), None);
    assert_eq!(handle.admin_addr(), Some(address));
    assert!(get(address, "/ready").await.starts_with("HTTP/1.1 200"));
    handle.shutdown();
    running.wait().await.unwrap();
}

#[test]
fn invalid_component_selections_do_not_call_factories() {
    let factory = |_| -> App { panic!("invalid selection must never assemble a component") };

    assert!(
        Components::new()
            .component("api", factory)
            .select("missing", Role::All)
            .is_err()
    );
    assert!(
        Components::new()
            .component("api", factory)
            .component("api", factory)
            .select("api", Role::All)
            .is_err()
    );
    assert!(
        Components::new()
            .component(" ", factory)
            .component("api", factory)
            .select("api", Role::All)
            .is_err()
    );
}
