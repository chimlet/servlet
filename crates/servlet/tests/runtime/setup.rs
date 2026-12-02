//! Typed state, cleanup ordering, and dependency availability across drain.

use super::support::{config, get};
use servlet::{
    App,
    ecosystem::tokio,
    sync::{Notify, oneshot},
    web::State,
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

#[tokio::test]
async fn setup_is_deferred_and_typed_state_survives_application_cleanup() {
    let live = Arc::new(AtomicBool::new(false));
    let state = live.clone();
    let cleanup_state = live.clone();
    let order = Arc::new(Mutex::new(Vec::new()));
    let setup_order = order.clone();
    let app_order = order.clone();
    let app = App::new("typed-setup")
        .config(config())
        .get("/", |State(live): State<Arc<AtomicBool>>| async move {
            assert!(live.load(Ordering::SeqCst));
            "managed state"
        })
        .cleanup("application", move || async move {
            tokio::task::yield_now().await;
            assert!(cleanup_state.load(Ordering::SeqCst));
            app_order.lock().unwrap().push("application");
            Ok(())
        })
        .setup(move |mut ctx| async move {
            state.store(true, Ordering::SeqCst);
            let resource = state.clone();
            let first = setup_order.clone();
            ctx.cleanup("first", move || async move {
                resource.store(false, Ordering::SeqCst);
                first.lock().unwrap().push("first");
                Ok(())
            })?;
            ctx.cleanup("second", move || async move {
                setup_order.lock().unwrap().push("second");
                Ok(())
            })?;
            Ok(state)
        })
        .get("/later", || async { "stateless route" });
    assert!(!live.load(Ordering::SeqCst));
    let running = app.start().await.unwrap();
    assert!(
        get(running.local_addr().unwrap(), "/")
            .await
            .ends_with("managed state")
    );
    assert!(
        get(running.local_addr().unwrap(), "/later")
            .await
            .ends_with("stateless route")
    );
    running.handle().shutdown();
    running.wait().await.unwrap();
    assert!(!live.load(Ordering::SeqCst));
    assert_eq!(*order.lock().unwrap(), ["application", "second", "first"]);
}

#[derive(Clone)]
struct Resource {
    live: Arc<AtomicBool>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[tokio::test]
async fn managed_dependencies_remain_usable_until_accepted_work_finishes() {
    let state = Resource {
        live: Arc::new(AtomicBool::new(true)),
        entered: Arc::new(Notify::new()),
        release: Arc::new(Notify::new()),
    };
    let initialize = state.clone();
    let running = App::new("draining-setup")
        .config(config())
        .get("/", |State(state): State<Resource>| async move {
            state.entered.notify_one();
            state.release.notified().await;
            assert!(state.live.load(Ordering::SeqCst));
            "dependency stayed open"
        })
        .setup(move |mut ctx| async move {
            let live = initialize.live.clone();
            ctx.cleanup("dependency", move || async move {
                live.store(false, Ordering::SeqCst);
                Ok(())
            })?;
            Ok(initialize)
        })
        .start()
        .await
        .unwrap();
    let address = running.local_addr().unwrap();
    let request = tokio::spawn(async move { get(address, "/").await });
    state.entered.notified().await;
    running.handle().shutdown();
    assert!(state.live.load(Ordering::SeqCst));
    state.release.notify_one();
    assert!(request.await.unwrap().ends_with("dependency stayed open"));
    running.wait().await.unwrap();
    assert!(!state.live.load(Ordering::SeqCst));
}

#[tokio::test]
async fn setup_cannot_register_resources_after_initialization() {
    let (send, receive) = oneshot::channel();
    let running = App::new("sealed")
        .config(config())
        .setup(|ctx| async move {
            let _ = send.send(ctx);
            Ok(())
        })
        .start()
        .await
        .unwrap();
    let mut context = receive.await.unwrap();
    assert!(context.cleanup("late", || async { Ok(()) }).is_err());
    running.handle().shutdown();
    running.wait().await.unwrap();
}

#[tokio::test]
async fn invalid_configuration_and_duplicate_setup_do_not_run_factories() {
    for duplicate in [false, true] {
        let app = App::<()>::new("invalid-setup")
            .config(config())
            .setup(|_| async {
                panic!("invalid startup must never initialize");
            });
        let app = if duplicate {
            app.setup(|_| async { Ok(()) })
        } else {
            app.configure(|config| config.max_in_flight = 0)
        };
        assert!(app.start().await.is_err());
    }
}
