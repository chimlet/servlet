//! Real server failure/recovery and pool lifetime across drain, cleanup, and rollback.
use super::support::{config, settings, start, stop};
use servlet::{
    App, FailureKind,
    ecosystem::tokio,
    sql::{PgPool, query, query_scalar},
    sync::oneshot,
    time::{Instant, sleep, timeout},
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn server_loss_withdraws_cached_readiness_and_recovers() {
    let (control, admin) = start(config(true)).await;
    let (running, pool) = start(config(false)).await;
    query("ALTER ROLE servlet_app NOLOGIN")
        .execute(&admin)
        .await
        .unwrap();
    query("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = 'servlet_app'")
        .execute(&admin)
        .await
        .unwrap();
    timeout(Duration::from_secs(2), async {
        while running.handle().is_ready() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(running.handle().phase(), servlet::Phase::Running);
    query("ALTER ROLE servlet_app LOGIN")
        .execute(&admin)
        .await
        .unwrap();
    timeout(Duration::from_secs(2), async {
        while !running.handle().is_ready() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        query_scalar::<_, i32>("SELECT 1")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    stop(running, pool).await;
    stop(control, admin).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn later_setup_failure_closes_previously_exposed_pool() {
    let (sender, receiver) = oneshot::channel();
    let error = App::<()>::new("partial-db")
        .config(settings())
        .setup(move |mut ctx| async move {
            let pool = ctx.postgres("first", config(false)).await?;
            sender.send(pool).unwrap();
            Err("second resource failed".into())
        })
        .start()
        .await
        .err()
        .unwrap();
    assert!(format!("{error}").contains("second resource failed"));
    assert!(receiver.await.unwrap().is_closed());
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn pool_remains_usable_through_worker_drain_and_application_cleanup() {
    let slot = Arc::new(Mutex::new(None::<PgPool>));
    let worker_slot = slot.clone();
    let cleanup_slot = slot.clone();
    let setup_slot = slot.clone();
    let (worker_done, worked) = oneshot::channel();
    let (cleanup_done, cleaned) = oneshot::channel();
    let running = App::new("drain-db")
        .config(settings())
        .setup(move |mut ctx| async move {
            *setup_slot.lock().unwrap() = Some(ctx.postgres("database", config(false)).await?);
            Ok(())
        })
        .worker("database-work", move |ctx| async move {
            let pool = worker_slot.lock().unwrap().clone().unwrap();
            ctx.ready();
            ctx.shutdown().cancelled().await;
            assert_eq!(
                query_scalar::<_, i32>("SELECT 9").fetch_one(&pool).await?,
                9
            );
            worker_done.send(()).unwrap();
            Ok(())
        })
        .cleanup("application", move || async move {
            let pool = cleanup_slot.lock().unwrap().clone().unwrap();
            assert_eq!(
                query_scalar::<_, i32>("SELECT 10").fetch_one(&pool).await?,
                10
            );
            cleanup_done.send(()).unwrap();
            Ok(())
        })
        .start()
        .await
        .unwrap();
    running.handle().shutdown();
    running.wait().await.unwrap();
    worked.await.unwrap();
    cleaned.await.unwrap();
    assert!(slot.lock().unwrap().as_ref().unwrap().is_closed());
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn checked_out_connection_reports_cleanup_timeout_without_renewing_budget() {
    let (running, pool) = start(config(false)).await;
    let held = pool.acquire().await.unwrap();
    let began = Instant::now();
    running.handle().shutdown();
    let error = running.wait().await.unwrap_err();
    assert!(began.elapsed() < Duration::from_secs(2));
    let servlet::Error::Lifecycle(failures) = error else {
        panic!("expected lifecycle failure")
    };
    assert!(
        failures
            .iter()
            .any(|failure| failure.component == "managed:database"
                && failure.kind == FailureKind::CleanupTimeout)
    );
    assert!(pool.is_closed());
    assert!(matches!(
        pool.acquire().await,
        Err(servlet::sql::Error::PoolClosed)
    ));
    drop(held);
    timeout(Duration::from_secs(1), pool.close()).await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn cancelling_setup_rolls_back_an_open_pool() {
    let (sender, receiver) = oneshot::channel();
    let startup = tokio::spawn(
        App::new("cancel-db")
            .config(settings())
            .setup(move |mut ctx| async move {
                let pool = ctx.postgres("database", config(false)).await?;
                sender.send(pool).unwrap();
                std::future::pending::<()>().await;
                Ok(())
            })
            .start(),
    );
    let pool = receiver.await.unwrap();
    startup.abort();
    assert!(startup.await.err().unwrap().is_cancelled());
    timeout(Duration::from_secs(2), async {
        while !pool.is_closed() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn shutdown_drains_a_request_already_executing_on_postgres() {
    use servlet::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
        web::State,
    };
    let (sender, receiver) = oneshot::channel();
    let mut settings = settings();
    settings.shutdown_timeout = Duration::from_secs(2);
    settings.cleanup_reserve = Duration::from_millis(500);
    let running = App::new("active-db-request")
        .config(settings)
        .get("/", |State(pool): State<PgPool>| async move {
            query("SELECT pg_sleep(0.2)").execute(&pool).await.unwrap();
            "database completed"
        })
        .setup(move |mut ctx| async move {
            let pool = ctx.postgres("database", config(false)).await?;
            sender.send(pool.clone()).unwrap();
            Ok(pool)
        })
        .start()
        .await
        .unwrap();
    let pool = receiver.await.unwrap();
    let address = running.local_addr().unwrap();
    let request = tokio::spawn(async move {
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = String::new();
        socket.read_to_string(&mut response).await.unwrap();
        response
    });
    timeout(Duration::from_secs(2), async {
        loop {
            let active: i64 = query_scalar("SELECT count(*) FROM pg_stat_activity WHERE usename = current_user AND query = 'SELECT pg_sleep(0.2)' AND state = 'active'")
                .fetch_one(&pool).await.unwrap();
            if active > 0 { break; }
            sleep(Duration::from_millis(2)).await;
        }
    }).await.unwrap();
    running.handle().shutdown();
    let response = timeout(Duration::from_secs(2), request)
        .await
        .unwrap()
        .unwrap();
    assert!(response.starts_with("HTTP/1.1 200"));
    assert!(response.contains("database completed"));
    running.wait().await.unwrap();
    assert!(pool.is_closed());
}
