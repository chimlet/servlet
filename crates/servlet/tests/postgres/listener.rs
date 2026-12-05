//! Real subscriptions report connection gaps and resume without replaying notifications.

use super::support::{config, settings, start, stop};
use servlet::{
    App, Running,
    ecosystem::tokio,
    metrics::Registry,
    net::{TcpListener, TcpStream},
    sql::{PgConfig, PgLimits, PgListenEvent, PgNotifications, PgPool, PgTls, query, query_scalar},
    sync::oneshot,
    time::timeout,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

#[path = "listener_proxy.rs"]
mod proxy;

const LISTENER: &str = "servlet-listener-fixture";
const CHANNEL: &str = "servlet-change-\"fixture";

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn listener_reports_a_gap_and_resubscribes_without_replay() {
    let listener_config = config(false).with_application_name(LISTENER).unwrap();
    let (runtime, listener, metrics) =
        listener_app(listener_config, Duration::from_millis(10)).await;
    let (publisher_runtime, publisher) = start(config(false)).await;
    let (control_runtime, control) = start(config(true)).await;

    assert!(
        listener_processes(&control).await.is_empty(),
        "setup must not connect"
    );
    assert!(
        metrics
            .encode()
            .unwrap()
            .contains(r#"servlet_sql_pool_connections{pool="changes"} 0"#)
    );
    publish(&publisher, "before-listen").await;
    assert!(matches!(next(&listener).await, PgListenEvent::Connected));
    let output = metrics.encode().unwrap();
    assert!(output.contains(r#"servlet_sql_pool_connections{pool="changes"} 1"#));
    assert!(output.contains(r#"servlet_sql_pool_idle_connections{pool="changes"} 0"#));
    assert!(output.contains(r#"servlet_sql_pool_in_use_connections{pool="changes"} 1"#));
    let processes = listener_processes(&control).await;
    assert_eq!(processes.len(), 1);
    let (initial_pid, tls) = processes[0];
    assert!(
        tls,
        "the dedicated subscription must honor the explicit TLS config"
    );

    publish(&publisher, "private-first-change").await;
    let first = next(&listener).await;
    assert!(!format!("{first:?}").contains("private-first-change"));
    let PgListenEvent::Notification(first) = first else {
        panic!("first notification was not delivered");
    };
    assert_eq!(first.channel(), CHANNEL);
    assert_eq!(first.payload(), "private-first-change");
    assert!(first.process_id() > 0);
    assert_eq!(format!("{first:?}"), "PgNotification { .. }");

    let terminated: bool = query_scalar("SELECT pg_terminate_backend($1)")
        .bind(initial_pid)
        .fetch_one(&control)
        .await
        .unwrap();
    assert!(terminated);
    assert!(matches!(next(&listener).await, PgListenEvent::Gap));
    publish(&publisher, "during-gap").await;

    assert!(matches!(next(&listener).await, PgListenEvent::Reconnected));
    let processes = listener_processes(&control).await;
    assert_eq!(processes.len(), 1);
    assert_ne!(processes[0].0, initial_pid);
    assert!(processes[0].1, "replacement subscription must retain TLS");
    publish(&publisher, "after-reconnect").await;
    let PgListenEvent::Notification(notification) = next(&listener).await else {
        panic!("notification was not delivered after resubscribing");
    };
    assert_eq!(notification.payload(), "after-reconnect");

    assert!(
        timeout(Duration::from_millis(20), listener.next())
            .await
            .is_err()
    );
    assert!(matches!(next(&listener).await, PgListenEvent::Gap));
    assert!(matches!(next(&listener).await, PgListenEvent::Reconnected));

    let consumer = listener.clone();
    let waiting = tokio::spawn(async move { consumer.next().await });
    runtime.handle().shutdown();
    assert!(
        timeout(Duration::from_secs(1), waiting)
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    runtime.wait().await.unwrap();
    assert!(listener.next().await.is_none());
    assert!(listener_processes(&control).await.is_empty());
    assert!(
        metrics
            .encode()
            .unwrap()
            .contains(r#"servlet_sql_pool_connections{pool="changes"} 0"#)
    );

    stop(publisher_runtime, publisher).await;
    stop(control_runtime, control).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn an_unavailable_database_does_not_block_startup_or_shutdown_during_retry() {
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("postgres://test@{}/test", socket.local_addr().unwrap());
    let config = PgConfig::new(&url, LISTENER)
        .unwrap()
        .with_tls(PgTls::PlaintextLoopback)
        .unwrap()
        .with_limits(PgLimits {
            acquire_timeout: Duration::from_millis(60),
            ..PgLimits::default()
        })
        .unwrap();
    let (runtime, listener, _) = listener_app(config, Duration::from_secs(60)).await;
    assert!(matches!(
        next(&listener).await,
        PgListenEvent::ConnectionFailed
    ));

    let waiting = tokio::spawn(async move { listener.next().await });
    runtime.handle().shutdown();
    assert!(
        timeout(Duration::from_secs(1), waiting)
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    runtime.wait().await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn a_stalled_subscription_is_discarded_on_timeout_and_cancellation() {
    for cancel in [false, true] {
        let upstream = url::Url::parse(&std::env::var("SERVLET_TEST_PG_URL").unwrap()).unwrap();
        let destination = (upstream.host_str().unwrap(), upstream.port().unwrap());
        let destination = format!("{}:{}", destination.0, destination.1)
            .parse()
            .unwrap();
        let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut target = upstream;
        target
            .set_port(Some(proxy.local_addr().unwrap().port()))
            .unwrap();
        let settings = PgConfig::new(target.as_str(), "stalled-listener")
            .unwrap()
            .with_tls(PgTls::PlaintextLoopback)
            .unwrap()
            .with_limits(PgLimits {
                acquire_timeout: Duration::from_secs(1),
                ..PgLimits::default()
            })
            .unwrap();
        let (runtime, listener, _) = listener_app(settings, Duration::from_millis(10)).await;
        let (listening, listen_sent) = oneshot::channel();
        let (old_closed, old_eof) = oneshot::channel();
        let (new_closed, new_eof) = oneshot::channel();
        let park_new = Arc::new(AtomicBool::new(false));
        let control = park_new.clone();
        let mut connections = tokio::task::JoinSet::new();
        connections.spawn(async move {
            let (old, _) = proxy.accept().await.unwrap();
            let old_parked = Arc::new(AtomicBool::new(false));
            let mut stalled = tokio::task::JoinSet::new();
            stalled.spawn(proxy::relay(
                old,
                destination,
                old_parked,
                Some(listening),
                old_closed,
            ));
            let (fresh, _) = proxy.accept().await.unwrap();
            proxy::relay(fresh, destination, control, None, new_closed)
                .await
                .unwrap();
        });

        let consumer = listener.clone();
        let subscribing = tokio::spawn(async move { consumer.next().await });
        timeout(Duration::from_secs(3), listen_sent)
            .await
            .unwrap()
            .unwrap();
        if cancel {
            subscribing.abort();
            assert!(subscribing.await.unwrap_err().is_cancelled());
        } else {
            assert!(matches!(
                subscribing.await.unwrap(),
                Some(PgListenEvent::ConnectionFailed)
            ));
        }

        assert!(matches!(next(&listener).await, PgListenEvent::Connected));
        timeout(Duration::from_secs(1), old_eof)
            .await
            .unwrap()
            .unwrap();

        // Keep the replacement peer open, but withhold any cleanup response.
        park_new.store(true, Ordering::Release);
        runtime.handle().shutdown();
        runtime.wait().await.unwrap();
        timeout(Duration::from_secs(1), new_eof)
            .await
            .unwrap()
            .unwrap();
        assert!(listener.next().await.is_none());
        connections.shutdown().await;
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn listener_requires_a_trusted_root_and_matching_hostname() {
    let wrong_root = std::fs::read(std::env::var("SERVLET_TEST_PG_WRONG_ROOT").unwrap()).unwrap();
    let untrusted = config(false)
        .with_tls(PgTls::VerifyFullWithRoot(wrong_root))
        .unwrap();
    let (runtime, listener, _) = listener_app(untrusted, Duration::from_millis(10)).await;
    assert!(matches!(
        next(&listener).await,
        PgListenEvent::ConnectionFailed
    ));
    runtime.handle().shutdown();
    runtime.wait().await.unwrap();

    // The fixture certificate covers localhost and 127.0.0.1. This relay leads
    // to the same server but requires it to prove a different IP identity.
    let proxy = TcpListener::bind("[::1]:0").await.unwrap();
    let upstream = url::Url::parse(&std::env::var("SERVLET_TEST_PG_URL").unwrap()).unwrap();
    let database = (
        upstream.host_str().unwrap().to_owned(),
        upstream.port().unwrap(),
    );
    let mut target = upstream;
    target.set_host(Some("[::1]")).unwrap();
    target
        .set_port(Some(proxy.local_addr().unwrap().port()))
        .unwrap();
    let (connected, upstream_seen) = oneshot::channel();
    let relay = tokio::spawn(async move {
        let (mut client, _) = proxy.accept().await.unwrap();
        let mut server = TcpStream::connect(database).await.unwrap();
        connected.send(()).unwrap();
        let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
    });

    let root = std::fs::read(std::env::var("SERVLET_TEST_PG_ROOT").unwrap()).unwrap();
    let mismatch = PgConfig::new(target.as_str(), LISTENER)
        .unwrap()
        .with_tls(PgTls::VerifyFullWithRoot(root))
        .unwrap();
    let (runtime, listener, _) = listener_app(mismatch, Duration::from_millis(10)).await;
    assert!(matches!(
        next(&listener).await,
        PgListenEvent::ConnectionFailed
    ));
    timeout(Duration::from_secs(1), upstream_seen)
        .await
        .unwrap()
        .unwrap();
    runtime.handle().shutdown();
    runtime.wait().await.unwrap();
    timeout(Duration::from_secs(1), relay)
        .await
        .unwrap()
        .unwrap();
}

async fn listener_app(
    config: PgConfig,
    retry_delay: Duration,
) -> (Running, PgNotifications, Registry) {
    let (send, receive) = oneshot::channel();
    let metrics = Registry::new();
    let running = App::new("notification-test")
        .config(settings())
        .metrics(metrics.clone())
        .setup(move |mut ctx| async move {
            let listener = ctx.postgres_listener("changes", config, CHANNEL, retry_delay)?;
            send.send(listener)
                .map_err(|_| "listener receiver closed")?;
            Ok(())
        })
        .start()
        .await
        .unwrap();
    (running, receive.await.unwrap(), metrics)
}

async fn next(listener: &PgNotifications) -> PgListenEvent {
    timeout(Duration::from_secs(3), listener.next())
        .await
        .expect("listener event timeout")
        .expect("unexpected shutdown")
}

async fn publish(pool: &PgPool, payload: &str) {
    query("SELECT pg_notify($1, $2)")
        .bind(CHANNEL)
        .bind(payload)
        .execute(pool)
        .await
        .unwrap();
}

async fn listener_processes(control: &PgPool) -> Vec<(i32, bool)> {
    servlet::sql::query_as(
        "SELECT activity.pid, tls.ssl FROM pg_stat_activity activity
         JOIN pg_stat_ssl tls ON tls.pid = activity.pid WHERE activity.application_name = $1",
    )
    .bind(LISTENER)
    .fetch_all(control)
    .await
    .unwrap()
}
