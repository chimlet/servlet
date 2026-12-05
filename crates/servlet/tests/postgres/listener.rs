//! Real subscriptions report connection gaps and resume without replaying notifications.

use super::support::{config, settings, start, stop};
use servlet::{
    App, Running,
    ecosystem::tokio,
    net::TcpListener,
    sql::{PgConfig, PgLimits, PgListenEvent, PgNotifications, PgPool, PgTls, query, query_scalar},
    sync::oneshot,
    time::timeout,
};
use std::time::Duration;

const LISTENER: &str = "servlet-listener-fixture";
const CHANNEL: &str = "servlet-change-fixture";

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn listener_reports_a_gap_and_resubscribes_without_replay() {
    let listener_config = config(false).with_application_name(LISTENER).unwrap();
    let (runtime, listener) = listener_app(listener_config, Duration::from_millis(10)).await;
    let (publisher_runtime, publisher) = start(config(false)).await;
    let (control_runtime, control) = start(config(true)).await;

    assert!(
        listener_processes(&control).await.is_empty(),
        "setup must not connect"
    );
    publish(&publisher, "before-listen").await;
    assert!(matches!(next(&listener).await, PgListenEvent::Connected));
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
    let (runtime, listener) = listener_app(config, Duration::from_secs(60)).await;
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

async fn listener_app(config: PgConfig, retry_delay: Duration) -> (Running, PgNotifications) {
    let (send, receive) = oneshot::channel();
    let running = App::new("notification-test")
        .config(settings())
        .setup(move |mut ctx| async move {
            let listener = ctx.postgres_listener("changes", config, CHANNEL, retry_delay)?;
            send.send(listener)
                .map_err(|_| "listener receiver closed")?;
            Ok(())
        })
        .start()
        .await
        .unwrap();
    (running, receive.await.unwrap())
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
