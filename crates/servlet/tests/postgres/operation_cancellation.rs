//! Observe actual backend termination and persisted writes after timeout/cancellation.
use super::{
    operations::{outcome, start, stop},
    support,
};
use servlet::{
    ecosystem::tokio,
    sql::{Connection, PgOperationError, PgPool, query, query_scalar},
    sync::oneshot,
    time::{Instant, sleep, timeout},
};
use std::time::Duration;

async fn disappeared(admin: &PgPool, pid: i32) {
    timeout(Duration::from_secs(2), async {
        loop {
            let exists: bool =
                query_scalar("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)")
                    .bind(pid)
                    .fetch_one(admin)
                    .await
                    .unwrap();
            if !exists {
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn execution_timeout_closes_backend_and_uncommitted_transaction_rolls_back() {
    let (control, admin) = support::start(support::config(true)).await;
    let (running, database, metrics) = start("create_timed_out").await;
    query("CREATE TABLE operation_timeout_rows (value int)")
        .execute(database.pool())
        .await
        .unwrap();
    let operation = database.get("create_timed_out").unwrap();
    let (sender, pid) = oneshot::channel();
    let task = tokio::spawn(async move {
        operation
            .run(
                Instant::now() + Duration::from_millis(500),
                move |connection| {
                    Box::pin(async move {
                        let pid: i32 = query_scalar("SELECT pg_backend_pid()")
                            .fetch_one(&mut *connection)
                            .await?;
                        let mut transaction = connection.begin().await?;
                        query("INSERT INTO operation_timeout_rows VALUES (1)")
                            .execute(&mut *transaction)
                            .await?;
                        sender.send(pid).unwrap();
                        query("SELECT pg_sleep(5)")
                            .execute(&mut *transaction)
                            .await?;
                        transaction.commit().await?;
                        Ok(())
                    })
                },
            )
            .await
    });
    let pid = pid.await.unwrap();
    observed_sleep(&admin, pid).await;
    assert!(matches!(
        task.await.unwrap(),
        Err(PgOperationError::Deadline)
    ));
    disappeared(&admin, pid).await;
    assert_eq!(
        query_scalar::<_, i64>("SELECT count(*) FROM operation_timeout_rows")
            .fetch_one(database.pool())
            .await
            .unwrap(),
        0
    );
    outcome(&metrics, "create_timed_out", "timeout", 1);
    stop(running, database).await;
    support::stop(control, admin).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn dropped_operation_closes_backend_and_counts_cancellation_once() {
    let (control, admin) = support::start(support::config(true)).await;
    let (running, database, metrics) = start("create_cancelled").await;
    query("CREATE TABLE operation_cancel_rows (value int)")
        .execute(database.pool())
        .await
        .unwrap();
    let operation = database.get("create_cancelled").unwrap();
    let (sender, pid) = oneshot::channel();
    let task = tokio::spawn(async move {
        operation
            .run(Instant::now() + Duration::from_secs(2), move |connection| {
                Box::pin(async move {
                    let pid: i32 = query_scalar("SELECT pg_backend_pid()")
                        .fetch_one(&mut *connection)
                        .await?;
                    let mut transaction = connection.begin().await?;
                    query("INSERT INTO operation_cancel_rows VALUES (1)")
                        .execute(&mut *transaction)
                        .await?;
                    sender.send(pid).unwrap();
                    query("SELECT pg_sleep(5)")
                        .execute(&mut *transaction)
                        .await?;
                    transaction.commit().await?;
                    Ok(())
                })
            })
            .await
    });
    let pid = pid.await.unwrap();
    observed_sleep(&admin, pid).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    disappeared(&admin, pid).await;
    assert_eq!(
        query_scalar::<_, i64>("SELECT count(*) FROM operation_cancel_rows")
            .fetch_one(database.pool())
            .await
            .unwrap(),
        0
    );
    outcome(&metrics, "create_cancelled", "cancelled", 1);
    outcome(&metrics, "create_cancelled", "timeout", 0);
    stop(running, database).await;
    support::stop(control, admin).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn committed_write_survives_client_timeout_and_is_not_retried() {
    let (running, database, metrics) = start("create_committed").await;
    query("CREATE TABLE operation_committed_rows (value int)")
        .execute(database.pool())
        .await
        .unwrap();
    let operation = database.get("create_committed").unwrap();
    let result = operation
        .run(Instant::now() + Duration::from_millis(500), |connection| {
            Box::pin(async move {
                let mut transaction = connection.begin().await?;
                query("INSERT INTO operation_committed_rows VALUES (1)")
                    .execute(&mut *transaction)
                    .await?;
                transaction.commit().await?;
                sleep(Duration::from_secs(1)).await;
                Ok(())
            })
        })
        .await;
    assert!(matches!(result, Err(PgOperationError::Deadline)));
    assert_eq!(
        query_scalar::<_, i64>("SELECT count(*) FROM operation_committed_rows")
            .fetch_one(database.pool())
            .await
            .unwrap(),
        1
    );
    outcome(&metrics, "create_committed", "timeout", 1);
    stop(running, database).await;
}

async fn observed_sleep(admin: &PgPool, pid: i32) {
    timeout(Duration::from_secs(1), async {
        loop {
            let sleeping: bool = query_scalar("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND wait_event = 'PgSleep')")
                .bind(pid).fetch_one(admin).await.unwrap();
            if sleeping { break; }
            sleep(Duration::from_millis(2)).await;
        }
    }).await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn panicking_callback_closes_connection_and_rolls_back_its_transaction() {
    let (running, database, metrics) = start("create_panicked").await;
    query("CREATE TABLE operation_panicked_rows (value int)")
        .execute(database.pool())
        .await
        .unwrap();
    let operation = database.get("create_panicked").unwrap();
    let task = tokio::spawn(async move {
        operation
            .run::<(), _>(Instant::now() + Duration::from_secs(1), |connection| {
                Box::pin(async move {
                    let mut transaction = connection.begin().await?;
                    query("INSERT INTO operation_panicked_rows VALUES (1)")
                        .execute(&mut *transaction)
                        .await?;
                    panic!("intentional application panic");
                })
            })
            .await
    });
    assert!(task.await.unwrap_err().is_panic());
    // The uncommitted row must not become visible; cleanup also awaits pool closure.
    assert_eq!(
        query_scalar::<_, i64>("SELECT count(*) FROM operation_panicked_rows")
            .fetch_one(database.pool())
            .await
            .unwrap(),
        0
    );
    outcome(&metrics, "create_panicked", "cancelled", 1);
    stop(running, database).await;
}
