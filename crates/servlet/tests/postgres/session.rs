//! Server-observed limits, lock waits, session termination, and persisted transaction state.
use super::support::{config, start, stop};
use servlet::{
    ecosystem::tokio,
    sql::{PgSession, query, query_scalar},
    time::{sleep, timeout},
};
use std::time::Duration;

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn policies_apply_to_initial_and_replacement_connections() {
    let policy = PgSession {
        statement_timeout: Duration::from_millis(150),
        lock_timeout: Duration::from_millis(70),
        idle_transaction_timeout: Duration::from_millis(200),
    };
    let (running, pool) = start(config(false).with_session(policy).unwrap()).await;
    let mut previous = None;
    for _ in 0..2 {
        let mut connection = pool.acquire().await.unwrap();
        let pid: i32 = query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        assert_ne!(previous, Some(pid));
        previous = Some(pid);
        let observed: (String, String, String) = servlet::sql::query_as(
            "SELECT current_setting('statement_timeout'), current_setting('lock_timeout'), current_setting('idle_in_transaction_session_timeout')")
            .fetch_one(&mut *connection).await.unwrap();
        assert_eq!(observed, ("150ms".into(), "70ms".into(), "200ms".into()));
        connection.close().await.unwrap();
    }
    stop(running, pool).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn statement_timeout_aborts_the_transaction_without_committing_its_write() {
    let policy = PgSession {
        statement_timeout: Duration::from_millis(100),
        ..PgSession::default()
    };
    let (running, pool) = start(config(false).with_session(policy).unwrap()).await;
    query("CREATE TABLE statement_timeout_rows (value int)")
        .execute(&pool)
        .await
        .unwrap();
    let mut transaction = pool.begin().await.unwrap();
    query("INSERT INTO statement_timeout_rows VALUES (1)")
        .execute(&mut *transaction)
        .await
        .unwrap();
    let error = timeout(
        Duration::from_secs(2),
        query("SELECT pg_sleep(1)").execute(&mut *transaction),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(
        error.as_database_error().unwrap().code().as_deref(),
        Some("57014")
    );
    assert!(
        query("INSERT INTO statement_timeout_rows VALUES (2)")
            .execute(&mut *transaction)
            .await
            .is_err()
    );
    transaction.rollback().await.unwrap();
    assert_eq!(
        query_scalar::<_, i64>("SELECT count(*) FROM statement_timeout_rows")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    stop(running, pool).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn lock_timeout_is_observed_waiting_and_preserves_the_row() {
    let (control, admin) = start(config(true)).await;
    let policy = PgSession {
        lock_timeout: Duration::from_millis(250),
        ..PgSession::default()
    };
    let (running, pool) = start(config(false).with_session(policy).unwrap()).await;
    query("CREATE TABLE lock_timeout_rows (id int PRIMARY KEY, value int)")
        .execute(&pool)
        .await
        .unwrap();
    query("INSERT INTO lock_timeout_rows VALUES (1, 0)")
        .execute(&pool)
        .await
        .unwrap();
    let mut first = pool.begin().await.unwrap();
    query("SELECT * FROM lock_timeout_rows WHERE id = 1 FOR UPDATE")
        .execute(&mut *first)
        .await
        .unwrap();
    let mut second = pool.begin().await.unwrap();
    let pid: i32 = query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *second)
        .await
        .unwrap();
    let waiting = tokio::spawn(async move {
        let error = query("UPDATE lock_timeout_rows SET value = 1 WHERE id = 1")
            .execute(&mut *second)
            .await
            .unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("55P03")
        );
        second.rollback().await.unwrap();
    });
    timeout(Duration::from_secs(2), async {
        loop {
            let locked: bool = query_scalar("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND wait_event_type = 'Lock')")
                .bind(pid).fetch_one(&admin).await.unwrap();
            if locked { break; }
            assert!(!waiting.is_finished(), "lock attempt ended before server wait was observed");
            sleep(Duration::from_millis(2)).await;
        }
    }).await.unwrap();
    timeout(Duration::from_secs(2), waiting)
        .await
        .unwrap()
        .unwrap();
    first.commit().await.unwrap();
    assert_eq!(
        query_scalar::<_, i32>("SELECT value FROM lock_timeout_rows WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    stop(running, pool).await;
    stop(control, admin).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn idle_transaction_timeout_terminates_the_backend_and_rolls_back_the_write() {
    let (control, admin) = start(config(true)).await;
    let policy = PgSession {
        idle_transaction_timeout: Duration::from_millis(150),
        ..PgSession::default()
    };
    let (running, pool) = start(config(false).with_session(policy).unwrap()).await;
    query("CREATE TABLE idle_timeout_rows (value int)")
        .execute(&pool)
        .await
        .unwrap();
    let mut transaction = pool.begin().await.unwrap();
    let pid: i32 = query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
    query("INSERT INTO idle_timeout_rows VALUES (1)")
        .execute(&mut *transaction)
        .await
        .unwrap();
    timeout(Duration::from_secs(2), async {
        loop {
            let alive: bool =
                query_scalar("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)")
                    .bind(pid)
                    .fetch_one(&admin)
                    .await
                    .unwrap();
            if !alive {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(query("SELECT 1").execute(&mut *transaction).await.is_err());
    drop(transaction);
    assert_eq!(
        query_scalar::<_, i64>("SELECT count(*) FROM idle_timeout_rows")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    stop(running, pool).await;
    stop(control, admin).await;
}
