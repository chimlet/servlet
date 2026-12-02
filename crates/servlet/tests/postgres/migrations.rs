//! Native SQLx migrations retain checksum validation, transaction rollback, and locking.
use super::support::{config, start, stop};
use servlet::{
    ecosystem::tokio,
    sql::{
        PgReadiness, SqlSafeStr,
        migrate::{Migrate, MigrateError, Migration, MigrationType, Migrator},
        query, query_scalar, raw_sql,
    },
    sync::oneshot,
    time::{sleep, timeout},
};
use std::time::Duration;

fn migration(version: i64, sql: &'static str) -> Migration {
    Migration::new(
        version,
        "qualification".into(),
        MigrationType::Simple,
        sql.into_sql_str(),
        false,
    )
}
fn initial() -> Migration {
    migration(
        1,
        "CREATE TABLE migration_rows (value int); INSERT INTO migration_rows VALUES (1);",
    )
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn ordered_repeatable_migrations_reject_changed_applied_checksums() {
    let (running, pool) = start(
        config(false)
            .with_readiness(PgReadiness::NotRequired)
            .unwrap(),
    )
    .await;
    let mut connection = pool.acquire().await.unwrap();
    connection.close_on_drop();
    raw_sql("CREATE SCHEMA migration_order; SET search_path TO migration_order")
        .execute(&mut *connection)
        .await
        .unwrap();
    let second = migration(
        2,
        "ALTER TABLE migration_rows ADD COLUMN label text; UPDATE migration_rows SET label = 'ready';",
    );
    let migrator = Migrator::with_migrations(vec![second, initial()]);
    migrator.run(&mut *connection).await.unwrap();
    migrator.run(&mut *connection).await.unwrap();
    assert_eq!(
        query_scalar::<_, i64>("SELECT count(*) FROM _sqlx_migrations WHERE success")
            .fetch_one(&mut *connection)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        query_scalar::<_, String>("SELECT label FROM migration_rows WHERE value = 1")
            .fetch_one(&mut *connection)
            .await
            .unwrap(),
        "ready"
    );
    let changed = Migrator::with_migrations(vec![
        migration(1, "CREATE TABLE other_rows (value int);"),
        migrator
            .iter()
            .find(|migration| migration.version == 2)
            .unwrap()
            .clone(),
    ]);
    assert!(matches!(
        changed.run(&mut *connection).await,
        Err(MigrateError::VersionMismatch(1))
    ));
    assert_eq!(
        query_scalar::<_, i64>("SELECT count(*) FROM migration_rows")
            .fetch_one(&mut *connection)
            .await
            .unwrap(),
        1
    );
    connection.close().await.unwrap();
    stop(running, pool).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn failed_transactional_migration_does_not_leave_partial_schema_or_history() {
    let (running, pool) = start(
        config(false)
            .with_readiness(PgReadiness::NotRequired)
            .unwrap(),
    )
    .await;
    let mut connection = pool.acquire().await.unwrap();
    connection.close_on_drop();
    raw_sql("CREATE SCHEMA migration_rollback; SET search_path TO migration_rollback")
        .execute(&mut *connection)
        .await
        .unwrap();
    let migrator = Migrator::with_migrations(vec![
        initial(),
        migration(
            2,
            "CREATE TABLE partial_rows (value int); INSERT INTO missing_migration_table VALUES (1);",
        ),
    ]);
    assert!(migrator.run(&mut *connection).await.is_err());
    // Native transaction drop enqueues rollback; subsequent native queries synchronize it.
    assert_eq!(
        query_scalar::<_, i64>("SELECT count(*) FROM _sqlx_migrations WHERE success")
            .fetch_one(&mut *connection)
            .await
            .unwrap(),
        1
    );
    assert!(
        query_scalar::<_, Option<String>>("SELECT to_regclass('partial_rows')::text")
            .fetch_one(&mut *connection)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        query_scalar::<_, i64>("SELECT count(*) FROM migration_rows")
            .fetch_one(&mut *connection)
            .await
            .unwrap(),
        1
    );
    connection.close().await.unwrap();
    stop(running, pool).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn migration_advisory_lock_serializes_contenders_until_explicit_release() {
    let (running, pool) = start(
        config(false)
            .with_readiness(PgReadiness::NotRequired)
            .unwrap(),
    )
    .await;
    let (control, observer) = start(
        config(false)
            .with_readiness(PgReadiness::NotRequired)
            .unwrap(),
    )
    .await;
    let mut holder = pool.acquire().await.unwrap();
    holder.close_on_drop();
    query("CREATE SCHEMA migration_lock")
        .execute(&mut *holder)
        .await
        .unwrap();
    holder.lock().await.unwrap();
    let contender_pool = pool.clone();
    let (sender, pid) = oneshot::channel();
    let contender = tokio::spawn(async move {
        let mut connection = contender_pool.acquire().await.unwrap();
        connection.close_on_drop();
        query("SET search_path TO migration_lock")
            .execute(&mut *connection)
            .await
            .unwrap();
        let pid: i32 = query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        sender.send(pid).unwrap();
        Migrator::with_migrations(vec![initial()])
            .run_direct(None, &mut *connection, false)
            .await
            .unwrap();
        connection.close().await.unwrap();
    });
    let pid = pid.await.unwrap();
    timeout(Duration::from_secs(1), async {
        loop {
            let waiting: bool = query_scalar("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND wait_event = 'advisory')")
                .bind(pid).fetch_one(&observer).await.unwrap();
            if waiting { break; }
            assert!(!contender.is_finished());
            sleep(Duration::from_millis(2)).await;
        }
    }).await.unwrap();
    assert!(!contender.is_finished());
    holder.unlock().await.unwrap();
    holder.close().await.unwrap();
    timeout(Duration::from_secs(2), contender)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        query_scalar::<_, i64>(
            "SELECT count(*) FROM migration_lock._sqlx_migrations WHERE success"
        )
        .fetch_one(&observer)
        .await
        .unwrap(),
        1
    );
    stop(running, pool).await;
    stop(control, observer).await;
}
