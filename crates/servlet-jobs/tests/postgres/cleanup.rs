use super::{
    FIXTURE, Payload, WAIT, enqueue, fixture, receive_claim, settings, state, unique_name,
    worker_config,
};
use servlet::{
    App, Error, FailureKind, Role,
    ecosystem::tokio,
    sql::{PgConfig, PgLimits, PgReadiness, PgSession, PgTls},
    sync::{Semaphore, mpsc, oneshot},
    time::{sleep, timeout},
};
use servlet_jobs::{Queue, WorkerConfig};
use std::{sync::Arc, time::Duration};

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn timed_out_completion_releases_managed_pool_while_waiting_for_a_row_lock() {
    let fixture_pool = fixture().await;
    let name = unique_name("completion-cleanup");
    let producer = Queue::new(fixture_pool.clone(), name.clone()).unwrap();
    let job_id = enqueue(&fixture_pool, &producer, "delivery").await;

    let pg = PgConfig::new(
        &std::env::var("SERVLET_TEST_PG_URL").expect(FIXTURE),
        "servlet-jobs-cleanup",
    )
    .unwrap()
    .with_tls(PgTls::VerifyFullWithRoot(
        std::fs::read(std::env::var("SERVLET_TEST_PG_ROOT").expect(FIXTURE)).unwrap(),
    ))
    .unwrap()
    .with_limits(PgLimits {
        max_connections: 1,
        min_connections: 0,
        ..PgLimits::default()
    })
    .unwrap()
    .with_readiness(PgReadiness::NotRequired)
    .unwrap()
    .with_session(PgSession {
        lock_timeout: Duration::from_secs(12),
        ..PgSession::default()
    })
    .unwrap();

    let (entered, mut claims) = mpsc::channel(1);
    let (pool_tx, pool_rx) = oneshot::channel();
    let gate = Arc::new(Semaphore::new(0));
    let delivery_gate = gate.clone();
    let policy = WorkerConfig {
        database_timeout: Duration::from_secs(2),
        ..worker_config()
    };
    let running = App::<Queue<Payload>>::new("jobs-cleanup")
        .config(settings())
        .with_role(Role::Worker)
        .worker_with_state("delivery", move |queue, ctx| async move {
            queue
                .run(&ctx, policy, move |job| {
                    let entered = entered.clone();
                    let gate = delivery_gate.clone();
                    async move {
                        entered.send((job.id, job.attempt)).await.unwrap();
                        gate.acquire().await.unwrap().forget();
                        Ok(())
                    }
                })
                .await
        })
        .cleanup("application", || async {
            // Give a detached recycler time to start before the managed pool closes.
            sleep(Duration::from_millis(50)).await;
            Ok(())
        })
        .setup(move |mut ctx| async move {
            let pool = ctx.postgres("queue", pg).await?;
            pool_tx.send(pool.clone()).unwrap();
            Ok(Queue::new(pool, name)?)
        })
        .start()
        .await
        .unwrap();
    let managed_pool = pool_rx.await.unwrap();
    assert_eq!(receive_claim(&mut claims).await, (job_id, 1));

    let mut locker = fixture_pool.begin().await.unwrap();
    let locker_pid: i32 = sqlx::query_scalar(
        "SELECT pg_backend_pid() FROM servlet_jobs.jobs WHERE id = $1 FOR UPDATE",
    )
    .bind(job_id)
    .fetch_one(&mut *locker)
    .await
    .unwrap();

    gate.add_permits(1);
    timeout(policy.database_timeout, async {
        loop {
            let blocked: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_stat_activity
                     WHERE application_name = 'servlet-jobs-cleanup'
                       AND $1 = ANY(pg_blocking_pids(pid))
                 )",
            )
            .bind(locker_pid)
            .fetch_one(&fixture_pool)
            .await
            .unwrap();
            if blocked {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("completion did not reach the locked row");

    // Keep the row locked until the coordinator has closed the managed pool.
    let error = timeout(WAIT, running.wait()).await.unwrap().unwrap_err();
    let Error::Lifecycle(failures) = error else {
        panic!("expected a named worker failure, got {error}");
    };
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert_eq!(failures[0].component, "delivery");
    assert_eq!(
        failures[0].kind,
        FailureKind::Error("PostgreSQL job operation timed out: complete".into())
    );
    assert!(managed_pool.is_closed());
    assert_eq!(managed_pool.size(), 0);

    // PostgreSQL can finish the submitted update after the row lock is released.
    assert_eq!(state(&fixture_pool, job_id).await, ("running".into(), 1));
    locker.rollback().await.unwrap();
}
