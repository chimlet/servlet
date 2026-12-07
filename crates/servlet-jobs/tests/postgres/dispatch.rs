use std::{
    future::{Future, pending},
    sync::Arc,
    time::Duration,
};

use servlet::{
    App, Error, FailureKind, Role, Running,
    ecosystem::tokio,
    sync::{Semaphore, mpsc},
    task,
    time::timeout,
};
use servlet_jobs::{
    DISPATCH_MIGRATION, DispatchCheckpoint, DispatchOutcome, ELIGIBILITY_MIGRATION, Job, MIGRATION,
    Queue, WorkerConfig,
};
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions, PgSslMode},
};

use super::{
    FIXTURE, Payload, WAIT, enqueue, expire_claim, fixture, queue, receive_claim, settings, state,
    unique_name, visibility, wait_for_status, worker_config,
};

fn app<F, Fut>(queue: Queue<Payload>, role: Role, config: WorkerConfig, handler: F) -> App
where
    F: Fn(Job<Payload>, DispatchCheckpoint) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<DispatchOutcome, task::BoxError>> + Send + 'static,
{
    App::<Queue<Payload>>::new("jobs-dispatch-fixture")
        .config(settings())
        .with_role(role)
        .worker_with_state("delivery", move |queue, ctx| async move {
            queue.run_with_dispatch(&ctx, config, handler).await
        })
        .setup(move |_| async move { Ok(queue) })
}

async fn stop(running: Running) {
    running.handle().shutdown();
    running.wait().await.unwrap();
}

async fn mark(pool: &PgPool, checkpoint: &DispatchCheckpoint) -> bool {
    let mut tx = pool.begin().await.unwrap();
    let marked = checkpoint.mark_dispatched(&mut tx).await.unwrap();
    tx.commit().await.unwrap();
    marked
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn errors_retry_before_dispatch_and_preserve_uncertainty_after_dispatch() {
    let pool = fixture().await;
    let queue = queue(&pool, "dispatch-errors");
    let preflight = enqueue(&pool, &queue, "preflight error").await;
    let rolled_back = enqueue(&pool, &queue, "rollback").await;
    let sending = enqueue(&pool, &queue, "send error").await;
    let unknown = enqueue(&pool, &queue, "explicit unknown").await;
    let complete = enqueue(&pool, &queue, "completed").await;
    let no_send = enqueue(&pool, &queue, "no send needed").await;
    let app_write = unique_name("rollback-preflight");
    let handler_pool = pool.clone();
    let handler_write = app_write.clone();

    let running = app(
        queue,
        Role::Worker,
        worker_config(),
        move |job, checkpoint| {
            let pool = handler_pool.clone();
            let app_write = handler_write.clone();
            async move {
                if job.attempt == 1 {
                    match job.payload.message.as_str() {
                        "preflight error" => return Err("preflight failed".into()),
                        "rollback" => {
                            let mut tx = pool.begin().await.unwrap();
                            sqlx::query(
                                "INSERT INTO servlet_jobs.fixture_issues (name) VALUES ($1)",
                            )
                            .bind(app_write)
                            .execute(&mut *tx)
                            .await
                            .unwrap();
                            assert!(checkpoint.mark_dispatched(&mut tx).await.unwrap());
                            tx.rollback().await.unwrap();
                            return Err("preflight rolled back".into());
                        }
                        _ => {}
                    }
                }
                if job.payload.message == "no send needed" {
                    return Ok(DispatchOutcome::Completed);
                }
                assert!(mark(&pool, &checkpoint).await);
                match job.payload.message.as_str() {
                    "send error" => Err("provider response lost".into()),
                    "explicit unknown" => Ok(DispatchOutcome::Unknown),
                    _ => {
                        assert!(!mark(&pool, &checkpoint).await);
                        Ok(DispatchOutcome::Completed)
                    }
                }
            }
        },
    )
    .start()
    .await
    .unwrap();

    stop_after_settlement(
        &pool,
        running,
        [
            (preflight, "completed", 2),
            (rolled_back, "completed", 2),
            (sending, "unknown", 1),
            (unknown, "unknown", 1),
            (complete, "completed", 1),
            (no_send, "completed", 1),
        ],
    )
    .await;
    assert_eq!(
        failure_reason(&pool, unknown).await,
        "handler_reported_unknown"
    );
    assert_eq!(
        visibility(&pool, &app_write, rolled_back).await,
        (false, true)
    );
}

async fn failure_reason(pool: &PgPool, id: i64) -> String {
    sqlx::query_scalar("SELECT failure_reason FROM servlet_jobs.jobs WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn stop_after_settlement(
    pool: &PgPool,
    running: Running,
    jobs: impl IntoIterator<Item = (i64, &'static str, i32)>,
) {
    for (id, status, attempt) in jobs {
        assert_eq!(wait_for_status(pool, id, status).await, attempt);
    }
    stop(running).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn timeouts_retry_before_dispatch_and_preserve_uncertainty_after_dispatch() {
    let pool = fixture().await;
    let queue = queue(&pool, "dispatch-timeouts");
    let before = enqueue(&pool, &queue, "before dispatch").await;
    let after = enqueue(&pool, &queue, "after dispatch").await;
    let handler_pool = pool.clone();
    let config = WorkerConfig {
        attempt_timeout: Duration::from_secs(2),
        ..worker_config()
    };

    let running = app(queue, Role::Worker, config, move |job, checkpoint| {
        let pool = handler_pool.clone();
        async move {
            if job.payload.message == "before dispatch" && job.attempt == 1 {
                return pending().await;
            }
            assert!(mark(&pool, &checkpoint).await);
            if job.payload.message == "after dispatch" {
                return pending().await;
            }
            Ok(DispatchOutcome::Completed)
        }
    })
    .start()
    .await
    .unwrap();

    stop_after_settlement(
        &pool,
        running,
        [(before, "completed", 2), (after, "unknown", 1)],
    )
    .await;
}

fn held_runner(
    queue: Queue<Payload>,
    pool: PgPool,
    entered: mpsc::Sender<(i64, i32)>,
    gate: Arc<Semaphore>,
    marked: mpsc::Sender<bool>,
) -> App {
    app(
        queue,
        Role::Worker,
        worker_config(),
        move |job, checkpoint| {
            let pool = pool.clone();
            let entered = entered.clone();
            let gate = gate.clone();
            let marked = marked.clone();
            async move {
                entered.send((job.id, job.attempt)).await.unwrap();
                gate.acquire().await.unwrap().forget();
                marked.send(mark(&pool, &checkpoint).await).await.unwrap();
                Ok(DispatchOutcome::Completed)
            }
        },
    )
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn stale_attempt_cannot_mark_or_complete_a_reclaimed_job() {
    let pool = fixture().await;
    let queue = queue(&pool, "dispatch-fencing");
    let id = enqueue(&pool, &queue, "dispatch").await;
    let (entered, mut claims) = mpsc::channel(2);
    let (marked, mut results) = mpsc::channel(2);
    let first_gate = Arc::new(Semaphore::new(0));
    let second_gate = Arc::new(Semaphore::new(0));

    let first = held_runner(
        queue.clone(),
        pool.clone(),
        entered.clone(),
        first_gate.clone(),
        marked.clone(),
    )
    .start()
    .await
    .unwrap();
    assert_eq!(receive_claim(&mut claims).await, (id, 1));

    expire_claim(&pool, id).await;
    let second = held_runner(queue, pool.clone(), entered, second_gate.clone(), marked)
        .start()
        .await
        .unwrap();
    assert_eq!(receive_claim(&mut claims).await, (id, 2));

    first.handle().shutdown();
    first_gate.add_permits(1);
    assert_eq!(timeout(WAIT, results.recv()).await.unwrap(), Some(false));
    first.wait().await.unwrap();
    assert_eq!(state(&pool, id).await, ("running".into(), 2));

    second.handle().shutdown();
    second_gate.add_permits(1);
    assert_eq!(timeout(WAIT, results.recv()).await.unwrap(), Some(true));
    second.wait().await.unwrap();
    assert_eq!(state(&pool, id).await, ("completed".into(), 2));
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn expired_dispatched_claim_becomes_unknown_without_redelivery() {
    let pool = fixture().await;
    let queue = queue(&pool, "dispatch-reaped");
    let handler_pool = pool.clone();
    let runner = app(
        queue.clone(),
        Role::Worker,
        worker_config(),
        move |_, checkpoint| {
            let pool = handler_pool.clone();
            async move {
                assert!(mark(&pool, &checkpoint).await);
                panic!("worker panicked after dispatch was durable");
            }
        },
    )
    .start()
    .await
    .unwrap();
    let id = enqueue(&pool, &queue, "interrupted").await;

    let error = timeout(WAIT, runner.wait()).await.unwrap().unwrap_err();
    assert!(
        matches!(error, Error::Lifecycle(failures) if failures.iter().any(
            |failure| failure.component == "delivery" && failure.kind == FailureKind::Panicked
        ))
    );
    assert_eq!(state(&pool, id).await, ("running".into(), 1));

    expire_claim(&pool, id).await;
    let replacement = app(queue, Role::Worker, worker_config(), |_, _| async {
        panic!("dispatched job must not be retried after expiry")
    })
    .start()
    .await
    .unwrap();
    stop_after_settlement(&pool, replacement, [(id, "unknown", 1)]).await;
    assert_eq!(
        failure_reason(&pool, id).await,
        "lease_expired_after_dispatch"
    );
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn dispatch_worker_waits_for_the_dispatch_migration() {
    let options = std::env::var("SERVLET_TEST_PG_ADMIN_URL")
        .expect(FIXTURE)
        .parse::<PgConnectOptions>()
        .unwrap()
        .ssl_mode(PgSslMode::VerifyFull)
        .ssl_root_cert(std::env::var("SERVLET_TEST_PG_ROOT").expect(FIXTURE));
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options.clone())
        .await
        .unwrap();
    sqlx::query("CREATE DATABASE servlet_jobs_dispatch_readiness")
        .execute(&admin)
        .await
        .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.database("servlet_jobs_dispatch_readiness"))
        .await
        .unwrap();

    let mut tx = pool.begin().await.unwrap();
    for migration in [MIGRATION, ELIGIBILITY_MIGRATION] {
        sqlx::raw_sql(migration).execute(&mut *tx).await.unwrap();
    }
    tx.commit().await.unwrap();

    let queue = queue(&pool, "dispatch-readiness");
    let existing_job = enqueue(&pool, &queue, "queued before migration").await;
    let error = app(queue.clone(), Role::Worker, worker_config(), |_, _| async {
        panic!("worker must check the dispatch migration before starting")
    })
    .start()
    .await
    .err()
    .expect("the worker started without the dispatch migration");
    let expected = servlet_jobs::Error::DispatchMigrationRequired.to_string();
    assert!(
        matches!(error, Error::Lifecycle(failures) if failures.iter().any(
            |failure| failure.component == "delivery"
                && matches!(&failure.kind, FailureKind::Error(message) if message == &expected)
        ))
    );

    sqlx::raw_sql(DISPATCH_MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    let running = app(queue, Role::Worker, worker_config(), |_, _| async {
        Ok(DispatchOutcome::Completed)
    })
    .start()
    .await
    .unwrap();
    assert!(running.handle().is_ready());
    stop_after_settlement(&pool, running, [(existing_job, "completed", 1)]).await;

    pool.close().await;
    sqlx::query("DROP DATABASE servlet_jobs_dispatch_readiness")
        .execute(&admin)
        .await
        .unwrap();
}
