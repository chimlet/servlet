//! The owned PostgreSQL fixture runs these tests against a real Servlet runtime.

use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use serde::{Deserialize, Serialize};
use servlet::{
    App, AppConfig, Error, FailureKind, Role, Running,
    ecosystem::tokio,
    sync::{Semaphore, mpsc},
    task,
    time::{sleep, timeout},
};
use servlet_jobs::{
    DISPATCH_MIGRATION, ELIGIBILITY_MIGRATION, Job, MIGRATION, Queue, WorkerConfig,
};
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions, PgSslMode},
};

#[path = "postgres/claim_plan.rs"]
mod claim_plan;
#[path = "postgres/cleanup.rs"]
mod cleanup;
#[path = "postgres/dispatch.rs"]
mod dispatch;

const WAIT: Duration = Duration::from_secs(8);
const FIXTURE: &str = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py";
static NEXT_QUEUE: AtomicU64 = AtomicU64::new(0);

#[derive(Deserialize, Serialize)]
struct Payload {
    message: String,
}

impl Payload {
    fn new(message: &str) -> Self {
        Self {
            message: message.to_owned(),
        }
    }
}

fn fixture_options() -> PgConnectOptions {
    std::env::var("SERVLET_TEST_PG_URL")
        .expect(FIXTURE)
        .parse::<PgConnectOptions>()
        .unwrap()
        .ssl_mode(PgSslMode::VerifyFull)
        .ssl_root_cert(std::env::var("SERVLET_TEST_PG_ROOT").expect(FIXTURE))
}

async fn fixture() -> PgPool {
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(fixture_options())
        .await
        .unwrap();

    // Tokio tests own separate runtimes and pools, so coordinate the migration in SQL.
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(612082026)")
        .execute(&mut *tx)
        .await
        .unwrap();
    let migrated: bool = sqlx::query_scalar("SELECT to_regclass('servlet_jobs.jobs') IS NOT NULL")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    if !migrated {
        sqlx::raw_sql(MIGRATION).execute(&mut *tx).await.unwrap();
    }
    let indexed: bool =
        sqlx::query_scalar("SELECT to_regclass('servlet_jobs.jobs_eligible') IS NOT NULL")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
    if !indexed {
        sqlx::raw_sql(ELIGIBILITY_MIGRATION)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    let dispatch_migrated: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM pg_catalog.pg_constraint
             WHERE conrelid = 'servlet_jobs.jobs'::regclass
               AND conname = 'jobs_dispatch_attempt_check'
         )",
    )
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    if !dispatch_migrated {
        sqlx::raw_sql(DISPATCH_MIGRATION)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    sqlx::query("CREATE TABLE IF NOT EXISTS servlet_jobs.fixture_issues (name TEXT PRIMARY KEY)")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    pool
}

fn unique_name(name: &str) -> String {
    let pid = std::process::id();
    let sequence = NEXT_QUEUE.fetch_add(1, Ordering::Relaxed);
    format!("{name}-{pid}-{sequence}")
}

fn queue(pool: &PgPool, name: &str) -> Queue<Payload> {
    Queue::new(pool.clone(), unique_name(name)).unwrap()
}

fn worker_config() -> WorkerConfig {
    WorkerConfig {
        idle_interval: Duration::from_millis(10),
        database_timeout: Duration::from_secs(1),
        attempt_timeout: Duration::from_secs(6),
        lease_duration: Duration::from_secs(12),
        retry_delay: Duration::from_millis(10),
        max_attempts: 2,
    }
}

async fn enqueue(pool: &PgPool, queue: &Queue<Payload>, message: &str) -> i64 {
    let mut tx = pool.begin().await.unwrap();
    let id = queue
        .enqueue(&mut tx, &Payload::new(message))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    id
}

fn settings() -> AppConfig {
    let mut settings = AppConfig::default();
    settings.bind = "127.0.0.1:0".parse().unwrap();
    settings.admin_bind = Some("127.0.0.1:0".parse().unwrap());
    settings.startup_timeout = Duration::from_secs(5);
    settings.shutdown_timeout = Duration::from_secs(4);
    settings.cleanup_reserve = Duration::from_millis(250);
    settings
}

fn app<F, Fut>(queue: Queue<Payload>, role: Role, config: WorkerConfig, handler: F) -> App
where
    F: Fn(Job<Payload>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = task::Result> + Send + 'static,
{
    App::<Queue<Payload>>::new("jobs-fixture")
        .config(settings())
        .with_role(role)
        .worker_with_state("delivery", move |queue, ctx| async move {
            queue.run(&ctx, config, handler).await
        })
        .setup(move |_| async move { Ok(queue) })
}

async fn start_worker<F, Fut>(
    queue: Queue<Payload>,
    role: Role,
    config: WorkerConfig,
    handler: F,
) -> Running
where
    F: Fn(Job<Payload>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = task::Result> + Send + 'static,
{
    app(queue, role, config, handler).start().await.unwrap()
}

async fn held_worker(
    queue: Queue<Payload>,
    config: WorkerConfig,
    entered: mpsc::Sender<(i64, i32)>,
    gate: Arc<Semaphore>,
) -> Running {
    start_worker(queue, Role::Worker, config, move |job| {
        let entered = entered.clone();
        let gate = gate.clone();
        async move {
            entered.send((job.id, job.attempt)).await.unwrap();
            gate.acquire().await.unwrap().forget();
            Ok(())
        }
    })
    .await
}

async fn receive_claim(entered: &mut mpsc::Receiver<(i64, i32)>) -> (i64, i32) {
    timeout(WAIT, entered.recv()).await.unwrap().unwrap()
}

async fn state(pool: &PgPool, id: i64) -> (String, i32) {
    sqlx::query_as("SELECT status, attempt FROM servlet_jobs.jobs WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn wait_for_status(pool: &PgPool, id: i64, expected: &str) -> i32 {
    timeout(WAIT, async {
        loop {
            let (status, attempt) = state(pool, id).await;
            if status == expected {
                return attempt;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("job {id} did not reach {expected}"))
}

async fn expire_claim(pool: &PgPool, id: i64) {
    // Advance this lease beyond expiry without making the test depend on wall-clock sleeps.
    let updated = sqlx::query(
        "UPDATE servlet_jobs.jobs
         SET lease_expires_at = clock_timestamp() - interval '1 second'
         WHERE id = $1 AND status = 'running'",
    )
    .bind(id)
    .execute(pool)
    .await
    .unwrap();
    assert_eq!(updated.rows_affected(), 1);
}

async fn visibility(pool: &PgPool, issue: &str, job: i64) -> (bool, bool) {
    sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM servlet_jobs.fixture_issues WHERE name = $1),
                EXISTS (SELECT 1 FROM servlet_jobs.jobs WHERE id = $2)",
    )
    .bind(issue)
    .bind(job)
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn enqueue_commits_or_rolls_back_with_the_business_write() {
    let pool = fixture().await;
    let queue = queue(&pool, "atomic");

    for commit in [false, true] {
        let issue = unique_name("issue");
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("INSERT INTO servlet_jobs.fixture_issues (name) VALUES ($1)")
            .bind(&issue)
            .execute(&mut *tx)
            .await
            .unwrap();
        let id = queue.enqueue(&mut tx, &Payload::new(&issue)).await.unwrap();

        assert_eq!(visibility(&pool, &issue, id).await, (false, false));
        if commit {
            tx.commit().await.unwrap();
        } else {
            tx.rollback().await.unwrap();
        }
        assert_eq!(visibility(&pool, &issue, id).await, (commit, commit));
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn worker_replicas_claim_distinct_jobs_and_drain_without_claiming_more() {
    let pool = fixture().await;
    let other_queue = queue(&pool, "other");
    let queue = queue(&pool, "replicas");
    let other_id = enqueue(&pool, &other_queue, "other job type").await;
    let first_id = enqueue(&pool, &queue, "first").await;
    let second_id = enqueue(&pool, &queue, "second").await;

    let (entered, mut claims) = mpsc::channel(4);
    let gate = Arc::new(Semaphore::new(0));
    let (first, second) = tokio::join!(
        held_worker(
            queue.clone(),
            worker_config(),
            entered.clone(),
            gate.clone()
        ),
        held_worker(queue.clone(), worker_config(), entered, gate.clone()),
    );
    let mut picked = [
        receive_claim(&mut claims).await,
        receive_claim(&mut claims).await,
    ];
    picked.sort_unstable();
    assert_eq!(picked, [(first_id, 1), (second_id, 1)]);

    let waiting_id = enqueue(&pool, &queue, "leave pending on shutdown").await;
    first.handle().shutdown();
    second.handle().shutdown();
    gate.add_permits(2);
    let (first, second) = tokio::join!(first.wait(), second.wait());
    first.unwrap();
    second.unwrap();
    assert_eq!(state(&pool, first_id).await, ("completed".into(), 1));
    assert_eq!(state(&pool, second_id).await, ("completed".into(), 1));
    assert_eq!(state(&pool, other_id).await, ("pending".into(), 0));

    assert_eq!(state(&pool, waiting_id).await, ("pending".into(), 0));
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn missing_schema_fails_worker_startup_but_does_not_activate_api_worker() {
    // The fixture applies app migrations only in servlet_test. The bootstrap
    // database is available to the app role without the queue schema.
    let pool = PgPoolOptions::new()
        .connect_with(fixture_options().database("postgres"))
        .await
        .unwrap();
    let queue = queue(&pool, "missing-schema");
    let error = app(queue.clone(), Role::Worker, worker_config(), |_| async {
        panic!("schema verification must run before delivery");
    })
    .start()
    .await
    .err()
    .expect("the worker started without the schema");
    assert!(
        matches!(error, Error::Lifecycle(failures) if failures.iter().any(
            |failure| failure.component == "delivery"
                && matches!(&failure.kind, FailureKind::Error(message)
                    if message == "PostgreSQL job operation failed")
        ))
    );

    // This role starts successfully even though the same runner would fail its gate.
    let api = start_worker(queue, Role::Api, worker_config(), |_| async {
        panic!("API role must not consume jobs");
    })
    .await;
    assert!(api.handle().is_ready());
    api.handle().shutdown();
    api.wait().await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn expired_lease_is_reclaimed_and_old_completion_is_fenced() {
    let pool = fixture().await;
    let queue = queue(&pool, "fencing");
    let id = enqueue(&pool, &queue, "delivery").await;
    let (entered, mut claims) = mpsc::channel(3);
    let first_gate = Arc::new(Semaphore::new(0));
    let second_gate = Arc::new(Semaphore::new(0));

    let first = held_worker(
        queue.clone(),
        worker_config(),
        entered.clone(),
        first_gate.clone(),
    )
    .await;
    assert_eq!(receive_claim(&mut claims).await, (id, 1));

    expire_claim(&pool, id).await;
    let second = held_worker(queue, worker_config(), entered, second_gate.clone()).await;
    assert_eq!(receive_claim(&mut claims).await, (id, 2));

    first.handle().shutdown();
    first_gate.add_permits(1);
    first.wait().await.unwrap();
    assert_eq!(state(&pool, id).await, ("running".into(), 2));

    second.handle().shutdown();
    second_gate.add_permits(1);
    second.wait().await.unwrap();
    assert_eq!(state(&pool, id).await, ("completed".into(), 2));
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn completion_rechecks_lease_expiry_after_waiting_for_a_row_lock() {
    let pool = fixture().await;
    let queue = queue(&pool, "lease-lock");
    let id = enqueue(&pool, &queue, "delivery").await;
    let (entered, mut claims) = mpsc::channel(1);
    let gate = Arc::new(Semaphore::new(0));
    let config = WorkerConfig {
        database_timeout: Duration::from_millis(3500),
        lease_duration: Duration::from_secs(16),
        ..worker_config()
    };
    let runner = held_worker(queue, config, entered, gate.clone()).await;
    assert_eq!(receive_claim(&mut claims).await, (id, 1));

    // Set a shorter, committed lease, then take a row lock without changing the row.
    sqlx::query(
        "UPDATE servlet_jobs.jobs
         SET lease_expires_at = clock_timestamp() + interval '2 seconds'
         WHERE id = $1",
    )
    .bind(id)
    .execute(&pool)
    .await
    .unwrap();
    let mut locker = pool.begin().await.unwrap();
    let locker_pid: i32 = sqlx::query_scalar(
        "SELECT pg_backend_pid() FROM servlet_jobs.jobs WHERE id = $1 FOR UPDATE",
    )
    .bind(id)
    .fetch_one(&mut *locker)
    .await
    .unwrap();

    // Stop the runner from reclaiming the expired job after completing its attempt.
    runner.handle().shutdown();
    gate.add_permits(1);
    timeout(Duration::from_millis(1500), async {
        loop {
            let (blocked, valid): (bool, bool) = sqlx::query_as(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_stat_activity
                     WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid))
                 ), lease_expires_at > clock_timestamp()
                 FROM servlet_jobs.jobs WHERE id = $2",
            )
            .bind(locker_pid)
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert!(valid, "lease expired before observing the lock wait");
            if blocked {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("completion never reached the locked row");

    // Wait against PostgreSQL's clock and release the lock without updating the job.
    sqlx::query(
        "SELECT pg_sleep(GREATEST(0, EXTRACT(EPOCH FROM lease_expires_at - clock_timestamp()))
                         ::double precision + 0.05)
         FROM servlet_jobs.jobs WHERE id = $1",
    )
    .bind(id)
    .execute(&mut *locker)
    .await
    .unwrap();
    locker.commit().await.unwrap();
    runner.wait().await.unwrap();

    assert_eq!(state(&pool, id).await, ("running".into(), 1));
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn handler_errors_retry_to_the_limit_without_stopping_the_worker() {
    let pool = fixture().await;
    let queue = queue(&pool, "retries");
    let retry_id = enqueue(&pool, &queue, "transient").await;
    let failure_id = enqueue(&pool, &queue, "permanent").await;
    let success_id = enqueue(&pool, &queue, "success").await;

    let runner = start_worker(queue, Role::Worker, worker_config(), |job| async move {
        match job.payload.message.as_str() {
            "transient" if job.attempt == 1 => Err("retry this delivery".into()),
            "permanent" => Err("private provider response".into()),
            _ => Ok(()),
        }
    })
    .await;

    assert_eq!(wait_for_status(&pool, retry_id, "completed").await, 2);
    assert_eq!(wait_for_status(&pool, failure_id, "failed").await, 2);
    assert_eq!(wait_for_status(&pool, success_id, "completed").await, 1);
    let reason: String =
        sqlx::query_scalar("SELECT failure_reason FROM servlet_jobs.jobs WHERE id = $1")
            .bind(failure_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!reason.is_empty());
    assert!(!reason.contains("private provider response"));
    assert!(runner.handle().is_ready());
    runner.handle().shutdown();
    runner.wait().await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn supervised_panic_preserves_the_claim_and_expired_final_attempt_fails() {
    let pool = fixture().await;
    let queue = queue(&pool, "panic");
    let config = WorkerConfig {
        max_attempts: 1,
        ..worker_config()
    };
    let runner = start_worker(queue.clone(), Role::Worker, config, |_| async {
        panic!("delivery worker panicked");
    })
    .await;
    let id = enqueue(&pool, &queue, "abandoned").await;

    let error = timeout(WAIT, runner.wait()).await.unwrap().unwrap_err();
    assert!(
        matches!(error, Error::Lifecycle(failures) if failures.iter().any(
            |failure| failure.component == "delivery" && failure.kind == FailureKind::Panicked
        ))
    );
    assert_eq!(state(&pool, id).await, ("running".into(), 1));

    expire_claim(&pool, id).await;
    let replacement = start_worker(queue, Role::Worker, config, |_| async {
        panic!("expired final attempt must not be picked up");
    })
    .await;
    assert_eq!(wait_for_status(&pool, id, "failed").await, 1);
    replacement.handle().shutdown();
    replacement.wait().await.unwrap();
}
