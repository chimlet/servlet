use super::{fixture, tokio, unique_name};

const CLAIM: &str = include_str!("../../src/claim.sql");
const EXPLAIN_CLAIM: &str = concat!(
    "EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) ",
    include_str!("../../src/claim.sql")
);

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn claim_uses_due_index_under_large_ready_backlog() {
    let pool = fixture().await;
    let mut tx = pool.begin().await.unwrap();
    let queue = unique_name("claim-plan");

    sqlx::query(
        "INSERT INTO servlet_jobs.jobs (queue, payload, available_at)
         SELECT $1, '{}', statement_timestamp() - INTERVAL '1 minute'
         FROM generate_series(1, 100000)",
    )
    .bind(&queue)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query("ANALYZE servlet_jobs.jobs")
        .execute(&mut *tx)
        .await
        .unwrap();

    let plan = sqlx::query_scalar::<_, String>(EXPLAIN_CLAIM)
        .bind(&queue)
        .bind(60_000_i64)
        .bind(5_i32)
        .fetch_all(&mut *tx)
        .await
        .unwrap()
        .join("\n");

    assert!(
        plan.contains("Index Scan using jobs_eligible"),
        "claim must read eligible rows in index order:\n{plan}"
    );
    assert!(
        !plan.contains("Sort") && !plan.contains("Seq Scan on jobs"),
        "claim must avoid sorting or scanning the backlog:\n{plan}"
    );

    tx.rollback().await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn claim_orders_mixed_due_jobs_and_reaps_exhausted_attempts() {
    let pool = fixture().await;
    let mut tx = pool.begin().await.unwrap();
    let queue = unique_name("mixed-due");

    sqlx::query(
        "INSERT INTO servlet_jobs.jobs
             (queue, payload, status, attempt, available_at, lease_expires_at)
         VALUES
             ($1, 'retry', 'pending', 2, now() - INTERVAL '30 seconds', NULL),
             ($1, 'expired', 'running', 1,
                  now() - INTERVAL '90 seconds', now() - INTERVAL '20 seconds'),
             ($1, 'fresh', 'pending', 0, now() - INTERVAL '10 seconds', NULL),
             ($1, 'last', 'running', 2,
                  now() - INTERVAL '120 seconds', now() - INTERVAL '5 seconds'),
             ($1, 'future', 'pending', 0, now() + INTERVAL '1 day', NULL)",
    )
    .bind(&queue)
    .execute(&mut *tx)
    .await
    .unwrap();

    for (expected_attempt, expected_payload) in [
        (2, None),
        (2, Some("expired")),
        (1, Some("fresh")),
        (2, None),
    ] {
        let (_, attempt, payload) = sqlx::query_as::<_, (i64, i32, Option<String>)>(CLAIM)
            .bind(&queue)
            .bind(600_000_i64)
            .bind(2_i32)
            .fetch_one(&mut *tx)
            .await
            .unwrap();

        assert_eq!(attempt, expected_attempt);
        assert_eq!(payload.as_deref(), expected_payload);
    }

    let idle = sqlx::query_as::<_, (i64, i32, Option<String>)>(CLAIM)
        .bind(&queue)
        .bind(600_000_i64)
        .bind(2_i32)
        .fetch_optional(&mut *tx)
        .await
        .unwrap();
    assert!(idle.is_none());

    let failures = sqlx::query_as::<_, (String, String)>(
        "SELECT payload, failure_reason FROM servlet_jobs.jobs
         WHERE queue = $1 AND status = 'failed'
         ORDER BY payload",
    )
    .bind(&queue)
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    let failures: Vec<_> = failures
        .iter()
        .map(|(payload, reason)| (payload.as_str(), reason.as_str()))
        .collect();
    assert_eq!(
        failures,
        [("last", "lease_expired"), ("retry", "attempts_exhausted")]
    );

    tx.rollback().await.unwrap();
}
