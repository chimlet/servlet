use std::{io, marker::PhantomData};

use serde::Serialize;
use servlet::sql::with_connection;
use sqlx::{Connection, PgPool, Postgres, Transaction};

use crate::Error;

const MAX_PAYLOAD_BYTES: usize = 64 * 1024;

/// A named PostgreSQL queue for payloads of type `T`.
///
/// Producers and workers must use the same name and compatible payload types.
/// Give incompatible payload versions distinct queue names.
pub struct Queue<T> {
    pool: PgPool,
    name: String,
    payload: PhantomData<fn() -> T>,
}

impl<T> Clone for Queue<T> {
    fn clone(&self) -> Self {
        Self {
            pool: self.pool.clone(),
            name: self.name.clone(),
            payload: PhantomData,
        }
    }
}

impl<T> Queue<T> {
    /// Create a handle for a named queue. Names are 1 to 64 ASCII letters,
    /// digits, periods, underscores, or hyphens.
    pub fn new(pool: PgPool, name: impl Into<String>) -> Result<Self, Error> {
        let name = name.into();
        if !(1..=64).contains(&name.len())
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        {
            return Err(Error::InvalidQueueName);
        }
        Ok(Self {
            pool,
            name,
            payload: PhantomData,
        })
    }

    /// Insert a job in the caller's existing PostgreSQL transaction.
    ///
    /// Use a transaction from the same database as the queue's pool. The job
    /// becomes visible to workers when the caller commits. A rollback removes
    /// both the job and the caller's other changes. The returned ID is useful
    /// as a stable identifier across attempts once the transaction commits.
    ///
    /// The JSON payload is capped at 64 KiB before the insert. The caller owns
    /// the deadline and transaction error handling for this operation.
    pub async fn enqueue(
        &self,
        transaction: &mut Transaction<'_, Postgres>,
        payload: &T,
    ) -> Result<i64, Error>
    where
        T: Serialize,
    {
        let payload = encode(payload)?;
        let id = sqlx::query_scalar(
            "INSERT INTO servlet_jobs.jobs (queue, payload)
             VALUES ($1, $2)
             RETURNING id",
        )
        .bind(&self.name)
        .bind(payload)
        .fetch_one(&mut **transaction)
        .await?;
        Ok(id)
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) async fn check_schema(&self) -> Result<(), Error> {
        let (indexed, dispatch_ready): (bool, bool) = with_connection(&self.pool, |connection| {
            Box::pin(async move {
                sqlx::query(
                    "SELECT id, queue, payload, status, attempt, available_at, lease_expires_at,
                            finished_at, failure_reason
                     FROM servlet_jobs.jobs
                     LIMIT 0",
                )
                .execute(&mut *connection)
                .await?;
                sqlx::query_as(
                    "SELECT EXISTS (
                         SELECT 1 FROM pg_catalog.pg_index
                         WHERE indexrelid = pg_catalog.to_regclass('servlet_jobs.jobs_eligible')
                           AND indrelid = 'servlet_jobs.jobs'::regclass
                           AND indisvalid
                     ), EXISTS (
                         SELECT 1 FROM pg_catalog.pg_constraint
                         WHERE conrelid = 'servlet_jobs.jobs'::regclass
                           AND conname = 'jobs_dispatch_attempt_check'
                           AND contype = 'c'
                           AND convalidated
                     )",
                )
                .fetch_one(connection)
                .await
            })
        })
        .await?;
        if !indexed {
            return Err(Error::EligibilityMigrationRequired);
        }
        if !dispatch_ready {
            return Err(Error::DispatchMigrationRequired);
        }
        Ok(())
    }

    pub(crate) async fn claim(
        &self,
        lease_ms: i64,
        max_attempts: i32,
    ) -> Result<ClaimOutcome, Error> {
        let queue = self.name.clone();
        let row = with_connection(&self.pool, move |connection| {
            Box::pin(async move {
                let mut transaction = connection.begin().await?;
                let row =
                    sqlx::query_as::<_, (i64, i32, Option<String>)>(include_str!("claim.sql"))
                        .bind(queue)
                        .bind(lease_ms)
                        .bind(max_attempts)
                        .fetch_optional(&mut *transaction)
                        .await?;
                transaction.commit().await?;
                Ok(row)
            })
        })
        .await?;

        Ok(match row {
            Some((id, attempt, Some(payload))) => ClaimOutcome::Claimed(Claim {
                id,
                attempt,
                payload,
            }),
            Some((_, _, None)) => ClaimOutcome::Reaped,
            None => ClaimOutcome::Idle,
        })
    }

    pub(crate) async fn complete(&self, claim: &Claim) -> Result<bool, Error> {
        // Check the expiry after obtaining the row lock. A blocked updater
        // must not finish a claim that expired while waiting for the lock.
        let queue = self.name.clone();
        let (id, attempt) = (claim.id, claim.attempt);
        let result = with_connection(&self.pool, move |connection| {
            Box::pin(
                sqlx::query(
                    "WITH locked AS MATERIALIZED (
                             SELECT id, lease_expires_at
                             FROM servlet_jobs.jobs
                             WHERE queue = $1 AND id = $2 AND attempt = $3 AND status = 'running'
                             FOR UPDATE
                         )
                         UPDATE servlet_jobs.jobs AS job
                         SET status = 'completed', lease_expires_at = NULL,
                             finished_at = clock_timestamp(), failure_reason = NULL
                         FROM locked
                         WHERE job.id = locked.id AND locked.lease_expires_at > clock_timestamp()",
                )
                .bind(queue)
                .bind(id)
                .bind(attempt)
                .execute(connection),
            )
        })
        .await?;

        Ok(result.rows_affected() == 1)
    }

    pub(crate) async fn fail(
        &self,
        claim: &Claim,
        retry_after_ms: Option<i64>,
        reason: &'static str,
        force_unknown: bool,
    ) -> Result<Option<String>, Error> {
        let queue = self.name.clone();
        let (id, attempt) = (claim.id, claim.attempt);
        let status = with_connection(&self.pool, move |connection| {
            Box::pin(
                sqlx::query_scalar(
                    "WITH locked AS MATERIALIZED (
                             SELECT id, lease_expires_at, CASE
                                 WHEN dispatch_attempt IS NOT NULL OR $6 THEN 'unknown'
                                 WHEN $4::bigint IS NULL THEN 'failed'
                                 ELSE 'pending'
                             END AS next_status
                             FROM servlet_jobs.jobs
                             WHERE queue = $1 AND id = $2 AND attempt = $3 AND status = 'running'
                             FOR UPDATE
                         )
                         UPDATE servlet_jobs.jobs AS job
                         SET status = locked.next_status,
                             available_at = CASE WHEN locked.next_status = 'pending'
                                 THEN clock_timestamp() + $4::bigint * INTERVAL '1 millisecond'
                                 ELSE job.available_at END,
                             lease_expires_at = NULL,
                             finished_at = CASE WHEN locked.next_status <> 'pending'
                                 THEN clock_timestamp() END,
                             failure_reason = $5
                         FROM locked
                         WHERE job.id = locked.id AND locked.lease_expires_at > clock_timestamp()
                         RETURNING job.status",
                )
                .bind(queue)
                .bind(id)
                .bind(attempt)
                .bind(retry_after_ms)
                .bind(reason)
                .bind(force_unknown)
                .fetch_optional(connection),
            )
        })
        .await?;

        Ok(status)
    }
}

pub(crate) async fn mark_dispatched(
    transaction: &mut Transaction<'_, Postgres>,
    queue: &str,
    id: i64,
    attempt: i32,
) -> Result<bool, Error> {
    // Keep the same fence as completion, including expiry after the row lock.
    let result = sqlx::query(
        "WITH locked AS MATERIALIZED (
             SELECT id, lease_expires_at
             FROM servlet_jobs.jobs
             WHERE queue = $1 AND id = $2 AND attempt = $3 AND status = 'running'
               AND dispatch_attempt IS NULL
             FOR UPDATE
         )
         UPDATE servlet_jobs.jobs AS job SET dispatch_attempt = $3
         FROM locked
         WHERE job.id = locked.id AND locked.lease_expires_at > clock_timestamp()",
    )
    .bind(queue)
    .bind(id)
    .bind(attempt)
    .execute(&mut **transaction)
    .await?;
    Ok(result.rows_affected() == 1)
}

pub(crate) enum ClaimOutcome {
    Idle,
    Reaped,
    Claimed(Claim),
}

pub(crate) struct Claim {
    pub(crate) id: i64,
    pub(crate) attempt: i32,
    pub(crate) payload: String,
}

#[derive(Default)]
struct Payload {
    bytes: Vec<u8>,
    oversized: bool,
}

impl io::Write for Payload {
    fn write(&mut self, chunk: &[u8]) -> io::Result<usize> {
        if self.oversized || chunk.len() > MAX_PAYLOAD_BYTES - self.bytes.len() {
            self.oversized = true;
            return Err(io::Error::other("job payload exceeds configured maximum"));
        }
        self.bytes.extend_from_slice(chunk);
        Ok(chunk.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encode<T: Serialize>(value: &T) -> Result<String, Error> {
    let mut payload = Payload::default();
    let result = serde_json::to_writer(&mut payload, value);
    if payload.oversized {
        return Err(Error::PayloadTooLarge);
    }
    result.map_err(Error::Encode)?;
    let encoded = String::from_utf8(payload.bytes).map_err(|error| {
        Error::Encode(serde_json::Error::io(io::Error::new(
            io::ErrorKind::InvalidData,
            error.utf8_error(),
        )))
    })?;
    Ok(encoded)
}

#[cfg(test)]
mod tests {
    use super::{Error, MAX_PAYLOAD_BYTES, encode};

    #[test]
    fn encoded_payload_limit_includes_json_syntax() {
        let exactly_at_limit = "x".repeat(MAX_PAYLOAD_BYTES - 2);
        assert_eq!(encode(&exactly_at_limit).unwrap().len(), MAX_PAYLOAD_BYTES);

        let one_byte_over = "x".repeat(MAX_PAYLOAD_BYTES - 1);
        assert!(matches!(
            encode(&one_byte_over),
            Err(Error::PayloadTooLarge)
        ));
    }
}
