//! Run one job at a time under Servlet's worker supervisor.

use std::{future::Future, time::Duration};

use serde::de::DeserializeOwned;
use servlet::{
    task::{self, PollOutcome, PollPolicy, PollShutdown, WorkerContext},
    time::{Instant, timeout, timeout_at},
};

use crate::{DispatchCheckpoint, DispatchOutcome, Error, Queue, queue::ClaimOutcome};

/// A claimed job passed to the worker's handler.
#[derive(Debug)]
pub struct Job<T> {
    /// Persistent job identifier. Use it to derive a delivery idempotency key.
    pub id: i64,
    /// One-based claim number, including claims whose worker disappeared.
    pub attempt: i32,
    /// Deserialized data from the queue.
    pub payload: T,
}

/// Timing and retry policy for one supervised runner.
///
/// Use the same attempt limit on every replica consuming a queue.
#[derive(Clone, Copy, Debug)]
pub struct WorkerConfig {
    /// Delay before polling again after finding no work.
    pub idle_interval: Duration,
    /// Limit for each database operation, including time waiting for a connection.
    pub database_timeout: Duration,
    /// Maximum time allowed for the handler future.
    pub attempt_timeout: Duration,
    /// How long PostgreSQL protects a claim before another worker may recover it.
    ///
    /// Must exceed the attempt timeout plus two database timeouts.
    pub lease_duration: Duration,
    /// Delay before a failed job becomes eligible for another claim.
    pub retry_delay: Duration,
    /// Total claims allowed before a job reaches terminal failure.
    pub max_attempts: i32,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            idle_interval: Duration::from_millis(250),
            database_timeout: Duration::from_secs(5),
            attempt_timeout: Duration::from_secs(30),
            lease_duration: Duration::from_secs(60),
            retry_delay: Duration::from_secs(5),
            max_attempts: 5,
        }
    }
}

struct RunConfig {
    config: WorkerConfig,
    lease_ms: i64,
    retry_delay_ms: i64,
}

impl RunConfig {
    fn validate(config: WorkerConfig) -> Result<Self, Error> {
        let now = Instant::now();
        if [
            config.idle_interval,
            config.database_timeout,
            config.attempt_timeout,
            config.lease_duration,
        ]
        .into_iter()
        .any(|duration| duration.is_zero() || now.checked_add(duration).is_none())
        {
            return Err(Error::InvalidWorkerConfig(
                "polling, operation, and lease durations must be positive and representable",
            ));
        }

        let required_lease = config
            .database_timeout
            .checked_mul(2)
            .and_then(|reserve| reserve.checked_add(config.attempt_timeout));
        if required_lease.is_none_or(|required| config.lease_duration <= required) {
            return Err(Error::InvalidWorkerConfig(
                "lease must exceed the attempt timeout plus two database timeouts",
            ));
        }
        if config.max_attempts <= 0 {
            return Err(Error::InvalidWorkerConfig("max_attempts must be positive"));
        }

        // Round up so storing a sub-millisecond interval cannot shorten the policy.
        let lease_ms = postgres_millis(config.lease_duration)?;
        let retry_delay_ms = postgres_millis(config.retry_delay)?;
        Ok(Self {
            config,
            lease_ms,
            retry_delay_ms,
        })
    }
}

fn postgres_millis(duration: Duration) -> Result<i64, Error> {
    i64::try_from(duration.as_nanos().div_ceil(1_000_000))
        .map_err(|_| Error::InvalidWorkerConfig("lease and retry delay must fit in milliseconds"))
}

impl<T: DeserializeOwned> Queue<T> {
    /// Run a queue handler inside a Servlet worker until shutdown.
    ///
    /// Register this future with `App::worker_with_state` or `App::worker`. The
    /// worker checks the queue migrations before readiness. It claims at
    /// most one job at a time. Handler errors and timeouts retry up to the limit,
    /// and unreadable payloads fail permanently. Database errors and panics reach
    /// the Servlet supervisor.
    ///
    /// Delivery is at least once. Handlers must tolerate redelivery, including
    /// after an external action succeeds but the worker fails to record it.
    /// Shutdown stops new claims and gives the active attempt the existing
    /// Servlet drain budget. An interrupted claim remains recoverable by lease
    /// expiry, subject to its attempt limit.
    pub async fn run<H, Fut>(
        &self,
        ctx: &WorkerContext,
        config: WorkerConfig,
        handler: H,
    ) -> task::Result
    where
        H: Fn(Job<T>) -> Fut + Sync,
        Fut: Future<Output = task::Result>,
    {
        self.run_handler(ctx, config, |job| {
            let attempt = handler(job);
            async move { attempt.await.map(|()| DispatchOutcome::Completed) }
        })
        .await
    }

    /// Run a handler that can checkpoint one external effect per job.
    ///
    /// Use [DispatchCheckpoint::mark_dispatched] immediately before the effect.
    /// If a committed checkpoint is followed by a handler error, timeout, or
    /// lease expiry, the job reaches `unknown` and the worker stops retrying it.
    /// The handler can also return [DispatchOutcome::Unknown] explicitly.
    /// An error before the checkpoint uses the ordinary retry policy.
    ///
    /// Run every replica consuming this queue with this handler before
    /// enabling checkpointed work. Use a separate queue name when rolling
    /// out dispatch handlers alongside older handlers.
    pub async fn run_with_dispatch<H, Fut>(
        &self,
        ctx: &WorkerContext,
        config: WorkerConfig,
        handler: H,
    ) -> task::Result
    where
        H: Fn(Job<T>, DispatchCheckpoint) -> Fut + Sync,
        Fut: Future<Output = Result<DispatchOutcome, task::BoxError>>,
    {
        self.run_handler(ctx, config, |job| {
            let checkpoint = DispatchCheckpoint::new(self.name(), job.id, job.attempt);
            handler(job, checkpoint)
        })
        .await
    }

    async fn run_handler<H, Fut>(
        &self,
        ctx: &WorkerContext,
        config: WorkerConfig,
        handler: H,
    ) -> task::Result
    where
        H: Fn(Job<T>) -> Fut + Sync,
        Fut: Future<Output = Result<DispatchOutcome, task::BoxError>>,
    {
        let options = RunConfig::validate(config)?;
        timeout(config.database_timeout, self.check_schema())
            .await
            .map_err(|_| Error::DatabaseTimeout("check schema"))??;

        ctx.poll(
            PollPolicy {
                idle_interval: config.idle_interval,
                shutdown: PollShutdown::FinishAttempt,
            },
            None,
            || self.run_one(ctx, &options, &handler),
        )
        .await
    }

    async fn run_one<H, Fut>(
        &self,
        ctx: &WorkerContext,
        options: &RunConfig,
        handler: &H,
    ) -> Result<PollOutcome, task::BoxError>
    where
        H: Fn(Job<T>) -> Fut + Sync,
        Fut: Future<Output = Result<DispatchOutcome, task::BoxError>>,
    {
        if ctx.shutdown().is_requested() {
            return Ok(PollOutcome::Idle);
        }

        let config = options.config;
        let claim_started = Instant::now();
        let claim = timeout(
            config.database_timeout,
            self.claim(options.lease_ms, config.max_attempts),
        )
        .await
        .map_err(|_| Error::DatabaseTimeout("claim"))??;
        let claim = match claim {
            ClaimOutcome::Idle => return Ok(PollOutcome::Idle),
            ClaimOutcome::Reaped => return Ok(PollOutcome::Worked),
            ClaimOutcome::Claimed(claim) => claim,
        };
        // A claim already underway is part of the attempt's drain window.
        let payload = serde_json::from_str(&claim.payload);
        let retry_delay = (payload.is_ok() && claim.attempt < config.max_attempts)
            .then_some(options.retry_delay_ms);
        let result = match payload {
            Ok(payload) => {
                let now = Instant::now();
                // The database starts the lease no earlier than this claim. Reserve
                // time to record the result before the earliest possible expiry.
                let cutoff = (now + config.attempt_timeout)
                    .min(claim_started + config.lease_duration - config.database_timeout);
                if cutoff <= now {
                    Err("attempt_timeout")
                } else {
                    let job = Job {
                        id: claim.id,
                        attempt: claim.attempt,
                        payload,
                    };
                    match timeout_at(cutoff, async { handler(job).await }).await {
                        Ok(Ok(outcome)) if Instant::now() < cutoff => Ok(outcome),
                        Ok(Err(_)) if Instant::now() < cutoff => Err("handler_error"),
                        _ => Err("attempt_timeout"),
                    }
                }
            }
            Err(_) => Err("invalid_payload"),
        };

        let recorded = if matches!(result, Ok(DispatchOutcome::Completed)) {
            timeout(config.database_timeout, self.complete(&claim))
                .await
                .map_err(|_| Error::DatabaseTimeout("complete"))??
                .then(|| "completed".to_owned())
        } else {
            let reason = result.err();
            let force_unknown = reason.is_none();
            timeout(
                config.database_timeout,
                self.fail(
                    &claim,
                    retry_delay,
                    reason.unwrap_or("handler_reported_unknown"),
                    force_unknown,
                ),
            )
            .await
            .map_err(|_| Error::DatabaseTimeout("record failure"))??
        };
        let outcome = match recorded.as_deref() {
            Some("pending") => "retry_scheduled",
            Some(status) => status,
            None => "lease_lost",
        };
        if matches!(outcome, "failed" | "unknown" | "lease_lost") {
            servlet::warn!(
                worker = ctx.name(),
                job_id = claim.id,
                attempt = claim.attempt,
                outcome,
                "job attempt finished"
            );
        } else {
            servlet::debug!(
                worker = ctx.name(),
                job_id = claim.id,
                attempt = claim.attempt,
                outcome,
                "job attempt finished"
            );
        }

        Ok(PollOutcome::Worked)
    }
}
