# Servlet Jobs

An opt-in PostgreSQL queue for Servlet. Commit a job with your application data, then deliver it from a supervised worker.

## Setup

Apply the migrations in order through your application's migration runner.

1. [Queue schema](migrations/0001_jobs.sql) or `servlet_jobs::MIGRATION`
2. [Eligibility index](migrations/0002_jobs_eligibility.sql) or `servlet_jobs::ELIGIBILITY_MIGRATION`
3. [Dispatch checkpoint](migrations/0003_jobs_dispatch.sql) or `servlet_jobs::DISPATCH_MIGRATION`

Apply the third migration before starting updated workers. Give producers access to enqueue and workers access to claim and update jobs.

Use the same database for your application transaction and worker pool. Use a stable queue name for each payload format, such as `notify-issue.v1`.

## Enqueue

```rust
let mut tx = db.begin().await?;
let issue = open_issue(&mut tx, input).await?;

jobs.enqueue(&mut tx, &NotifyIssue { issue_id: issue.id })
    .await?;

tx.commit().await?;
```

The producer chooses when to commit. Rolling back the transaction rolls back the job.

## Run a worker

Use Servlet's `postgres` feature for a managed pool. Register the worker before `setup`. The payload type implements Serde's `Serialize` and `Deserialize`, and the delivery function accepts `Job<NotifyIssue>` and returns `servlet::task::Result`.

```rust
use std::time::Duration;

use servlet::{App, sql::PgConfig};
use servlet_jobs::{Queue, WorkerConfig};

let app = App::<Queue<NotifyIssue>>::new("issues")
    .configure(|config| {
        config.shutdown_timeout = Duration::from_secs(50);
        config.cleanup_reserve = Duration::from_secs(5);
    })
    .worker_with_state("notifications", |jobs, ctx| async move {
        jobs.run(&ctx, WorkerConfig::default(), deliver).await
    })
    .setup(|mut ctx| async move {
        let url = std::env::var("DATABASE_URL")?;
        let config = PgConfig::new(&url, "issues")?;
        let db = ctx.postgres("database", config).await?;
        Ok(Queue::new(db, "notify-issue.v1")?)
    });

app.run().await?;
```

An API-only process can enqueue work. `All` and `Worker` processes run the registered worker. Each runner handles one job at a time. Replicas can share a queue and should use the same worker configuration. Jobs become eligible at their scheduled time or when their lease expires. Workers take the oldest eligible job first, breaking ties by ID.

The example gives workers 45 seconds to drain before cleanup. Allow for a claim, the handler, and the final database update. The default worker limits allow up to 40 seconds across those steps. Add cleanup time and scheduling margin when sizing the total shutdown budget.

## Delivery

- **At least once.** Use the job ID as part of a stable downstream idempotency key. A worker can lose its lease after sending and before recording completion.
- **Bounded attempts.** Handler errors and timeouts retry after a configured delay. Exhausted attempts stay in PostgreSQL for inspection. Manage finished rows with your application's retention policy.
- **Graceful shutdown.** Workers stop taking work and finish their current attempt within Servlet's drain budget. Another worker can recover unfinished work when its lease expires.

## Checkpoint an external dispatch

Use `Queue::run_with_dispatch` for a queue whose jobs each perform one external effect. Run all workers on that queue with the dispatch-aware handler before enabling the feature. Use a new queue name to run it alongside workers that use the original handler.

```rust
use servlet_jobs::DispatchOutcome;

jobs.run_with_dispatch(&ctx, config, |job, checkpoint| {
    let db = db.clone();
    async move {
        let mut tx = db.begin().await?;
        if !checkpoint.mark_dispatched(&mut tx).await? {
            return Err(std::io::Error::other("dispatch checkpoint unavailable").into());
        }
        tx.commit().await?;

        deliver(job).await?;
        Ok(DispatchOutcome::Completed)
    }
}).await?;
```

Commit the checkpoint immediately before I/O. A rejected checkpoint or unconfirmed commit must stop the handler before I/O. The checkpoint means dispatch may have occurred, including when a worker stops just before the call.

Before the committed checkpoint, handler errors, timeouts, and expired leases use the ordinary retry policy. After it, any such interruption settles the same attempt as terminal `unknown` without another dispatch. A confirmed successful handler settles as completed. A handler may also return `DispatchOutcome::Unknown` when it knows the result is uncertain. Inspect `unknown` jobs through your application's recovery process.
