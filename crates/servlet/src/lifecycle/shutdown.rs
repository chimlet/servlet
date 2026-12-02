//! Observation cutoffs share one absolute budget; ready errors are never discarded.
use super::{Phase, driver::Driver};
use crate::{Failure, FailureKind, task::Supervisor};
use tokio::time::{Instant, timeout_at};

impl Driver {
    pub(super) async fn finish(&mut self, failures: &mut Vec<Failure>) {
        self.shared.request_shutdown();
        self.shared.transition(Phase::Quiescing);
        let config = self.shutdown_config();
        let requested = self.shared.requested_at().unwrap_or_else(Instant::now);
        let final_deadline = requested + config.shutdown_timeout;
        let drain_deadline = final_deadline - config.cleanup_reserve;
        self.shared.transition(Phase::Draining);
        while !self.tasks.is_empty() {
            if !observe_until(
                &mut self.tasks,
                drain_deadline,
                FailureKind::DrainTimeout,
                failures,
            )
            .await
            {
                self.tasks.abort_all();
                break;
            }
        }
        self.observe_cancellation(final_deadline, failures).await;
        let mut managed = self.resources.take();
        self.shared.transition(Phase::Cleaning);
        while let Some(cleanup) = self.registration.cleanups.pop().or_else(|| managed.pop()) {
            let name = cleanup.name;
            if Instant::now() >= final_deadline {
                failures.push(Failure {
                    component: name,
                    kind: FailureKind::CleanupTimeout,
                });
                continue;
            }
            self.tasks.cleanup(name, self.shared.clone(), async move {
                (cleanup.factory)().await
            });
            if !observe_until(
                &mut self.tasks,
                final_deadline,
                FailureKind::CleanupTimeout,
                failures,
            )
            .await
            {
                self.tasks.abort_all();
                self.observe_cancellation(final_deadline, failures).await;
            }
        }
        failures.sort_by(|left, right| left.component.cmp(&right.component));
    }

    async fn observe_cancellation(&mut self, deadline: Instant, failures: &mut Vec<Failure>) {
        while !self.tasks.is_empty() {
            if !observe_until(
                &mut self.tasks,
                deadline,
                FailureKind::CancellationIncomplete,
                failures,
            )
            .await
            {
                break;
            }
        }
    }
}

async fn observe_until(
    tasks: &mut Supervisor,
    deadline: Instant,
    kind: FailureKind,
    failures: &mut Vec<Failure>,
) -> bool {
    // Join without removing its identity until the observation cutoff is checked.
    let result = if Instant::now() < deadline {
        timeout_at(deadline, tasks.join()).await.ok().flatten()
    } else {
        None
    };
    let on_time = result.is_some() && Instant::now() < deadline;
    if !on_time {
        // Includes the joined completion, if any, and all still-unobserved tasks.
        failures.extend(tasks.pending(kind));
    }
    if let Some(completion) = result
        && let Some(failure) = tasks.completed(completion)
    {
        failures.push(failure);
    }
    if !on_time {
        tasks.drain_ready(failures);
    }
    on_time
}

#[cfg(test)]
#[path = "shutdown_test.rs"]
mod shutdown_test;
