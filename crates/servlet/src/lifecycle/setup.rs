//! Setup uses the coordinator's startup cutoff and supervised task ownership.

use super::{
    driver::Driver,
    listeners::{self, Listeners},
};
use crate::{Failure, FailureKind, setup::SetupContext, task::Shutdown};
use std::panic::{AssertUnwindSafe, catch_unwind};
use tokio::{sync::oneshot, time::Instant};

impl Driver {
    pub(super) async fn run_setup(
        &mut self,
        listeners: &mut Listeners,
    ) -> Result<(), Vec<Failure>> {
        let Some(factory) = self.registration.setup.take() else {
            return Ok(());
        };
        let deadline = self.startup_deadline();
        if self.shared.shutdown.is_cancelled() {
            return Err(failed(FailureKind::StartupCancelled));
        }
        if Instant::now() >= deadline {
            return Err(failed(FailureKind::StartupTimeout));
        }
        let context = SetupContext {
            role: self.registration.role,
            status: crate::LifecycleStatus {
                shared: self.shared.clone(),
            },
            component_name: self.registration.component_name.clone(),
            resources: self.resources.clone(),
            metrics: self.shared.app_metrics.clone(),
            deadline,
            shutdown: Shutdown {
                token: self.shared.shutdown.clone(),
            },
        };
        let (sender, mut router) = oneshot::channel();
        self.tasks.setup(self.shared.clone(), async move {
            let initialized = factory(context).await?;
            let _ = sender.send(initialized);
            Ok(())
        });
        loop {
            tokio::select! {
                biased;
                () = self.shared.shutdown.cancelled() => return Err(failed(FailureKind::StartupCancelled)),
                () = tokio::time::sleep_until(deadline) => return Err(failed(FailureKind::StartupTimeout)),
                Some(completion) = self.tasks.join(), if !self.tasks.is_empty() => {
                    let completed_setup = self.tasks.is_setup(&completion);
                    let failure = self.tasks.completed(completion);
                    if Instant::now() >= deadline {
                        let mut failures = failed(FailureKind::StartupTimeout);
                        failures.extend(failure);
                        return Err(failures);
                    }
                    if let Some(failure) = failure { return Err(vec![failure]); }
                    if completed_setup {
                        self.resources.seal();
                        let router = router.try_recv().map_err(|_| failed(FailureKind::StartupCancelled))?;
                        if self.registration.role.includes_api() {
                            self.router = catch_unwind(AssertUnwindSafe(|| self.router.clone().merge(router)))
                                .map_err(|_| failed(FailureKind::Panicked))?;
                        }
                        return Ok(());
                    }
                }
                accepted = listeners::accept(&mut listeners.admin) => {
                    if let Err(failure) = self.accept_admin(accepted, listeners) { return Err(vec![failure]); }
                }
            }
        }
    }
}

fn failed(kind: FailureKind) -> Vec<Failure> {
    vec![Failure {
        component: "setup".into(),
        kind,
    }]
}

#[cfg(test)]
#[path = "setup_test.rs"]
mod setup_test;
