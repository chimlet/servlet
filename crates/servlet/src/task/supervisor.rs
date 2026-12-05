//! Observe every registered task's outcome, including unwinding panics.

use std::{collections::HashMap, future::Future, sync::Arc};

use tokio::task::{Id, JoinSet};
use tracing::{Dispatch, Instrument, dispatcher, instrument::WithSubscriber};

use super::Result;
use crate::{Failure, FailureKind, lifecycle::Shared};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Worker,
    Connection,
    Cleanup,
    Admin,
    Setup,
}

struct Identity {
    name: String,
    kind: Kind,
}
struct Finished {
    result: Result,
    before_shutdown: bool,
}

/// A joined result whose identity stays registered until cutoff accounting finishes.
pub(crate) struct Completion(std::result::Result<(Id, Finished), tokio::task::JoinError>);

pub(crate) struct Supervisor {
    tasks: JoinSet<Finished>,
    task_dispatch: Dispatch,
    identities: HashMap<Id, Identity>,
    connections: usize,
    admins: usize,
    #[cfg(test)]
    pending_materializations: std::cell::Cell<usize>,
}

impl Supervisor {
    pub(crate) fn new() -> Self {
        Self {
            tasks: JoinSet::new(),
            task_dispatch: dispatcher::get_default(Clone::clone),
            identities: HashMap::new(),
            connections: 0,
            admins: 0,
            #[cfg(test)]
            pending_materializations: std::cell::Cell::new(0),
        }
    }

    pub(crate) fn worker<F>(&mut self, name: String, shared: Arc<Shared>, future: F)
    where
        F: Future<Output = Result> + Send + 'static,
    {
        self.spawn(name, Kind::Worker, shared, future);
    }

    pub(crate) fn connection<F>(&mut self, shared: Arc<Shared>, future: F)
    where
        F: Future<Output = Result> + Send + 'static,
    {
        self.spawn("http connection".into(), Kind::Connection, shared, future);
        self.connections += 1;
    }

    pub(crate) fn admin<F>(&mut self, shared: Arc<Shared>, future: F)
    where
        F: Future<Output = Result> + Send + 'static,
    {
        self.spawn("admin connection".into(), Kind::Admin, shared, future);
        self.admins += 1;
    }
    pub(crate) fn admins(&self) -> usize {
        self.admins
    }

    pub(crate) fn cleanup<F>(&mut self, name: String, shared: Arc<Shared>, future: F)
    where
        F: Future<Output = Result> + Send + 'static,
    {
        self.spawn(name, Kind::Cleanup, shared, future);
    }

    pub(crate) fn setup<F>(&mut self, shared: Arc<Shared>, future: F)
    where
        F: Future<Output = Result> + Send + 'static,
    {
        self.spawn("setup".into(), Kind::Setup, shared, future);
    }

    pub(crate) fn is_setup(&self, completion: &Completion) -> bool {
        let id = match &completion.0 {
            Ok((id, _)) => *id,
            Err(error) => error.id(),
        };
        self.identities
            .get(&id)
            .is_some_and(|identity| identity.kind == Kind::Setup)
    }

    fn spawn<F>(&mut self, name: String, kind: Kind, shared: Arc<Shared>, future: F)
    where
        F: Future<Output = Result> + Send + 'static,
    {
        let application = &shared.name;
        let task_shared = shared.clone();
        let observed = async move {
            let result = future.await;
            Finished {
                result,
                before_shutdown: !task_shared.shutdown.is_cancelled(),
            }
        };
        let handle = match kind {
            Kind::Worker | Kind::Cleanup | Kind::Setup => {
                let span = dispatcher::with_default(
                    &self.task_dispatch,
                    || tracing::info_span!("servlet.task", task.name = %name, application = %application),
                );
                self.tasks.spawn(
                    observed
                        .instrument(span)
                        .with_subscriber(self.task_dispatch.clone()),
                )
            }
            Kind::Connection | Kind::Admin => self.tasks.spawn(observed),
        };
        self.identities.insert(handle.id(), Identity { name, kind });
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }
    pub(crate) fn connections(&self) -> usize {
        self.connections
    }
    pub(crate) fn abort_all(&mut self) {
        self.tasks.abort_all();
    }

    pub(crate) fn pending(&self, kind: FailureKind) -> Vec<Failure> {
        self.identities
            .values()
            .map(|identity| {
                #[cfg(test)]
                self.pending_materializations
                    .set(self.pending_materializations.get() + 1);
                Failure {
                    component: identity.name.clone(),
                    kind: kind.clone(),
                }
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn pending_materializations(&self) -> usize {
        self.pending_materializations.get()
    }

    /// Cancellation-safe join; retain the single identity until it is accounted for.
    pub(crate) async fn join(&mut self) -> Option<Completion> {
        self.tasks.join_next_with_id().await.map(Completion)
    }

    /// Called only when nonempty. Successful task completion returns no failure.
    pub(crate) async fn next(&mut self) -> Option<Failure> {
        let completion = self.join().await?;
        self.completed(completion)
    }

    /// Collect already-ready outcomes without waiting beyond a phase cutoff.
    pub(crate) fn drain_ready(&mut self, failures: &mut Vec<Failure>) {
        while let Some(completion) = self.tasks.try_join_next_with_id() {
            if let Some(failure) = self.completed(Completion(completion)) {
                failures.push(failure);
            }
        }
    }

    pub(crate) fn completed(&mut self, Completion(completion): Completion) -> Option<Failure> {
        let id = match &completion {
            Ok((id, _)) => *id,
            Err(error) => error.id(),
        };
        let identity = self.identities.remove(&id)?;
        if identity.kind == Kind::Connection {
            self.connections -= 1;
        }
        if identity.kind == Kind::Admin {
            self.admins -= 1;
        }
        let kind = match completion {
            Ok((_, finished)) => match finished.result {
                Err(error) => Some(FailureKind::Error(error.to_string())),
                Ok(()) if identity.kind == Kind::Worker && finished.before_shutdown => {
                    Some(FailureKind::UnexpectedExit)
                }
                Ok(()) => None,
            },
            Err(error) if error.is_cancelled() => None,
            Err(_) => Some(FailureKind::Panicked),
        };
        if identity.kind == Kind::Worker {
            tracing::info!(worker = %identity.name, failed = kind.is_some(), "worker finished");
        }
        kind.map(|kind| Failure {
            component: identity.name,
            kind,
        })
    }
}
