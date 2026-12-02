//! Explicit process bootstrap and signal ownership.

mod bootstrap;
mod signals;

pub use bootstrap::Bootstrap;
use std::future::Future;

use axum::Router;

use crate::{Error, Failure, FailureKind, Result, app::Registration, lifecycle::launch};

/// Run an entry point with the default process-owned telemetry and executor.
///
/// Used by `#[servlet::main]`; equivalent to [`Bootstrap::new().block_on`](Bootstrap::block_on).
/// Subscriber installation errors are returned before polling the future.
/// Use an explicit [`Bootstrap`] to configure log formatting, filtering, or host-owned telemetry.
pub fn block_on<F, T, E>(future: F) -> std::result::Result<T, E>
where
    F: Future<Output = std::result::Result<T, E>>,
    E: From<Error>,
{
    Bootstrap::new().block_on(future)
}

pub(crate) async fn run_app(mut registration: Registration, router: Router) -> Result<()> {
    tokio::runtime::Handle::try_current().map_err(|_| Error::NoRuntime)?;
    let signal_future = match signals::install() {
        Ok(signal) => signal,
        Err(error) => {
            registration.startup_error = Some(Error::Io("install signal handlers", error));
            let (running, _) = launch(registration, router)?;
            return running.wait().await;
        }
    };
    let (running, _ready) = launch(registration, router)?;
    let handle = running.handle();
    let mut completion = Box::pin(running.wait());
    tokio::select! {
        result = &mut completion => result,
        signal = signal_future => {
            handle.shutdown();
            let result = completion.await;
            if let Err(error) = signal {
                let mut failures = vec![Failure { component: "signals".into(), kind: FailureKind::Error(error.to_string()) }];
                match result {
                    Err(Error::Lifecycle(observed)) => failures.extend(observed),
                    Err(error) => failures.push(Failure { component: "coordinator".into(), kind: FailureKind::Error(error.to_string()) }),
                    Ok(()) => {}
                }
                Err(Error::Lifecycle(failures))
            } else { result }
        }
    }
}
