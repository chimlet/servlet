//! Type erasure stays at the runtime boundary, not in application dependencies.

use std::{future::Future, pin::Pin};

use super::{Result, WorkerContext};

pub(crate) type Work = Pin<Box<dyn Future<Output = Result> + Send>>;

pub(crate) struct Worker {
    pub name: String,
    pub factory: Box<dyn FnOnce(WorkerContext) -> Work + Send>,
    pub runs_in_api: bool,
}

pub(crate) type CleanupFactory = Box<dyn FnOnce() -> Work + Send>;

pub(crate) struct Cleanup {
    pub name: String,
    pub factory: CleanupFactory,
}
