//! Operation failures expose native SQLx errors only through an explicit accessor.

/// A bounded operation's outcome; neither Display nor Debug exposes SQL or binds.
#[non_exhaustive]
pub enum PgOperationError {
    /// The requested absolute deadline is more than 24 hours away.
    InvalidDeadline,
    /// The original deadline expired, including during pool acquisition.
    Deadline,
    /// Native pool acquisition failed before the operation deadline.
    Acquire(super::Error),
    /// The application query/transaction future returned a native SQLx error.
    Query(super::Error),
}
impl PgOperationError {
    /// Explicit access to native details, which may contain sensitive server/SQL data.
    pub fn native(&self) -> Option<&super::Error> {
        match self {
            Self::Acquire(error) | Self::Query(error) => Some(error),
            _ => None,
        }
    }
}
impl std::fmt::Debug for PgOperationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::fmt::Display for PgOperationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidDeadline => "PostgreSQL operation deadline exceeds 24 hours",
            Self::Deadline => "PostgreSQL operation deadline expired",
            Self::Acquire(_) => "PostgreSQL operation acquisition failed",
            Self::Query(_) => "PostgreSQL operation query failed",
        })
    }
}
impl std::error::Error for PgOperationError {}

/// A bounded operation failure from [`super::PgOperation::run_fallible`].
///
/// Formatting this error or inspecting its error chain does not expose application
/// errors, SQL, or binds. Match on its variants to access those details explicitly.
#[non_exhaustive]
pub enum PgFallibleOperationError<E> {
    /// Acquisition or deadline failure from Servlet.
    Operation(PgOperationError),
    /// The error returned by the application callback.
    Application(E),
}

impl<E> From<PgOperationError> for PgFallibleOperationError<E> {
    fn from(error: PgOperationError) -> Self {
        Self::Operation(error)
    }
}

impl<E> std::fmt::Debug for PgFallibleOperationError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

impl<E> std::fmt::Display for PgFallibleOperationError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Operation(error) => std::fmt::Display::fmt(error, f),
            Self::Application(_) => f.write_str("PostgreSQL operation callback failed"),
        }
    }
}

impl<E> std::error::Error for PgFallibleOperationError<E> {}
