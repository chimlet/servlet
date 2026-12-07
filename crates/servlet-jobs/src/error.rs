use std::fmt;

/// An error configuring or running a PostgreSQL queue.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The queue name does not fit the documented length or character rules.
    InvalidQueueName,
    /// The encoded job payload exceeds 64 KiB.
    PayloadTooLarge,
    /// The job payload could not be serialized.
    Encode(serde_json::Error),
    /// A PostgreSQL operation failed.
    Database(sqlx::Error),
    /// A PostgreSQL operation passed its configured deadline.
    DatabaseTimeout(&'static str),
    /// The worker requires the queue eligibility index migration.
    EligibilityMigrationRequired,
    /// The worker requires the durable dispatch checkpoint migration.
    DispatchMigrationRequired,
    /// The worker configuration is invalid.
    InvalidWorkerConfig(&'static str),
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidQueueName => formatter.write_str("invalid job queue name"),
            Self::PayloadTooLarge => formatter.write_str("encoded job payload exceeds 64 KiB"),
            Self::Encode(_) => formatter.write_str("job payload encoding failed"),
            Self::Database(_) => formatter.write_str("PostgreSQL job operation failed"),
            Self::DatabaseTimeout(operation) => {
                write!(formatter, "PostgreSQL job operation timed out: {operation}")
            }
            Self::EligibilityMigrationRequired => {
                formatter.write_str("apply the job eligibility migration before starting workers")
            }
            Self::DispatchMigrationRequired => {
                formatter.write_str("apply the job dispatch migration before starting workers")
            }
            Self::InvalidWorkerConfig(reason) => {
                write!(formatter, "invalid job worker configuration: {reason}")
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Encode(error) => Some(error),
            Self::Database(error) => Some(error),
            _ => None,
        }
    }
}

impl From<sqlx::Error> for Error {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}
