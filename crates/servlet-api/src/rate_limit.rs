//! Bounded, per-process request limits for authorized tenants.

mod local;

use axum::{
    Extension,
    extract::{Request, State, rejection::ExtensionRejection},
    middleware::Next,
    response::{IntoResponse, Response},
};
use recourse::{
    diagnostic::NoEvidence,
    fault::PrivateReport,
    http::{HttpProblemType, RetryAfter, RetryAfterPolicy},
};
use recourse_axum::ProblemContext;

pub use local::{
    InvalidTenantKey, LocalRateLimiter, RateLimitConfig, RateLimitConfigError, RateLimitRejection,
    TenantKey,
};

/// Applies a local request budget to an authorized tenant.
///
/// Install via [`axum::middleware::from_fn_with_state`] inside the authorization
/// layer. Authorization must insert the canonical [`TenantKey`] as a request
/// extension after verifying access. A missing key produces the configured
/// internal Recourse fault and prevents the handler from running.
///
/// Register both diagnostics in the enclosing Recourse layer. `L` reports an
/// exhausted tenant budget (429) and `U` reports that the table has no free slot
/// for a new tenant (503). Both include a `Retry-After` delay.
pub async fn limit_tenant<L, U>(
    State(limiter): State<LocalRateLimiter>,
    problems: ProblemContext<L::Catalog>,
    tenant: Result<Extension<TenantKey>, ExtensionRejection>,
    request: Request,
    next: Next,
) -> Response
where
    L: HttpProblemType<Evidence = NoEvidence, Policy = RetryAfterPolicy<429>>,
    U: HttpProblemType<Catalog = L::Catalog, Evidence = NoEvidence, Policy = RetryAfterPolicy<503>>,
{
    let Extension(tenant) = match tenant {
        Ok(tenant) => tenant,
        Err(error) => {
            return problems
                .internal_fault(PrivateReport::new(error))
                .into_response();
        }
    };

    match limiter.check(&tenant) {
        Ok(()) => next.run(request).await,
        Err(RateLimitRejection::TenantLimit { retry_after }) => problems
            .problem_with::<L>(NoEvidence, RetryAfter::after(retry_after))
            .into_response(),
        Err(RateLimitRejection::Capacity { retry_after }) => problems
            .problem_with::<U>(NoEvidence, RetryAfter::after(retry_after))
            .into_response(),
    }
}
