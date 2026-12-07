//! Workspace checks with synthetic membership and a local request budget.

mod api;

use std::time::Duration;

use servlet_api::rate_limit::RateLimitConfig;

#[servlet::main]
async fn main() -> servlet::task::Result {
    api::app(RateLimitConfig {
        requests: 2,
        window: Duration::from_secs(60),
        max_tenants: 128,
    })?
    .run()
    .await?;
    Ok(())
}
