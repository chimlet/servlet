use axum::{
    Extension, Json, Router,
    extract::{Path, Request},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use recourse::{
    catalog::{Catalog, CatalogSpec, CodeNumber},
    diagnostic::{DiagnosticType, NoEvidence},
    fault::PrivateReport,
    http::{Fixed, HttpProblemType, RetryAfterPolicy},
};
use recourse_axum::{ProblemContext, RecourseLayer, UlidRequestIds};
use serde::Serialize;
use servlet::{App, task, web::with_recourse};
use servlet_api::rate_limit::{LocalRateLimiter, RateLimitConfig, TenantKey, limit_tenant};

enum WorkspaceCatalog {}

impl CatalogSpec for WorkspaceCatalog {
    const NAME: &'static str = "workspace-checks";
    const PREFIX: &'static str = "WKS";
    const TYPE_BASE: &'static str = "https://example.invalid/workspace-checks/problems/";
}

enum WorkspaceRateLimited {}

impl DiagnosticType for WorkspaceRateLimited {
    type Catalog = WorkspaceCatalog;
    type Evidence = NoEvidence;
    const NUMBER: CodeNumber = CodeNumber::new(1001);
    const TITLE: &'static str = "Workspace request limit reached";
    const DETAIL: &'static str = "Wait for the workspace request budget to reset.";
    const SUGGESTIONS: &'static [&'static str] = &[];
    const DOCS: &'static str = "Use the Retry-After header to schedule the next request.";
}

impl HttpProblemType for WorkspaceRateLimited {
    type Policy = RetryAfterPolicy<429>;
}

enum LimiterCapacity {}

impl DiagnosticType for LimiterCapacity {
    type Catalog = WorkspaceCatalog;
    type Evidence = NoEvidence;
    const NUMBER: CodeNumber = CodeNumber::new(1002);
    const TITLE: &'static str = "Workspace checks temporarily unavailable";
    const DETAIL: &'static str = "Wait before trying again.";
    const SUGGESTIONS: &'static [&'static str] = &[];
    const DOCS: &'static str = "Use the Retry-After header to schedule the next request.";
}

impl HttpProblemType for LimiterCapacity {
    type Policy = RetryAfterPolicy<503>;
}

enum Internal {}

impl DiagnosticType for Internal {
    type Catalog = WorkspaceCatalog;
    type Evidence = NoEvidence;
    const NUMBER: CodeNumber = CodeNumber::new(1003);
    const TITLE: &'static str = "Internal error";
    const DETAIL: &'static str = "The request could not be completed.";
    const SUGGESTIONS: &'static [&'static str] = &[];
    const DOCS: &'static str = "Contact support with the request ID.";
}

impl HttpProblemType for Internal {
    type Policy = Fixed<500>;
}

#[derive(Clone, Copy, Serialize)]
struct WorkspaceChecks {
    workspace_id: &'static str,
    checks: &'static [&'static str],
}

const REDWOOD: WorkspaceChecks = WorkspaceChecks {
    workspace_id: "redwood",
    checks: &["API", "Worker"],
};
const HARBOR: WorkspaceChecks = WorkspaceChecks {
    workspace_id: "harbor",
    checks: &["Database"],
};

async fn authorize_workspace(
    Path(workspace_id): Path<String>,
    problems: ProblemContext<WorkspaceCatalog>,
    mut request: Request,
    next: Next,
) -> Response {
    // Fixture credentials and memberships. A real app resolves both from its auth store.
    let workspaces: &[WorkspaceChecks] = match request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    {
        Some("Bearer demo-alice" | "Bearer demo-bob") => &[REDWOOD],
        Some("Bearer demo-casey") => &[HARBOR],
        _ => {
            return (
                StatusCode::UNAUTHORIZED,
                [(header::WWW_AUTHENTICATE, "Bearer")],
            )
                .into_response();
        }
    };
    let Some(workspace) = workspaces
        .iter()
        .copied()
        .find(|workspace| workspace.workspace_id == workspace_id)
    else {
        return StatusCode::FORBIDDEN.into_response();
    };
    let tenant = match TenantKey::new(workspace.workspace_id) {
        Ok(tenant) => tenant,
        Err(error) => {
            return problems
                .internal_fault(PrivateReport::new(error))
                .into_response();
        }
    };
    request.extensions_mut().insert(tenant);
    request.extensions_mut().insert(workspace);
    next.run(request).await
}

async fn list_checks(Extension(workspace): Extension<WorkspaceChecks>) -> Json<WorkspaceChecks> {
    Json(workspace)
}

pub(super) fn app(config: RateLimitConfig) -> Result<App, task::BoxError> {
    let catalog = Catalog::builder()
        .problem::<WorkspaceRateLimited>()
        .problem::<LimiterCapacity>()
        .problem::<Internal>()
        .build()?;
    let limiter = middleware::from_fn_with_state(
        LocalRateLimiter::new(config)?,
        limit_tenant::<WorkspaceRateLimited, LimiterCapacity>,
    );
    let routes = Router::new()
        .route("/v1/workspaces/{workspace_id}/checks", get(list_checks))
        .route_layer(limiter.clone())
        // Axum runs the last-added route layer first.
        .route_layer(middleware::from_fn(authorize_workspace));
    #[cfg(test)]
    let routes = routes.merge(
        Router::new()
            .route(
                "/misconfigured/workspaces/{workspace_id}/checks",
                get(|| async { StatusCode::OK }),
            )
            .route_layer(limiter),
    );
    let recourse = RecourseLayer::builder(catalog)
        .internal::<Internal>()
        .request_ids(UlidRequestIds)
        .discard_faults();
    Ok(App::new("workspace-checks").http(with_recourse(routes, recourse)?))
}
