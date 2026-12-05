//! Use Servlet's trusted request correlation at an explicit Recourse boundary.

use axum::{
    Router,
    extract::Request,
    http::{HeaderName, HeaderValue},
    middleware::{self, Next},
    response::Response,
};
use recourse::catalog::CatalogSpec;
use recourse_axum::{LayerBuildError, RecourseLayerBuilder};
use tower::Layer;

use super::{REQUEST_ID_HEADER, RequestId};

/// Wrap an assembled router in the application's Recourse layer.
///
/// Servlet supplies the trusted `x-request-id` from the request extension. The
/// adapter discards incoming values and uses the builder's generator when the
/// router runs outside Servlet. It leaves runtime rejections and supervised
/// lifecycle failures under Servlet's control.
pub fn with_recourse<S, C>(
    router: Router<S>,
    builder: RecourseLayerBuilder<C>,
) -> Result<Router<S>, LayerBuildError>
where
    S: Clone + Send + Sync + 'static,
    C: CatalogSpec,
{
    let layer = builder
        .request_id_header(HeaderName::from_static(REQUEST_ID_HEADER))
        .build()?;
    Ok(router
        .layer(layer)
        .layer(middleware::from_fn(trust_request_id)))
}

/// Wrap the router as a service so Recourse can inspect its final response.
///
/// Apply this to the complete state-bound router, for example through
/// [`crate::App::wrap_http`]. The layer can see native routing headers such
/// as `Allow`, which Axum adds after route middleware returns. Request IDs
/// follow the same trust rules as [`with_recourse`].
pub fn with_recourse_service<C>(
    router: Router,
    builder: RecourseLayerBuilder<C>,
) -> Result<Router, LayerBuildError>
where
    C: CatalogSpec,
{
    let layer = builder
        .request_id_header(HeaderName::from_static(REQUEST_ID_HEADER))
        .build()?;
    Ok(Router::new()
        .fallback_service(layer.layer(router))
        .layer(middleware::from_fn(trust_request_id)))
}

async fn trust_request_id(mut request: Request, next: Next) -> Response {
    let id = request
        .extensions()
        .get::<RequestId>()
        .and_then(|id| HeaderValue::from_str(&id.0).ok());
    request.headers_mut().remove(REQUEST_ID_HEADER);
    if let Some(id) = id {
        request.headers_mut().insert(REQUEST_ID_HEADER, id);
    }
    next.run(request).await
}
