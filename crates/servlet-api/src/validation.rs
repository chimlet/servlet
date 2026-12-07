//! Axum extractors that render input violations as catalog-defined Recourse problems.

use std::marker::PhantomData;

use axum::{
    Json,
    extract::{FromRequest, FromRequestParts, Query, Request, rejection::JsonRejection},
    http::request::Parts,
    response::{IntoResponse, Response},
};
use recourse::{
    diagnostic::PublicText,
    http::{HttpPolicy, HttpProblemType},
    validation::{
        JsonPointer, ParameterName, ValidationEvidence, Violation, ViolationReason, ViolationSource,
    },
};
use recourse_axum::ProblemContext;
use serde::de::DeserializeOwned;

/// Checks a deserialized request against the application's input rules.
pub trait Validate {
    /// Returns field-level evidence suitable for a public Recourse problem.
    fn validate(&self) -> Result<(), ValidationEvidence>;
}

/// Creates a violation at a named public query parameter.
///
/// # Panics
///
/// Panics if the parameter or detail violates Recourse's public text bounds.
/// Supply trusted literals. In a `const` item an invalid literal fails compilation.
pub const fn query_violation(
    parameter: &'static str,
    reason: ViolationReason,
    detail: &'static str,
) -> Violation {
    Violation {
        reason,
        detail: PublicText::from_static(detail),
        source: ViolationSource::Query {
            parameter: ParameterName::from_static(parameter),
        },
    }
}

/// Creates a violation at a JSON Pointer. The empty pointer locates the whole body.
///
/// # Panics
///
/// Panics if the pointer or detail violates Recourse's public text bounds.
/// Supply trusted literals. In a `const` item an invalid literal fails compilation.
pub const fn body_violation(
    pointer: &'static str,
    reason: ViolationReason,
    detail: &'static str,
) -> Violation {
    Violation {
        reason,
        detail: PublicText::from_static(detail),
        source: ViolationSource::Body {
            pointer: JsonPointer::from_static(pointer),
        },
    }
}

/// Extracts a query and validates it with the application-selected diagnostic `D`.
///
/// Install the matching Recourse layer and register `D` in its catalog. A query
/// that cannot be deserialized produces a generic query violation. Semantic
/// validation uses the evidence returned by [`Validate`].
pub struct ValidatedQuery<T, D>(T, PhantomData<fn() -> D>);

impl<T, D> ValidatedQuery<T, D> {
    /// Returns the validated input.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<S, T, D> FromRequestParts<S> for ValidatedQuery<T, D>
where
    S: Send + Sync,
    T: DeserializeOwned + Validate,
    D: HttpProblemType<Evidence = ValidationEvidence>,
    <D::Policy as HttpPolicy>::Input: Default,
{
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let problems = ProblemContext::<D::Catalog>::from_request_parts(parts, state)
            .await
            .map_err(IntoResponse::into_response)?;
        let Query(value) = Query::<T>::from_request_parts(parts, state)
            .await
            .map_err(|_| {
                let violation = query_violation(
                    "query",
                    ViolationReason::InvalidFormat,
                    "The query parameters could not be read.",
                );
                reject_input::<D>(&problems, violation)
            })?;
        value
            .validate()
            .map_err(|evidence| problems.problem::<D>(evidence).into_response())?;
        Ok(Self(value, PhantomData))
    }
}

/// Extracts a JSON body and validates it with the application-selected diagnostic `D`.
///
/// Install the matching Recourse layer and register `D` in its catalog.
/// Use this as the last extractor in the handler. JSON syntax, type, and validation
/// failures use `D`. Content-type and body-read failures retain Axum's HTTP status
/// with an empty body.
pub struct ValidatedJson<T, D>(T, PhantomData<fn() -> D>);

impl<T, D> ValidatedJson<T, D> {
    /// Returns the validated input.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<S, T, D> FromRequest<S> for ValidatedJson<T, D>
where
    S: Send + Sync,
    T: DeserializeOwned + Validate,
    D: HttpProblemType<Evidence = ValidationEvidence>,
    <D::Policy as HttpPolicy>::Input: Default,
{
    type Rejection = Response;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        let (mut parts, body) = request.into_parts();
        let problems = ProblemContext::<D::Catalog>::from_request_parts(&mut parts, state)
            .await
            .map_err(IntoResponse::into_response)?;
        let Json(value) = Json::<T>::from_request(Request::from_parts(parts, body), state)
            .await
            .map_err(|rejection| {
                let detail = match rejection {
                    JsonRejection::JsonSyntaxError(_) => "The request body must be valid JSON.",
                    JsonRejection::JsonDataError(_) => "The JSON body has an invalid structure.",
                    other => return other.status().into_response(),
                };
                let violation = body_violation("", ViolationReason::InvalidFormat, detail);
                reject_input::<D>(&problems, violation)
            })?;
        value
            .validate()
            .map_err(|evidence| problems.problem::<D>(evidence).into_response())?;
        Ok(Self(value, PhantomData))
    }
}

fn reject_input<D>(problems: &ProblemContext<D::Catalog>, violation: Violation) -> Response
where
    D: HttpProblemType<Evidence = ValidationEvidence>,
    <D::Policy as HttpPolicy>::Input: Default,
{
    let evidence = ValidationEvidence::new(vec![violation])
        .expect("one violation always fits the evidence bounds");
    problems.problem::<D>(evidence).into_response()
}

#[cfg(test)]
mod tests {
    use axum::{
        Router,
        body::{Body, to_bytes},
        extract::DefaultBodyLimit,
        http::{StatusCode, header::CONTENT_TYPE},
        routing::post,
    };
    use recourse::{
        catalog::{Catalog, CatalogSpec, CodeNumber},
        diagnostic::{DiagnosticType, NoEvidence},
        http::Fixed,
    };
    use recourse_axum::RecourseLayer;
    use serde::Deserialize;
    use servlet::ecosystem::{tokio, tower::ServiceExt};

    use super::*;

    enum TestCatalog {}

    impl CatalogSpec for TestCatalog {
        const NAME: &'static str = "validation-test";
        const PREFIX: &'static str = "VAL";
        const TYPE_BASE: &'static str = "https://example.invalid/problems/";
    }

    enum InvalidBody {}

    impl DiagnosticType for InvalidBody {
        type Catalog = TestCatalog;
        type Evidence = ValidationEvidence;
        const NUMBER: CodeNumber = CodeNumber::new(1);
        const TITLE: &'static str = "Invalid input";
        const DETAIL: &'static str = "The supplied request is invalid.";
        const SUGGESTIONS: &'static [&'static str] = &["Check the request input."];
        const DOCS: &'static str = "The request must contain a supported value.";
    }

    impl HttpProblemType for InvalidBody {
        type Policy = Fixed<422>;
    }

    enum Internal {}

    impl DiagnosticType for Internal {
        type Catalog = TestCatalog;
        type Evidence = NoEvidence;
        const NUMBER: CodeNumber = CodeNumber::new(2);
        const TITLE: &'static str = "Internal error";
        const DETAIL: &'static str = "The request could not be completed.";
        const SUGGESTIONS: &'static [&'static str] = &["Retry the request."];
        const DOCS: &'static str = "Contact support with the request ID.";
    }

    impl HttpProblemType for Internal {
        type Policy = Fixed<500>;
    }

    #[derive(Deserialize)]
    struct BodyInput {
        count: u8,
    }

    impl Validate for BodyInput {
        fn validate(&self) -> Result<(), ValidationEvidence> {
            if self.count != 0 {
                return Ok(());
            }

            let violation = body_violation(
                "/count",
                ViolationReason::OutOfRange,
                "Use a positive count.",
            );
            Err(ValidationEvidence::new(vec![violation]).expect("one valid violation"))
        }
    }

    fn router() -> Router {
        Router::new().route(
            "/",
            post(|input: ValidatedJson<BodyInput, InvalidBody>| async move {
                input.into_inner().count.to_string()
            }),
        )
    }

    fn request(media: &'static str, body: &'static str) -> Request {
        Request::post("/")
            .header(CONTENT_TYPE, media)
            .body(Body::from(body))
            .expect("valid fixture request")
    }

    #[tokio::test]
    async fn validated_json_sanitizes_bad_input_and_preserves_http_rejections() {
        let catalog = Catalog::<TestCatalog>::builder()
            .problem::<InvalidBody>()
            .problem::<Internal>()
            .build()
            .expect("valid fixture catalog");
        let layer = RecourseLayer::builder(catalog)
            .internal::<Internal>()
            .discard_faults()
            .build()
            .expect("valid fixture layer");
        let app = router().layer(DefaultBodyLimit::max(32)).layer(layer);

        for (body, pointer) in [
            ("{", ""),
            (r#"{"count":"confidential"}"#, ""),
            (r#"{"count":0}"#, "/count"),
        ] {
            let response = app
                .clone()
                .oneshot(request("application/json", body))
                .await
                .expect("router response");
            assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
            assert_eq!(response.headers()[CONTENT_TYPE], "application/problem+json");
            let bytes = to_bytes(response.into_body(), 4096)
                .await
                .expect("response body");
            let problem: serde_json::Value = serde_json::from_slice(&bytes).expect("JSON problem");
            assert_eq!(problem["code"], "VAL-1");
            assert_eq!(
                problem["evidence"]["violations"][0]["source"]["body"]["pointer"],
                pointer
            );
            assert!(!String::from_utf8_lossy(&bytes).contains("confidential"));
        }

        for (media, body, status) in [
            ("text/plain", "secret", StatusCode::UNSUPPORTED_MEDIA_TYPE),
            (
                "application/json",
                r#"{"count":"confidential input over the body limit"}"#,
                StatusCode::PAYLOAD_TOO_LARGE,
            ),
        ] {
            let response = app
                .clone()
                .oneshot(request(media, body))
                .await
                .expect("router response");
            assert_eq!(response.status(), status);
            assert!(
                to_bytes(response.into_body(), 4096)
                    .await
                    .expect("response body")
                    .is_empty()
            );
        }

        let response = app
            .oneshot(request("application/json", r#"{"count":7}"#))
            .await
            .expect("router response");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            to_bytes(response.into_body(), 4096)
                .await
                .expect("response body"),
            "7"
        );
    }

    #[tokio::test]
    async fn missing_recourse_layer_returns_an_empty_internal_error() {
        let response = router()
            .oneshot(request("application/json", r#"{"count":7}"#))
            .await
            .expect("router response");
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert!(
            to_bytes(response.into_body(), 4096)
                .await
                .expect("response body")
                .is_empty()
        );
    }
}
