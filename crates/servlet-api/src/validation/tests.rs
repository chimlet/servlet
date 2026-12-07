use std::collections::BTreeMap;

use axum::{
    Router,
    body::{Body, to_bytes},
    extract::DefaultBodyLimit,
    http::{StatusCode, header::CONTENT_TYPE},
    routing::post,
};
use recourse::{
    catalog::{Catalog, CodeNumber},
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
    #[serde(default, rename = "buckets")]
    _buckets: BTreeMap<String, Vec<u8>>,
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

fn request(media: &'static str, body: impl Into<Body>) -> Request {
    Request::post("/")
        .header(CONTENT_TYPE, media)
        .body(body.into())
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
    let app = router().layer(DefaultBodyLimit::max(96)).layer(layer);

    for (body, pointer) in [
        ("{", ""),
        (r#"{"count":"confidential"}"#, "/count"),
        (
            r#"{"count":7,"buckets":{"part/~name":[0,"confidential"]}}"#,
            "/buckets/part~1~0name/1",
        ),
        (r#"{"count":7,"buckets":{"bad\nkey":["confidential"]}}"#, ""),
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

    let oversized = "x".repeat(97);
    for (media, body, status) in [
        ("text/plain", "secret", StatusCode::UNSUPPORTED_MEDIA_TYPE),
        (
            "application/json",
            oversized.as_str(),
            StatusCode::PAYLOAD_TOO_LARGE,
        ),
    ] {
        let response = app
            .clone()
            .oneshot(request(media, body.to_owned()))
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
async fn json_error_policy_preserves_application_problem_responses() {
    let catalog = Catalog::<TestCatalog>::builder()
        .problem::<InvalidBody>()
        .problem::<Internal>()
        .problem::<RequestProblem<400>>()
        .problem::<RequestProblem<413>>()
        .problem::<RequestProblem<415>>()
        .build()
        .expect("valid fixture catalog");
    let layer = RecourseLayer::builder(catalog)
        .internal::<Internal>()
        .discard_faults()
        .build()
        .expect("valid fixture layer");
    let app: Router = Router::new()
        .route(
            "/",
            post(
                |input: ValidatedJson<BodyInput, InvalidBody, ApplicationJsonErrors>| async move {
                    input.into_inner().count.to_string()
                },
            ),
        )
        .layer(DefaultBodyLimit::max(256))
        .layer(layer);
    let long_key = "/".repeat(65);
    let long_path =
        serde_json::json!({ "count": 7, "buckets": { (long_key): ["confidential"] } }).to_string();
    let oversized = "x".repeat(257);
    for (media, body, status, code, pointer, detail) in [
        ("application/json", "{", 400, "VAL-400", None, None),
        ("text/plain", "confidential", 415, "VAL-415", None, None),
        (
            "application/json",
            oversized.as_str(),
            413,
            "VAL-413",
            None,
            None,
        ),
        (
            "application/json",
            r#"{"count":"confidential"}"#,
            422,
            "VAL-1",
            Some("/count"),
            Some("Use the expected JSON types."),
        ),
        (
            "application/json",
            r#"{"count":0}"#,
            422,
            "VAL-1",
            Some("/count"),
            Some("Use a positive count."),
        ),
        (
            "application/json",
            long_path.as_str(),
            422,
            "VAL-1",
            Some(""),
            Some("Use the expected JSON types."),
        ),
    ] {
        let response = app
            .clone()
            .oneshot(request(media, body.to_owned()))
            .await
            .expect("router response");
        assert_eq!(response.status(), status);
        assert_eq!(response.headers()[CONTENT_TYPE], "application/problem+json");
        let body = to_bytes(response.into_body(), 4096)
            .await
            .expect("problem body");
        let problem: serde_json::Value = serde_json::from_slice(&body).expect("JSON problem");
        assert_eq!(problem["code"], code);
        let violation = &problem["evidence"]["violations"][0];
        assert_eq!(violation["source"]["body"]["pointer"].as_str(), pointer);
        assert_eq!(violation["detail"].as_str(), detail);
        assert!(!String::from_utf8_lossy(&body).contains("confidential"));
    }
}

enum RequestProblem<const STATUS: u16> {}

impl<const STATUS: u16> DiagnosticType for RequestProblem<STATUS> {
    type Catalog = TestCatalog;
    type Evidence = NoEvidence;
    const NUMBER: CodeNumber = CodeNumber::new(STATUS as u32);
    const TITLE: &'static str = "Invalid JSON request";
    const DETAIL: &'static str = "The request body could not be read.";
    const SUGGESTIONS: &'static [&'static str] = &[];
    const DOCS: &'static str = "Send a valid JSON request.";
}

impl<const STATUS: u16> HttpProblemType for RequestProblem<STATUS> {
    type Policy = Fixed<STATUS>;
}

struct ApplicationJsonErrors;

impl JsonErrorPolicy<TestCatalog> for ApplicationJsonErrors {
    fn response(
        error: &JsonInputError,
        problems: &ProblemContext<TestCatalog>,
    ) -> Option<Response> {
        Some(match error {
            JsonInputError::Rejected(StatusCode::PAYLOAD_TOO_LARGE) => problems
                .problem::<RequestProblem<413>>(NoEvidence)
                .into_response(),
            JsonInputError::Rejected(StatusCode::UNSUPPORTED_MEDIA_TYPE) => problems
                .problem::<RequestProblem<415>>(NoEvidence)
                .into_response(),
            JsonInputError::Data(pointer) => reject_input::<InvalidBody>(
                problems,
                Violation {
                    reason: ViolationReason::InvalidFormat,
                    detail: PublicText::from_static("Use the expected JSON types."),
                    source: ViolationSource::Body {
                        pointer: pointer.clone(),
                    },
                },
            ),
            JsonInputError::Syntax | JsonInputError::Rejected(_) => problems
                .problem::<RequestProblem<400>>(NoEvidence)
                .into_response(),
        })
    }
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
