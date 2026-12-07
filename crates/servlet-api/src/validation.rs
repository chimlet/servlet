//! Axum extractors that render input violations as catalog-defined Recourse problems.

use std::{borrow::Cow, error::Error, marker::PhantomData};

use axum::{
    Json,
    extract::{FromRequest, FromRequestParts, Query, Request, rejection::JsonRejection},
    http::{StatusCode, request::Parts},
    response::{IntoResponse, Response},
};
use recourse::{
    catalog::CatalogSpec,
    diagnostic::PublicText,
    http::{HttpPolicy, HttpProblemType},
    validation::{
        JsonPointer, ParameterName, ValidationEvidence, Violation, ViolationReason, ViolationSource,
    },
};
use recourse_axum::ProblemContext;
use serde::de::DeserializeOwned;
use serde_path_to_error::{Path, Segment};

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

/// A JSON extraction failure with public request information only.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonInputError {
    /// The body could not be parsed as JSON.
    Syntax,
    /// The body could not be deserialized into the request type. An empty
    /// pointer represents the whole body when a bounded location is unavailable.
    Data(JsonPointer),
    /// Axum rejected the media type or could not read the body.
    Rejected(StatusCode),
}

/// Decodes a JSON request with Axum's media type and size checks.
///
/// Existing application extractors can map the returned [`JsonInputError`] to
/// their own rejection type. Use [`ValidatedJson`] to also run semantic validation.
pub async fn decode_json<T, S>(request: Request, state: &S) -> Result<T, JsonInputError>
where
    S: Send + Sync,
    T: DeserializeOwned,
{
    Json::<T>::from_request(request, state)
        .await
        .map(|Json(value)| value)
        .map_err(|rejection| match rejection {
            JsonRejection::JsonSyntaxError(_) => JsonInputError::Syntax,
            JsonRejection::JsonDataError(error) => JsonInputError::Data(data_pointer(&error)),
            other => JsonInputError::Rejected(other.status()),
        })
}

/// Optionally maps JSON extraction failures to application-specific responses.
///
/// Return a catalog problem to retain an existing HTTP contract, or return
/// `None` to use the extractor's default response. Input validation after
/// deserialization still uses the extractor's validation diagnostic.
pub trait JsonErrorPolicy<C: CatalogSpec> {
    /// Maps a sanitized failure without receiving raw input or parser messages.
    fn response(error: &JsonInputError, problems: &ProblemContext<C>) -> Option<Response>;
}

impl<C: CatalogSpec> JsonErrorPolicy<C> for () {
    fn response(_error: &JsonInputError, _problems: &ProblemContext<C>) -> Option<Response> {
        None
    }
}

/// Extracts a JSON body and validates it with the application-selected diagnostic `D`.
///
/// Install the matching Recourse layer and register `D` in its catalog. Use this
/// as the last extractor in the handler.
///
/// By default, JSON syntax, type, and validation failures use `D`. Syntax
/// failures point to the whole body, and type failures can identify a field.
/// Content-type and body-read failures retain Axum's HTTP status and have an
/// empty response body. Supply a [`JsonErrorPolicy`] as `P` to override extraction
/// failures for an existing API contract.
pub struct ValidatedJson<T, D, P = ()>(T, PhantomData<fn() -> (D, P)>);

impl<T, D, P> ValidatedJson<T, D, P> {
    /// Returns the validated input.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<S, T, D, P> FromRequest<S> for ValidatedJson<T, D, P>
where
    S: Send + Sync,
    T: DeserializeOwned + Validate,
    D: HttpProblemType<Evidence = ValidationEvidence>,
    <D::Policy as HttpPolicy>::Input: Default,
    P: JsonErrorPolicy<D::Catalog>,
{
    type Rejection = Response;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        let (mut parts, body) = request.into_parts();
        let problems = ProblemContext::<D::Catalog>::from_request_parts(&mut parts, state)
            .await
            .map_err(IntoResponse::into_response)?;
        let value: T = decode_json(Request::from_parts(parts, body), state)
            .await
            .map_err(|error| {
                P::response(&error, &problems).unwrap_or_else(|| match error {
                    JsonInputError::Syntax => reject_input::<D>(
                        &problems,
                        body_violation(
                            "",
                            ViolationReason::InvalidFormat,
                            "The request body must be valid JSON.",
                        ),
                    ),
                    JsonInputError::Data(pointer) => reject_input::<D>(
                        &problems,
                        Violation {
                            reason: ViolationReason::InvalidFormat,
                            detail: PublicText::from_static(
                                "The JSON body has an invalid structure.",
                            ),
                            source: ViolationSource::Body { pointer },
                        },
                    ),
                    JsonInputError::Rejected(status) => status.into_response(),
                })
            })?;
        value
            .validate()
            .map_err(|evidence| problems.problem::<D>(evidence).into_response())?;
        Ok(Self(value, PhantomData))
    }
}

fn data_pointer(error: &dyn Error) -> JsonPointer {
    let mut cause = error.source();
    while let Some(error) = cause {
        if let Some(error) = error.downcast_ref::<serde_path_to_error::Error<serde_json::Error>>() {
            return path_pointer(error.path()).unwrap_or_else(|| JsonPointer::from_static(""));
        }
        cause = error.source();
    }
    JsonPointer::from_static("")
}

fn path_pointer(path: &Path) -> Option<JsonPointer> {
    const MAX_POINTER_BYTES: usize = 128;

    let mut pointer = String::new();
    for segment in path {
        let token = match segment {
            Segment::Map { key } => Cow::Borrowed(key.as_str()),
            Segment::Seq { index } => Cow::Owned(index.to_string()),
            Segment::Enum { variant } => Cow::Borrowed(variant.as_str()),
            Segment::Unknown => return None,
        };
        if pointer.len() + 1 + token.len() > MAX_POINTER_BYTES {
            return None;
        }
        pointer.push('/');
        pointer.push_str(&token.replace('~', "~0").replace('/', "~1"));
        if pointer.len() > MAX_POINTER_BYTES {
            return None;
        }
    }
    JsonPointer::new(pointer).ok()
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
mod tests;
