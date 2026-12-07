use axum::{Json, Router, routing::get};
use recourse::{
    catalog::{Catalog, CatalogSpec, Code, CodeNumber},
    diagnostic::{DiagnosticType, NoEvidence},
    fault::PrivateReport,
    http::{Fixed, HttpProblemType},
    validation::{ValidationEvidence, Violation, ViolationReason},
};
use recourse_axum::{HandlerResult, ProblemContext, RecourseLayer, UlidRequestIds};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use servlet::{App, task, web::with_recourse};
use servlet_api::{
    openapi::Components,
    pagination::{MAX_CURSOR_LENGTH, Page, PageLimit, decode_cursor},
    validation::{Validate, ValidatedQuery, query_violation},
};

const PATH: &str = "/v1/checks";
const DEFAULT_LIMIT: u32 = 2;
const MAX_LIMIT: u32 = 100;
const MAX_SEARCH_LENGTH: usize = 64;

enum ChecksCatalog {}

impl CatalogSpec for ChecksCatalog {
    const NAME: &'static str = "checks-api";
    const PREFIX: &'static str = "CHK";
    const TYPE_BASE: &'static str = "https://example.invalid/checks/problems/";
}

enum InvalidQuery {}

impl DiagnosticType for InvalidQuery {
    type Catalog = ChecksCatalog;
    type Evidence = ValidationEvidence;
    const NUMBER: CodeNumber = CodeNumber::new(1001);
    const TITLE: &'static str = "Invalid checks query";
    const DETAIL: &'static str = "Correct the query parameters and try again.";
    const SUGGESTIONS: &'static [&'static str] = &[];
    const DOCS: &'static str = "Use the documented query parameters for listing checks.";
}

impl HttpProblemType for InvalidQuery {
    type Policy = Fixed<422>;
}

enum InvalidCursor {}

impl DiagnosticType for InvalidCursor {
    type Catalog = ChecksCatalog;
    type Evidence = ValidationEvidence;
    const NUMBER: CodeNumber = CodeNumber::new(1002);
    const TITLE: &'static str = "Invalid checks cursor";
    const DETAIL: &'static str = "Supply a continuation cursor for the current search.";
    const SUGGESTIONS: &'static [&'static str] =
        &["Start at the first page if the search changed."];
    const DOCS: &'static str = "Use the cursor from the last page of the same search.";
}

impl HttpProblemType for InvalidCursor {
    type Policy = Fixed<422>;
}

enum Internal {}

impl DiagnosticType for Internal {
    type Catalog = ChecksCatalog;
    type Evidence = NoEvidence;
    const NUMBER: CodeNumber = CodeNumber::new(1003);
    const TITLE: &'static str = "Internal error";
    const DETAIL: &'static str = "The request could not be completed.";
    const SUGGESTIONS: &'static [&'static str] = &[];
    const DOCS: &'static str = "Retry or contact support with the request ID.";
}

impl HttpProblemType for Internal {
    type Policy = Fixed<500>;
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChecksQuery {
    q: Option<String>,
    limit: Option<u32>,
    cursor: Option<String>,
}

impl ChecksQuery {
    fn page_limit(&self) -> Result<PageLimit, ValidationEvidence> {
        PageLimit::new(self.limit, DEFAULT_LIMIT, MAX_LIMIT).map_err(|_| {
            evidence(query_violation(
                "limit",
                ViolationReason::OutOfRange,
                "Use a limit from 1 to 100.",
            ))
        })
    }
}

impl Validate for ChecksQuery {
    fn validate(&self) -> Result<(), ValidationEvidence> {
        self.page_limit()?;
        if self
            .q
            .as_ref()
            .is_some_and(|q| q.chars().count() > MAX_SEARCH_LENGTH)
        {
            return Err(evidence(query_violation(
                "q",
                ViolationReason::OutOfRange,
                "Use at most 64 characters.",
            )));
        }
        Ok(())
    }
}

fn evidence(violation: Violation) -> ValidationEvidence {
    ValidationEvidence::new(vec![violation]).expect("one violation is within the evidence limit")
}

#[derive(Clone, Copy, Serialize, JsonSchema)]
struct Check {
    id: u32,
    name: &'static str,
}

const CHECKS: [Check; 4] = [
    Check {
        id: 4,
        name: "Worker",
    },
    Check { id: 2, name: "API" },
    Check {
        id: 3,
        name: "Database",
    },
    Check { id: 1, name: "API" },
];

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Position {
    name: String,
    id: u32,
}

async fn list_checks(
    problems: ProblemContext<ChecksCatalog>,
    query: ValidatedQuery<ChecksQuery, InvalidQuery>,
) -> HandlerResult<Json<Page<Check>>> {
    let query = query.into_inner();
    let limit = query
        .page_limit()
        .map_err(|error| problems.problem::<InvalidQuery>(error))?;
    let search = query.q.as_deref().unwrap_or_default().trim().to_lowercase();
    let scope = format!("checks/name-asc,id-asc/{search}");
    let after = query
        .cursor
        .as_deref()
        .map(|cursor| decode_cursor::<Position>(&scope, cursor))
        .transpose()
        .map_err(|_| {
            problems.problem::<InvalidCursor>(evidence(query_violation(
                "cursor",
                ViolationReason::InvalidFormat,
                "Use the continuation from the same search.",
            )))
        })?;

    let mut rows: Vec<_> = CHECKS
        .into_iter()
        .filter(|check| check.name.to_lowercase().contains(&search))
        .filter(|check| {
            after.as_ref().is_none_or(|position| {
                (check.name, check.id) > (position.name.as_str(), position.id)
            })
        })
        .collect();
    rows.sort_unstable_by_key(|check| (check.name, check.id));
    rows.truncate(limit.fetch());

    Page::from_rows(rows, limit, &scope, |check| Position {
        name: check.name.to_owned(),
        id: check.id,
    })
    .map(Json)
    .map_err(|error| problems.internal_fault(PrivateReport::new(error)))
}

pub(super) fn app() -> Result<App, task::BoxError> {
    let catalog = Catalog::builder()
        .problem::<InvalidQuery>()
        .problem::<InvalidCursor>()
        .problem::<Internal>()
        .build()?;
    let document = openapi(&catalog)?;
    let routes = Router::new()
        .route(PATH, get(list_checks))
        .route("/openapi.json", get(move || async { Json(document) }));
    let recourse = RecourseLayer::builder(catalog)
        .internal::<Internal>()
        .request_ids(UlidRequestIds)
        .discard_faults();
    Ok(App::new("checks-api").http(with_recourse(routes, recourse)?))
}

fn openapi(catalog: &Catalog<ChecksCatalog>) -> Result<Value, task::BoxError> {
    let mut components = Components::default();
    let page = components.schema::<Page<Check>>("CheckPage")?;
    let codes = [
        InvalidQuery::NUMBER,
        InvalidCursor::NUMBER,
        Internal::NUMBER,
    ]
    .map(|number| Code::new(ChecksCatalog::PREFIX, number).map(|code| code.to_string()));
    let [query, cursor, internal] = codes;
    let mut responses =
        components.problem_responses(&catalog.artifact(), &[&query?, &cursor?, &internal?])?;
    responses.insert(
        "200".into(),
        json!({
            "description": "A page of checks.",
            "content": { "application/json": { "schema": page } }
        }),
    );
    Ok(json!({
        "openapi": "3.1.1",
        "info": { "title": "Checks API", "version": "1.0.0" },
        "paths": {
            (PATH): {
                "get": {
                    "operationId": "listChecks",
                    "summary": "List checks in name and ID order",
                    "parameters": [
                        {
                            "name": "q", "in": "query",
                            "description": "Case-insensitive check name search.",
                            "schema": { "type": "string", "maxLength": MAX_SEARCH_LENGTH }
                        },
                        {
                            "name": "limit", "in": "query",
                            "schema": { "type": "integer", "minimum": 1, "maximum": MAX_LIMIT, "default": DEFAULT_LIMIT }
                        },
                        {
                            "name": "cursor", "in": "query",
                            "description": "Use the next cursor from the previous page of the same search.",
                            "schema": { "type": "string", "minLength": 1, "maxLength": MAX_CURSOR_LENGTH, "pattern": "^[A-Za-z0-9_-]+$" }
                        }
                    ],
                    "responses": responses
                }
            }
        },
        "components": components.into_value()
    }))
}
