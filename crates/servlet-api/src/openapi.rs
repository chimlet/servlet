//! OpenAPI 3.1 components for serialized Rust values and registered Recourse problems.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use recourse::catalog::{CatalogArtifact, CatalogDiagnostic, Code};
use schemars::{JsonSchema, generate::SchemaSettings};
use serde_json::{Map, Value, json};

const SCHEMA_POINTER: &str = "#/components/schemas/";
const PROBLEM_PREFIX: &str = "RecourseProblem.";

/// An error composing OpenAPI components.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum OpenApiError {
    /// The schema name must use OpenAPI component key characters.
    InvalidComponentName(String),
    /// Schema names beginning with `RecourseProblem.` belong to Recourse.
    ReservedComponentName(String),
    /// A component name already identifies a different schema.
    ComponentConflict(String),
    /// The supplied problem code is absent from the catalog.
    UnknownProblem(String),
    /// The catalog entry has no HTTP Problem surface.
    NotHttpProblem(String),
    /// A schema uses a reference other than a local JSON Pointer.
    UnsupportedReference(String),
    /// A schema uses a keyword that can change its reference scope or dialect.
    UnsupportedSchemaKeyword(String),
}

impl fmt::Display for OpenApiError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidComponentName(name) => write!(formatter, "invalid schema name {name:?}"),
            Self::ReservedComponentName(name) => write!(formatter, "reserved schema name {name:?}"),
            Self::ComponentConflict(name) => {
                write!(formatter, "different schema already registered as {name:?}")
            }
            Self::UnknownProblem(code) => write!(formatter, "unknown Recourse problem {code:?}"),
            Self::NotHttpProblem(code) => write!(formatter, "{code:?} has no HTTP Problem surface"),
            Self::UnsupportedReference(reference) => {
                write!(formatter, "unsupported schema reference {reference:?}")
            }
            Self::UnsupportedSchemaKeyword(keyword) => {
                write!(formatter, "unsupported schema keyword {keyword:?}")
            }
        }
    }
}

impl std::error::Error for OpenApiError {}

/// Collects schemas for the `components` object of an OpenAPI 3.1 document.
#[derive(Debug, Default)]
pub struct Components {
    schemas: Map<String, Value>,
}

impl Components {
    /// Registers the JSON Schema for a type's serialized representation.
    ///
    /// Local JSON Pointer references, including `#`, are relative to the
    /// generated schema and are rebased for the OpenAPI document. Custom
    /// schemas with external references, anchors, or separate resources are
    /// unsupported. The returned value is a reference to this component.
    pub fn schema<T: JsonSchema>(&mut self, name: &str) -> Result<Value, OpenApiError> {
        if name.is_empty()
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
        {
            return Err(OpenApiError::InvalidComponentName(name.into()));
        }
        if name.starts_with(PROBLEM_PREFIX) {
            return Err(OpenApiError::ReservedComponentName(name.into()));
        }

        let pointer = format!("{SCHEMA_POINTER}{name}");
        let mut schema = SchemaSettings::draft2020_12()
            .for_serialize()
            .with(|settings| settings.meta_schema = None)
            .into_generator()
            .into_root_schema_for::<T>()
            .to_value();
        rebase(&mut schema, &pointer)?;
        self.check_conflict(name, &schema)?;
        self.schemas.insert(name.into(), schema);
        Ok(json!({ "$ref": pointer }))
    }

    /// Registers the selected Recourse problems and returns operation responses.
    ///
    /// Responses are keyed by HTTP status. Multiple distinct codes at one
    /// status share a response with a `oneOf` schema. A repeated code selects
    /// the same problem once. The operation selects the catalog codes it emits.
    pub fn problem_responses(
        &mut self,
        catalog: &CatalogArtifact,
        codes: &[&str],
    ) -> Result<Map<String, Value>, OpenApiError> {
        let mut additions = Map::new();
        let mut by_status = BTreeMap::<u16, Vec<_>>::new();

        for code in codes.iter().copied().collect::<BTreeSet<_>>() {
            let identity = code
                .parse::<Code>()
                .map_err(|_| OpenApiError::UnknownProblem(code.into()))?;
            let diagnostic = catalog
                .diagnostics()
                .iter()
                .find(|entry| entry.code() == &identity)
                .ok_or_else(|| OpenApiError::UnknownProblem(code.into()))?;
            let status = diagnostic
                .http_status()
                .ok_or_else(|| OpenApiError::NotHttpProblem(code.into()))?;

            let name = format!("{PROBLEM_PREFIX}{code}");
            let pointer = format!("{SCHEMA_POINTER}{name}");
            let schema = problem_schema(diagnostic, code, status, &pointer)?;
            self.check_conflict(&name, &schema)?;
            additions.insert(name, schema);
            by_status
                .entry(status)
                .or_default()
                .push((pointer, diagnostic));
        }

        let responses = by_status
            .into_iter()
            .map(|(status, problems)| (status.to_string(), problem_response(&problems)))
            .collect();
        self.schemas.extend(additions);
        Ok(responses)
    }

    /// Returns the completed OpenAPI `components` object.
    pub fn into_value(self) -> Value {
        json!({ "schemas": self.schemas })
    }

    fn check_conflict(&self, name: &str, schema: &Value) -> Result<(), OpenApiError> {
        if self
            .schemas
            .get(name)
            .is_some_and(|existing| existing != schema)
        {
            return Err(OpenApiError::ComponentConflict(name.into()));
        }
        Ok(())
    }
}

fn problem_schema(
    diagnostic: &CatalogDiagnostic,
    code: &str,
    status: u16,
    pointer: &str,
) -> Result<Value, OpenApiError> {
    let mut evidence = diagnostic.evidence_schema().clone();
    rebase(&mut evidence, &format!("{pointer}/properties/evidence"))?;
    Ok(json!({
        "type": "object",
        "required": ["type", "title", "status", "detail", "instance", "code", "evidence", "suggestions"],
        "properties": {
            "type": { "type": "string", "const": diagnostic.type_uri() },
            "title": { "type": "string", "const": diagnostic.title() },
            "status": { "type": "integer", "const": status },
            "detail": { "type": "string", "description": diagnostic.detail() },
            "instance": { "type": "string", "format": "uri-reference" },
            "code": { "type": "string", "const": code },
            "evidence": evidence,
            "suggestions": { "type": "array", "items": { "type": "string" } },
        },
        "additionalProperties": false
    }))
}

fn problem_response(problems: &[(String, &CatalogDiagnostic)]) -> Value {
    let schema = match problems {
        [(pointer, _)] => json!({ "$ref": pointer }),
        _ => json!({
            "oneOf": problems.iter().map(|(pointer, _)| json!({ "$ref": pointer })).collect::<Vec<_>>()
        }),
    };
    let description = problems
        .iter()
        .map(|(_, diagnostic)| format!("{} {}", diagnostic.code(), diagnostic.title()))
        .collect::<Vec<_>>()
        .join(", ");
    let mut requirements = BTreeMap::<&str, Vec<String>>::new();
    for (_, diagnostic) in problems {
        for name in diagnostic.required_headers().into_iter().flatten() {
            requirements
                .entry(name)
                .or_default()
                .push(diagnostic.code().to_string());
        }
    }
    let mut response = json!({
        "description": description,
        "content": { "application/problem+json": { "schema": schema } },
    });
    if !requirements.is_empty() {
        let headers: Map<String, Value> = requirements
            .into_iter()
            .map(|(name, codes)| {
                (
                    name.into(),
                    json!({
                        "description": format!("Required for {}.", codes.join(", ")),
                        "required": codes.len() == problems.len(),
                        "schema": { "type": "string" },
                    }),
                )
            })
            .collect();
        response["headers"] = Value::Object(headers);
    }
    response
}

fn rebase(schema: &mut Value, pointer: &str) -> Result<(), OpenApiError> {
    let Some(schema) = schema.as_object_mut() else {
        return Ok(());
    };
    if let Some(keyword) = [
        "$id",
        "$anchor",
        "$dynamicAnchor",
        "$dynamicRef",
        "$recursiveAnchor",
        "$recursiveRef",
        "$schema",
        "$vocabulary",
    ]
    .into_iter()
    .find(|keyword| schema.contains_key(*keyword))
    {
        return Err(OpenApiError::UnsupportedSchemaKeyword(keyword.into()));
    }
    if let Some(value) = schema.get_mut("$ref") {
        let reference = value
            .as_str()
            .ok_or_else(|| OpenApiError::UnsupportedReference(value.to_string()))?;
        let fragment = reference
            .strip_prefix('#')
            .filter(|fragment| fragment.is_empty() || fragment.starts_with('/'))
            .ok_or_else(|| OpenApiError::UnsupportedReference(reference.into()))?;
        *value = Value::String(format!("{pointer}{fragment}"));
    }

    // JSON Schema traversal excludes annotation data such as examples and defaults.
    for (keyword, child) in schema {
        match keyword.as_str() {
            "$defs" | "definitions" | "properties" | "patternProperties" | "dependentSchemas" => {
                if let Some(children) = child.as_object_mut() {
                    for schema in children.values_mut() {
                        rebase(schema, pointer)?;
                    }
                }
            }
            "allOf" | "anyOf" | "oneOf" | "prefixItems" => {
                if let Some(children) = child.as_array_mut() {
                    for schema in children {
                        rebase(schema, pointer)?;
                    }
                }
            }
            "additionalProperties"
            | "contains"
            | "contentSchema"
            | "else"
            | "if"
            | "items"
            | "not"
            | "propertyNames"
            | "then"
            | "unevaluatedItems"
            | "unevaluatedProperties" => {
                rebase(child, pointer)?;
            }
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use recourse::{
        catalog::{Catalog, CatalogSpec, CodeNumber},
        diagnostic::{DiagnosticType, NoEvidence},
        http::{Fixed, HttpProblemType, RetryAfterPolicy},
    };
    use schemars::{Schema, SchemaGenerator, json_schema};

    use super::*;

    enum Shape {}

    impl JsonSchema for Shape {
        fn schema_name() -> Cow<'static, str> {
            "Shape".into()
        }

        fn json_schema(_: &mut SchemaGenerator) -> Schema {
            json_schema!({
                "type": "object",
                "properties": {
                    "child": { "$ref": "#" },
                    "value": { "$ref": "#/$defs/Value" },
                    "legacy": { "$ref": "#/definitions/Legacy" }
                },
                "$defs": { "Value": { "type": "string" } },
                "definitions": {
                    "Legacy": {
                        "type": "object",
                        "properties": { "name": { "$ref": "#/definitions/Name" } }
                    },
                    "Name": { "type": "string" }
                },
                "examples": [{ "$ref": "#/$defs/Value" }]
            })
        }
    }

    enum TestCatalog {}

    impl CatalogSpec for TestCatalog {
        const NAME: &'static str = "test-api";
        const PREFIX: &'static str = "API";
        const TYPE_BASE: &'static str = "https://example.test/problems/";
    }

    macro_rules! problem {
        ($name:ident, $number:expr, $policy:ty) => {
            enum $name {}

            impl DiagnosticType for $name {
                type Catalog = TestCatalog;
                type Evidence = NoEvidence;
                const NUMBER: CodeNumber = CodeNumber::new($number);
                const TITLE: &'static str = stringify!($name);
                const DETAIL: &'static str = "The request failed.";
                const SUGGESTIONS: &'static [&'static str] = &[];
                const DOCS: &'static str = "Test diagnostic.";
            }

            impl HttpProblemType for $name {
                type Policy = $policy;
            }
        };
    }

    problem!(RetryableUnavailable, 1, RetryAfterPolicy<503>);
    problem!(Unavailable, 2, Fixed<503>);

    #[test]
    fn rebases_schema_pointers_but_leaves_example_data_alone() {
        let mut components = Components::default();
        let reference = components.schema::<Shape>("Tree").unwrap();
        assert_eq!(reference["$ref"], "#/components/schemas/Tree");
        assert_eq!(components.schema::<Shape>("Tree").unwrap(), reference);
        assert!(matches!(
            components.schema::<String>("Tree"),
            Err(OpenApiError::ComponentConflict(_))
        ));
        let output = components.into_value();
        let tree = &output["schemas"]["Tree"];
        assert_eq!(tree["properties"]["child"]["$ref"], reference["$ref"]);
        assert_eq!(
            tree["properties"]["value"]["$ref"],
            "#/components/schemas/Tree/$defs/Value"
        );
        assert_eq!(tree["examples"][0]["$ref"], "#/$defs/Value");

        let document = json!({ "components": output, "$ref": reference["$ref"] });
        let validator = jsonschema::draft202012::new(&document).unwrap();
        assert!(validator.is_valid(&json!({
            "child": { "value": "nested" },
            "legacy": { "name": "valid" }
        })));
        assert!(!validator.is_valid(&json!({ "legacy": { "name": 42 } })));
    }

    #[test]
    fn groups_problems_by_status_and_documents_conditional_headers() {
        let catalog = Catalog::<TestCatalog>::builder()
            .problem::<RetryableUnavailable>()
            .problem::<Unavailable>()
            .build()
            .unwrap()
            .artifact();
        let mut components = Components::default();
        let responses = components
            .problem_responses(&catalog, &["API-2", "API-1", "API-2"])
            .unwrap();
        let response = &responses["503"];
        let variants = response["content"]["application/problem+json"]["schema"]["oneOf"]
            .as_array()
            .unwrap();
        assert_eq!(variants.len(), 2);
        assert_eq!(
            variants[0]["$ref"],
            "#/components/schemas/RecourseProblem.API-1"
        );
        assert_eq!(response["headers"]["retry-after"]["required"], false);
        assert!(
            response["headers"]["retry-after"]["description"]
                .as_str()
                .unwrap()
                .contains("API-1")
        );

        let mut empty = Components::default();
        assert_eq!(
            empty.problem_responses(&catalog, &["API-1", "API-3"]),
            Err(OpenApiError::UnknownProblem("API-3".into()))
        );
        assert_eq!(empty.into_value(), json!({ "schemas": {} }));
    }
}
