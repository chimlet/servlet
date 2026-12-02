//! Alias resolution is determined by direct, target, and workspace manifests.

use super::find_name;
use toml_edit::DocumentMut;

fn document(source: &str) -> DocumentMut {
    source.parse().unwrap()
}

#[test]
fn direct_and_renamed_dependencies_resolve() {
    for (source, expected) in [
        ("[dependencies]\nservlet = '0.1'", "servlet"),
        (
            "[dependencies]\npudding = { package = 'servlet', version = '0.1' }",
            "pudding",
        ),
        (
            "[target.'cfg(unix)'.dependencies]\nsoft-jelly = { package = 'servlet', version = '0.1' }",
            "soft_jelly",
        ),
        ("[package]\nname = 'servlet'", "servlet"),
    ] {
        assert_eq!(
            find_name(&document(source), None).unwrap().as_deref(),
            Some(expected)
        );
    }
}

#[test]
fn inherited_aliases_are_resolved_from_workspace_content() {
    let member = document("[dependencies]\npudding = { workspace = true }");
    let workspace =
        document("[workspace.dependencies]\npudding = { package = 'servlet', version = '0.1' }");
    assert_eq!(find_name(&member, None).unwrap(), None);
    assert_eq!(
        find_name(&member, Some(&workspace)).unwrap().as_deref(),
        Some("pudding")
    );
}

#[test]
fn absent_and_ambiguous_aliases_are_clear_errors() {
    assert!(find_name(&document("[dependencies]"), None).is_err());
    let ambiguous =
        document("[dependencies]\none = { package = 'servlet' }\ntwo = { package = 'servlet' }");
    assert!(
        find_name(&ambiguous, None)
            .unwrap_err()
            .contains("unambiguous")
    );
}
