//! Alias lookup uses manifest contents only; it never invokes Cargo or caches mtimes.

use std::{collections::BTreeSet, path::Path};

use proc_macro2::TokenStream;
use quote::quote;
use toml_edit::{DocumentMut, Item, Table};

pub(super) fn dependency_path(item: &TokenStream) -> syn::Result<TokenStream> {
    let name = dependency_name().map_err(|message| syn::Error::new_spanned(item, message))?;
    let name = syn::parse_str::<syn::Ident>(&name)
        .or_else(|_| syn::parse_str::<syn::Ident>(&format!("r#{name}")))?;
    Ok(quote!(::#name))
}

fn dependency_name() -> Result<String, String> {
    let directory = std::env::var_os("CARGO_MANIFEST_DIR")
        .ok_or_else(|| "CARGO_MANIFEST_DIR is required for servlet::main".to_owned())?;
    let directory = Path::new(&directory);
    let manifest = read(&directory.join("Cargo.toml"))?;
    if let Some(name) = find_name(&manifest, None)? {
        return Ok(name);
    }
    let workspace = if let Some(path) = manifest
        .get("package")
        .and_then(|item| item.get("workspace"))
        .and_then(Item::as_str)
    {
        read(&directory.join(path).join("Cargo.toml"))?
    } else {
        find_workspace(directory)?
    };
    find_name(&manifest, Some(&workspace))?
        .ok_or_else(|| "Servlet dependency not found in Cargo manifests".into())
}

fn read(path: &Path) -> Result<DocumentMut, String> {
    let text =
        std::fs::read_to_string(path).map_err(|error| format!("read Cargo manifest: {error}"))?;
    text.parse()
        .map_err(|error| format!("parse Cargo manifest: {error}"))
}

fn find_workspace(directory: &Path) -> Result<DocumentMut, String> {
    for ancestor in directory.ancestors() {
        let path = ancestor.join("Cargo.toml");
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(format!("read workspace manifest: {error}")),
        };
        let document: DocumentMut = text
            .parse()
            .map_err(|error| format!("parse workspace manifest: {error}"))?;
        if document.contains_key("workspace") {
            return Ok(document);
        }
    }
    Err("workspace dependency requires a workspace manifest".into())
}

fn dependency_tables(table: &Table) -> impl Iterator<Item = &Table> {
    ["dependencies", "dev-dependencies"]
        .into_iter()
        .filter_map(|key| table.get(key).and_then(Item::as_table))
}

fn find_name(
    manifest: &DocumentMut,
    workspace: Option<&DocumentMut>,
) -> Result<Option<String>, String> {
    if manifest
        .get("package")
        .and_then(|package| package.get("name"))
        .and_then(Item::as_str)
        == Some("servlet")
    {
        return Ok(Some("servlet".into()));
    }
    let target_tables = manifest
        .get("target")
        .and_then(Item::as_table)
        .into_iter()
        .flat_map(Table::iter)
        .filter_map(|(_, item)| item.as_table())
        .flat_map(dependency_tables);
    let tables = dependency_tables(manifest.as_table()).chain(target_tables);
    let mut names = BTreeSet::new();
    let mut needs_workspace = false;
    for table in tables {
        for (alias, value) in table.iter() {
            let inherited = value.get("workspace").and_then(Item::as_bool) == Some(true);
            let value = if inherited {
                let Some(value) = workspace
                    .and_then(|workspace| workspace.get("workspace"))
                    .and_then(|workspace| workspace.get("dependencies"))
                    .and_then(|deps| deps.get(alias))
                else {
                    needs_workspace = true;
                    continue;
                };
                value
            } else {
                value
            };
            if value.get("package").and_then(Item::as_str).unwrap_or(alias) == "servlet" {
                names.insert(alias.replace('-', "_"));
            }
        }
    }
    if needs_workspace && workspace.is_none() {
        return Ok(None);
    }
    match names.len() {
        0 => Err("add servlet as a direct Cargo dependency before using servlet::main".into()),
        1 => Ok(names.into_iter().next()),
        _ => Err("servlet::main requires an unambiguous Servlet dependency alias".into()),
    }
}

#[cfg(test)]
#[path = "manifest_test.rs"]
mod manifest_test;
