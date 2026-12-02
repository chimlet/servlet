//! Entry-point diagnostics and renamed dependency expansion.

use quote::quote;

use super::expand_with_path;

#[test]
fn preserves_signature_and_uses_the_resolved_alias() {
    let output = expand_with_path(
        quote!(),
        quote!(
            async fn main() -> pudding::Result<()> {
                Ok(())
            }
        ),
        quote!(::pudding),
    )
    .unwrap();
    let function: syn::ItemFn = syn::parse2(output).unwrap();
    assert!(function.sig.asyncness.is_none());
    assert_eq!(function.sig.ident, "main");
    let body = function.block;
    assert!(
        quote!(#body)
            .to_string()
            .contains("pudding :: process :: block_on")
    );
}

#[test]
fn rejects_unsupported_entry_signatures() {
    for item in [
        quote!(
            fn main() -> Result<()> {
                Ok(())
            }
        ),
        quote!(
            async fn other() -> Result<()> {
                Ok(())
            }
        ),
        quote!(
            async fn main(value: usize) -> Result<()> {
                Ok(())
            }
        ),
        quote!(
            async fn main<T>() -> Result<()> {
                Ok(())
            }
        ),
        quote!(
            async fn main() {}
        ),
        quote!(unsafe async fn main() -> Result<()> { Ok(()) }),
    ] {
        assert!(expand_with_path(quote!(), item, quote!(::servlet)).is_err());
    }
}

#[test]
fn rejects_macro_options() {
    assert!(
        expand_with_path(
            quote!(workers = 4),
            quote!(
                async fn main() -> Result<()> {
                    Ok(())
                }
            ),
            quote!(::servlet),
        )
        .is_err()
    );
}

#[test]
fn configured_bootstrap_runs_outside_the_async_body() {
    let output = expand_with_path(
        quote!(bootstrap = make_bootstrap()?),
        quote!(
            async fn main() -> pudding::Result<()> {
                Ok(())
            }
        ),
        quote!(::pudding),
    )
    .unwrap();
    let function: syn::ItemFn = syn::parse2(output).unwrap();
    let body = function.block;
    assert!(
        quote!(#body)
            .to_string()
            .contains("(make_bootstrap () ?) . block_on (async move")
    );
}
