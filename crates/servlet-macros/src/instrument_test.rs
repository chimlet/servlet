//! Alias-aware expansion and deliberate instrumentation syntax boundaries.

use super::expand_with_path;
use quote::quote;

#[test]
fn async_expansion_uses_the_facade_and_instruments_each_poll() {
    let output = expand_with_path(
        quote!(
            name = "orders.create",
            target = "orders",
            level = "debug",
            fields(count = value.len()),
            skip_all
        ),
        quote!(
            async fn operation(value: String) -> usize {
                value.len()
            }
        ),
        quote!(::pudding),
    )
    .unwrap();
    let text = output.to_string();
    let function: syn::ItemFn = syn::parse2(output).unwrap();
    assert!(function.sig.asyncness.is_some());
    assert_eq!(function.sig.ident, "operation");
    assert!(text.contains("pudding :: Instrument :: instrument"));
    assert!(text.contains("pudding :: Level :: DEBUG"));
    assert!(!text.contains("tracing ::"));
}

#[test]
fn synchronous_generic_methods_preserve_signatures() {
    let output = expand_with_path(
        quote!(),
        quote!(
            fn operation<T>(&self, value: T) -> T {
                value
            }
        ),
        quote!(::servlet),
    )
    .unwrap();
    let function: syn::ItemFn = syn::parse2(output).unwrap();
    assert_eq!(function.sig.inputs.len(), 2);
    assert_eq!(function.sig.generics.params.len(), 1);
    assert!(function.sig.asyncness.is_none());
}

#[test]
fn rejects_unsupported_or_ambiguous_options() {
    for options in [
        quote!(ret),
        quote!(err),
        quote!(skip(password)),
        quote!(unknown = true),
        quote!(level = "invalid"),
        quote!(name = "a", name = "b"),
        quote!(fields[]),
        quote!(skip_all, skip_all),
    ] {
        assert!(
            expand_with_path(
                options,
                quote!(
                    fn operation() {}
                ),
                quote!(::servlet)
            )
            .is_err()
        );
    }
    for function in [
        quote!(
            const fn operation() {}
        ),
        quote!(
            unsafe fn operation() {}
        ),
    ] {
        assert!(expand_with_path(quote!(), function, quote!(::servlet)).is_err());
    }
}
