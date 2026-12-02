//! Validate the entry point and resolve the consumer's actual dependency name.

use proc_macro2::TokenStream;
use quote::quote;
use syn::{ItemFn, spanned::Spanned};

struct Options {
    bootstrap: syn::Expr,
}

impl syn::parse::Parse for Options {
    fn parse(input: syn::parse::ParseStream<'_>) -> syn::Result<Self> {
        let key: syn::Ident = input.parse()?;
        if key != "bootstrap" {
            return Err(syn::Error::new(
                key.span(),
                "expected bootstrap = expression",
            ));
        }
        input.parse::<syn::token::Eq>()?;
        Ok(Self {
            bootstrap: input.parse()?,
        })
    }
}

pub(super) fn expand(arguments: TokenStream, item: TokenStream) -> syn::Result<TokenStream> {
    let path = crate::manifest::dependency_path(&item)?;
    expand_with_path(arguments, item, path)
}

fn expand_with_path(
    arguments: TokenStream,
    item: TokenStream,
    path: TokenStream,
) -> syn::Result<TokenStream> {
    let bootstrap = if arguments.is_empty() {
        quote!(#path::process::block_on)
    } else {
        let Options { bootstrap } = syn::parse2(arguments)?;
        quote!((#bootstrap).block_on)
    };
    let mut function: ItemFn = syn::parse2(item)?;
    let signature = &function.sig;
    if signature.asyncness.is_none()
        || signature.ident != "main"
        || !signature.inputs.is_empty()
        || !signature.generics.params.is_empty()
        || signature.generics.where_clause.is_some()
        || signature.unsafety.is_some()
        || signature.abi.is_some()
        || signature.constness.is_some()
        || matches!(signature.output, syn::ReturnType::Default)
    {
        return Err(syn::Error::new(
            signature.span(),
            "expected async fn main() -> Result<(), E>",
        ));
    }
    function.sig.asyncness = None;
    let body = function.block;
    function.block = Box::new(syn::parse2(quote!({ #bootstrap(async move #body) }))?);
    Ok(quote!(#function))
}

#[cfg(test)]
#[path = "entry_test.rs"]
mod entry_test;
