//! A facade-aware attribute over native Tracing spans and instrumented futures.

use proc_macro2::TokenStream;
use quote::quote;
use syn::{
    ItemFn, LitStr,
    parse::{Parse, ParseStream},
    spanned::Spanned,
};

#[derive(Default)]
struct Options {
    name: Option<LitStr>,
    target: Option<LitStr>,
    level: Option<LitStr>,
    fields: Option<TokenStream>,
    skip_all: bool,
}

impl Parse for Options {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let mut options = Self::default();
        while !input.is_empty() {
            let key: syn::Ident = input.parse()?;
            if key == "fields" && options.fields.is_none() {
                let group: proc_macro2::Group = input.parse()?;
                if group.delimiter() != proc_macro2::Delimiter::Parenthesis {
                    return Err(syn::Error::new(key.span(), "expected fields(...)"));
                }
                options.fields = Some(group.stream());
            } else if key == "skip_all" && !options.skip_all {
                options.skip_all = true;
            } else {
                let destination = match key.to_string().as_str() {
                    "name" => &mut options.name,
                    "target" => &mut options.target,
                    "level" => &mut options.level,
                    _ => {
                        return Err(syn::Error::new(
                            key.span(),
                            "supported options: name, target, level, fields(...), skip_all",
                        ));
                    }
                };
                if destination.is_some() {
                    return Err(syn::Error::new(
                        key.span(),
                        "duplicate instrumentation option",
                    ));
                }
                input.parse::<syn::token::Eq>()?;
                *destination = Some(input.parse()?);
            }
            if !input.is_empty() {
                input.parse::<syn::token::Comma>()?;
            }
        }
        Ok(options)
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
    let options: Options = syn::parse2(arguments)?;
    let mut function: ItemFn = syn::parse2(item)?;
    if function.sig.constness.is_some()
        || function.sig.unsafety.is_some()
        || function.sig.abi.is_some()
    {
        return Err(syn::Error::new(
            function.sig.span(),
            "instrument expects a safe non-const Rust function",
        ));
    }
    let name = options
        .name
        .unwrap_or_else(|| LitStr::new(&function.sig.ident.to_string(), function.sig.ident.span()));
    let level = options
        .level
        .unwrap_or_else(|| LitStr::new("info", name.span()));
    let level = match level.value().to_ascii_uppercase().as_str() {
        "TRACE" => quote!(#path::Level::TRACE),
        "DEBUG" => quote!(#path::Level::DEBUG),
        "INFO" => quote!(#path::Level::INFO),
        "WARN" => quote!(#path::Level::WARN),
        "ERROR" => quote!(#path::Level::ERROR),
        _ => {
            return Err(syn::Error::new(
                level.span(),
                "expected trace, debug, info, warn, or error",
            ));
        }
    };
    let target = options.target.map(|target| quote!(target: #target,));
    let fields = options.fields.unwrap_or_default();
    let span = quote!(#path::span!(#target #level, #name, #fields));
    let body = function.block;
    // Mixed-site locals cannot shadow similarly named caller variables.
    let span_name = syn::Ident::new("__servlet_span", proc_macro2::Span::mixed_site());
    let guard_name = syn::Ident::new("__servlet_guard", proc_macro2::Span::mixed_site());
    function.block = if function.sig.asyncness.is_some() {
        Box::new(syn::parse2(quote!({
            let #span_name = #span;
            #path::Instrument::instrument(async move #body, #span_name).await
        }))?)
    } else {
        Box::new(syn::parse2(quote!({
            let #span_name = #span;
            let #guard_name = #span_name.enter();
            #body
        }))?)
    };
    Ok(quote!(#function))
}

#[cfg(test)]
#[path = "instrument_test.rs"]
mod instrument_test;
