//! Process entry-point expansion for Servlet.

mod entry;
mod instrument;
mod manifest;

use proc_macro::TokenStream;

/// Run an async, argument-free `main` returning `servlet::Result<()>`.
///
/// Servlet provides the executor, so callers need no direct Tokio dependency.
/// Renaming the Servlet Cargo dependency is supported.
/// `#[servlet::main(bootstrap = expression)]` accepts a configured process Bootstrap.
/// The expression is evaluated before creating the executor or polling async main.
#[proc_macro_attribute]
pub fn main(arguments: TokenStream, item: TokenStream) -> TokenStream {
    entry::expand(arguments.into(), item.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Instrument a safe Rust function using native Tracing spans through the facade.
///
/// Arguments and return values are not recorded implicitly. Supported options are
/// `name = "operation"`, `target = "module"`, `level = "info"`, `fields(...)`, and
/// `skip_all` (the default). `fields` accepts Tracing's span-field syntax. Async
/// functions enter the span on each poll; synchronous functions enter until return.
/// This is Servlet's explicit-field attribute, not the upstream attribute's full DSL.
/// Functions returning a future should be `async fn` or instrument that future
/// explicitly. Both direct and renamed Servlet dependencies are supported.
#[proc_macro_attribute]
pub fn instrument(arguments: TokenStream, item: TokenStream) -> TokenStream {
    instrument::expand(arguments.into(), item.into())
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}
