//! Attribute macros re-exported by the `cgp-concurrency` facade.
#![forbid(unsafe_code)]

use proc_macro::TokenStream;
use proc_macro_crate::{FoundCrate, crate_name};
use proc_macro2::{Span, TokenStream as Tokens};
use quote::{format_ident, quote};
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::{Error, Expr, ItemType, LitInt, Path, Result, Token, Type, bracketed, parse_macro_input};

mod kw {
    syn::custom_keyword!(limit);
    syn::custom_keyword!(limit_from);
    syn::custom_keyword!(Graph);
    syn::custom_keyword!(Shared);
    syn::custom_keyword!(Apply);
    syn::custom_keyword!(Inputs);
    syn::custom_keyword!(At);
}

/// Compile a Hypershell graph type alias into a `GraphHandlers<Definition>` handler.
///
/// Set `limit = expression` for a `usize` or `limit_from = Provider` for a CGP
/// field getter returning a `NonZeroUsize` for this graph. Each run reads its limit once.
#[proc_macro_attribute]
pub fn graph(args: TokenStream, item: TokenStream) -> TokenStream {
    let limit = parse_macro_input!(args as Limit);
    let alias = parse_macro_input!(item as ItemType);
    facade_path()
        .and_then(|facade| expand(alias, limit, facade))
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

fn facade_path() -> Result<Path> {
    match crate_name("cgp-concurrency").map_err(|e| Error::new(Span::call_site(), e))? {
        // Cargo aliases can be Rust keywords, such as `async`.
        FoundCrate::Name(name) => syn::parse_str(&format!("::r#{name}")),
        // Examples and doctests in the facade package import its library by name.
        FoundCrate::Itself => Ok(syn::parse_quote!(::cgp_concurrency)),
    }
}

enum Limit {
    Value(Expr),
    From(Type),
}

impl Parse for Limit {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        let lookahead = input.lookahead1();
        let limit = if lookahead.peek(kw::limit) {
            input.parse::<kw::limit>()?;
            input.parse::<Token![=]>()?;
            Self::Value(input.parse()?)
        } else if lookahead.peek(kw::limit_from) {
            input.parse::<kw::limit_from>()?;
            input.parse::<Token![=]>()?;
            Self::From(input.parse()?)
        } else {
            return Err(lookahead.error());
        };
        input.parse::<Option<Token![,]>>()?;
        if !input.is_empty() {
            return Err(input.error("choose exactly one of `limit` or `limit_from`"));
        }
        Ok(limit)
    }
}

struct Graph {
    body: Tokens,
    nodes: Vec<Node>,
}

impl Parse for Graph {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        input.parse::<kw::Graph>()?;
        let body;
        bracketed!(body in input);
        Ok(Self {
            body: body.fork().parse()?,
            nodes: Punctuated::<Node, Token![,]>::parse_terminated(&body)?
                .into_iter()
                .collect(),
        })
    }
}

struct Node {
    command: Path,
    sources: Option<Vec<Source>>,
    shared: bool,
}

impl Parse for Node {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        let shared = input.peek(kw::Shared);
        if shared {
            input.parse::<kw::Shared>()?;
            input.parse::<Token![<]>()?;
        }
        let (command, sources) = if input.peek(kw::Apply) {
            input.parse::<kw::Apply>()?;
            input.parse::<Token![<]>()?;
            let command = input.parse()?;
            input.parse::<Token![,]>()?;
            input.parse::<kw::Inputs>()?;
            let sources;
            bracketed!(sources in input);
            let sources = Punctuated::<Source, Token![,]>::parse_terminated(&sources)?;
            input.parse::<Token![>]>()?;
            (command, Some(sources.into_iter().collect()))
        } else {
            (input.parse()?, None)
        };
        if shared {
            input.parse::<Token![>]>()?;
        }
        Ok(Self {
            command,
            sources,
            shared,
        })
    }
}

enum Source {
    Position(LitInt),
    Command(Path),
}

impl Parse for Source {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        if input.peek(kw::At) {
            input.parse::<kw::At>()?;
            input.parse::<Token![<]>()?;
            let position = input.parse()?;
            input.parse::<Token![>]>()?;
            Ok(Self::Position(position))
        } else {
            Ok(Self::Command(input.parse()?))
        }
    }
}

impl Source {
    fn resolve(&self, previous: &[Node]) -> Result<usize> {
        match self {
            Self::Position(lit) => {
                let i = lit.base10_parse()?;
                if i < previous.len() {
                    Ok(i)
                } else {
                    Err(Error::new_spanned(
                        lit,
                        "expected the position of an earlier registration",
                    ))
                }
            }
            Self::Command(path) => {
                let mut matches = previous
                    .iter()
                    .enumerate()
                    .filter(|(_, node)| node.command == *path);
                match (matches.next(), matches.next()) {
                    (Some((i, _)), None) => Ok(i),
                    (None, _) => Err(Error::new_spanned(
                        path,
                        "no earlier registration with this command path",
                    )),
                    _ => Err(Error::new_spanned(
                        path,
                        "multiple registrations match; select one with At<N>",
                    )),
                }
            }
        }
    }
}

// Keep the type and its handle in the same order, including for a single unwrapped value.
fn selection(api: &Tokens, items: Vec<(Tokens, Tokens)>) -> (Tokens, Tokens) {
    if let [only] = items.as_slice() {
        return only.clone();
    }
    let (types, handles): (Vec<_>, Vec<_>) = items.into_iter().unzip();
    (
        quote!(#api::Product![#(#types),*]),
        quote!(#api::product![#(#handles),*]),
    )
}

fn expand(mut alias: ItemType, limit: Limit, facade: Path) -> Result<Tokens> {
    if !alias.generics.params.is_empty() || alias.generics.where_clause.is_some() {
        return Err(Error::new_spanned(
            &alias.generics,
            "expected a concrete graph type alias",
        ));
    }
    let Type::Macro(shell) = &*alias.ty else {
        return Err(Error::new_spanned(
            &alias.ty,
            "expected hypershell! { Graph[...] }",
        ));
    };
    let Graph { body, nodes } = shell.mac.parse_body()?;
    let shell = &shell.mac.path;
    let definition = format_ident!("__{}GraphDefinition", alias.ident);
    let def = quote!(#shell! { #definition [ #body ] });
    let api = quote!(#facade::__private);
    // Scope helper types to the alias name. Give locals macro hygiene so they
    // cannot capture names in the caller's limit expression.
    let value = |i: usize| format_ident!("__{}GraphValue{i}", alias.ident);
    let graph = format_ident!("graph", span = Span::mixed_site());
    let handle = |i: usize| format_ident!("node_{i}", span = Span::mixed_site());
    let mut used = vec![false; nodes.len()];
    let mut outputs = Vec::new();
    let mut bounds = Vec::new();
    let app = format_ident!("_app", span = Span::mixed_site());
    let limit = match limit {
        Limit::Value(expr) => quote!(#expr),
        Limit::From(provider) => {
            let stage = quote!(#facade::GraphHandlers<Self>);
            bounds.push(quote! {
                #provider: #api::FieldGetter<__GraphApp, #stage, Value = ::core::num::NonZeroUsize>
            });
            quote!(<#provider as #api::FieldGetter<__GraphApp, #stage>>::get_field(
                #app, ::core::marker::PhantomData
            ).get())
        }
    };
    let mut registrations = Vec::new();
    for (i, node) in nodes.iter().enumerate() {
        let command = &node.command;
        let output = value(i);
        let port = handle(i);
        let call = quote!(#facade::hypershell::Call<#command>);
        let (input, register) = if let Some(sources) = &node.sources {
            let mut inputs = Vec::new();
            for source in sources {
                let j = source.resolve(&nodes[..i])?;
                used[j] = true;
                let output = value(j);
                let port = handle(j);
                if nodes[j].shared {
                    inputs.push((
                        quote!(#api::Arc<#output<__GraphApp>>),
                        quote!(#port.clone()),
                    ));
                } else {
                    inputs.push((quote!(#output<__GraphApp>), quote!(#port)));
                }
            }
            let (input, inputs) = selection(&api, inputs);
            (input, quote!(#graph.then::<#call, _>(#inputs)))
        } else {
            (quote!(()), quote!(#graph.root::<#call, _>(())))
        };
        outputs.push(quote!(type #output<__GraphApp> = <__GraphApp as #api::CanHandle<#command, #input>>::Output;));
        bounds.push(quote!(__GraphApp: #api::CanHandle<#command, #input>));
        bounds.push(quote!(#output<__GraphApp>: 'static));
        let share = node.shared.then(|| quote!(.share()));
        registrations.push(quote!(let #port = #register #share;));
    }

    let mut terminals = Vec::new();
    for (i, node) in nodes.iter().enumerate().filter(|(i, _)| !used[*i]) {
        let output = value(i);
        let port = handle(i);
        let kind = if node.shared {
            quote!(SharedNodeOutput)
        } else {
            quote!(NodeOutput)
        };
        terminals.push((quote!(#facade::#kind<#output<__GraphApp>>), quote!(#port)));
    }
    let (requests, handles) = selection(&api, terminals);
    let vis = &alias.vis;
    *alias.ty = syn::parse_quote!(#facade::GraphHandlers<#def>);
    Ok(quote! {
        #[doc(hidden)]
        #vis struct #definition<Nodes>(::core::marker::PhantomData<Nodes>);
        #alias
        const _: () = {
            #(#outputs)*
            impl<__GraphApp, __GraphCode> #facade::DefineGraph<__GraphApp, __GraphCode, ()> for #def
            where
                __GraphApp: #api::HasErrorType + #facade::HasAsyncExecutor<Executor = #facade::InlineExecution>,
                #(#bounds,)*
            {
                type Requests = #requests;
                fn register<'g>(
                    #app: &'g __GraphApp,
                    #graph: &mut #facade::HandlerGraph<'g, __GraphApp, __GraphCode>,
                    _: (),
                ) -> (usize, Self::Requests)
                where
                    (): 'g,
                {
                    #(#registrations)*
                    (#limit, #handles)
                }
            }
        };
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn require_one_limit_source() {
        for args in [
            quote!(),
            quote!(limit = 2, limit_from = UseContext),
            quote!(limit_from = UseContext, limit = 2),
        ] {
            assert!(syn::parse2::<Limit>(args).is_err());
        }
    }

    #[test]
    fn invalid_edges_identify_the_reference_that_needs_changing() {
        for (nodes, message) in [
            (
                quote!(A, A, Apply<B, Inputs[A]>),
                "multiple registrations match",
            ),
            (quote!(Apply<B, Inputs[A]>, A), "no earlier registration"),
            (
                quote!(A, Apply<B, Inputs[At<1>]>),
                "position of an earlier registration",
            ),
        ] {
            let alias = syn::parse_quote!(
                type Flow = hypershell! { Graph[#nodes] };
            );
            let error = expand(
                alias,
                syn::parse_quote!(limit = 2),
                syn::parse_quote!(::concurrency),
            )
            .unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
        }
    }
}
