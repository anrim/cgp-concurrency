//! Import the graph macros from `cgp-graph`.

mod index;

use proc_macro::TokenStream;
use quote::quote;
use syn::parse::{Parse, ParseStream};
use syn::{Error, Ident, LitInt, Path, Result, Token, Type, parse_macro_input};

// The public examples live on the cgp-graph re-export.
#[proc_macro_attribute]
pub fn cgp_index(args: TokenStream, item: TokenStream) -> TokenStream {
    parse_macro_input!(args as syn::parse::Nothing);
    index::expand(parse_macro_input!(item as syn::ItemType))
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

struct Graph {
    api: Path,
    nodes: Type,
    edges: Type,
    node_limit: usize,
    edge_limit: usize,
}

impl Parse for Graph {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        // The wrapper passes its own $crate path, even for renamed dependencies.
        let api = input.parse()?;
        input.parse::<Token![;]>()?;
        let nodes = input.parse()?;
        input.parse::<Token![,]>()?;
        let edges = input.parse()?;
        let (mut node_limit, mut edge_limit) = (None, None);
        if input.peek(Token![;]) {
            input.parse::<Token![;]>()?;
            loop {
                let key: Ident = input.parse()?;
                let limit = match key.to_string().as_str() {
                    "nodes" => &mut node_limit,
                    "edges" => &mut edge_limit,
                    _ => return Err(Error::new(key.span(), "expected nodes or edges")),
                };
                if limit.is_some() {
                    return Err(Error::new(key.span(), "duplicate graph limit"));
                }
                input.parse::<Token![=]>()?;
                *limit = Some(input.parse::<LitInt>()?.base10_parse()?);
                if input.is_empty() {
                    break;
                }
                input.parse::<Token![,]>()?;
                if input.is_empty() {
                    break;
                }
            }
        } else {
            input.parse::<Option<Token![,]>>()?;
        }
        Ok(Self {
            api,
            nodes,
            edges,
            node_limit: node_limit.unwrap_or(16),
            edge_limit: edge_limit.unwrap_or(16),
        })
    }
}

/// Expand a concrete pair of products into a topology with retained input paths.
#[proc_macro]
pub fn resolve(input: TokenStream) -> TokenStream {
    let Graph {
        api,
        nodes,
        edges,
        node_limit,
        edge_limit,
    } = parse_macro_input!(input as Graph);

    // Rust can infer each lookup inside a const expression, but a type alias
    // cannot contain an inferred type. Retain the position one hex digit at a time.
    let position = |value, limit: usize| {
        let bits = usize::BITS - limit.saturating_sub(1).leading_zeros();
        let mut path = quote!(#api::Here);
        for shift in (0..bits.max(1)).step_by(4).rev() {
            path = quote!(#api::Digit<#path, { (#value >> #shift) & 15 }>);
        }
        path
    };
    let mut paths = quote!(#api::Nil);
    for i in (0..edge_limit).rev() {
        let offset = position(quote!(#i), edge_limit);
        let pair = quote!(#api::edge::<#nodes, #edges, #offset, _>());
        let from = position(quote!(#pair.0), node_limit);
        let to = position(quote!(#pair.1), node_limit);
        paths = quote!(#api::Cons<(#from, #to), #paths>);
    }
    // Rust can defer evaluation of a const argument until the alias is
    // used. A separate const item checks the limits at the declaration.
    quote! {
        #api::Resolved<#nodes, #edges, #paths, {
            const _: () = #api::validate::<#nodes, #edges, _>(#node_limit, #edge_limit);
            true
        }>
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_unknown_and_repeated_limits() {
        for options in ["jobs = 8", "nodes = 2, nodes = 3", "edges = 3, edges = 3"] {
            let input = format!("api; Nodes, Edges; {options}");
            assert!(syn::parse_str::<Graph>(&input).is_err(), "{input}");
        }
    }
}
