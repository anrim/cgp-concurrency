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
    name: Option<Type>,
    node_limit: Option<usize>,
    edge_limit: Option<usize>,
}

impl Parse for Graph {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        // The wrapper passes its own $crate path, even for renamed dependencies.
        let api = input.parse()?;
        input.parse::<Token![;]>()?;
        let nodes = input.parse()?;
        input.parse::<Token![,]>()?;
        let edges = input.parse()?;
        let mut name = None;
        let (mut node_limit, mut edge_limit) = (None, None);
        if input.peek(Token![;]) {
            input.parse::<Token![;]>()?;
            loop {
                let key: Ident = input.parse()?;
                input.parse::<Token![=]>()?;
                let limit = || input.parse::<LitInt>()?.base10_parse::<usize>();
                let duplicate = match key.to_string().as_str() {
                    "name" => name.replace(input.parse()?).is_some(),
                    "nodes" => node_limit.replace(limit()?).is_some(),
                    "edges" => edge_limit.replace(limit()?).is_some(),
                    _ => return Err(Error::new(key.span(), "expected name, nodes or edges")),
                };
                if duplicate {
                    return Err(Error::new(key.span(), "duplicate graph option"));
                }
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
            name,
            node_limit,
            edge_limit,
        })
    }
}

// A macro_rules! `ty` fragment arrives inside an invisible group.
fn ungroup(ty: &Type) -> &Type {
    match ty {
        Type::Group(group) => ungroup(&group.elem),
        Type::Paren(paren) => ungroup(&paren.elem),
        _ => ty,
    }
}

fn has_arguments(ty: &Type) -> bool {
    matches!(ungroup(ty), Type::Path(path) if path.qself.is_some()
        || path.path.segments.iter().any(|segment| !segment.arguments.is_empty()))
}

/// Expand a pair of products into a topology with retained input paths.
#[proc_macro]
pub fn resolve(input: TokenStream) -> TokenStream {
    let Graph {
        api,
        nodes,
        edges,
        name,
        node_limit,
        edge_limit,
    } = parse_macro_input!(input as Graph);

    // An alias argument may be an open parameter. Stable Rust cannot use
    // it in a const query, so resolve the actual edge product by type.
    if node_limit.is_none()
        && edge_limit.is_none()
        && (has_arguments(&nodes) || has_arguments(&edges))
    {
        return quote!(#api::IndexedGraph<#nodes, #edges, #name>).into();
    }
    let node_limit = node_limit.unwrap_or(16);
    let edge_limit = edge_limit.unwrap_or(16);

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
    // Keep literal products visible to coherence. Projecting both node lists
    // can make distinct providers overlap in a downstream check_components!.
    let product = if index::product_call(&nodes).is_some() {
        quote!(#nodes)
    } else {
        quote!(#api::NodesOf<#nodes, #edges>)
    };
    // Rust can defer evaluation of a const argument until the alias is
    // used. A separate const item checks the limits at the declaration.
    quote! {
        #api::Topology<#product, #edges, #api::PathsOf<#nodes, #edges, #paths, {
            const _: () = #api::validate::<#nodes, #edges, _>(#node_limit, #edge_limit);
            true
        }>, #name>
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_unknown_and_repeated_options() {
        for options in [
            "jobs = 8",
            "nodes = 2, nodes = 3",
            "edges = 3, edges = 3",
            "name = A, name = B",
        ] {
            let input = format!("api; Nodes, Edges; {options}");
            assert!(syn::parse_str::<Graph>(&input).is_err(), "{input}");
        }
    }
}
