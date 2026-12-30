//! Generate one local CGP delegation table per product.

use cgp_macro_core::types::field::Index;
use cgp_macro_core::types::product::ProductType;
use proc_macro_crate::{FoundCrate, crate_name};
use proc_macro2::{Span, TokenStream};
use quote::{format_ident, quote};
use syn::spanned::Spanned;
use syn::{Error, ItemType, Path, Result, Type, parse_quote};

fn product(alias: &ItemType) -> Result<ProductType> {
    if !alias.generics.params.is_empty() {
        return Err(Error::new_spanned(
            &alias.generics,
            "expected a concrete node product",
        ));
    }
    if let Type::Macro(call) = alias.ty.as_ref()
        && let Some(name) = call.mac.path.segments.last()
        && name.ident == "Product"
    {
        return call.mac.parse_body();
    }
    Err(Error::new_spanned(
        &alias.ty,
        "apply #[cgp_index] directly to a Product! type alias",
    ))
}

pub fn expand(mut alias: ItemType) -> Result<TokenStream> {
    let product = product(&alias)?;
    let graph: Path = match crate_name("cgp-graph").map_err(|e| Error::new(Span::call_site(), e))? {
        FoundCrate::Name(name) => syn::parse_str(&format!("::r#{name}"))?,
        FoundCrate::Itself => parse_quote!(::cgp_graph),
    };
    let api = quote!(#graph::__private);
    let table = format_ident!("__Cgp{}Positions", alias.ident);
    let original = alias.ty;
    let view = format_ident!("__Cgp{}View", alias.ident);
    alias
        .generics
        .params
        .push(parse_quote!(#view = #api::Indexed));
    alias.ty = Box::new(parse_quote!(#api::TypeOf<#view, #api::IndexTable<#original, #table>>));

    // Rust resolves keys by type. Each position extends the preceding path
    // by one step, without repeating its tokens or imposing a numeric limit.
    let mut path = quote!(#api::Here);
    let entries = product.types.iter().enumerate().map(|(index, key)| {
        let position = Index {
            index,
            span: key.span(),
        };
        let entry = quote! {
            impl #api::DelegateComponent<#key> for #table {
                type Delegate = #position;
            }
            impl #api::HasType<#position> for #table {
                type Type = #path;
            }
        };
        path = quote!(#api::There<#api::TypeOf<#table, #position>>);
        entry
    });
    Ok(quote! {
        #alias
        #[doc(hidden)]
        pub enum #table {}
        #(#entries)*
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requires_a_concrete_product_declaration() {
        let direct = "apply #[cgp_index] directly to a Product! type alias";
        for (source, expected) in [
            ("type Nodes = Other;", direct),
            ("type Nodes = Sum![A, B];", direct),
            (
                "type Nodes<T> = Product![T];",
                "expected a concrete node product",
            ),
        ] {
            let alias = syn::parse_str(source).unwrap();
            assert_eq!(expand(alias).unwrap_err().to_string(), expected, "{source}");
        }
    }
}
