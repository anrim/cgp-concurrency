//! Generate one local CGP delegation table per product.

use cgp_macro_core::types::field::Index;
use cgp_macro_core::types::product::ProductType;
use proc_macro_crate::{FoundCrate, crate_name};
use proc_macro2::{Span, TokenStream};
use quote::{format_ident, quote};
use syn::spanned::Spanned;
use syn::{Error, ItemType, Path, Result, Type, parse_quote};

pub(super) fn product_call(ty: &Type) -> Option<&syn::Macro> {
    if let Type::Macro(call) = super::ungroup(ty)
        && let Some(name) = call.mac.path.segments.last()
        && name.ident == "Product"
    {
        Some(&call.mac)
    } else {
        None
    }
}

fn product(alias: &ItemType) -> Result<ProductType> {
    if let Some(call) = product_call(&alias.ty) {
        return call.parse_body();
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
    // A local index lets rustc resolve its node product during overlap
    // checking. A shared wrapper would leave both provider types opaque.
    let index = format_ident!("__Cgp{}Index", alias.ident);
    let original = alias.ty;
    // Keep every parameter on the table, even when a key only mentions an
    // associated type. Rust cannot infer the owner of an associated type.
    let generics = alias.generics.clone();
    let (params, args, bounds) = generics.split_for_impl();
    // Rust checks the bounds on the table and its impls. Keep them on
    // the alias for shorthand projections such as F::Value.
    if bounds.is_some()
        || generics.type_params().any(|p| !p.bounds.is_empty())
        || generics.lifetimes().any(|p| !p.bounds.is_empty())
    {
        alias.attrs.push(parse_quote!(#[allow(type_alias_bounds)]));
    }
    let lifetimes = generics.lifetimes().map(|p| &p.lifetime);
    let types = generics.type_params().map(|p| &p.ident);
    // Both the alias and the view impls need one extra parameter.
    // split_for_impl removes the alias default in the impl headers.
    let view = format_ident!("__Cgp{}View", alias.ident);
    alias
        .generics
        .params
        .push(parse_quote!(#view = #api::Indexed));
    alias.ty = Box::new(parse_quote!(#api::TypeOf<#table #args, (#view, #original)>));
    let (view_params, _, _) = alias.generics.split_for_impl();

    // Rust resolves keys by type. Each position extends the preceding path
    // by one step, without repeating its tokens or imposing a numeric limit.
    let mut path = quote!(#api::Here);
    let entries = product.types.iter().enumerate().map(|(index, key)| {
        let position = Index {
            index,
            span: key.span(),
        };
        let entry = quote! {
            impl #params #api::DelegateComponent<#key> for #table #args #bounds {
                type Delegate = #position;
            }
            impl #params #api::HasType<#position> for #table #args #bounds {
                type Type = #path;
            }
        };
        path = quote!(#api::There<#api::TypeOf<Self, #position>>);
        entry
    });
    Ok(quote! {
        #alias
        #[doc(hidden)]
        pub struct #table #params (
            ::core::marker::PhantomData<fn() -> (#(&#lifetimes (),)* #(*const #types,)*)>
        ) #bounds;
        #[doc(hidden)]
        pub struct #index<N, P>(::core::marker::PhantomData<(N, P)>);

        impl #view_params #api::HasType<(#api::Indexed, #view)> for #table #args #bounds {
            type Type = #index<#view, Self>;
        }
        impl #view_params #api::HasType<(#graph::Items, #view)> for #table #args #bounds {
            type Type = #view;
        }
        impl<N, P> #api::HasFields for #index<N, P> {
            type Fields = N;
        }
        impl<N, P> #api::IndexTable for #index<N, P> {
            type Positions = P;
        }
        #api::delegate_components! {
            <N, P> #index<N, P> {
                #api::TypeProviderComponent: #api::UseDelegatedType<P>,
            }
        }
        #(#entries)*
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requires_a_product_declaration() {
        let direct = "apply #[cgp_index] directly to a Product! type alias";
        for source in ["type Nodes = Other;", "type Nodes = Sum![A, B];"] {
            let alias = syn::parse_str(source).unwrap();
            assert_eq!(expand(alias).unwrap_err().to_string(), direct, "{source}");
        }
    }
}
