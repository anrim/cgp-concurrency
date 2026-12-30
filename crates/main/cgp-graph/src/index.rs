//! Keep the lookup table and the original product together.

use cgp::field::traits::HasFields;
use cgp::prelude::*;
use cgp::types::{HasType, TypeOf, TypeProviderComponent, UseDelegatedType};

/// The zero-based position of `Key` in a product declared with [`#[cgp_index]`](macro@cgp_index).
///
/// This aliases CGP’s `TypeOf<Nodes, Key>`. The first node yields `Index<0>`.
pub type IndexOf<Nodes, Key> = TypeOf<Nodes, Key>;

/// Map each node type to its zero-based position in a `Product!` at compile time.
///
/// Apply this attribute directly to a concrete `Product!` alias. Use
/// [`IndexOf<Nodes, Key>`](IndexOf) to find a node by its Rust type and
/// [`Nodes<Items>`](Items) to recover the original ordered product.
/// [`Graph!`](crate::Graph) uses the index automatically for every edge.
///
/// ```
/// # extern crate cgp_core as cgp;
/// use cgp::field::types::Index;
/// use cgp::prelude::*;
/// use cgp_graph::{IndexOf, Items, cgp_index};
///
/// struct Build;
/// struct Inspect;
///
/// #[cgp_index]
/// type Nodes = Product![Build, Inspect];
///
/// const _: PhantomData<Index<0>> = PhantomData::<IndexOf<Nodes, Build>>;
/// const _: PhantomData<Index<1>> = PhantomData::<IndexOf<Nodes, Inspect>>;
/// const _: PhantomData<Product![Build, Inspect]> = PhantomData::<Nodes<Items>>;
/// ```
///
/// <details>
/// <summary>Invalid keys</summary>
///
/// A type alias still names the same node.
///
/// ```compile_fail,E0119
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_graph::cgp_index;
/// # use cgp_handler::ReturnInput;
/// type Echo = ReturnInput;
/// #[cgp_index]
/// type Nodes = Product![ReturnInput, Echo];
/// ```
///
/// Lookup is one-way. Asking for `Index<0>` as a key requires a node of
/// that type, even though the product has a first node.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::field::types::Index;
/// # use cgp::prelude::*;
/// # use cgp_graph::{IndexOf, cgp_index};
/// struct Build;
/// #[cgp_index]
/// type Nodes = Product![Build];
/// const _: PhantomData<IndexOf<Nodes, Index<0>>> = PhantomData;
/// ```
///
/// </details>
#[doc(inline)]
pub use cgp_graph_macros::cgp_index;

/// Recover the original `Product!` from a [`#[cgp_index]`](macro@cgp_index) alias with `Nodes<Items>`.
pub struct Items;

pub struct Indexed;
pub struct IndexTable<Nodes, Positions>(PhantomData<(Nodes, Positions)>);

impl<Nodes, Positions> HasFields for IndexTable<Nodes, Positions> {
    type Fields = Nodes;
}

delegate_components! {
    <Nodes, Positions> IndexTable<Nodes, Positions> {
        TypeProviderComponent: UseDelegatedType<Positions>,
    }
}

// The alias defaults to the table. Selecting Items preserves the exact product.
impl<N, P> HasType<IndexTable<N, P>> for Indexed {
    type Type = IndexTable<N, P>;
}

impl<N, P> HasType<IndexTable<N, P>> for Items {
    type Type = N;
}
