//! Resolve edges through a node index without bounded queries.
use cgp::base::types::{Cons, Nil};
use cgp::field::traits::HasFields;
use cgp::types::HasType;

use super::{Lookup, Resolve, Search, Topology};
use crate::index::{IndexOf, IndexTable};

impl<Table: IndexTable, Edges> Search<Edges> for Table {
    type Candidates = Nil;
    type Queries = Nil;
}

impl<Table: IndexTable, Edges> Resolve<Edges> for Table
where
    Edges: IndexedEdges<Self>,
{
    type Nodes = Table::Fields;
    type Paths<SearchPaths> = Edges::Paths;
}

// Resolve the key to its index, then check the corresponding path against
// the original product before selecting a handler.
pub trait NodePath<Key> {
    type Path;
}

impl<Table: IndexTable, Key, Path> NodePath<Key> for Table
where
    Self: HasType<Key>,
    Table::Positions: HasType<IndexOf<Self, Key>, Type = Path>,
    Table::Fields: Lookup<Key, Path>,
{
    type Path = Path;
}

#[diagnostic::on_unimplemented(message = "expected a product of (source, destination) pairs")]
pub trait IndexedEdges<Table> {
    type Paths;
}

impl<Table: IndexTable> IndexedEdges<Table> for Nil {
    type Paths = Nil;
}

impl<Table, From, To, Tail, X, Y> IndexedEdges<Table> for Cons<(From, To), Tail>
where
    Table: NodePath<From, Path = X> + NodePath<To, Path = Y>,
    Tail: IndexedEdges<Table>,
{
    type Paths = Cons<(X, Y), Tail::Paths>;
}

pub type IndexedGraph<N, E, Name = ()> =
    Topology<<N as HasFields>::Fields, E, <E as IndexedEdges<N>>::Paths, Name>;
