//! Resolve each edge to a pair of node positions at compile time.

use core::marker::PhantomData;

use cgp::base::types::Cons;

mod indexed;
mod search;

pub use indexed::IndexedGraph;
pub use search::{Digit, edge, validate};
use search::{ProductLength, SearchPaths};

#[doc = include_str!("../docs/graph.md")]
#[macro_export]
macro_rules! Graph {
    ($($tokens:tt)*) => {
        $crate::__private::resolve!($crate::__private; $($tokens)*)
    };
}

// The name identifies the graph, but no job owns or moves a value of that type.
pub struct Topology<Nodes, Edges, Paths, Name = ()>(
    PhantomData<(Nodes, Edges, Paths)>,
    PhantomData<fn() -> Name>,
);

// Positions in a product are shared by both lookup strategies and the handler checks.
pub struct Here;
pub struct There<P>(PhantomData<P>);

// Each occurrence has a different path. With duplicates, Rust cannot infer one.
#[diagnostic::on_unimplemented(message = "no graph node matches `{Key}`")]
pub trait Lookup<Key, Path> {
    const INDEX: usize;
}

impl<Key, Tail> Lookup<Key, Here> for Cons<Key, Tail> {
    const INDEX: usize = 0;
}

impl<Key, Head, Tail, Path> Lookup<Key, There<Path>> for Cons<Head, Tail>
where
    Tail: Lookup<Key, Path>,
{
    const INDEX: usize = 1 + Tail::INDEX;
}

// Only ordinary products supply nodes and edges to the bounded queries.
pub trait Search<Edges> {
    type Candidates: ProductLength;
    type Queries;
}

// Check the index once at declaration, independently of the search slots.
pub trait Resolve<Edges>: Search<Edges> {
    type Nodes;
    type Paths<SearchPaths>;
}

pub type NodesOf<N, E> = <N as Resolve<E>>::Nodes;
pub type PathsOf<N, E, P, const VALID: bool> =
    <N as Resolve<E>>::Paths<SearchPaths<N, E, P, VALID>>;
