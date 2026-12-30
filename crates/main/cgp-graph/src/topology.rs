//! Resolve each edge to a pair of node positions at compile time.

use core::marker::PhantomData;

use cgp::base::types::{Cons, Nil};
use cgp::field::types::Index;
use cgp::types::{HasType, TypeOf};

use crate::plan::{Here, There};

/// Declare a directed graph from a product of nodes and a product of edges.
///
/// Each edge `(From, To)` means `To` depends on `From`. Here, `Inspect`
/// depends only on `Build`. The two edges into `Approve` list the
/// inspection report first and the policy second.
///
/// ```
/// # extern crate cgp_core as cgp;
/// use cgp::prelude::*;
/// use cgp_graph::Graph;
/// # struct Build;
/// # struct LoadPolicy;
/// # struct Inspect;
/// # struct Approve;
/// type Nodes = Product![Build, LoadPolicy, Inspect, Approve];
/// type Edges = Product![(Build, Inspect), (Inspect, Approve), (LoadPolicy, Approve)];
/// type Release = Graph![Nodes, Edges];
/// ```
///
/// List each concrete node type once. An alias names the same node.
/// Both ends of every edge must name declared nodes.
/// The graph keeps both products and the node positions in edge order.
/// `Graph!` does not detect cycles, check handler signatures or run jobs.
///
/// # Limits
///
/// The defaults are 16 nodes and 16 edges. Set either limit or both with
/// `Graph![Nodes, Edges; nodes = 24, edges = 32]`. Larger limits increase
/// compiler work and leave the graph type unchanged.
///
/// <details>
/// <summary>Examples that fail to compile</summary>
///
/// A duplicate node is invalid even without edges.
///
/// ```compile_fail,E0282
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_graph::Graph;
/// use cgp_handler::ReturnInput;
/// type Echo = ReturnInput;
/// type Nodes = Product![ReturnInput, Echo];
/// type Duplicate = Graph![Nodes, Product![]];
/// ```
///
/// Both endpoints must appear in `Nodes`.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_graph::Graph;
/// # struct Build;
/// # struct Inspect;
/// type MissingSource = Graph![Product![Inspect], Product![(Build, Inspect)]];
/// ```
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_graph::Graph;
/// # struct Build;
/// # struct Inspect;
/// type MissingDestination = Graph![Product![Build], Product![(Build, Inspect)]];
/// ```
///
/// Each edge must be a pair.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_graph::Graph;
/// # struct Build;
/// # struct Inspect;
/// type Invalid = Graph![Product![Build, Inspect], Product![Build, Inspect]];
/// ```
///
/// A higher edge limit still allows only 16 nodes.
///
/// ```compile_fail,E0080
/// # extern crate cgp_core as cgp;
/// # mod limits {
/// # use cgp_graph::Graph;
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/capacity.rs"));
/// type TooManyNodes = Graph![ExtraNode, Edges; edges = 17];
/// # }
/// ```
///
/// A higher node limit still allows only 16 edges.
///
/// ```compile_fail,E0080
/// # extern crate cgp_core as cgp;
/// # mod limits {
/// # use cgp_graph::Graph;
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/capacity.rs"));
/// type TooManyEdges = Graph![Nodes, ExtraEdge; nodes = 17];
/// # }
/// ```
///
/// </details>
#[macro_export]
macro_rules! Graph {
    ($($tokens:tt)*) => {
        $crate::__private::resolve!($crate::__private; $($tokens)*)
    };
}

pub struct Topology<Nodes, Edges, Paths>(PhantomData<(Nodes, Edges, Paths)>);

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

// Check every node against the whole product, including isolated nodes.
pub trait Unique<Nodes, Paths> {
    const LEN: usize;
}

impl<Nodes> Unique<Nodes, Nil> for Nil {
    const LEN: usize = 0;
}

impl<Nodes, Key, Tail, Path, Rest> Unique<Nodes, Cons<Path, Rest>> for Cons<Key, Tail>
where
    Nodes: Lookup<Key, Path>,
    Tail: Unique<Nodes, Rest>,
{
    const LEN: usize = 1 + Tail::LEN;
}

pub trait EdgeList {
    const LEN: usize;
}

impl EdgeList for Nil {
    const LEN: usize = 0;
}

impl<Head, Tail: EdgeList> EdgeList for Cons<Head, Tail> {
    const LEN: usize = 1 + Tail::LEN;
}

pub const fn validate<Nodes, Edges, Keys>(nodes: usize, edges: usize)
where
    Nodes: Unique<Nodes, Keys>,
    Edges: EdgeList,
{
    assert!(Nodes::LEN <= nodes, "Graph! node capacity exceeded");
    assert!(Edges::LEN <= edges, "Graph! edge capacity exceeded");
}

// Resolve one pair per query. Trim discards results past the last edge.
#[diagnostic::on_unimplemented(message = "expected a product of (source, destination) pairs")]
pub trait EdgeAt<Nodes, Offset, Paths> {
    const PAIR: (usize, usize);
}

impl<N, Offset> EdgeAt<N, Offset, Nil> for Nil {
    const PAIR: (usize, usize) = (0, 0);
}

impl<N, From, To, Tail, X, Y> EdgeAt<N, Here, (X, Y)> for Cons<(From, To), Tail>
where
    N: Lookup<From, X> + Lookup<To, Y>,
{
    const PAIR: (usize, usize) = (<N as Lookup<From, X>>::INDEX, <N as Lookup<To, Y>>::INDEX);
}

impl<N, Head, Tail, Offset, Paths> EdgeAt<N, There<Offset>, Paths> for Cons<Head, Tail>
where
    Tail: EdgeAt<N, Offset, Paths>,
{
    const PAIR: (usize, usize) = Tail::PAIR;
}

pub const fn edge<Nodes, Edges, Offset, Paths>() -> (usize, usize)
where
    Edges: EdgeAt<Nodes, Offset, Paths>,
{
    Edges::PAIR
}

// Rebuild the planner's Here/There path one hex digit at a time.
// Each digit advances the position to 16 * prefix + digit.
pub struct Prefix<P>(PhantomData<P>);
pub type Digit<P, const I: usize> = TypeOf<Prefix<P>, Index<I>>;

impl HasType<Index<0>> for Prefix<Here> {
    type Type = Here;
}

type Four<P> = There<There<There<There<P>>>>;

impl<P> HasType<Index<0>> for Prefix<There<P>>
where
    Prefix<P>: HasType<Index<0>>,
{
    type Type = Four<Four<Four<Four<Digit<P, 0>>>>>;
}

macro_rules! digits {
    ($($i:literal),*) => {$(
        impl<P> HasType<Index<$i>> for Prefix<P>
        where
            Prefix<P>: HasType<Index<{ $i - 1 }>>,
        {
            type Type = There<Digit<P, { $i - 1 }>>;
        }
    )*};
}

digits!(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);

// The limits never appear in the graph type. Only actual edges keep paths.
pub trait Trim<Paths, const VALID: bool> {
    type Output;
}

impl<Paths> Trim<Paths, true> for Nil {
    type Output = Nil;
}

impl<H, T, Pair, Rest> Trim<Cons<Pair, Rest>, true> for Cons<H, T>
where
    T: Trim<Rest, true>,
{
    type Output = Cons<Pair, T::Output>;
}

pub type Resolved<N, E, P, const VALID: bool> = Topology<N, E, <E as Trim<P, VALID>>::Output>;
