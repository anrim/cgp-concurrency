//! Resolve each edge to a pair of node positions at compile time.

use core::marker::PhantomData;

use cgp::base::types::{Cons, Nil};
use cgp::field::traits::HasFields;
use cgp::field::types::Index;
use cgp::types::{HasType, TypeOf};

use crate::dependencies::{Here, There};
use crate::index::{IndexOf, IndexTable};

/// Connect two CGP products, one listing nodes and one listing edges.
///
/// An edge `(From, To)` sends the result of `From` to `To`. Here `Inspect`
/// needs only `Build`. `Approve` takes the report first and the policy second.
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
/// Each node type must be unique. Aliases count as the same type.
/// Both ends of every edge must name nodes in the list.
/// [`DagHandlers::check`](crate::DagHandlers::check) also checks dependency
/// order, handler signatures and ownership.
///
/// # Limits
///
/// Ordinary products allow 16 nodes and 16 edges by default. Raise either
/// limit with `Graph![Nodes, Edges; nodes = 24, edges = 32]`. Larger limits
/// increase compile time.
///
/// Add [`#[cgp_index]`](macro@crate::cgp_index) to the node product to remove
/// both limits. Either form produces the same graph type.
///
/// ```
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// use cgp_graph::{Graph, Items, cgp_index};
/// # struct Build;
/// # struct Inspect;
/// #[cgp_index]
/// type Nodes = Product![Build, Inspect];
/// type Edges = Product![(Build, Inspect)];
///
/// type Release = Graph![Nodes, Edges];
/// type Plain = Nodes<Items>;
/// const _: PhantomData<Release> = PhantomData::<Graph![Plain, Edges]>;
/// ```
///
/// # Generic graphs
///
/// Index the nodes and leave the limits unset. The macro uses the index
/// directly for explicit arguments such as `Nodes<F>` or `Nodes<Json>`
/// and for qualified types such as `<F as Format>::Edges`. Rust can
/// defer checking the edges until the alias is used. Call
/// [`DagHandlers::check`](crate::DagHandlers::check) to check a specialization.
///
/// For a plain concrete product, give each specialization a bare alias
/// or specify a search limit, as in `Graph![Plain<Json>, Edges<Json>; nodes = 4]`.
///
/// # Checking graphs with the same edges
///
/// If CGP's `check_components!` reports overlapping implementations
/// (`E0119`) for distinct graphs, give one a type-level name, as in
/// `Graph![Nodes, Edges; name = Symbol!("release")]`. The name defaults
/// to `()`. It distinguishes graph types without changing how jobs run.
///
/// <details>
/// <summary>Examples that fail to compile</summary>
///
/// An open product needs `#[cgp_index]` on `Nodes`.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_graph::Graph;
/// struct Load<T>(PhantomData<T>);
/// type Nodes<T> = Product![Load<T>];
/// type Open<T> = Graph![Nodes<T>, Product![]];
/// fn check<T>() { let _: PhantomData<Open<T>> = PhantomData; }
/// ```
///
/// The indexed producer is `Load<T>`. An edge from `Load<Option<T>>`
/// names a different producer.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_graph::{Graph, cgp_index};
/// struct Load<T>(PhantomData<T>);
/// struct Validate;
/// #[cgp_index]
/// type Nodes<T> = Product![Load<T>, Validate];
/// type Edges<T> = Product![(Load<Option<T>>, Validate)];
/// type Invalid<T> = Graph![Nodes<T>, Edges<T>];
/// fn check<T>() { let _: PhantomData<Invalid<T>> = PhantomData; }
/// ```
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
/// With bare aliases, the index checks endpoints even if the graph is unused.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_graph::{Graph, cgp_index};
/// # struct Build;
/// # struct Inspect;
/// #[cgp_index]
/// type Nodes = Product![Inspect];
/// type MissingSource = Graph![Nodes, Product![(Build, Inspect)]];
/// ```
///
/// The first 16 edges are valid. The destination of edge 17 is missing.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # mod limits {
/// # mod indexed {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/indexed.rs"));
/// # }
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/capacity.rs"));
/// # use self::indexed::Small as NodesByType;
/// # use cgp_graph::Graph;
/// struct Missing;
/// type Links = <Edges as AppendProduct<(N<0>, Missing)>>::Output;
/// type MissingDestination = Graph![NodesByType, Links];
/// # }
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
/// Indexed graphs also require pairs.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_graph::{Graph, cgp_index};
/// # struct Build;
/// # struct Inspect;
/// #[cgp_index]
/// type Nodes = Product![Build, Inspect];
/// type Invalid = Graph![Nodes, Product![Build, Inspect]];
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

// The name identifies the graph, but no job owns or moves a value of that type.
pub struct Topology<Nodes, Edges, Paths, Name = ()>(
    PhantomData<(Nodes, Edges, Paths)>,
    PhantomData<fn() -> Name>,
);

// Only ordinary products supply nodes and edges to the bounded queries.
pub trait Search<Edges> {
    type Candidates: ProductLength;
    type Queries;
}

impl<Edges> Search<Edges> for Nil {
    type Candidates = Self;
    type Queries = Edges;
}

impl<Head, Tail: ProductLength, Edges> Search<Edges> for Cons<Head, Tail> {
    type Candidates = Self;
    type Queries = Edges;
}

impl<Table: IndexTable, Edges> Search<Edges> for Table {
    type Candidates = Nil;
    type Queries = Nil;
}

// Check the index once at declaration, independently of the search slots.
pub trait Resolve<Edges>: Search<Edges> {
    type Nodes;
    type Paths<SearchPaths>;
}

// Matching Nil and Cons explicitly lets rustc name a missing indexed endpoint.
impl<Edges> Resolve<Edges> for Nil {
    type Nodes = Self;
    type Paths<SearchPaths> = SearchPaths;
}

impl<Head, Tail: ProductLength, Edges> Resolve<Edges> for Cons<Head, Tail> {
    type Nodes = Self;
    type Paths<SearchPaths> = SearchPaths;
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
pub trait Unique<Nodes, Paths> {}

impl<Nodes> Unique<Nodes, Nil> for Nil {}

impl<Nodes, Key, Tail, Path, Rest> Unique<Nodes, Cons<Path, Rest>> for Cons<Key, Tail>
where
    Nodes: Lookup<Key, Path>,
    Tail: Unique<Nodes, Rest>,
{
}

pub trait ProductLength {
    const LEN: usize;
}

impl ProductLength for Nil {
    const LEN: usize = 0;
}

impl<Head, Tail: ProductLength> ProductLength for Cons<Head, Tail> {
    const LEN: usize = 1 + Tail::LEN;
}

pub const fn validate<Nodes, Edges, Keys>(nodes: usize, edges: usize)
where
    Nodes: Resolve<Edges>,
    Nodes::Candidates: Unique<Nodes::Candidates, Keys>,
    Nodes::Queries: ProductLength,
{
    assert!(
        Nodes::Candidates::LEN <= nodes,
        "Graph! node capacity exceeded"
    );
    assert!(
        Nodes::Queries::LEN <= edges,
        "Graph! edge capacity exceeded"
    );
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
    Nodes: Search<Edges>,
    Nodes::Queries: EdgeAt<Nodes::Candidates, Offset, Paths>,
{
    Nodes::Queries::PAIR
}

// Rebuild the Here/There path one hex digit at a time.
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

type SearchPaths<N, E, P, const VALID: bool> =
    <<N as Search<E>>::Queries as Trim<P, VALID>>::Output;

pub type NodesOf<N, E> = <N as Resolve<E>>::Nodes;
pub type IndexedGraph<N, E, Name = ()> =
    Topology<<N as HasFields>::Fields, E, <E as IndexedEdges<N>>::Paths, Name>;
pub type PathsOf<N, E, P, const VALID: bool> =
    <N as Resolve<E>>::Paths<SearchPaths<N, E, P, VALID>>;
