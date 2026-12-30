//! Resolve ordinary products with a bounded set of compile-time queries.
use core::marker::PhantomData;

use cgp::base::types::{Cons, Nil};
use cgp::field::types::Index;
use cgp::types::{HasType, TypeOf};

use super::{Here, Lookup, Resolve, Search, There};

impl<Edges> Search<Edges> for Nil {
    type Candidates = Self;
    type Queries = Edges;
}

impl<Head, Tail: ProductLength, Edges> Search<Edges> for Cons<Head, Tail> {
    type Candidates = Self;
    type Queries = Edges;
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

pub(super) type SearchPaths<N, E, P, const VALID: bool> =
    <<N as Search<E>>::Queries as Trim<P, VALID>>::Output;
