//! Translate explicit edges into the input paths used by the owned DAG planner.
use core::marker::PhantomData;

use cgp::base::types::{Cons, Nil};
use cgp::field::traits::{MapFields, MapType};
use cgp::field::types::Field;
use cgp::prelude::HasErrorType;
use cgp_handler::Handler;

use crate::plan::{Here, Join, ProofFor, Single, There};
use crate::topology::Topology;
use crate::{Dag, DagPlan};

#[doc = include_str!("dependencies.md")]
pub struct DagHandlers<Graph>(PhantomData<Graph>);

impl<Graph> DagHandlers<Graph> {
    /// Check the application, command, request and final result without an executor.
    pub const fn check<App, Code, Input, Output>()
    where
        App: HasErrorType,
        Graph: Wiring<App, Code, Input>,
        Dag<Graph::Nodes>: DagPlan<App, Code, Input, Graph::Proof, Output = Output>,
    {
    }
}

// Start each node with no incoming edges.
pub struct Root;

impl MapType for Root {
    type Map<Node> = Field<Node, Nil>;
}

// The planner stores previous results newest first. The preceding node is
// Here. Subtract one step from both positions until the producer is first.
pub trait Relative<From> {
    type Path;
}

impl<P> Relative<Here> for There<P> {
    type Path = P;
}

impl<P, Q> Relative<There<Q>> for There<P>
where
    P: Relative<Q>,
{
    type Path = P::Path;
}

pub trait Connect<To, Position, Source> {
    type Rows;
}

impl<To, Source, Inputs, Tail> Connect<To, Here, Source> for Cons<Field<To, Inputs>, Tail> {
    type Rows = Cons<Field<To, Cons<Source, Inputs>>, Tail>;
}

impl<To, P, Source, Head, Tail> Connect<To, There<P>, Source> for Cons<Head, Tail>
where
    Tail: Connect<To, P, Source>,
{
    type Rows = Cons<Head, Tail::Rows>;
}

// Prepend each source after processing the tail to preserve incoming edge order.
#[diagnostic::on_unimplemented(message = "a dependency must come from an earlier node")]
pub trait Incoming<Positions, Rows> {
    type Output;
}

impl<Rows> Incoming<Nil, Rows> for Nil {
    type Output = Rows;
}

impl<From, To, Tail, X, Y, Rest, Rows> Incoming<Cons<(X, Y), Rest>, Rows> for Cons<(From, To), Tail>
where
    Y: Relative<X>,
    Tail: Incoming<Rest, Rows>,
    Tail::Output: Connect<To, Y, Field<From, Y::Path>>,
{
    type Output = <Tail::Output as Connect<To, Y, Field<From, Y::Path>>>::Rows;
}

// Match the producer's identity even when several handlers return the same type.
pub trait OutputAt<From, Path> {
    type Value;
}

impl<From, Value, Tail> OutputAt<From, Here> for Cons<Field<From, Value>, Tail> {
    type Value = Value;
}

impl<From, P, Head, Tail> OutputAt<From, There<P>> for Cons<Head, Tail>
where
    Tail: OutputAt<From, P>,
{
    type Value = Tail::Value;
}

pub trait Inputs<Outputs> {
    type Values;
    type Paths;
}

impl<Outputs> Inputs<Outputs> for Nil {
    type Values = Nil;
    type Paths = Nil;
}

impl<Outputs, From, Path, Tail> Inputs<Outputs> for Cons<Field<From, Path>, Tail>
where
    Outputs: OutputAt<From, Path>,
    Tail: Inputs<Outputs>,
{
    type Values = Cons<Outputs::Value, Tail::Values>;
    type Paths = Cons<Path, Tail::Paths>;
}

// Only the number of edges determines the input shape. One edge carries
// its entire result, even if the result is itself a product.
pub trait Select<Paths, Request, Depth> {
    type Input;
    type Path;
}

impl<Request, Depth> Select<Nil, Request, Depth> for Nil {
    type Input = Request;
    type Path = Single<Depth>;
}

impl<Request, Depth, Value, Path> Select<Cons<Path, Nil>, Request, Depth> for Cons<Value, Nil> {
    type Input = Value;
    type Path = Single<Path>;
}

impl<Request, Depth, A, B, Tail, Paths> Select<Paths, Request, Depth> for Cons<A, Cons<B, Tail>> {
    type Input = Self;
    type Path = Join<Paths>;
}

#[diagnostic::on_unimplemented(
    message = "cannot wire the DAG handlers for command `{Code}` on `{App}`",
    note = "each node must handle this command with the input selected by its incoming edges"
)]
pub trait Steps<App, Code, Request, Depth, Outputs> {
    type Paths;
}

impl<App, Code, Request, Depth, Outputs> Steps<App, Code, Request, Depth, Outputs> for Nil {
    type Paths = Nil;
}

impl<App, Code, Request, Depth, Outputs, Node, Sources, Tail, Input, Path>
    Steps<App, Code, Request, Depth, Outputs> for Cons<Field<Node, Sources>, Tail>
where
    App: HasErrorType,
    Sources: Inputs<Outputs>,
    Sources::Values: Select<Sources::Paths, Request, Depth, Input = Input, Path = Path>,
    Node: Handler<App, Code, Input>,
    Tail: Steps<App, Code, Request, There<Depth>, Cons<Field<Node, Node::Output>, Outputs>>,
{
    type Paths = Cons<(Input, Path), Tail::Paths>;
}

#[diagnostic::on_unimplemented(message = "expected a nonempty graph of handlers for `{Code}`")]
pub trait Wiring<App, Code, Input> {
    type Nodes;
    type Proof;
}

impl<App, Code, Input, First, Rest, Edges, Positions, Rows, Paths> Wiring<App, Code, Input>
    for Topology<Cons<First, Rest>, Edges, Positions>
where
    Rest: MapFields<Root>,
    Edges: Incoming<Positions, Cons<Field<First, Nil>, Rest::Mapped>, Output = Rows>,
    Rows: Steps<App, Code, Input, Here, Nil, Paths = Cons<(Input, Single<Here>), Paths>>,
{
    type Nodes = Cons<First, Rest>;
    // DagPlan handles the first root directly and checks every subsequent move.
    type Proof = ProofFor<(Dag<Self::Nodes>, App, Code, Input), Paths>;
}

#[cfg(test)]
mod tests {
    use super::Wiring;
    use crate::plan::{Here, Join, ProofFor, Single, There};
    use crate::{Dag, Graph};

    include!("../tests/fixtures/scores.rs");

    // Both orders type-check as two Scores. Check which result each input takes.
    type Nodes = Product![Primary, Backup, Compare];
    type PrimaryFirst = Graph![Nodes, Product![(Primary, Compare), (Backup, Compare)]];
    type BackupFirst = Graph![Nodes, Product![(Backup, Compare), (Primary, Compare)]];
    type Actual<G> = <G as Wiring<App, Evaluate, Request>>::Proof;
    type Expected<First, Second> = ProofFor<
        (Dag<Nodes>, App, Evaluate, Request),
        Product![
            (Request, Single<There<Here>>),
            (Product![Score, Score], Join<Product![First, Second]>)
        ],
    >;

    type PrimaryPath = There<Here>;
    type BackupPath = Here;
    const _: PhantomData<Expected<PrimaryPath, BackupPath>> = PhantomData::<Actual<PrimaryFirst>>;
    const _: PhantomData<Expected<BackupPath, PrimaryPath>> = PhantomData::<Actual<BackupFirst>>;
}
