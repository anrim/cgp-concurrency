//! Check each handler's input and record which results it consumes.
use core::marker::PhantomData;

use cgp::base::types::{Cons, Nil};
use cgp::component::UseContext;
use cgp::field::traits::{MapFields, MapType};
use cgp::field::types::Field;
use cgp::prelude::{HasErrorType, UseType};
use cgp::types::{TypeProvider, UseDelegatedType};
use cgp_handler::Handler;

use crate::topology::Topology;

pub struct Here;
pub struct There<P>(PhantomData<P>);
pub struct Single<P>(PhantomData<P>);
pub struct Join<P>(PhantomData<P>);
pub struct Moved<Previous>(PhantomData<Previous>);
pub struct Unused;

#[doc = include_str!("dependencies.md")]
pub struct DagHandlers<Graph, Bindings = ()>(PhantomData<(Graph, Bindings)>);

impl<Graph, Bindings> DagHandlers<Graph, Bindings> {
    /// Check the application, command, request and final result without an executor.
    pub const fn check<App, Code, Input, Output>()
    where
        App: HasErrorType,
        Self: Wiring<App, Code, Input, Output = Output>,
    {
    }
}

// Select the CGP type provider for each node. UseContext reads the
// application’s role bindings through UseDelegatedType<App>.
impl<Graph> MapType for DagHandlers<Graph> {
    type Map<Node> = UseType<Node>;
}

impl<Graph> MapType for DagHandlers<Graph, UseContext> {
    type Map<Node> = UseContext;
}

// Start each node with no incoming edges.
pub struct Root;

impl MapType for Root {
    type Map<Node> = Field<Node, (Nil, Unused)>;
}

// Walk the common prefix. Once we reach the producer, Y is the distance
// from the consumer back to this producer, counting the previous result as Here.
#[diagnostic::on_unimplemented(message = "a dependency must come from an earlier node")]
pub trait AddEdge<From, To, X, Y> {
    type Rows;
}

impl<From, To, X, Y, Head, Tail> AddEdge<From, To, There<X>, There<Y>> for Cons<Head, Tail>
where
    Tail: AddEdge<From, To, X, Y>,
{
    type Rows = Cons<Head, Tail::Rows>;
}

impl<From, To, Y, Inputs, Uses, Tail> AddEdge<From, To, Here, There<Y>>
    for Cons<Field<From, (Inputs, Uses)>, Tail>
where
    Tail: Connect<To, Y, Field<From, Y>>,
{
    type Rows = Cons<Field<From, (Inputs, Moved<Uses>)>, Tail::Rows>;
}

pub trait Connect<To, Position, Source> {
    type Rows;
}

impl<To, Source, Inputs, Uses, Tail> Connect<To, Here, Source>
    for Cons<Field<To, (Inputs, Uses)>, Tail>
{
    type Rows = Cons<Field<To, (Cons<Source, Inputs>, Uses)>, Tail>;
}

impl<To, P, Source, Head, Tail> Connect<To, There<P>, Source> for Cons<Head, Tail>
where
    Tail: Connect<To, P, Source>,
{
    type Rows = Cons<Head, Tail::Rows>;
}

// Prepend each source after processing the tail to preserve incoming edge order.
pub trait Incoming<Positions, Rows> {
    type Output;
}

impl<Rows> Incoming<Nil, Rows> for Nil {
    type Output = Rows;
}

impl<From, To, Tail, X, Y, Rest, Rows> Incoming<Cons<(X, Y), Rest>, Rows> for Cons<(From, To), Tail>
where
    Tail: Incoming<Rest, Rows>,
    Tail::Output: AddEdge<From, To, X, Y>,
{
    type Output = <Tail::Output as AddEdge<From, To, X, Y>>::Rows;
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
    // Only roots consume the request. Count them to know when to move it.
    type Count<N>;
    type Input;
    type Path;
}

impl<Request, Depth> Select<Nil, Request, Depth> for Nil {
    type Count<N> = Moved<N>;
    type Input = Request;
    type Path = Single<Depth>;
}

impl<Request, Depth, Value, Path> Select<Cons<Path, Nil>, Request, Depth> for Cons<Value, Nil> {
    type Count<N> = N;
    type Input = Value;
    type Path = Single<Path>;
}

impl<Request, Depth, A, B, Tail, Paths> Select<Paths, Request, Depth> for Cons<A, Cons<B, Tail>> {
    type Count<N> = N;
    type Input = Self;
    type Path = Join<Paths>;
}

#[diagnostic::on_unimplemented(message = "a DAG output cannot be moved more than once")]
pub trait ValidUse {}
impl ValidUse for Unused {}
impl ValidUse for Moved<Unused> {}

// Keep each handler and its checked inputs together through execution.
pub type CheckedJob<Job, Input, Path, Uses> = Field<Job, (Input, Path, Uses)>;

#[diagnostic::on_unimplemented(
    message = "cannot wire the DAG handlers for command `{Code}` on `{App}`",
    note = "each node must handle this command with the input selected by its incoming edges"
)]
pub trait Steps<App, Graph, Code, Request, Depth, Outputs> {
    type Jobs;
    type Output;
    type Roots;
}

impl<App, Graph, Code, Request, Depth, Node, Last, Earlier>
    Steps<App, Graph, Code, Request, Depth, Cons<Field<Node, Last>, Earlier>> for Nil
{
    type Jobs = Nil;
    type Output = Last;
    type Roots = Unused;
}

impl<App, Graph, Code, Request, Depth, Outputs, Node, Sources, Uses, Tail, Input, Path, Value, Job>
    Steps<App, Graph, Code, Request, Depth, Outputs> for Cons<Field<Node, (Sources, Uses)>, Tail>
where
    App: HasErrorType,
    Uses: ValidUse,
    Sources: Inputs<Outputs>,
    Sources::Values: Select<Sources::Paths, Request, Depth, Input = Input, Path = Path>,
    Graph: MapType<Map<Node>: TypeProvider<UseDelegatedType<App>, Node, Type = Job>>,
    Job: Handler<App, Code, Input, Output = Value>,
    Tail: Steps<App, Graph, Code, Request, There<Depth>, Cons<Field<Node, Value>, Outputs>>,
{
    type Jobs = Cons<CheckedJob<Job, Input, Path, Uses>, Tail::Jobs>;
    type Output = Tail::Output;
    type Roots = <Sources::Values as Select<Sources::Paths, Request, Depth>>::Count<Tail::Roots>;
}

#[diagnostic::on_unimplemented(message = "expected a nonempty graph of handlers for `{Code}`")]
pub trait Wiring<App, Code, Input> {
    type Jobs;
    type Output;
    type Roots;
}

impl<App, Bindings, Code, Input, First, Rest, Edges, Positions, Name, Initial, Rows>
    Wiring<App, Code, Input>
    for DagHandlers<Topology<Cons<First, Rest>, Edges, Positions, Name>, Bindings>
where
    Cons<First, Rest>: MapFields<Root, Mapped = Initial>,
    Edges: Incoming<Positions, Initial, Output = Rows>,
    Rows: Steps<App, Self, Code, Input, Here, Nil>,
{
    type Jobs = Rows::Jobs;
    type Output = Rows::Output;
    type Roots = Rows::Roots;
}

#[cfg(test)]
mod tests {
    use super::{CheckedJob, Here, Join, Moved, Single, There, Unused, Wiring};
    use crate::{DagHandlers, Graph};

    include!("../tests/fixtures/scores.rs");

    // Both orders type-check as two Scores. Check which result each input takes.
    type Nodes = Product![Primary, Backup, Compare];
    type PrimaryFirst = Graph![Nodes, Product![(Primary, Compare), (Backup, Compare)]];
    type BackupFirst = Graph![Nodes, Product![(Backup, Compare), (Primary, Compare)]];
    type Actual<G> = <DagHandlers<G> as Wiring<App, Evaluate, Request>>::Jobs;
    type Expected<First, Second> = Product![
        CheckedJob<Primary, Request, Single<Here>, Moved<Unused>>,
        CheckedJob<Backup, Request, Single<There<Here>>, Moved<Unused>>,
        CheckedJob<Compare, Product![Score, Score], Join<Product![First, Second]>, Unused>
    ];

    type PrimaryPath = There<Here>;
    type BackupPath = Here;
    const _: PhantomData<Expected<PrimaryPath, BackupPath>> = PhantomData::<Actual<PrimaryFirst>>;
    const _: PhantomData<Expected<BackupPath, PrimaryPath>> = PhantomData::<Actual<BackupFirst>>;
}
