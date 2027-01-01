//! Turn resolved edges into a product of handlers with checked inputs.
use core::marker::PhantomData;

use cgp::base::types::{Cons, Nil};
use cgp::component::UseContext;
use cgp::field::traits::{MapFields, MapType};
use cgp::field::types::Field;
use cgp::prelude::{HasErrorType, UseType};
use cgp::types::{TypeProvider, UseDelegatedType};
use cgp_handler::Handler;

mod dependencies;
mod inputs;

use dependencies::{Incoming, Root};
pub(crate) use inputs::Unused;
use inputs::{Inputs, Select, ValidUse};
#[cfg(feature = "execution")]
pub(crate) use inputs::{Join, Moved, Single};

use crate::topology::{Here, There, Topology};

#[doc = include_str!("../docs/handlers.md")]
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
    use super::inputs::{Join, Moved, Single, Unused};
    use super::{CheckedJob, Wiring};
    use crate::topology::{Here, There};
    use crate::{DagHandlers, Graph};

    include!("../../tests/fixtures/scores.rs");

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
