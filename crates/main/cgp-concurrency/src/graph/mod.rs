use alloc::boxed::Box;
use alloc::rc::{Rc, Weak};
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::borrow::Borrow;
use core::fmt;
use core::marker::PhantomData;
use core::num::NonZeroUsize;

use cgp::prelude::{CanRaiseError, HasErrorType};
use cgp_concurrency_runtime::{CanSpawnLocalTask, CancellationToken, TaskFailure};
use cgp_handler::Handler;
use futures_util::future::LocalBoxFuture;

mod composite;
mod outputs;
mod registration;
mod runner;
mod scope;
mod storage;
mod worker;

pub use composite::{DefineGraph, GraphHandlers};
pub use outputs::{GraphOutputs, Supplied};
use outputs::{OutputSlot, ReadValues, Ready, VisitNode};
use registration::RegisterWith;
pub use registration::{GraphNode, RegisterNode, ShareOutput};
pub use runner::{
    CanRunHandlerGraph, GraphRun, GraphRunError, HandlerGraphRunner, HandlerGraphRunnerComponent,
    RunDependencyGraph, ValidatedGraph,
};
use runner::{Plan, Readiness};
pub use scope::{GraphScope, GraphScopeBinding, NestedGraphScope, WithGraphScope};
pub use storage::{BranchExecutor, OutputOf, SharedOf};
use storage::{RcStorage, Storage};

use crate::{HasAsyncExecutor, InlineExecution, LocalExecution, WorkerExecution};

/// A reference to a registration position in one [`HandlerGraph`].
#[derive(Clone, Debug)]
pub struct NodeId {
    graph: Arc<()>,
    index: usize,
}

impl PartialEq for NodeId {
    fn eq(&self, other: &Self) -> bool {
        self.index == other.index && Arc::ptr_eq(&self.graph, &other.graph)
    }
}

impl Eq for NodeId {}

/// The right to move one handler's successful output into a dependent handler.
/// Obtain any ordering references with [`Self::id`] before consuming this handle.
/// Cloning this handle would let two consumers claim the same value.
///
/// ```compile_fail,E0599
/// use cgp_concurrency::prelude::{ErrorOnly, HandlerGraph, ReturnInput};
/// let mut graph = HandlerGraph::<ErrorOnly<()>>::new();
/// let port = graph.root::<ReturnInput, _>(443_u16);
/// graph.then::<ReturnInput, _>(port.clone());
/// ```
#[derive(Debug)]
pub struct NodeOutput<T> {
    id: NodeId,
    slot: Weak<OutputSlot<T>>,
}

impl<T> NodeOutput<T> {
    /// Returns a reusable reference for ordering edges.
    pub fn id(&self) -> NodeId {
        self.id.clone()
    }

    /// Share this producer's value as an `Arc<T>`. Clone the returned handle for each
    /// additional consumer or result request. The producer keeps its original node ID.
    /// Sharing consumes the right to move the original value.
    ///
    /// ```compile_fail,E0382
    /// use cgp_concurrency::prelude::{ErrorOnly, HandlerGraph, ReturnInput};
    /// let mut graph = HandlerGraph::<ErrorOnly<()>>::new();
    /// let output = graph.root::<ReturnInput, _>(String::from("artifact"));
    /// let shared = output.share();
    /// graph.then::<ReturnInput, _>(output);
    /// ```
    #[must_use = "pass the shared handle to a graph consumer or request it as a result"]
    pub fn share(self) -> SharedNodeOutput<T> {
        SharedNodeOutput(self)
    }
}

/// A cloneable handle to one producer. Each read yields an `Arc<T>` to the same value.
/// Create it with [`NodeOutput::share`] and pass it to [`HandlerGraph::then`] or
/// [`HandlerGraph::run`], individually or in a product.
#[derive(Debug)]
pub struct SharedNodeOutput<T>(NodeOutput<T>);

impl<T> SharedNodeOutput<T> {
    /// Returns the producer's reference for ordering edges.
    pub fn id(&self) -> NodeId {
        self.0.id()
    }
}

impl<T> Clone for SharedNodeOutput<T> {
    fn clone(&self) -> Self {
        Self(NodeOutput {
            id: self.id(),
            slot: self.0.slot.clone(),
        })
    }
}

/// A dependency graph failed validation before execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GraphError {
    /// The concurrency limit must be positive.
    ZeroLimit,
    /// This registration index belongs to another graph.
    ForeignNode(usize),
    /// This registration index is outside the graph.
    UnknownNode(usize),
    /// At least one node depends on itself, directly or transitively.
    Cycle,
}

impl fmt::Display for GraphError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroLimit => f.write_str("graph concurrency limit must be positive"),
            Self::ForeignNode(index) => write!(f, "node {index} belongs to another graph"),
            Self::UnknownNode(index) => write!(f, "unknown node {index}"),
            Self::Cycle => f.write_str("graph contains a dependency cycle"),
        }
    }
}

impl core::error::Error for GraphError {}

/// A graph of CGP handler registrations for a common application context and code tag.
///
/// Each registration owns its input or the right to a predecessor's output. Inline inputs may
/// borrow for `'a`. An inline graph built with owned inputs can later accept shorter
/// borrows. Local and worker tasks require `'static` inputs. The application selects
/// the executor.
/// Registration and validation never invoke a handler.
///
/// ```rust
#[doc = include_str!("../../examples/validate_graph.rs")]
/// ```
pub struct HandlerGraph<
    'a,
    App: HasAsyncExecutor,
    Code = (),
    Data = GraphStorage<'a, App, Code, <App as HasAsyncExecutor>::Executor>,
> {
    signature: PhantomData<GraphSignature<'a, App, Code>>,
    cancellation: CancellationToken,
    registrations: Data,
    identity: Arc<()>,
    ordering: Vec<(NodeId, NodeId)>,
}

type GraphSignature<'a, App, Code> = fn() -> (&'a (), App, Code);

// Resolve the executor's associated types in the default parameter. Storing the
// projections directly makes 'a invariant, so a caller could no longer add a
// shorter borrow to an inline graph returned by a helper.
type GraphStorage<'a, App, Code, Exec> =
    Registrations<<Exec as Storage>::Node<'a, App, Code>, <Exec as Storage>::SharedSlots<'a>>;

pub struct Registrations<Node: ?Sized, Slots> {
    nodes: Vec<Box<Node>>,
    shared_slots: Slots,
}

// Keep the concrete handler and input type together while traversing heterogeneous nodes.
struct Registration<H, Inputs, Slot> {
    handler: PhantomData<fn() -> H>,
    inputs: Option<Inputs>,
    output: Slot,
}

pub trait Dependencies {
    fn visit(&self, visit: &mut VisitNode<'_>) -> Result<(), GraphError>;
}

pub trait RegisteredNode<App, Code, Exec: BranchExecutor>: Dependencies {
    // The job owns its inputs so the runner can borrow the next registration immediately.
    fn job<'run>(
        &mut self,
        app: &'run Exec::Context<App>,
        index: usize,
        reads: usize,
    ) -> Exec::Job<'run, App::Error>
    where
        Self: 'run,
        App: HasErrorType;
}

impl<H, Inputs: ReadValues, Slot> Registration<H, Inputs, Slot> {
    // Admitted jobs keep their inputs even if a drain discards the registrations.
    fn take_input(&mut self) -> Inputs::Values {
        self.inputs
            .take()
            .expect("a registration runs once")
            .read(&Ready(()))
    }
}

impl<H, Inputs: ReadValues, Output> Dependencies for Registration<H, Inputs, Output> {
    fn visit(&self, visit: &mut VisitNode<'_>) -> Result<(), GraphError> {
        self.inputs
            .as_ref()
            .expect("validation precedes execution")
            .visit(visit)
    }
}

impl<App: HasErrorType, Code, H, Inputs, Output> RegisteredNode<App, Code, InlineExecution>
    for Registration<H, Inputs, Rc<OutputSlot<Output>>>
where
    Inputs: ReadValues,
    H: Handler<App, Code, Inputs::Values, Output = Output>,
{
    fn job<'run>(
        &mut self,
        app: &'run App,
        index: usize,
        reads: usize,
    ) -> LocalBoxFuture<'run, (usize, Result<(), App::Error>)>
    where
        Self: 'run,
    {
        let input = self.take_input();
        let slot = Rc::clone(&self.output);
        Box::pin(async move {
            let result = <InlineExecution as crate::executor::StartBranch<App, Code, H, _>>::start(
                app, input,
            )
            .await
            .map(|output| slot.publish(output, reads));
            (index, result)
        })
    }
}

impl<App, Code, H, Inputs, Output> RegisteredNode<App, Code, LocalExecution>
    for Registration<H, Inputs, Rc<OutputSlot<Output>>>
where
    App: HasErrorType + CanSpawnLocalTask + CanRaiseError<TaskFailure> + 'static,
    App::Error: 'static,
    Inputs: ReadValues,
    Inputs::Values: 'static,
    Output: 'static,
    H: Handler<App, Code, Inputs::Values, Output = Output>,
{
    fn job<'run>(
        &mut self,
        app: &'run Rc<App>,
        index: usize,
        reads: usize,
    ) -> LocalBoxFuture<'run, (usize, Result<(), App::Error>)>
    where
        Self: 'run,
    {
        let input = self.take_input();
        let slot = Rc::downgrade(&self.output);
        let task = LocalExecution::submit::<App, Code, H, _, _>(app, input, move |value| {
            if let Some(slot) = slot.upgrade() {
                slot.publish(value, reads);
            }
        });
        Box::pin(async move { (index, task.await) })
    }
}

impl<App, Code, H, Inputs, Exec> RegisterWith<App, Code, H, Exec> for Inputs
where
    Exec: RcStorage,
    App: HasErrorType + HasAsyncExecutor<Executor = Exec>,
    Inputs: GraphOutputs,
    H: Handler<App, Code, Inputs::Output>,
    Registration<H, Inputs, Rc<OutputSlot<H::Output>>>: RegisteredNode<App, Code, Exec>,
{
    fn register_with<'g>(self, graph: &mut HandlerGraph<'g, App, Code>) -> NodeOutput<H::Output>
    where
        Self: 'g,
        H: 'g,
        H::Output: 'g,
    {
        let output = Rc::new(OutputSlot::new());
        let slot = Rc::downgrade(&output);
        let id = graph.push(Box::new(Registration::<H, _, _> {
            handler: PhantomData,
            inputs: Some(self),
            output,
        }));
        NodeOutput { id, slot }
    }
}

impl<App: HasAsyncExecutor, Code> Default for HandlerGraph<'_, App, Code> {
    fn default() -> Self {
        Self::with_token(CancellationToken::new())
    }
}

impl<App: HasAsyncExecutor, Code> HandlerGraph<'_, App, Code> {
    fn with_token(cancellation: CancellationToken) -> Self {
        Self {
            signature: PhantomData,
            identity: Arc::new(()),
            ordering: Vec::new(),
            cancellation,
            registrations: Registrations {
                nodes: Vec::new(),
                shared_slots: Default::default(),
            },
        }
    }
}

impl<'a, App: HasErrorType + HasAsyncExecutor<Executor = Exec>, Code, Exec: BranchExecutor>
    HandlerGraph<'a, App, Code>
{
    /// Creates an empty graph for this context and code tag.
    pub fn new() -> Self {
        Self::default()
    }

    /// A clone of this run's token. Pass it to handlers that perform cooperative cleanup,
    /// or signal it from another task while the caller awaits the run.
    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancellation.clone()
    }

    fn push(&mut self, node: Box<Exec::Node<'a, App, Code>>) -> NodeId {
        let id = self.node_id(self.registrations.nodes.len());
        self.registrations.nodes.push(node);
        id
    }

    /// Registers a fresh node with a caller-supplied input.
    pub fn root<H, T: 'a>(&mut self, input: T) -> Exec::Output<H::Output>
    where
        H: Handler<App, Code, T> + 'a,
        H::Output: 'a,
        Supplied<T>: RegisterNode<App, Code, H, Output = T>,
    {
        RegisterWith::<App, Code, H, Exec>::register_with(Supplied(input), self)
    }

    /// Registers a fresh node that consumes one output handle or a product of handles.
    /// A product supplies the handler's inputs in the declared order.
    ///
    /// The selected values must match the handler's input type.
    ///
    /// ```compile_fail,E0271
    /// use cgp_concurrency::prelude::{ErrorOnly, HandlerGraph, ReturnInput};
    /// let mut graph = HandlerGraph::<ErrorOnly<()>>::new();
    /// let text = graph.root::<ReturnInput, _>(String::from("42"));
    /// graph.then::<ReturnInput, u32>(text);
    /// ```
    ///
    /// Even a copyable payload has only one owned output handle.
    ///
    /// ```compile_fail,E0382
    /// use cgp_concurrency::prelude::{ErrorOnly, HandlerGraph, ReturnInput};
    /// let mut graph = HandlerGraph::<ErrorOnly<()>>::new();
    /// let port = graph.root::<ReturnInput, _>(443_u16);
    /// graph.then::<ReturnInput, _>(port);
    /// graph.then::<ReturnInput, _>(port);
    /// ```
    pub fn then<H, T>(
        &mut self,
        inputs: impl RegisterNode<App, Code, H, Output = T> + 'a,
    ) -> Exec::Output<H::Output>
    where
        H: Handler<App, Code, T> + 'a,
        H::Output: 'a,
    {
        inputs.register_with(self)
    }

    /// Share an owned output for multiple readers. Clone the returned handle
    /// for each additional reader. Only shared worker outputs need `Sync`.
    pub fn share<T: 'a>(&mut self, output: Exec::Output<T>) -> Exec::Shared<T>
    where
        Exec: ShareOutput<T>,
    {
        Exec::share(self, output)
    }

    /// Refers to a zero-based registration position, allowing forward ordering edges.
    /// [`Self::validate`] checks that the position exists in the finished graph.
    pub fn node_id(&self, index: usize) -> NodeId {
        NodeId {
            graph: self.identity.clone(),
            index,
        }
    }

    /// Requires `before` to succeed before `after` can start. Both nodes keep their values.
    pub fn order(&mut self, before: NodeId, after: NodeId) {
        self.ordering.push((before, after));
    }

    /// Checks the limit, every dependency reference, and the entire graph for cycles.
    /// Uses linear time and scratch space in the number of registrations and edges.
    pub fn validate(&self, limit: usize) -> Result<(), GraphError> {
        self.plan(limit).map(|_| ())
    }

    fn plan(&self, limit: usize) -> Result<(Plan, Vec<usize>), GraphError> {
        let limit = NonZeroUsize::new(limit).ok_or(GraphError::ZeroLimit)?;
        let count = self.registrations.nodes.len();
        let mut successors = vec![Vec::new(); count];
        let mut remaining = vec![0usize; count];
        let mut reads = vec![0usize; count];
        let mut add_edge = |from: usize, to: usize| {
            successors[from].push(to);
            remaining[to] += 1;
        };
        for (to, node) in self.registrations.nodes.iter().enumerate() {
            node.visit(&mut |id| {
                let from = self.resolve(id)?;
                reads[from] += 1;
                add_edge(from, to);
                Ok(())
            })?;
        }
        for (from, to) in &self.ordering {
            let to = self.resolve(to)?;
            add_edge(self.resolve(from)?, to);
        }

        let ready = (0..count).filter(|&i| remaining[i] == 0).collect();
        let readiness = Readiness { ready, remaining };
        let mut check = readiness.clone();
        let mut visited = 0;
        while let Some(node) = check.ready.pop_front() {
            visited += 1;
            check.release(&successors[node]);
        }

        if visited == count {
            Ok((
                Plan {
                    limit,
                    successors,
                    readiness,
                },
                reads,
            ))
        } else {
            Err(GraphError::Cycle)
        }
    }

    // Capture the builder as a unit in the job factory. Dropping the factory during a
    // drain releases both the registrations and any graph-owned shared slots.
    fn job<'run>(
        &mut self,
        app: &'run Exec::Context<App>,
        index: usize,
        reads: usize,
    ) -> Exec::Job<'run, App::Error>
    where
        'a: 'run,
        App: 'run,
        Code: 'run,
    {
        self.registrations.nodes[index].job(app, index, reads)
    }

    fn validate_run(
        &self,
        limit: usize,
        outputs: &impl GraphOutputs,
    ) -> Result<(Plan, Vec<usize>), GraphRunError<App::Error>> {
        let (plan, mut reads) = self.plan(limit).map_err(GraphRunError::Invalid)?;
        outputs
            .visit(&mut |id| {
                reads[self.resolve(id)?] += 1;
                Ok(())
            })
            .map_err(GraphRunError::Invalid)?;
        if self.cancellation.is_cancelled() {
            return Err(GraphRunError::Cancelled);
        }
        Ok((plan, reads))
    }

    fn resolve(&self, node: &NodeId) -> Result<usize, GraphError> {
        if !Arc::ptr_eq(&self.identity, &node.graph) {
            Err(GraphError::ForeignNode(node.index))
        } else if node.index >= self.registrations.nodes.len() {
            Err(GraphError::UnknownNode(node.index))
        } else {
            Ok(node.index)
        }
    }
}

impl<'a, App: HasErrorType + HasAsyncExecutor<Executor = Exec>, Code, Exec: BranchExecutor>
    HandlerGraph<'a, App, Code>
{
    /// Validates the graph and requested outputs before starting any branch.
    /// All nodes participate, including roots with unrequested outputs. Request one handle,
    /// a `product![...]` of handles, or `Nil` for no results.
    /// Await the owner for those outputs, or use [`GraphRun::cancel`] to close admission
    /// and wait for admitted handlers to finish their cleanup.
    ///
    /// Dropping the run releases inline futures, queued inputs and retained outputs, even
    /// during a drain. It requests abort for spawned branches. Keep the executor running
    /// for cleanup. A started blocking closure holds its offload slot until it exits.
    pub fn run<Outputs>(
        self,
        app: &App,
        limit: usize,
        outputs: Outputs,
    ) -> GraphRun<impl Future<Output = Result<Outputs::Output, GraphRunError<App::Error>>>>
    where
        App: CanRunHandlerGraph,
        Exec: ExecuteGraph<App>,
        Outputs: GraphOutputs,
    {
        let cancellation = self.cancellation_token();
        GraphRun::new(Exec::execute(self, app, limit, outputs), cancellation)
    }
}

/// Drives registrations using the branch provider wired on the application.
pub trait ExecuteGraph<App: CanRunHandlerGraph<Executor = Self>>: BranchExecutor + Sized {
    /// Validate and drive one invocation, retaining all admitted work through a drain.
    fn execute<Code, Outputs: GraphOutputs>(
        builder: HandlerGraph<'_, App, Code>,
        app: &App,
        limit: usize,
        outputs: Outputs,
    ) -> impl Future<Output = Result<Outputs::Output, GraphRunError<App::Error>>>;
}

trait BindGraph<App: CanRunHandlerGraph>: RcStorage {
    fn bind<'a>(app: &'a App, token: &CancellationToken) -> impl Borrow<Self::Context<App>> + 'a;
}

impl<App: CanRunHandlerGraph> BindGraph<App> for InlineExecution {
    fn bind<'a>(app: &'a App, token: &CancellationToken) -> impl Borrow<App> + 'a {
        App::Scope::bind(app, token)
    }
}

impl<App: CanRunHandlerGraph + Clone> BindGraph<App> for LocalExecution {
    fn bind<'a>(app: &'a App, token: &CancellationToken) -> impl Borrow<Rc<App>> + 'a {
        Rc::new(App::Scope::bind_owned(app, token))
    }
}

impl<App, Exec> ExecuteGraph<App> for Exec
where
    App: CanRunHandlerGraph<Executor = Exec>,
    Exec: BindGraph<App>,
    Exec::Context<App>: Borrow<App>,
{
    async fn execute<Code, Outputs>(
        mut builder: HandlerGraph<'_, App, Code>,
        app: &App,
        limit: usize,
        outputs: Outputs,
    ) -> Result<Outputs::Output, GraphRunError<App::Error>>
    where
        Outputs: GraphOutputs,
    {
        let (plan, reads) = builder.validate_run(limit, &outputs)?;
        let bound = Exec::bind(app, &builder.cancellation);
        let app = bound.borrow();
        let mut graph = ValidatedGraph::<_, Exec>::new(
            plan,
            builder.cancellation.clone(),
            Box::new(move |index| builder.job(app, index, reads[index])),
        );
        graph.drive(app.borrow()).await?;
        Ok(outputs.read(&Ready(())))
    }
}

impl<App> ExecuteGraph<App> for WorkerExecution
where
    App: CanRunHandlerGraph<Executor = WorkerExecution> + Clone + Send + Sync,
{
    async fn execute<Code, Outputs: GraphOutputs>(
        mut builder: HandlerGraph<'_, App, Code>,
        app: &App,
        limit: usize,
        outputs: Outputs,
    ) -> Result<Outputs::Output, GraphRunError<App::Error>> {
        let (plan, reads) = builder.validate_run(limit, &outputs)?;
        let token = builder.cancellation.clone();
        let bound = Arc::new(App::Scope::bind_owned(app, &token));
        let app = &bound;
        let mut graph = ValidatedGraph::<_, WorkerExecution>::new(
            plan,
            token,
            Box::new(move |index| builder.job(app, index, reads[index])),
        );
        graph.drive(app.as_ref()).await?;
        Ok(outputs.read(&Ready(())))
    }
}
