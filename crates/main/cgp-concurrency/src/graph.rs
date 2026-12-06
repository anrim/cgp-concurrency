use alloc::boxed::Box;
use alloc::rc::{Rc, Weak};
use alloc::vec;
use alloc::vec::Vec;
use core::borrow::Borrow;
use core::fmt;
use core::marker::PhantomData;
use core::num::NonZeroUsize;

use cgp::prelude::HasErrorType;
use cgp_concurrency_runtime::CancellationToken;
use cgp_handler::Handler;

mod composite;
mod outputs;
mod runner;
mod scope;

pub use composite::{DefineGraph, GraphHandlers};
pub use outputs::GraphOutputs;
use outputs::{OutputSlot, ReadValues, Ready, Supplied, VisitNode};
pub use runner::{
    CanRunHandlerGraph, GraphRun, GraphRunError, HandlerGraphRunner, HandlerGraphRunnerComponent,
    RunDependencyGraph, ValidatedGraph,
};
use runner::{Job, Plan, Readiness};
pub use scope::{GraphScope, GraphScopeBinding, NestedGraphScope, WithGraphScope};

/// A reference to a registration position in one [`HandlerGraph`].
#[derive(Clone, Debug)]
pub struct NodeId {
    graph: Rc<()>,
    index: usize,
}

impl PartialEq for NodeId {
    fn eq(&self, other: &Self) -> bool {
        self.index == other.index && Rc::ptr_eq(&self.graph, &other.graph)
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
/// Each registration owns its input or the right to a predecessor's output. Inputs may
/// borrow for `'a`. Registration and validation never invoke a handler.
///
/// ```rust
#[doc = include_str!("../examples/validate_graph.rs")]
/// ```
pub struct HandlerGraph<'a, App, Code = ()> {
    identity: Rc<()>,
    cancellation: CancellationToken,
    nodes: Vec<Box<dyn RegisteredNode<App, Code> + 'a>>,
    ordering: Vec<(NodeId, NodeId)>,
}

// Keep the concrete handler and input type together while traversing heterogeneous nodes.
struct Registration<H, Inputs, Output> {
    handler: PhantomData<H>,
    inputs: Option<Inputs>,
    output: Rc<OutputSlot<Output>>,
}

trait RegisteredNode<App, Code> {
    fn visit(&self, visit: &mut VisitNode<'_>) -> Result<(), GraphError>;
    // The job owns its inputs so the runner can borrow the next registration immediately.
    fn job<'run>(&mut self, app: &'run App, index: usize, reads: usize) -> Job<'run, App::Error>
    where
        Self: 'run,
        App: HasErrorType;
}

impl<App: HasErrorType, Code, H, Inputs, Output> RegisteredNode<App, Code>
    for Registration<H, Inputs, Output>
where
    Inputs: ReadValues,
    H: Handler<App, Code, Inputs::Values, Output = Output>,
{
    fn visit(&self, visit: &mut VisitNode<'_>) -> Result<(), GraphError> {
        self.inputs
            .as_ref()
            .expect("validation precedes execution")
            .visit(visit)
    }

    fn job<'run>(&mut self, app: &'run App, index: usize, reads: usize) -> Job<'run, App::Error>
    where
        Self: 'run,
    {
        // An admitted job must keep its input even if the runner discards all registrations.
        let input = self
            .inputs
            .take()
            .expect("a registration runs once")
            .read(&Ready(()));
        let slot = Rc::clone(&self.output);
        Box::pin(async move {
            let result = H::handle(app, PhantomData, input)
                .await
                .map(|output| slot.publish(output, reads));
            (index, result)
        })
    }
}

impl<App, Code> Default for HandlerGraph<'_, App, Code> {
    fn default() -> Self {
        Self::with_token(CancellationToken::new())
    }
}

impl<App, Code> HandlerGraph<'_, App, Code> {
    fn with_token(cancellation: CancellationToken) -> Self {
        Self {
            identity: Rc::new(()),
            cancellation,
            nodes: Vec::new(),
            ordering: Vec::new(),
        }
    }
}

impl<'a, App: HasErrorType, Code> HandlerGraph<'a, App, Code> {
    /// Creates an empty graph for this context and code tag.
    pub fn new() -> Self {
        Self::default()
    }

    /// A clone of this run's token. Pass it to handlers that perform cooperative cleanup,
    /// or signal it from another task while the caller awaits the run.
    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancellation.clone()
    }

    /// Registers a fresh node with a caller-supplied input.
    pub fn root<H, T: 'a>(&mut self, input: T) -> NodeOutput<H::Output>
    where
        H: Handler<App, Code, T> + 'a,
        H::Output: 'a,
    {
        self.register::<H, _>(Supplied(input))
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
        inputs: impl GraphOutputs<Output = T> + 'a,
    ) -> NodeOutput<H::Output>
    where
        H: Handler<App, Code, T> + 'a,
        H::Output: 'a,
    {
        self.register::<H, _>(inputs)
    }

    fn register<H, Inputs>(&mut self, inputs: Inputs) -> NodeOutput<H::Output>
    where
        Inputs: ReadValues + 'a,
        H: Handler<App, Code, Inputs::Values> + 'a,
        H::Output: 'a,
    {
        let id = self.node_id(self.nodes.len());
        let output = Rc::new(OutputSlot::new());
        let slot = Rc::downgrade(&output);
        self.nodes.push(Box::new(Registration::<H, _, _> {
            handler: PhantomData,
            inputs: Some(inputs),
            output,
        }));
        NodeOutput { id, slot }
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
        let count = self.nodes.len();
        let mut successors = vec![Vec::new(); count];
        let mut remaining = vec![0usize; count];
        let mut reads = vec![0usize; count];
        let mut add_edge = |from: usize, to: usize| {
            successors[from].push(to);
            remaining[to] += 1;
        };
        for (to, node) in self.nodes.iter().enumerate() {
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

    /// Validates the graph and requested outputs before invoking the application's runner.
    /// All nodes participate, including roots with unrequested outputs. Request one handle,
    /// a `product![...]` of handles, or `Nil` for no results.
    /// Await the owner for those outputs, or use [`GraphRun::cancel`] to close admission
    /// and wait for admitted handlers to finish their cleanup.
    ///
    /// Dropping the run releases its active handler futures, queued inputs, and retained
    /// outputs, including during an error drain. A blocking closure that has already started
    /// holds its offload slot until it exits.
    pub fn run<Outputs>(
        self,
        app: &App,
        limit: usize,
        outputs: Outputs,
    ) -> GraphRun<impl Future<Output = Result<Outputs::Output, GraphRunError<App::Error>>>>
    where
        App: CanRunHandlerGraph,
        Outputs: GraphOutputs,
    {
        let cancellation = self.cancellation_token();
        GraphRun::new(self.execute(app, limit, outputs), cancellation)
    }

    async fn execute<Outputs>(
        mut self,
        app: &App,
        limit: usize,
        outputs: Outputs,
    ) -> Result<Outputs::Output, GraphRunError<App::Error>>
    where
        App: CanRunHandlerGraph,
        Outputs: GraphOutputs,
    {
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
        let bound = App::Scope::bind(app, &self.cancellation);
        let app = bound.borrow();
        let mut graph = ValidatedGraph::new(plan, self.cancellation, move |index| {
            self.nodes[index].job(app, index, reads[index])
        });
        graph.run(app).await?;
        Ok(outputs.read(&Ready(())))
    }

    fn resolve(&self, node: &NodeId) -> Result<usize, GraphError> {
        if !Rc::ptr_eq(&self.identity, &node.graph) {
            Err(GraphError::ForeignNode(node.index))
        } else if node.index >= self.nodes.len() {
            Err(GraphError::UnknownNode(node.index))
        } else {
            Ok(node.index)
        }
    }
}
