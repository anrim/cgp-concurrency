use alloc::boxed::Box;
use alloc::rc::{Rc, Weak};
use alloc::vec;
use alloc::vec::Vec;
use core::cell::Cell;
use core::fmt;
use core::marker::PhantomData;
use core::num::NonZeroUsize;

use cgp::prelude::HasErrorType;
use cgp_handler::Handler;

mod outputs;
mod runner;

pub use outputs::GraphOutputs;
use outputs::{ReadValues, Ready, Supplied, VisitNode};
pub use runner::{
    CanRunGraph, GraphRunError, GraphRunner, GraphRunnerComponent, RunReadyNodes, ValidatedGraph,
};
use runner::{Job, Plan, Readiness};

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
    slot: Weak<Cell<Option<T>>>,
}

impl<T> NodeOutput<T> {
    /// Returns a reusable reference for ordering edges.
    pub fn id(&self) -> NodeId {
        self.id.clone()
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
    nodes: Vec<Box<dyn RegisteredNode<App, Code> + 'a>>,
    ordering: Vec<(NodeId, NodeId)>,
}

// Keep the concrete handler and input type together while traversing heterogeneous nodes.
struct Registration<H, Inputs, Output> {
    handler: PhantomData<H>,
    inputs: Option<Inputs>,
    output: Rc<Cell<Option<Output>>>,
}

trait RegisteredNode<App, Code> {
    fn visit(&self, visit: &mut VisitNode<'_>) -> Result<(), GraphError>;
    fn job<'run>(&'run mut self, app: &'run App, index: usize) -> Job<'run, App::Error>
    where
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

    fn job<'run>(&'run mut self, app: &'run App, index: usize) -> Job<'run, App::Error> {
        Box::pin(async move {
            let inputs = self
                .inputs
                .take()
                .expect("a registration runs once")
                .read(&Ready(()));
            let result = H::handle(app, PhantomData, inputs).await.map(|output| {
                if Rc::weak_count(&self.output) > 0 {
                    self.output.set(Some(output));
                }
            });
            (index, result)
        })
    }
}

impl<App, Code> Default for HandlerGraph<'_, App, Code> {
    fn default() -> Self {
        Self {
            identity: Rc::new(()),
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

    /// Registers a fresh node with a caller-supplied input.
    pub fn root<H, T: 'a>(&mut self, input: T) -> NodeOutput<H::Output>
    where
        H: Handler<App, Code, T> + 'a,
        H::Output: 'a,
    {
        self.register::<H, _>(Supplied(input))
    }

    /// Registers a fresh node whose input is the given predecessor's output.
    ///
    /// The predecessor must produce the handler's input type.
    ///
    /// ```compile_fail,E0308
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
    pub fn then<H, T: 'a>(&mut self, predecessor: NodeOutput<T>) -> NodeOutput<H::Output>
    where
        H: Handler<App, Code, T> + 'a,
        H::Output: 'a,
    {
        self.register::<H, _>(predecessor)
    }

    /// Registers a handler with inputs from multiple predecessors in the given product order.
    pub fn then_all<H, Inputs>(&mut self, inputs: Inputs) -> NodeOutput<H::Output>
    where
        Inputs: GraphOutputs + 'a,
        H: Handler<App, Code, Inputs::Output> + 'a,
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
        let output = Rc::new(Cell::new(None));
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

    fn plan(&self, limit: usize) -> Result<Plan, GraphError> {
        let limit = NonZeroUsize::new(limit).ok_or(GraphError::ZeroLimit)?;
        let count = self.nodes.len();
        let mut successors = vec![Vec::new(); count];
        let mut remaining = vec![0usize; count];
        let mut add_edge = |from: &NodeId, to: usize| {
            let from = self.resolve(from)?;
            successors[from].push(to);
            remaining[to] += 1;
            Ok(())
        };
        for (to, node) in self.nodes.iter().enumerate() {
            node.visit(&mut |from| add_edge(from, to))?;
        }
        for (from, to) in &self.ordering {
            add_edge(from, self.resolve(to)?)?;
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
            Ok(Plan {
                limit,
                successors,
                readiness,
            })
        } else {
            Err(GraphError::Cycle)
        }
    }

    /// Validates the graph and requested outputs before invoking the application's runner.
    /// All nodes participate, including roots with unrequested outputs. Request one handle,
    /// a `product![...]` of handles, or `Nil` for no results.
    pub async fn run<Outputs>(
        mut self,
        app: &App,
        limit: usize,
        outputs: Outputs,
    ) -> Result<Outputs::Output, GraphRunError<App::Error>>
    where
        App: CanRunGraph,
        Outputs: GraphOutputs,
    {
        let plan = self.plan(limit).map_err(GraphRunError::Invalid)?;
        outputs
            .visit(&mut |id| self.resolve(id).map(|_| ()))
            .map_err(GraphRunError::Invalid)?;
        // Borrow each registration once, constructing its future only when a slot opens.
        let mut nodes: Vec<_> = self.nodes.iter_mut().map(Some).collect();
        let mut graph = ValidatedGraph::new(plan, move |index| {
            nodes[index]
                .take()
                .expect("a node becomes ready once")
                .job(app, index)
        });
        app.run_validated_graph(&mut graph)
            .await
            .map_err(GraphRunError::Handler)?;
        if !graph.is_complete() {
            return Err(GraphRunError::Incomplete);
        }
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
