use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::fmt;
use core::num::NonZeroUsize;

use cgp::prelude::*;
use futures_util::future::LocalBoxFuture;
use futures_util::stream::{FuturesUnordered, StreamExt};

use super::GraphError;

/// An error from [`HandlerGraph::run`](super::HandlerGraph::run).
#[derive(Debug, PartialEq, Eq)]
pub enum GraphRunError<E> {
    /// Graph validation failed before the configured runner was invoked.
    Invalid(GraphError),
    /// The runner returned an application error.
    Handler(E),
    /// The runner returned success before every node had succeeded.
    Incomplete,
}

impl<E: fmt::Display> fmt::Display for GraphRunError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(error) => error.fmt(f),
            Self::Handler(error) => error.fmt(f),
            Self::Incomplete => f.write_str("graph runner returned before all nodes succeeded"),
        }
    }
}

impl<E: core::error::Error + 'static> core::error::Error for GraphRunError<E> {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Invalid(error) => Some(error),
            Self::Handler(error) => Some(error),
            Self::Incomplete => None,
        }
    }
}

#[derive(Clone)]
pub(super) struct Readiness {
    pub(super) ready: VecDeque<usize>,
    pub(super) remaining: Vec<usize>,
}

impl Readiness {
    pub(super) fn release(&mut self, successors: &[usize]) {
        for &next in successors {
            self.remaining[next] -= 1;
            if self.remaining[next] == 0 {
                self.ready.push_back(next);
            }
        }
    }
}

pub(super) struct Plan {
    pub(super) limit: NonZeroUsize,
    pub(super) successors: Vec<Vec<usize>>,
    pub(super) readiness: Readiness,
}

pub(super) type Job<'a, E> = LocalBoxFuture<'a, (usize, Result<(), E>)>;

/// A validated graph borrowed by the application's runner. Admit ready nodes with
/// [`Self::start_next`] and drive active handlers with [`Self::join_next`].
pub struct ValidatedGraph<'a, E> {
    plan: Plan,
    // Owns registrations and output slots until success or the start of the error drain.
    make_job: Option<Box<dyn FnMut(usize) -> Job<'a, E> + 'a>>,
    active: FuturesUnordered<Job<'a, E>>,
    succeeded: usize,
}

impl<'a, E> ValidatedGraph<'a, E> {
    pub(super) fn new(plan: Plan, make_job: impl FnMut(usize) -> Job<'a, E> + 'a) -> Self {
        Self {
            plan,
            make_job: Some(Box::new(make_job)),
            active: FuturesUnordered::new(),
            succeeded: 0,
        }
    }

    /// Maximum number of handlers admitted at once.
    pub fn limit(&self) -> NonZeroUsize {
        self.plan.limit
    }

    /// Admits one ready node when a slot is free and takes its inputs. Its handler runs on poll.
    pub fn start_next(&mut self) -> bool {
        if self.active.len() == self.limit().get() {
            return false;
        }
        let Some(make_job) = &mut self.make_job else {
            return false;
        };
        let Some(index) = self.plan.readiness.ready.pop_front() else {
            return false;
        };
        self.active.push(make_job(index));
        true
    }

    /// Polls active handlers until one finishes. A success releases its dependent edges.
    /// Returns `None` when there are no active handlers.
    pub async fn join_next(&mut self) -> Option<Result<(), E>> {
        let (index, result) = self.active.next().await?;
        if result.is_ok() {
            self.succeeded += 1;
            self.plan.readiness.release(&self.plan.successors[index]);
        }
        Some(result)
    }

    async fn drain_after_error(&mut self) {
        // An active sibling may be waiting for a skipped input or unclaimed output to drop.
        self.make_job.take();
        while self.active.next().await.is_some() {}
    }

    pub(super) fn is_complete(&self) -> bool {
        self.succeeded == self.plan.successors.len()
    }
}

/// Drives a validated graph to completion on the caller's task.
/// Wire [`GraphRunnerComponent`] to [`RunReadyNodes`] for bounded parallel execution.
#[cgp_component(GraphRunner)]
#[use_type(HasErrorType.Error)]
pub trait CanRunGraph {
    /// Admit and poll nodes until every node succeeds or an error occurs.
    ///
    /// A nested [`Dag`](super::Dag) calls this method on the same application while the
    /// parent awaits [`ValidatedGraph::join_next`]. Each invocation has its own graph and
    /// limit. Release any lock needed by a nested run before polling child handlers.
    fn run_validated_graph(
        &self,
        graph: &mut ValidatedGraph<'_, Error>,
    ) -> impl Future<Output = Result<(), Error>>;
}

/// Fills the available slots, polls active nodes together, and refills after each success.
/// On the first observed handler error, it stops admitting nodes, waits for every
/// already-admitted handler to finish, and returns that first error.
///
/// ```rust
#[doc = include_str!("../../examples/run_graph.rs")]
/// ```
pub struct RunReadyNodes;

#[cgp_impl(RunReadyNodes)]
#[use_type(HasErrorType.Error)]
impl GraphRunner {
    async fn run_validated_graph(
        &self,
        graph: &mut ValidatedGraph<'_, Error>,
    ) -> Result<(), Error> {
        let first_error = loop {
            while graph.start_next() {}
            match graph.join_next().await {
                Some(Ok(())) => {}
                Some(Err(error)) => break error,
                None => return Ok(()),
            }
        };
        graph.drain_after_error().await;
        Err(first_error)
    }
}
