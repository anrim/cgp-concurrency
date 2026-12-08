use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::fmt;
use core::num::NonZeroUsize;
use core::pin::{Pin, pin};
use core::task::{Context, Poll};

use cgp::prelude::*;
use cgp_concurrency_runtime::{CanRequestTaskCancellation, CancellationToken};
use futures_util::future::{Either, select};
use futures_util::stream::{FuturesUnordered, StreamExt};

use super::{BranchExecutor, GraphError, GraphScopeBinding, HasAsyncExecutor, InlineExecution};

/// A caller-driven graph run. Await it for the requested outputs or call [`Self::cancel`].
#[must_use = "poll the run to drive its handlers"]
pub struct GraphRun<F> {
    work: Pin<Box<F>>,
    cancellation: CancellationToken,
}

impl<F: Future> GraphRun<F> {
    pub(super) fn new(work: F, cancellation: CancellationToken) -> Self {
        Self {
            work: Box::pin(work),
            cancellation,
        }
    }

    /// Signals cancellation immediately and borrows the run to drain admitted handlers.
    /// After interrupting the wait, the owner can still be awaited. Dropping the owner
    /// releases inline futures and requests abort for spawned branches.
    ///
    /// A handler failure leaves the cancellation token unchanged. Here one check fails
    /// while its sibling waits for a shutdown signal. Cancelling lets the sibling finish
    /// and preserves the error already recorded by [`RunDependencyGraph`].
    ///
    /// ```rust
    #[doc = include_str!("../../examples/cancel_graph.rs")]
    /// ```
    pub fn cancel(&mut self) -> &mut Self {
        self.request_task_cancellation();
        self
    }
}

impl<F> CanRequestTaskCancellation for GraphRun<F> {
    fn request_task_cancellation(&self) {
        self.cancellation.request_cancel();
    }
}

impl<F: Future> Future for GraphRun<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.work.as_mut().poll(cx)
    }
}

/// An error from [`HandlerGraph::run`](super::HandlerGraph::run).
#[derive(Debug, PartialEq, Eq)]
pub enum GraphRunError<E> {
    /// Graph validation failed before the configured runner was invoked.
    Invalid(GraphError),
    /// A handler or the configured runner returned an application error.
    Handler(E),
    /// Cancellation closed admission and the admitted handlers finished.
    Cancelled,
    /// The runner returned success before every node had succeeded.
    Incomplete,
}

impl<E: fmt::Display> fmt::Display for GraphRunError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(error) => error.fmt(f),
            Self::Handler(error) => error.fmt(f),
            Self::Cancelled => f.write_str("graph run cancelled"),
            Self::Incomplete => f.write_str("graph runner returned before all nodes succeeded"),
        }
    }
}

impl<E: core::error::Error + 'static> core::error::Error for GraphRunError<E> {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Invalid(error) => Some(error),
            Self::Handler(error) => Some(error),
            Self::Cancelled | Self::Incomplete => None,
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

/// A validated graph borrowed by the application's runner. Admit ready nodes with
/// [`Self::start_next`] and drive active handlers with [`Self::join_next`].
/// The application’s executor determines which pending jobs the runner owns.
/// Inline runners can use the default type. Shared runners use the application’s executor.
pub struct ValidatedGraph<'a, E, Exec: BranchExecutor = InlineExecution> {
    plan: Plan,
    cancellation: CancellationToken,
    // The facade owns the error even if cancellation drops a wrapping provider.
    handler_error: Option<E>,
    // Owns registrations and output slots until success or the start of a drain.
    make_job: Option<Box<Exec::Factory<'a, E>>>,
    active: FuturesUnordered<Exec::Job<'a, E>>,
    succeeded: usize,
}

impl<'a, E, Exec: BranchExecutor> ValidatedGraph<'a, E, Exec> {
    pub(super) fn new(
        plan: Plan,
        cancellation: CancellationToken,
        make_job: Box<Exec::Factory<'a, E>>,
    ) -> Self {
        Self {
            plan,
            cancellation,
            handler_error: None,
            make_job: Some(make_job),
            active: FuturesUnordered::new(),
            succeeded: 0,
        }
    }

    /// Maximum number of handlers admitted at once.
    pub fn limit(&self) -> NonZeroUsize {
        self.plan.limit
    }

    /// Admits one ready node when a slot is free and takes its inputs.
    /// Local and worker tasks are submitted here. Inline branches start when polled.
    pub fn start_next(&mut self) -> bool {
        if self.cancellation.is_cancelled() || self.active.len() == self.limit().get() {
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

    /// Records the first handler failure, closes admission, and waits for active siblings.
    /// Draining leaves the cancellation token unchanged. See [`GraphRun::cancel`].
    /// If the provider returns during the drain, the facade finishes waiting before
    /// returning the recorded error to the graph owner.
    pub async fn drain_after_error(&mut self, error: E) {
        self.handler_error.get_or_insert(error);
        self.drain_active().await;
    }

    /// Borrows the first handler error recorded by [`Self::drain_after_error`].
    pub fn handler_error(&self) -> Option<&E> {
        self.handler_error.as_ref()
    }

    async fn drain_active(&mut self) {
        // An active sibling may be waiting for a skipped input or unclaimed output to drop.
        self.make_job.take();
        while self.active.next().await.is_some() {}
    }

    async fn schedule(&mut self) -> Result<(), E> {
        loop {
            while self.start_next() {}
            let completion = self.join_next().await;
            // A handler can request cancellation inside this poll.
            if self.cancellation.is_cancelled() {
                return Ok(());
            }
            match completion {
                Some(Ok(())) => {}
                Some(Err(error)) => {
                    self.drain_after_error(error).await;
                    return Ok(());
                }
                None => return Ok(()),
            }
        }
    }

    pub(super) async fn drive<App>(&mut self, app: &App) -> Result<(), GraphRunError<E>>
    where
        App: CanRunHandlerGraph<Error = E, Executor = Exec>,
    {
        // Binding can cancel the scope. Check again before invoking a custom runner.
        if self.cancellation.is_cancelled() {
            return Err(GraphRunError::Cancelled);
        }
        let token = self.cancellation.clone();
        let runner_error = {
            let cancelled = pin!(token.cancelled());
            let runner = pin!(app.run_validated_graph(self));
            match select(cancelled, runner).await {
                Either::Left(_) => None,
                Either::Right((result, _)) => result.err(),
            }
        };
        let cancelled = self.cancellation.is_cancelled();
        if cancelled || self.handler_error.is_some() {
            self.drain_active().await;
        }
        if let Some(error) = self.handler_error.take().or(runner_error) {
            Err(GraphRunError::Handler(error))
        } else if cancelled {
            Err(GraphRunError::Cancelled)
        } else if self.make_job.is_some() && self.succeeded == self.plan.successors.len() {
            Ok(())
        } else {
            Err(GraphRunError::Incomplete)
        }
    }
}

/// Drives a validated graph using the jobs supplied by the application's executor.
/// Wire [`HandlerGraphRunnerComponent`] to [`RunDependencyGraph`] for bounded parallel execution.
#[cgp_component(HandlerGraphRunner)]
#[use_type(HasErrorType.Error)]
#[extend(HasAsyncExecutor)]
pub trait CanRunHandlerGraph: Sized {
    /// Use `()` for a flat graph or [`GraphScope`](super::GraphScope) to propagate cancellation to nested DAGs.
    type Scope: GraphScopeBinding<Self>;

    /// Drive scheduling to completion. Return `Err` for a provider failure. A provider
    /// that delegates scheduling can inspect [`ValidatedGraph::handler_error`] afterwards.
    /// The facade returns a recorded handler error ahead of a provider failure or cancellation.
    ///
    /// [`GraphHandlers`](super::GraphHandlers) invokes the same provider with a scoped context
    /// while the parent awaits [`ValidatedGraph::join_next`]. Each invocation has its own
    /// limit. Release any lock needed by a nested run before polling child handlers.
    /// On cancellation the facade drops the pending provider future and drives the
    /// graph's admitted handlers. Keep handler work owned by the validated graph.
    fn run_validated_graph(
        &self,
        graph: &mut ValidatedGraph<'_, Error, Self::Executor>,
    ) -> impl Future<Output = Result<(), Error>>;
}

/// Runs independent handlers concurrently up to the graph's limit. Each successful handler
/// releases dependents whose prerequisites have all succeeded. The first observed failure
/// closes admission and is recorded on the graph while already-admitted handlers finish.
///
/// ```rust
#[doc = include_str!("../../examples/run_graph.rs")]
/// ```
pub struct RunDependencyGraph;

#[cgp_impl(RunDependencyGraph)]
#[use_type(HasErrorType.Error)]
#[uses(HasAsyncExecutor)]
impl HandlerGraphRunner {
    type Scope = ();

    async fn run_validated_graph(
        &self,
        graph: &mut ValidatedGraph<'_, Error, Self::Executor>,
    ) -> Result<(), Error> {
        graph.schedule().await
    }
}
