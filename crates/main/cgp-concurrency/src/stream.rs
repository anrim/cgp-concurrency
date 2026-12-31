//! Apply a prepared, tagged pipeline to a native stream.
//!
//! Import [`crate::StreamPipeline`] to attach [`crate::ParallelHandlers`], [`crate::Map`],
//! [`crate::Filter`] or [`crate::FilterMap`] to an open feed. Use [`once`] for one request or
//! [`iter`] for a finite source. Each item is one invocation of the tagged handler.
//! Bind [`Fold`], [`Reduce`], [`Find`], [`Any`] or [`All`] to pass the source
//! directly to a tagged handler. Bind [`Map`], [`Filter`] or [`FilterMap`] as an
//! async computer to return input-ordered results after the source closes.
//! Use [`CooperativeReads`] with [`AttachStream`] to yield periodically in a custom stage.
//! Use [`Queue`] to wire two stages and their capacity through the application.
//! Use [`Route`] with [`StartRoute`] to send each original item to one named output.
//! Use [`Partition`] to keep items with the same key on one bounded output.
//! Use [`connect`] to supply a source, capacity and consumer directly.
//! Use [`Map::owned`] to move a tagged map into either stage.
//! Use [`connect_with`] to recover an unsent item or report an error from either stage.

#![expect(
    clippy::needless_lifetimes,
    reason = "the generated marker impl omits the output that borrows App for 'a"
)]

use core::num::NonZeroUsize;
use core::pin::Pin;
use core::task::{Context, Poll, ready};

use cgp::field::traits::FieldGetter;
use cgp::prelude::*;
use cgp_handler::{Computer, ComputerComponent, Handler};
use cgp_handler_extra::stream::Native;
#[doc(hidden)]
pub use cgp_handler_extra::stream::forward;
pub use cgp_handler_extra::stream::{
    All, Any, AttachStream, CooperativeReads, Drain, Find, Fold, Forwarded, IntoStream, Reduce,
    Stream, iter, once,
};
use futures_util::StreamExt;
use futures_util::stream::BufferUnordered;
use pin_project_lite::pin_project;

use crate::executor::{BindBranches, BranchContext, StartBranch};
use crate::{HasAsyncExecutor, Keep};

mod admission;
#[doc(hidden)]
pub use admission::{OnCancel, UntilCancelled};
mod connection;
mod parallel;
mod partition;
mod queue;
mod route;

pub use connection::{
    Connection, ConnectionBuilder, ConnectionItems, ConnectionOutcome, ProducerBuilder, StageInput,
    StageSender, StartConnection, connect, connect_with,
};
#[doc(hidden)]
pub use connection::{ConnectionStages, InlineConnection, OwnedConnection};
pub use parallel::PreparedParallel;
pub use partition::{
    ByKey, Layout, Partition, PartitionError, PartitionId, PartitionOutputs, PreparedPartition,
    StableHash,
};
pub use queue::{PreparedQueue, Queue};
#[doc(hidden)]
pub use queue::{QueueRun, StartQueue};
pub use route::{
    PreparedRoute, Route, RouteOutcome, RouteOutputs, RouteOwner, RouteReceiver, StartRoute,
};

/// Bounded [`crate::Map`] over a raw stream. Attach with [`crate::StreamPipeline`]
/// for ready-order results or bind [`cgp_handler::AsyncComputer`] for input-order collection.
/// After a graph, cancellation skips queued calls and lets running calls finish.
/// Each skipped item yields its original error or a cancellation error.
pub type Map<Branch, Limit = cgp::field::impls::UseField<Symbol!("map_limit")>> =
    crate::Map<Branch, Limit, Native>;

/// Collect an input-ordered report using the same limit key as the live [`Map`].
pub use Map as CollectMap;

/// A live map that owns its application. Build it with [`Map::owned`]
/// and use [`AttachStream::attach`] on either side of a connection.
pub struct OwnedMap<App, Code, Job> {
    app: App,
    limit: NonZeroUsize,
    handler: PhantomData<fn() -> (Code, Job)>,
}

impl<App, Code, Job> OwnedMap<App, Code, Job> {
    fn new(app: App, limit: NonZeroUsize) -> Self {
        Self {
            app,
            limit,
            handler: PhantomData,
        }
    }
}

impl<Job, Limit, Mode> crate::Map<Job, Limit, Mode> {
    /// Move the application into a live map so the stream can outlive the
    /// caller. The limit is read once. All admitted calls share this
    /// application and keep the original handler tag.
    ///
    /// The source stays with the map coordinator. It can borrow data unless
    /// the coordinator itself is submitted to an executor. Use
    /// [`StreamPipeline::stream`](crate::StreamPipeline::stream) to borrow
    /// the application as well.
    ///
    /// A directly attached map returns control between reading an item
    /// and starting its handler so a connection can stop intake. Delivering
    /// a ready result also gives control back. A [`Queue`] checks its own
    /// stop flag directly.
    #[cfg_attr(
        feature = "smol",
        doc = concat!("\n\n```rust\n", include_str!("../examples/connect_map.rs"), "\n```")
    )]
    pub fn owned<App, Code>(app: App, _: PhantomData<Code>) -> OwnedMap<App, Code, Job>
    where
        Limit: FieldGetter<App, Self, Value = NonZeroUsize>,
    {
        let limit = *Limit::get_field(&app, PhantomData);
        OwnedMap::new(app, limit)
    }
}

impl<App, Code, Job, S> AttachStream<S> for OwnedMap<App, Code, Job>
where
    S: Stream,
    App: HasAsyncExecutor + HasErrorType,
    Job: Handler<App, Code, S::Item>,
    App::Executor: StartBranch<App, Code, Job, S::Item>,
{
    type Item = Result<Job::Output, App::Error>;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        let calls = Calls(App::Executor::own(self.app), |app, item: S::Item| {
            move || App::Executor::start(app, item)
        });
        let admission = BeforeAdmission {
            calls: calls.attach(source),
            pending: None,
        };
        CooperativeReads.attach(OwnedCalls {
            buffer: admission.buffer_unordered(self.limit.get()),
        })
    }
}

// A prebuilt map has no access to a later connection's stop flag. Return
// control to that driver before submitting the item we just read. Only
// OwnedCalls polls this adapter and arranges a wake if the buffer stalls.
pin_project! {
    struct BeforeAdmission<S: Stream> {
        #[pin]
        calls: S,
        pending: Option<S::Item>,
    }
}

impl<S: Stream<Item = F>, F: FnOnce() -> Work, Work: Future> Stream for BeforeAdmission<S> {
    type Item = Work;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Work>> {
        let this = self.project();
        if let Some(submit) = this.pending.take() {
            return Poll::Ready(Some(submit()));
        }
        let Some(call) = ready!(this.calls.poll_next(cx)) else {
            return Poll::Ready(None);
        };
        *this.pending = Some(call);
        Poll::Pending
    }
}

pin_project! {
    struct OwnedCalls<S: Stream> {
        #[pin]
        buffer: BufferUnordered<S>,
    }
}

impl<S: Stream<Item = F>, F: FnOnce() -> Work, Work: Future> Stream
    for OwnedCalls<BeforeAdmission<S>>
{
    type Item = Work::Output;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut buffer = self.project().buffer;
        let result = buffer.as_mut().poll_next(cx);
        if result.is_pending() && buffer.get_ref().pending.is_some() {
            cx.waker().wake_by_ref();
        }
        result
    }
}

impl<App, Code, Job> OwnedMap<App, Code, Job>
where
    App: HasAsyncExecutor + HasErrorType,
{
    fn dispatch<S: Stream>(self, source: S) -> impl Stream<Item = Result<Job::Output, App::Error>>
    where
        Job: Handler<App, Code, S::Item>,
        App::Executor: StartBranch<App, Code, Job, S::Item>,
    {
        CooperativeReads.attach(dispatch_bounded(
            App::Executor::own(self.app),
            source,
            self.limit,
            App::Executor::start,
        ))
    }
}

/// Bounded [`crate::Filter`] over a raw stream. Attach with [`crate::StreamPipeline`]
/// for ready-order results or bind [`cgp_handler::AsyncComputer`] for input-order collection.
pub type Filter<P, Limit = cgp::field::impls::UseField<Symbol!("map_limit")>> =
    crate::Filter<P, Limit, Native>;

/// Bounded [`crate::FilterMap`] over a raw stream. Attach with [`crate::StreamPipeline`]
/// for ready-order results or bind [`cgp_handler::AsyncComputer`] for input-order collection.
pub type FilterMap<Branch, Limit = cgp::field::impls::UseField<Symbol!("map_limit")>> =
    crate::FilterMap<Branch, Limit, Native>;

/// The prepared output of a [`Map`] stage. [`crate::StreamPipeline::stream`]
/// attaches its predecessor to the source and starts bounded item dispatch.
pub struct PreparedMap<'a, App, Code, Job, Previous> {
    app: &'a App,
    previous: Previous,
    limit: NonZeroUsize,
    handler: PhantomData<fn() -> (Code, Job)>,
}

impl<'a, App, Code, Job, Previous> PreparedMap<'a, App, Code, Job, Previous> {
    fn new(app: &'a App, previous: Previous, limit: NonZeroUsize) -> Self {
        Self {
            app,
            previous,
            limit,
            handler: PhantomData,
        }
    }

    /// Connect a map directly to a source, including a custom stage after a graph.
    pub fn attach<S: Stream, Mode, Via, T>(self, source: S) -> impl Stream<Item = T>
    where
        Self: forward::PrepareDirect<Output: AttachStream<S, Mode, (Via,), Item = T>>,
    {
        forward::PrepareDirect::prepare_direct(self).attach(source)
    }

    // Keep the limit read during setup when a stage moves into a task.
    fn into_owned(self) -> (Previous, OwnedMap<App, Code, Job>)
    where
        App: Clone,
    {
        (self.previous, OwnedMap::new(self.app.clone(), self.limit))
    }
}

impl<'a, App, Code, Job, Previous> forward::PrepareDirect
    for PreparedMap<'a, App, Code, Job, Previous>
{
    type Output =
        forward::DirectMap<PreparedMap<'a, App, Code, Job, forward::ForwardResults<Previous>>>;

    fn prepare_direct(self) -> Self::Output {
        forward::DirectMap(PreparedMap::new(
            self.app,
            forward::ForwardResults(self.previous),
            self.limit,
        ))
    }
}

#[cgp_impl(crate::Map<Job, Limit, Mode>)]
impl<'a, App, Job, Limit, Mode, Code, Previous> Computer<Code, Previous> for &'a App
where
    Limit: FieldGetter<App, crate::Map<Job, Limit, Mode>, Value = NonZeroUsize>,
{
    type Output = PreparedMap<'a, App, Code, Job, Previous>;

    fn compute(&self, _: PhantomData<Code>, previous: Previous) -> Self::Output {
        PreparedMap::new(self, previous, *Limit::get_field(self, PhantomData))
    }
}

impl<J, L, M> forward::Transform for crate::Map<J, L, M> {}
impl<J, L, M> forward::Transform for crate::FilterMap<J, L, M> {}
impl<J, L, M> forward::Transform for crate::Filter<J, L, M> {}

impl<App, Code, Job, Previous, S, Mode> AttachStream<S, Mode>
    for PreparedMap<'_, App, Code, Job, Previous>
where
    S: Stream,
    Previous: forward::MapInput<S, Mode>,
    Previous::OnCancel: OnCancel<App, Previous::Item>,
    App: HasAsyncExecutor + HasErrorType,
    Job: Handler<App, Code, Previous::Item>,
    App::Executor: BindBranches<App> + StartBranch<App, Code, Job, Previous::Item>,
{
    type Item = Previous::Output<Result<Job::Output, App::Error>>;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        let token = Previous::OnCancel::token(self.app);
        let inputs = self.previous.inputs(source);
        CooperativeReads
            .attach(dispatch_bounded(
                App::Executor::bind(self.app),
                inputs,
                self.limit,
                move |bound, item| async move {
                    // Filling another slot can cancel the graph. Check on the
                    // first poll, before dispatch, then let started work drain.
                    let input = Previous::OnCancel::admit(token, item)?;
                    App::Executor::start(bound, input).await
                },
            ))
            .map(From::from)
    }
}

/// Prepared bounded selection. A successful `None` releases its slot and
/// polling continues until a value or an error can be delivered.
pub struct PreparedSelection<Stage>(Stage);

fn selected<T, E>(
    results: impl Stream<Item = Result<Option<T>, E>>,
) -> impl Stream<Item = Result<T, E>> {
    results.filter_map(|outcome| core::future::ready(outcome.transpose()))
}

impl<S, Stage, T, E, Mode, Via> AttachStream<S, Mode, Via> for PreparedSelection<Stage>
where
    S: Stream,
    Stage: AttachStream<S, Mode, Via, Item = Result<Option<T>, E>>,
{
    type Item = Result<T, E>;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        selected(self.0.attach(source))
    }
}

#[cgp_impl(crate::FilterMap<Job, Limit, Mode>)]
impl<'a, App, Job, Limit, Mode, Code, Previous> Computer<Code, Previous> for &'a App
where
    Limit: FieldGetter<App, crate::FilterMap<Job, Limit, Mode>, Value = NonZeroUsize>,
{
    type Output = PreparedSelection<PreparedMap<'a, App, Code, Job, Previous>>;

    fn compute(&self, _: PhantomData<Code>, previous: Previous) -> Self::Output {
        PreparedSelection(PreparedMap::new(
            self,
            previous,
            *Limit::get_field(self, PhantomData),
        ))
    }
}

#[cgp_impl(crate::Filter<Job, Limit, Mode>)]
impl<'a, App, Job, Limit, Mode, Code, Previous> Computer<Code, Previous> for &'a App
where
    Limit: FieldGetter<App, crate::Filter<Job, Limit, Mode>, Value = NonZeroUsize>,
{
    type Output = PreparedSelection<PreparedMap<'a, App, Code, Keep<Job>, Previous>>;

    fn compute(&self, _: PhantomData<Code>, previous: Previous) -> Self::Output {
        PreparedSelection(PreparedMap::new(
            self,
            previous,
            *Limit::get_field(self, PhantomData),
        ))
    }
}

// The driver decides when to ask for a call. Budget intake so a large
// map limit cannot drain an always-ready source before polling its jobs.
struct Calls<Bound, Start>(Bound, Start);

impl<S, Bound, Start, Work> AttachStream<S> for Calls<Bound, Start>
where
    S: Stream,
    Bound: Clone,
    Start: Fn(Bound, S::Item) -> Work,
{
    type Item = Work;

    fn attach(self, source: S) -> impl Stream<Item = Work> {
        let Self(bound, start) = self;
        CooperativeReads
            .attach(source)
            .map(move |item| start(bound.clone(), item))
    }
}

// Live maps budget delivery directly. Ordered collectors get that budget
// from Fold, which records each ready result before polling for another.
pub(crate) fn dispatch_bounded<Bound: Clone, Input, Work: Future>(
    bound: Bound,
    inputs: impl Stream<Item = Input>,
    limit: NonZeroUsize,
    start: impl Fn(Bound, Input) -> Work,
) -> impl Stream<Item = Work::Output> {
    Calls(bound, start)
        .attach(inputs)
        .buffer_unordered(limit.get())
}
