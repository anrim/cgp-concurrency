//! Apply a prepared, tagged pipeline to a native stream.
//!
//! Import [`crate::StreamPipeline`] to attach [`crate::Map`], [`crate::Filter`]
//! or [`crate::FilterMap`] to an open feed. Use [`once`] for one request or
//! [`iter`] for a finite source. Each item is one invocation of the tagged handler.
//! Bind [`Fold`], [`Reduce`], [`Find`], [`Any`] or [`All`] to pass the source
//! directly to a tagged handler. Bind [`Map`], [`Filter`] or [`FilterMap`] as an
//! async computer to return input-ordered results after the source closes.

#![expect(
    clippy::needless_lifetimes,
    reason = "the generated marker impl omits the output that borrows App for 'a"
)]

use core::num::NonZeroUsize;

use cgp::field::traits::FieldGetter;
use cgp::prelude::*;
use cgp_handler::{Computer, ComputerComponent, Handler};
use cgp_handler_extra::stream::Native;
pub use cgp_handler_extra::stream::{
    All, Any, AttachStream, Find, Fold, IntoStream, Reduce, Stream, iter, once,
};
use futures_util::StreamExt;

use crate::executor::{BindBranches, StartBranch};
use crate::{HasAsyncExecutor, Keep};

/// Bounded [`crate::Map`] over a raw stream. Attach with [`crate::StreamPipeline`]
/// for ready-order results or bind [`cgp_handler::AsyncComputer`] for input-order collection.
pub type Map<Branch, Limit = cgp::field::impls::UseField<Symbol!("map_limit")>> =
    crate::Map<Branch, Limit, Native>;

/// Collect an input-ordered report using the same limit key as the live [`Map`].
pub use Map as CollectMap;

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

impl<App, Code, Job, Previous, S> AttachStream<S> for PreparedMap<'_, App, Code, Job, Previous>
where
    S: Stream,
    Previous: AttachStream<S>,
    App: HasAsyncExecutor + HasErrorType,
    Job: Handler<App, Code, Previous::Item>,
    App::Executor: BindBranches<App> + StartBranch<App, Code, Job, Previous::Item>,
{
    type Item = Result<Job::Output, App::Error>;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        let inputs = self.previous.attach(source);
        dispatch_bounded(
            App::Executor::bind(self.app),
            inputs,
            self.limit,
            App::Executor::start,
        )
    }
}

/// Prepared bounded selection. A successful `None` releases its slot and
/// polling continues until a value or an error can be delivered.
pub struct PreparedSelection<Stage>(Stage);

impl<S, Stage, T, E> AttachStream<S> for PreparedSelection<Stage>
where
    S: Stream,
    Stage: AttachStream<S, Item = Result<Option<T>, E>>,
{
    type Item = Result<T, E>;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        self.0
            .attach(source)
            .filter_map(|outcome| core::future::ready(outcome.transpose()))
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

// Bind once per invocation. The caller can retain an input index in the job future
// when collecting ordered results. A live map delivers each job's own result.
pub(crate) fn dispatch_bounded<Bound: Clone, Input, Work: Future>(
    bound: Bound,
    inputs: impl Stream<Item = Input>,
    limit: NonZeroUsize,
    start: impl Fn(Bound, Input) -> Work,
) -> impl Stream<Item = Work::Output> {
    // Budget intake as well as delivery. A large limit can otherwise drain
    // a ready source before buffered jobs receive their first poll.
    let jobs = Cooperative::new(inputs).map(move |input| start(bound.clone(), input));
    Cooperative::new(jobs.buffer_unordered(limit.get()))
}

pin_project_lite::pin_project! {
    struct Cooperative<S> {
        #[pin]
        source: S,
        remaining: usize,
    }
}

impl<S> Cooperative<S> {
    const BUDGET: usize = 64;
    fn new(source: S) -> Self {
        Self {
            source,
            remaining: Self::BUDGET,
        }
    }
}

impl<S: Stream> Stream for Cooperative<S> {
    type Item = S::Item;
    fn poll_next(
        self: core::pin::Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Option<S::Item>> {
        use core::task::Poll;
        let this = self.project();
        if *this.remaining == 0 {
            *this.remaining = Self::BUDGET;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let item = this.source.poll_next(cx);
        if matches!(item, Poll::Ready(Some(_))) {
            *this.remaining -= 1;
        }
        item
    }
}
