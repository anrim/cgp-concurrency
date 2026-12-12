//! Prepare tagged stream stages and attach them to a source on first poll.

#![expect(
    clippy::needless_lifetimes,
    reason = "the generated marker impl omits the output that borrows App for 'a"
)]

use core::num::NonZeroUsize;

use cgp::field::traits::FieldGetter;
use cgp::prelude::*;
use cgp_handler::{Computer, ComputerComponent, Handler};
pub use cgp_handler_extra::stream::{AttachStream, IntoStream, Stream, iter, once};
use futures_util::StreamExt;

use crate::executor::{BindBranches, StartBranch};
use crate::{HasAsyncExecutor, Map};

/// The prepared output of a [`Map`] stage. [`crate::StreamPipeline::stream`]
/// attaches its predecessor to the source and starts bounded item dispatch.
pub struct PreparedMap<'a, App, Code, Job, Previous> {
    app: &'a App,
    previous: Previous,
    limit: NonZeroUsize,
    handler: PhantomData<fn() -> (Code, Job)>,
}

#[cgp_impl(Map<Job, Limit>)]
impl<'a, App, Job, Limit, Code, Previous> Computer<Code, Previous> for &'a App
where
    Limit: FieldGetter<App, Map<Job, Limit>, Value = NonZeroUsize>,
{
    type Output = PreparedMap<'a, App, Code, Job, Previous>;

    fn compute(&self, _: PhantomData<Code>, previous: Previous) -> Self::Output {
        PreparedMap {
            app: self,
            previous,
            limit: *Limit::get_field(self, PhantomData),
            handler: PhantomData,
        }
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

// Bind once per invocation. The caller can retain an input index in the job future
// when collecting ordered results. A live map delivers each job's own result.
pub(crate) fn dispatch_bounded<Bound: Clone, Input, Work: Future>(
    bound: Bound,
    inputs: impl Stream<Item = Input>,
    limit: NonZeroUsize,
    start: impl Fn(Bound, Input) -> Work,
) -> impl Stream<Item = Work::Output> {
    inputs
        .map(move |input| start(bound.clone(), input))
        .buffer_unordered(limit.get())
}
