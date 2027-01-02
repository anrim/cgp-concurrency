//! Bind the cancellation policy for stages upstream of a graph or parallel group.
//! A source may interrupt its own read. A stage with work in flight propagates
//! the stop signal to its input and keeps delivering accepted work.

use alloc::boxed::Box;
use core::pin::Pin;
use core::task::{Context, Poll, ready};

use cgp::prelude::*;
use cgp_handler::Handler;
use futures_util::StreamExt;
use pin_project_lite::pin_project;

use super::admission::{admit_input, admit_result};
use super::{
    AttachStream, Dispatch, PreparedMap, PreparedSelection, Stream, StreamLifecycle, map_calls,
    selected,
};
use crate::HasAsyncExecutor;
use crate::executor::BindBranches;
use crate::runtime::CancellationToken;

/// A stop signal and the application's conversion for cancelled requests.
pub type Cancellation<E> = (CancellationToken, fn() -> E);

// Only the owner of a disposable input may interrupt a pending read.
// In particular, never put this boundary around a stream of accepted work.
pub(super) fn intake<S: Stream, E>(
    source: S,
    stop: Option<Cancellation<E>>,
) -> impl Stream<Item = S::Item> + use<S, E> {
    match stop {
        Some((token, _)) => InterruptibleInput {
            source: source.fuse(),
            token,
            subscribe: |token| async move { token.cancelled().await },
            waiter: None,
        }
        .left_stream(),
        None => source.right_stream(),
    }
}

pin_project! {
    struct InterruptibleInput<S, F> {
        #[pin]
        source: S,
        token: CancellationToken,
        subscribe: fn(CancellationToken) -> F,
        waiter: Option<Pin<Box<F>>>,
    }
}

impl<S: Stream, F: Future> Stream for InterruptibleInput<S, F> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        if !this.token.is_cancelled() {
            match this.source.poll_next(cx) {
                Poll::Ready(Some(item)) => return Poll::Ready(Some(item)),
                Poll::Ready(None) => {}
                Poll::Pending => {
                    // Only idle reads need a pinned waiter. Its first poll also
                    // catches cancellation during the source poll.
                    let waiter = this
                        .waiter
                        .get_or_insert_with(|| Box::pin((this.subscribe)(this.token.clone())));
                    ready!(waiter.as_mut().poll(cx));
                }
            }
        }
        *this.waiter = None;
        Poll::Ready(None)
    }
}

/// Cancellation for an input that has no graph of its own. The component
/// owns both attachment and the last check before dispatch.
///
/// Delegate [`StreamCancellationComponent`] on the prepared stage to
/// [`Interruptible`] for a source or [`Propagate`] for a stage that
/// implements [`ForwardStop`]. The latter preserves errors during drain.
#[cgp_component(StreamCancellation)]
pub trait CanCancelStream<S: Stream, E, Via>: AttachStream<S, (), Via> {
    /// Pass the signal to the stage that controls intake.
    fn intake(self, source: S, stop: Option<Cancellation<E>>) -> impl Stream<Item = Self::Item>;
    /// Keep a terminal error when rejecting a queued call.
    fn admit(stop: Option<&Cancellation<E>>, item: Self::Item) -> Result<Self::Item, E>;
}

/// Use only on a source whose pending read can be discarded.
pub struct Interruptible;

delegate_components! {
    () { StreamCancellationComponent: Interruptible }
}

#[cgp_impl(Interruptible)]
impl<S: Stream, E> StreamCancellation<S, E, ()>
where
    Self: AttachStream<S>,
{
    fn intake(self, source: S, stop: Option<Cancellation<E>>) -> impl Stream<Item = Self::Item> {
        intake(self.attach(source), stop)
    }

    fn admit(stop: Option<&Cancellation<E>>, item: Self::Item) -> Result<Self::Item, E> {
        admit_input(stop, item)
    }
}

/// A stage that accepts work must propagate the signal and drain its output.
pub struct Propagate;

/// Forward the cancellation signal without closing this stage's output.
pub trait ForwardStop<S: Stream, E, Via = ()>: AttachStream<S, (), Via> {
    /// Forward `stop` to the input. Finish every accepted call even when
    /// the signal is already set.
    fn forward_stop(
        self,
        source: S,
        stop: Option<Cancellation<E>>,
    ) -> impl Stream<Item = Self::Item>;
}

#[cgp_impl(Propagate)]
impl<S: Stream, T, E, Via> StreamCancellation<S, E, Via>
where
    Self: ForwardStop<S, E, Via, Item = Result<T, E>>,
{
    fn intake(self, source: S, stop: Option<Cancellation<E>>) -> impl Stream<Item = Self::Item> {
        self.forward_stop(source, stop)
    }

    fn admit(stop: Option<&Cancellation<E>>, item: Self::Item) -> Result<Self::Item, E> {
        admit_result(stop, item)
    }
}

delegate_components! {
    <'a, App, Code, Job, Previous> PreparedMap<'a, App, Code, Job, Previous> {
        StreamCancellationComponent: Propagate
    }
}

impl<App, Code, Job, P, S> ForwardStop<S, App::Error> for PreparedMap<'_, App, Code, Job, P>
where
    S: Stream,
    App: HasAsyncExecutor + HasErrorType,
    P: CanCancelStream<S, App::Error, ()>,
    Job: Handler<App, Code, P::Item> + StreamLifecycle<App>,
    Job::Dispatch: Dispatch<App, Code, Job, P::Item>,
    App::Executor: BindBranches<App>,
{
    fn forward_stop(
        self,
        source: S,
        stop: Option<Cancellation<App::Error>>,
    ) -> impl Stream<Item = Self::Item> {
        let inputs = self.previous.intake(source, stop.clone());
        map_calls::<App, Code, Job, _>(self.app, self.limit, inputs, stop, P::admit, ())
    }
}

delegate_components! {
    <Stage> PreparedSelection<Stage> { StreamCancellationComponent: Propagate }
}

impl<S: Stream, Stage, T, E> ForwardStop<S, E> for PreparedSelection<Stage>
where
    Stage: ForwardStop<S, E, Item = Result<Option<T>, E>>,
{
    fn forward_stop(
        self,
        source: S,
        stop: Option<Cancellation<E>>,
    ) -> impl Stream<Item = Self::Item> {
        selected(self.0.forward_stop(source, stop))
    }
}
