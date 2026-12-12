use core::pin::pin;

use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent};
use futures_lite::StreamExt;

use crate::stream::{PipelineInput, Stream, cooperative_reads};

/// Select asynchronous reads in a wired fold, reduction or search. Pass
/// `(seed, StreamInput(stream))` to [`Fold`], or `StreamInput(stream)` to [`Reduce`] or [`crate::Find`].
///
/// With a crate-root compatibility binding, a bare input selects iteration even when it
/// also implements [`Stream`]. The [`crate::stream`] bindings always poll the bare source.
/// The fold pins the stream locally, so the stream need not implement `Unpin`.
pub struct StreamInput<S>(pub S);

/// Accumulate a native stream from a supplied seed with [`Self::fold_stream`].
///
/// Wire [`crate::stream::Fold`] for `(seed, source)` in a handler pipe.
/// With the compatibility binding, pass `(seed, StreamInput(source))`. Finite callers can
/// also pass `(seed, items)` to [`Handler::handle`]. For each item, `H` receives
/// the original tag and `(accumulator, item)`. Return the final accumulator,
/// the unchanged seed for empty input, or the first step error. Each await
/// finishes before the next read. Neither input needs to be cloned.
/// If items are `Result` values, the step receives both variants. Only an
/// error returned by the step stops the fold early.
///
/// A stream fold periodically wakes the caller and yields before polling the
/// next item. Dropping it there leaves a borrowed stream at the first unread item.
///
/// Both forms construct the code marker when calling `H`, so a non-`Send`
/// tag alone does not prevent the fold future from being `Send`. A step
/// that holds thread-local state across an await can still run locally.
///
/// The example subtracts charges from a starting balance and uses [`Reduce`]
/// when the first number supplies the balance.
///
/// ```rust
#[doc = include_str!("../examples/accumulate.rs")]
/// ```
pub struct Fold<H, Mode = ()>(PhantomData<(H, Mode)>);

impl<H, Mode> Fold<H, Mode> {
    /// Fold one native stream in the calling task. Each step finishes before
    /// the next read. The caller may pass a pinned borrow and resume it after
    /// an early error or cancellation.
    pub fn fold_stream<App, Code, A, S>(
        app: &App,
        _: PhantomData<Code>,
        accumulator: A,
        stream: S,
    ) -> impl Future<Output = Result<A, App::Error>>
    where
        S: Stream,
        App: HasErrorType,
        H: Handler<App, Code, (A, S::Item), Output = A>,
    {
        Self::fold_from::<App, Code, A, S>(app, accumulator, move || stream)
    }

    // Construct the source on first poll so finite callers can cancel before iteration.
    async fn fold_from<App, Code, A, S>(
        app: &App,
        mut accumulator: A,
        source: impl FnOnce() -> S,
    ) -> Result<A, App::Error>
    where
        S: Stream,
        App: HasErrorType,
        H: Handler<App, Code, (A, S::Item), Output = A>,
    {
        let mut stream = pin!(source());
        let mut items = cooperative_reads(stream.as_mut());
        while let Some(item) = items.next().await {
            accumulator = H::handle(app, PhantomData::<Code>, (accumulator, item)).await?;
        }
        Ok(accumulator)
    }
}

#[cgp_impl(Fold<H, Mode>)]
#[use_type(HasErrorType.Error)]
impl<H, Mode, Code, A, T, Inputs: PipelineInput<Mode, Item = T>> Handler<Code, (A, Inputs)>
where
    H: Handler<Self, Code, (A, T), Output = A>,
{
    type Output = A;

    fn handle(
        &self,
        _: PhantomData<Code>,
        (seed, inputs): (A, Inputs),
    ) -> impl Future<Output = Result<A, Error>> {
        Fold::<H>::fold_from::<Self, Code, A, _>(self, seed, move || inputs.into_items())
    }
}

/// Accumulate from the first item, using the same ordered steps as [`Fold`].
///
/// Pass a native stream to [`Self::reduce_stream`]. For tagged handler
/// dispatch, wire [`crate::stream::Reduce`] and pass the source directly. Empty input returns
/// `None`. A singleton returns its item without calling the step.
pub struct Reduce<H, Mode = ()>(PhantomData<(H, Mode)>);

impl<H, Mode> Reduce<H, Mode> {
    /// Wait for the first item, then fold the remaining stream in order.
    #[expect(clippy::manual_async_fn, reason = "Construct the tag at dispatch")]
    pub fn reduce_stream<App, Code, S: Stream>(
        app: &App,
        _: PhantomData<Code>,
        source: S,
    ) -> impl Future<Output = Result<Option<S::Item>, App::Error>>
    where
        App: HasErrorType,
        H: Handler<App, Code, (S::Item, S::Item), Output = S::Item>,
    {
        async move {
            let mut items = pin!(source);
            let Some(first) = items.next().await else {
                return Ok(None);
            };
            Fold::<H>::fold_stream(app, PhantomData::<Code>, first, items)
                .await
                .map(Some)
        }
    }
}

#[cgp_impl(Reduce<H, Mode>)]
#[use_type(HasErrorType.Error)]
impl<H, Mode, Code, T, Inputs: PipelineInput<Mode, Item = T>> Handler<Code, Inputs>
where
    H: Handler<Self, Code, (T, T), Output = T>,
{
    type Output = Option<T>;

    #[expect(clippy::manual_async_fn, reason = "Construct the tag at dispatch")]
    fn handle(
        &self,
        _: PhantomData<Code>,
        inputs: Inputs,
    ) -> impl Future<Output = Result<Option<T>, Error>> {
        async move { Reduce::<H>::reduce_stream(self, PhantomData::<Code>, inputs.into_items()).await }
    }
}
