use core::future::poll_fn;
use core::pin::pin;
use core::task::Poll;

use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent};

use crate::stream::Stream;

const STREAM_FOLD_BUDGET: u8 = 64;

/// Select asynchronous reads for [`Fold`] by passing `(seed, StreamInput(stream))`.
///
/// A bare input still selects iteration, even when it also implements [`Stream`].
/// The fold pins the stream locally, so the stream need not implement `Unpin`.
pub struct StreamInput<S>(pub S);

/// Accumulate an iterable or a [`StreamInput`] from a supplied seed in the calling task.
///
/// Pass `(seed, items)` to [`Handler::handle`]. For each item, `H` receives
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
pub struct Fold<H>(PhantomData<H>);

#[cgp_impl(Fold<H>)]
#[use_type(HasErrorType.Error)]
impl<H, Code, A, Items: IntoIterator> Handler<Code, (A, Items)>
where
    H: Handler<Self, Code, (A, Items::Item), Output = A>,
{
    type Output = A;

    #[expect(
        clippy::manual_async_fn,
        reason = "Construct the command marker at dispatch"
    )]
    fn handle(
        &self,
        _: PhantomData<Code>,
        input: (A, Items),
    ) -> impl Future<Output = Result<A, Error>> {
        async move {
            let (mut accumulator, items) = input;
            for item in items {
                accumulator = H::handle(self, PhantomData::<Code>, (accumulator, item)).await?;
            }
            Ok(accumulator)
        }
    }
}

#[cgp_impl(Fold<H>)]
#[use_type(HasErrorType.Error)]
impl<H, Code, A, S: Stream> Handler<Code, (A, StreamInput<S>)>
where
    H: Handler<Self, Code, (A, S::Item), Output = A>,
{
    type Output = A;

    #[expect(
        clippy::manual_async_fn,
        reason = "Construct the command marker at dispatch"
    )]
    fn handle(
        &self,
        _: PhantomData<Code>,
        input: (A, StreamInput<S>),
    ) -> impl Future<Output = Result<A, Error>> {
        async move {
            let (mut accumulator, StreamInput(stream)) = input;
            let mut stream = pin!(stream);
            let mut remaining = STREAM_FOLD_BUDGET;
            while let Some(item) = poll_fn(|cx| {
                if remaining == 0 {
                    remaining = STREAM_FOLD_BUDGET;
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                stream.as_mut().poll_next(cx)
            })
            .await
            {
                accumulator = H::handle(self, PhantomData::<Code>, (accumulator, item)).await?;
                remaining -= 1;
            }
            Ok(accumulator)
        }
    }
}

/// Accumulate from the first item, using the same ordered steps as [`Fold`].
///
/// Pass the iterable directly. Empty input returns `Ok(None)`. A singleton
/// returns its item in `Ok(Some(item))` without calling `H`. Otherwise each
/// step consumes `(accumulator, item)` under the original tag. The first error
/// stops iteration. On success the last accumulator is returned in `Some`.
pub struct Reduce<H>(PhantomData<H>);

#[cgp_impl(Reduce<H>)]
#[use_type(HasErrorType.Error)]
impl<H, Code, Items: IntoIterator> Handler<Code, Items>
where
    H: Handler<Self, Code, (Items::Item, Items::Item), Output = Items::Item>,
{
    type Output = Option<Items::Item>;

    #[expect(
        clippy::manual_async_fn,
        reason = "Construct the command marker at dispatch"
    )]
    fn handle(
        &self,
        _: PhantomData<Code>,
        items: Items,
    ) -> impl Future<Output = Result<Self::Output, Error>> {
        async move {
            let mut items = items.into_iter();
            let Some(first) = items.next() else {
                return Ok(None);
            };
            Fold::<H>::handle(self, PhantomData::<Code>, (first, items))
                .await
                .map(Some)
        }
    }
}
