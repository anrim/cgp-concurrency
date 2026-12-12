use alloc::vec::Vec;
use core::num::NonZeroUsize;

use cgp::field::impls::UseField;
use cgp::field::traits::FieldGetter;
use cgp::prelude::*;
use cgp_handler::{AsyncComputer, AsyncComputerComponent, Handler};

use super::run_batch;
use crate::HasAsyncExecutor;
use crate::executor::{BindBranches, StartBranch};
use crate::stream::{self, Stream};

/// Apply one [`Handler`] to each item in a finite iterable or stream.
/// The application selects an [executor](crate::AsyncExecutorComponent) and an admission limit.
///
/// For a stream, import [`StreamPipeline`](crate::StreamPipeline) and call
/// `Map::<Job>::stream(&app, tag, source)`. Construction reads the limit once.
/// The first poll binds the executor and starts reading input. Each admitted item
/// occupies one slot until the caller receives its result or drops the stream.
/// Results arrive in readiness order. Ties may arrive in any order. After a
/// success or error, the next poll can admit another input. When the source
/// closes, the map delivers all outstanding results before ending.
/// The caller polls the source even with worker execution, so a borrowed,
/// non-`Send` source can feed owned items to a [`SendHandler`](crate::SendHandler).
/// Local tasks can hold owned `Rc` values across awaits. A spawned task failure
/// yields an application error for that item and the map continues.
///
/// Adjacent maps in a `PipeHandlers` stream each use their own limit. The
/// handoff releases an upstream slot and occupies a downstream slot. The next
/// handler receives the whole `Result` under the original tag, including
/// `Ok(None)` when a [`Keep`](crate::Keep) predicate rejects an item.
///
/// Dropping a pending `next()` leaves admitted jobs in the map for the next poll.
/// An owning `take(1)` keeps the map alive even after returning `None`.
/// To resume a pinned map after a preview, use `map.as_mut().take(1)` and
/// drop the borrowed adapter. Dropping the map releases unread input, retained
/// results and inline futures. It requests abort for pending tasks. Keep the
/// executor running for spawned cleanup. Delivered values belong to the caller.
///
/// For an ordered batch from a native stream, use [`CollectMap`].
/// Call [`Self::map`] directly with the unit code tag, or wire this provider to
/// [`AsyncComputerComponent`] to pass a custom tag. Inline branches borrow the caller's
/// context. Local or worker tasks share one owned clone. Inline handlers may borrow
/// caller data and require no runtime feature.
///
/// By default, derive `HasField` and supply `map_limit: NonZeroUsize` on the context.
/// To select a different field, use `Map<H, UseField<Symbol!("fetch_limit")>>`.
/// The second parameter can be any [`FieldGetter`] keyed by the full map stage.
/// With `UseContext`, implement `HasField<Stage, Value = NonZeroUsize>` on the application.
/// Each invocation reads the limit once and runs at most that many handlers at a time.
/// In a finite batch, a success or error frees one slot. When mapping [`ParallelHandlers`](crate::ParallelHandlers),
/// all branches for an input share its slot until the last branch finishes.
///
/// Finite results accumulate in input order and use space proportional to the batch size.
/// Dropping the map releases the iterator, inline futures and results and requests
/// abort for pending tasks. Inline panics unwind through the caller when enabled.
/// A spawned task failure becomes an application error at that input position.
///
/// ## Read a batch of job logs
///
/// ```rust
#[doc = include_str!("../../examples/map.rs")]
/// ```
///
/// ## Let the application choose the provider
///
/// The example calls the same map directly and through [`AsyncComputerComponent`].
/// The binding selects the checks. The context sets the number of active inputs.
///
/// ```rust
#[doc = include_str!("../../examples/provider_selection.rs")]
/// ```
///
/// ## Select limits per stage
///
/// The outer map admits up to two batches. Each inner map admits up to three readers.
/// The application selects the outer limit by stage and the inner limit by name.
///
/// ```rust
#[doc = include_str!("../../examples/map_limits.rs")]
/// ```
///
/// ## Pair inputs with zip
///
/// [`Iterator::zip`] supplies pairs up to the shorter input. When every item
/// needs a partner, compare the remaining lengths before passing the pairs
/// to the map. This check works for [`ExactSizeIterator`] inputs.
///
/// ```rust
#[doc = include_str!("../../examples/zip/main.rs")]
/// ```
///
/// ## Flatten successful batches
///
/// `cgp_handler::Promote` passes the complete result vector to the next
/// handler as one success. That handler splits each borrowed log directly
/// into the output. An empty log contributes nothing and each failed read
/// contributes one error between the surrounding logs.
///
/// ```rust
#[doc = include_str!("../../examples/flat_map/main.rs")]
/// ```
///
/// ## Partition by a borrowed predicate
///
/// Map the predicate over references, then pair the ordered decisions with
/// the owned inputs. Each item needs one check. Both groups preserve input
/// order and each error carries its original zero-based position.
///
/// ```rust
#[doc = include_str!("../../examples/partition/main.rs")]
/// ```
///
/// ## Perform an effect for each input
///
/// A handler returning `Result<(), E>` can perform an effect such as sending
/// a notification. The context limit bounds active sends. Deliveries can
/// finish in any order. Enumerate the results before discarding successes
/// to identify every failed recipient.
///
/// ```rust
#[doc = include_str!("../../examples/for_each/main.rs")]
/// ```
pub struct Map<Branch, Limit = UseField<Symbol!("map_limit")>>(PhantomData<(Branch, Limit)>);

/// Collect the results of a bounded map over a native stream in input order.
/// A completed job frees its slot even while an earlier input is pending.
/// The future returns the vector after EOF and all admitted jobs finish.
/// Configure the limit using the same field as [`Map<Branch, Limit>`](Map).
/// Use [`Map`] with [`StreamPipeline::stream`](crate::StreamPipeline::stream)
/// to receive individual results before EOF.
pub struct CollectMap<Branch, Limit = UseField<Symbol!("map_limit")>>(PhantomData<(Branch, Limit)>);

impl<Branch, Limit> Map<Branch, Limit> {
    /// Run `Branch` on each input with the unit code tag and collect every result
    /// in input order.
    pub fn map<App, Inputs>(
        app: &App,
        inputs: Inputs,
    ) -> impl Future<Output = <Self as AsyncComputer<App, (), Inputs>>::Output>
    where
        Self: AsyncComputer<App, (), Inputs>,
    {
        Self::compute_async(app, PhantomData, inputs)
    }
}

#[cgp_impl(Map<Branch, Limit>)]
#[use_type(HasErrorType.Error)]
#[use_provider(Branch: Handler<Code, Inputs::Item>)]
impl<Branch, Limit, Code, Inputs: IntoIterator> AsyncComputer<Code, Inputs>
where
    Self: HasAsyncExecutor,
    Self::Executor: BindBranches<Self> + StartBranch<Self, Code, Branch, Inputs::Item>,
    Limit: FieldGetter<Self, Map<Branch, Limit>, Value = NonZeroUsize>,
{
    type Output = Vec<Result<Branch::Output, Error>>;

    #[expect(
        clippy::manual_async_fn,
        reason = "An async fn captures the command tag and would require Code: Send"
    )]
    fn compute_async(
        &self,
        _: PhantomData<Code>,
        inputs: Inputs,
    ) -> impl Future<Output = Self::Output> {
        async move {
            let limit = *Limit::get_field(self, PhantomData);
            run_batch::<Self::Executor, _, Code, Branch, _, _>(
                self,
                || stream::iter(inputs),
                limit,
                Some,
            )
            .await
        }
    }
}

#[cgp_impl(CollectMap<Branch, Limit>)]
#[use_type(HasErrorType.Error)]
#[use_provider(Branch: Handler<Code, Inputs::Item>)]
impl<Branch, Limit, Code, Inputs: Stream> AsyncComputer<Code, Inputs>
where
    Self: HasAsyncExecutor,
    Self::Executor: BindBranches<Self> + StartBranch<Self, Code, Branch, Inputs::Item>,
    Limit: FieldGetter<Self, Map<Branch, Limit>, Value = NonZeroUsize>,
{
    type Output = Vec<Result<Branch::Output, Error>>;

    #[expect(
        clippy::manual_async_fn,
        reason = "The dispatch tag must not affect future Send"
    )]
    fn compute_async(
        &self,
        _: PhantomData<Code>,
        inputs: Inputs,
    ) -> impl Future<Output = Self::Output> {
        async move {
            let limit = *Limit::get_field(self, PhantomData);
            run_batch::<Self::Executor, _, Code, Branch, _, _>(self, || inputs, limit, Some).await
        }
    }
}
