use alloc::vec::Vec;
use core::num::NonZeroUsize;

use cgp::field::impls::UseField;
use cgp::field::traits::FieldGetter;
use cgp::prelude::*;
use cgp_handler::{AsyncComputer, AsyncComputerComponent, Handler};

use super::run_batch;
use crate::HasAsyncExecutor;
use crate::executor::{BindBranches, StartBranch};

/// An input combinator that applies one [`Handler`] to each item in a finite iterable.
/// The application selects an [executor](crate::AsyncExecutorComponent) and an admission limit.
///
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
/// A success or error frees one slot. When mapping [`ParallelHandlers`](crate::ParallelHandlers),
/// all branches for an input share its slot until the last branch finishes.
///
/// Results accumulate in input order and use space proportional to the batch size.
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
            run_batch::<Self::Executor, _, Code, Branch, _, _>(self, inputs, limit, Some).await
        }
    }
}
