use alloc::vec::Vec;
use core::borrow::Borrow;
use core::num::NonZeroUsize;

use cgp::field::impls::UseField;
use cgp::field::traits::FieldGetter;
use cgp::prelude::*;
use cgp_handler::{AsyncComputer, AsyncComputerComponent, Handler};
use futures_util::stream::{FuturesUnordered, StreamExt};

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
#[doc = include_str!("../examples/map.rs")]
/// ```
///
/// ## Let the application choose the provider
///
/// The example calls the same map directly and through [`AsyncComputerComponent`].
/// The binding selects the checks. The context sets the number of active inputs.
///
/// ```rust
#[doc = include_str!("../examples/provider_selection.rs")]
/// ```
///
/// ## Select limits per stage
///
/// The outer map admits up to two batches. Each inner map admits up to three readers.
/// The application selects the outer limit by stage and the inner limit by name.
///
/// ```rust
#[doc = include_str!("../examples/map_limits.rs")]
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
            run_batch::<_, Code, Branch, _, _>(self, inputs, limit, Some).await
        }
    }
}

/// Apply a [handler](Handler) to each input and collect selected values and all errors.
///
/// A handler returning `Result<Option<T>, E>` contributes `Ok(value)` for
/// `Ok(Some(value))` and `Err(error)` for a failure. Only `Ok(None)` disappears.
/// Results keep their relative input order. Carry an identifier if you need
/// the original position.
///
/// Call [`Self::filter_map`] for the unit tag or bind [`AsyncComputerComponent`]
/// for a custom tag. As with [`Map`], bind an [executor](crate::AsyncExecutorComponent)
/// and supply a positive `map_limit`. A custom [`FieldGetter`] receives the full
/// `FilterMap<Branch, Limit>` stage as its key, once on first poll.
///
/// Each completion frees a slot, including a skip. The batch retains space
/// proportional to the number of inputs. Dropping it releases stored results,
/// unread inputs and inline futures and requests abort for outstanding tasks.
/// Spawned task failures become item errors.
///
/// ```rust
#[doc = include_str!("../examples/filter_map.rs")]
/// ```
pub struct FilterMap<Branch, Limit = UseField<Symbol!("map_limit")>>(PhantomData<(Branch, Limit)>);

impl<Branch, Limit> FilterMap<Branch, Limit> {
    /// Select values with the unit code tag and keep errors in input order.
    pub fn filter_map<App, Inputs>(
        app: &App,
        inputs: Inputs,
    ) -> impl Future<Output = <Self as AsyncComputer<App, (), Inputs>>::Output>
    where
        Self: AsyncComputer<App, (), Inputs>,
    {
        Self::compute_async(app, PhantomData, inputs)
    }
}

#[cgp_impl(FilterMap<Branch, Limit>)]
#[use_type(HasErrorType.Error)]
impl<Branch, Limit, Code, Inputs: IntoIterator, T> AsyncComputer<Code, Inputs>
where
    Self: HasAsyncExecutor,
    Self::Executor: BindBranches<Self> + StartBranch<Self, Code, Branch, Inputs::Item>,
    Branch: Handler<Self, Code, Inputs::Item, Output = Option<T>>,
    Limit: FieldGetter<Self, FilterMap<Branch, Limit>, Value = NonZeroUsize>,
{
    type Output = Vec<Result<T, Error>>;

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
            run_batch::<_, Code, Branch, _, _>(self, inputs, limit, core::convert::identity).await
        }
    }
}

async fn run_batch<App, Code, Branch, Inputs, T>(
    app: &App,
    inputs: Inputs,
    limit: NonZeroUsize,
    select: impl Fn(Branch::Output) -> Option<T>,
) -> Vec<Result<T, App::Error>>
where
    App: HasAsyncExecutor + HasErrorType,
    Inputs: IntoIterator,
    Branch: Handler<App, Code, Inputs::Item>,
    App::Executor: BindBranches<App> + StartBranch<App, Code, Branch, Inputs::Item>,
{
    let bound = App::Executor::bind(app);
    let mut inputs = inputs.into_iter().fuse();
    let mut in_flight = FuturesUnordered::new();
    let mut results = Vec::new();
    let mut skipped = false;

    loop {
        for input in inputs.by_ref().take(limit.get() - in_flight.len()) {
            let index = results.len();
            results.push(None);
            let work = App::Executor::start(bound.borrow(), input);
            in_flight.push(async move { (index, work.await) });
        }

        let Some((index, result)) = in_flight.next().await else {
            break;
        };
        let selected = result.map(&select).transpose();
        skipped |= selected.is_none();
        results[index] = selected;
    }

    // Only skips leave empty slots. Compact them in order and release excess
    // capacity so a small selection need not retain the whole batch allocation.
    if skipped {
        results.retain(Option::is_some);
        results.shrink_to_fit();
    }
    // The exact length lets collect reuse the buffer for compatible layouts.
    results
        .into_iter()
        .map(|slot| slot.expect("every remaining slot has a result"))
        .collect()
}

#[cfg(test)]
mod tests {
    use alloc::rc::Rc;
    use alloc::vec::Vec;
    use core::convert::Infallible;
    use core::iter::{empty, from_fn, once};
    use core::num::NonZeroUsize;

    use cgp::prelude::{HasErrorType, HasField};
    use cgp_handler::ReturnInput;
    use futures_lite::future::{block_on, poll_once};

    use super::Map;

    #[derive(HasField)]
    struct App {
        map_limit: NonZeroUsize,
    }

    impl crate::HasAsyncExecutor for App {
        type Executor = crate::InlineExecution;
    }

    impl HasErrorType for App {
        type Error = ();
    }

    const APP: App = App {
        map_limit: NonZeroUsize::MIN,
    };

    #[test]
    fn empty_input_finishes_on_the_first_poll() {
        let map = Map::<ReturnInput>::map(&APP, empty::<Infallible>());
        assert_eq!(block_on(poll_once(map)), Some(Vec::new()));
    }

    #[test]
    fn dropping_an_unpolled_map_releases_its_input_without_reading_it() {
        let item = Rc::new(());
        let held = Rc::downgrade(&item);
        let inputs = once(item).inspect(|_| panic!("unpolled map read its input"));
        let map = Map::<ReturnInput>::map(&APP, inputs);

        assert!(held.upgrade().is_some());
        drop(map);
        assert!(held.upgrade().is_none());
    }

    #[test]
    fn refill_stops_at_the_first_end_of_input() {
        let mut steps = [Some(7), None, Some(9)].into_iter();
        let inputs = from_fn(|| steps.next().flatten());
        let map = Map::<ReturnInput>::map(&APP, inputs);

        assert_eq!(block_on(map), [Ok(7)]);
        assert_eq!(steps.next(), Some(Some(9)));
    }
}
