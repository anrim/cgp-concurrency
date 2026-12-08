//! Bounded maps and filters share admission, ordered collection and task cleanup.

use alloc::vec::Vec;
use core::borrow::Borrow;
use core::num::NonZeroUsize;

use cgp::field::impls::UseField;
use cgp::field::traits::FieldGetter;
use cgp::prelude::*;
use cgp_handler::{AsyncComputer, AsyncComputerComponent, Handler, HandlerRef};
use futures_util::stream::{FuturesUnordered, StreamExt};

use crate::executor::{BindBranches, StartBranch};
use crate::{HasAsyncExecutor, Keep};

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
///
/// ## Pair inputs with zip
///
/// [`Iterator::zip`] supplies pairs up to the shorter input. When every item
/// needs a partner, compare the remaining lengths before passing the pairs
/// to the map. This check works for [`ExactSizeIterator`] inputs.
///
/// ```rust
#[doc = include_str!("../examples/zip/main.rs")]
/// ```
///
/// ## Flatten successful batches
///
/// [`Promote`](cgp_handler::Promote) passes the completed map to the next
/// handler as one success. That handler splits each borrowed log directly
/// into the output. An empty log contributes nothing and each failed read
/// contributes one error between the surrounding logs.
///
/// ```rust
#[doc = include_str!("../examples/flat_map/main.rs")]
/// ```
///
/// ## Partition by a borrowed predicate
///
/// Map the predicate over references, then pair the ordered decisions with
/// the owned inputs. Each item needs one check. Both groups preserve input
/// order and each error carries its original zero-based position.
///
/// ```rust
#[doc = include_str!("../examples/partition/main.rs")]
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
#[doc = include_str!("../examples/for_each/main.rs")]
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

/// Keep the original items accepted by a borrowing predicate and retain every error.
///
/// `P` implements [`HandlerRef`] with a boolean output. For a [`Handler`] taking
/// `&T`, use [`PromoteRef`](cgp_handler::PromoteRef). The predicate can borrow
/// across an await. A match moves the original item into the result without
/// cloning it. Rejected and failed items are released when the predicate finishes.
///
/// Call [`Self::filter`] for the unit tag or bind [`AsyncComputerComponent`] for
/// tagged calls. As with [`Map`] and [`FilterMap`], choose an executor and supply
/// `map_limit` or a [`FieldGetter`] keyed by the full `Filter<P, Limit>` stage.
/// Each call reads the limit once on first poll. The facade re-exports
/// [`Keep<P>`] from `cgp-handler-extra` as the handler for one item.
///
/// Output preserves relative input order. Storage can grow with the input count.
/// Dropping the batch releases the iterator, retained results and inline futures
/// and requests abort for outstanding tasks. Task failures become item errors.
///
/// ```rust
#[doc = include_str!("../examples/filter.rs")]
///
/// // The example runs inline. Separately check the item future for a worker
/// // that owns a document with a static title.
/// impl_send_handler!((App, (), Document<'static>) for cgp_concurrency::Keep<PromoteRef<Ready>>);
/// ```
///
/// For [worker execution](crate::WorkerExecution), use
/// [`impl_send_handler!`](crate::impl_send_handler) on `Keep<P>` for the
/// application's context, tag and owned input. Rust checks the whole future,
/// including any borrow held across an await. A predicate that holds an `Rc`
/// across an await can run inline or locally, but fails this worker check.
///
/// ```compile_fail
/// extern crate cgp_core as cgp;
/// use cgp::prelude::*;
/// use cgp_concurrency::prelude::*;
/// use cgp_handler::PromoteRef;
/// use std::rc::Rc;
///
/// struct App;
/// impl HasErrorType for App { type Error = (); }
///
/// #[cgp_impl(new Ready)]
/// impl Handler<(), &u8> for App {
///     type Output = bool;
///     async fn handle(&self, _: PhantomData<()>, item: &u8) -> Result<bool, ()> {
///         let minimum = Rc::new(1);
///         futures_lite::future::yield_now().await;
///         Ok(*item >= *minimum)
///     }
/// }
///
/// impl_send_handler!((App, (), u8) for Keep<PromoteRef<Ready>>);
/// ```
pub struct Filter<P, Limit = UseField<Symbol!("map_limit")>>(PhantomData<(P, Limit)>);

impl<P, Limit> Filter<P, Limit> {
    /// Keep matches and predicate errors in input order using the unit code tag.
    pub fn filter<App, Inputs>(
        app: &App,
        inputs: Inputs,
    ) -> impl Future<Output = <Self as AsyncComputer<App, (), Inputs>>::Output>
    where
        Self: AsyncComputer<App, (), Inputs>,
    {
        Self::compute_async(app, PhantomData, inputs)
    }
}

#[cgp_impl(Filter<P, Limit>)]
#[use_type(HasErrorType.Error)]
impl<P, Limit, Code, Inputs: IntoIterator> AsyncComputer<Code, Inputs>
where
    Self: HasAsyncExecutor,
    P: HandlerRef<Self, Code, Inputs::Item, Output = bool>,
    Self::Executor: BindBranches<Self> + StartBranch<Self, Code, Keep<P>, Inputs::Item>,
    Limit: FieldGetter<Self, Filter<P, Limit>, Value = NonZeroUsize>,
{
    type Output = Vec<Result<Inputs::Item, Error>>;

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
            run_batch::<_, Code, Keep<P>, _, _>(self, inputs, limit, core::convert::identity).await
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
