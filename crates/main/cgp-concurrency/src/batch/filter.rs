use alloc::vec::Vec;
use core::convert::identity;
use core::num::NonZeroUsize;

use cgp::field::impls::UseField;
use cgp::field::traits::FieldGetter;
use cgp::prelude::*;
use cgp_handler::{AsyncComputer, AsyncComputerComponent, HandlerRef};
use cgp_handler_extra::stream::PipelineInput;

use super::run_batch;
use crate::executor::{BindBranches, StartBranch};
use crate::{HasAsyncExecutor, Keep};

/// Use [`crate::stream::Filter`] to bind this stage to a raw stream in a tagged
/// [`AsyncComputer`]. It collects selected results in input order when the source ends.
///
/// Keep the original items accepted by a borrowing predicate and retain every error.
///
/// `P` implements [`HandlerRef`] with a boolean output. Use `cgp_handler::PromoteRef`
/// to adapt a [`Handler`](cgp_handler::Handler) taking `&T`. The predicate can borrow
/// across an await. A match moves the original item into the result without
/// cloning it. Rejected and failed items are released when the predicate finishes.
///
/// Call `Self::stream(&app, tag, source)` with [`crate::StreamPipeline`] in scope
/// for a live selection. It delivers matches and errors in readiness order,
/// skips rejections and yields during long runs of immediately ready skips.
/// A live filter inherits the predicate's lifecycle. Bind
/// [`crate::stream::StreamLifecycleComponent`] to [`crate::stream::Inherit`]
/// on ordinary predicates. [`cgp_handler::PromoteRef`] preserves this choice.
/// Dropping the stream releases its source and cancels outstanding work.
///
/// For an ordered batch over an iterable, call [`Self::filter`] or bind [`AsyncComputerComponent`] for
/// tagged calls. As with [`Map`](crate::Map) and [`FilterMap`](crate::FilterMap), choose an executor and supply
/// `map_limit` or a [`FieldGetter`] keyed by the full `Filter<P, Limit>` stage.
/// The batch reads the limit once on first poll. The facade re-exports
/// [`Keep<P>`] from `cgp-handler-extra` as the handler for one item.
///
/// Batch output preserves relative input order. Storage can grow with the input count.
/// Dropping the batch releases the iterator, retained results and inline futures
/// and requests abort for outstanding tasks. Task failures become item errors.
///
/// ```rust
#[doc = include_str!("../../examples/filter.rs")]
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
pub struct Filter<P, Limit = UseField<Symbol!("map_limit")>, Mode = ()>(
    PhantomData<(P, Limit, Mode)>,
);

impl<P, Limit, Mode> Filter<P, Limit, Mode> {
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

#[cgp_impl(Filter<P, Limit, Mode>)]
#[use_type(HasErrorType.Error)]
impl<P, Limit, Mode, Code, Inputs: PipelineInput<Mode>> AsyncComputer<Code, Inputs>
where
    Self: HasAsyncExecutor,
    P: HandlerRef<Self, Code, Inputs::Item, Output = bool>,
    Self::Executor: BindBranches<Self> + StartBranch<Self, Code, Keep<P>, Inputs::Item>,
    Limit: FieldGetter<Self, Filter<P, Limit, Mode>, Value = NonZeroUsize>,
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
            run_batch::<Self::Executor, _, Code, Keep<P>, _, _>(
                self,
                || inputs.into_items(),
                limit,
                identity,
            )
            .await
        }
    }
}
