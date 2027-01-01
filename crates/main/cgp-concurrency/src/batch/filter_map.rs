use alloc::vec::Vec;
use core::convert::identity;
use core::num::NonZeroUsize;

use cgp::field::impls::UseField;
use cgp::field::traits::FieldGetter;
use cgp::prelude::*;
use cgp_handler::{AsyncComputer, AsyncComputerComponent, Handler};
use cgp_handler_extra::stream::PipelineInput;

use super::run_batch;
use crate::HasAsyncExecutor;
use crate::executor::{BindBranches, StartBranch};

/// Use [`crate::stream::FilterMap`] to bind this stage to a raw stream in a tagged
/// [`AsyncComputer`]. It collects selected results in input order when the source ends.
///
/// Apply a [handler](Handler) to each stream item and deliver selected values and all errors.
///
/// A handler returning `Result<Option<T>, E>` contributes `Ok(value)` for
/// `Ok(Some(value))` and `Err(error)` for a failure. Only `Ok(None)` disappears.
/// Stream results arrive as they become ready. The port reader below numbers
/// lines before dispatch so both a port and a parse error keep their source position.
///
/// Call `Self::stream(&app, tag, source)` with [`crate::StreamPipeline`] in scope
/// for a live selection. It delivers matches and errors in readiness order,
/// skips rejections and yields during long runs of immediately ready skips.
/// A graph job stops intake on its cancellation token. Bind
/// [`crate::stream::StreamLifecycleComponent`] to [`crate::stream::Inherit`]
/// for an ordinary live job. Dropping the stream releases its source and
/// cancels outstanding work.
///
/// For an input-ordered batch over an iterable, call [`Self::filter_map`] or bind [`AsyncComputerComponent`]
/// for a custom tag. As with [`Map`](crate::Map), bind an [executor](crate::AsyncExecutorComponent)
/// and supply a positive `map_limit`. A custom [`FieldGetter`] receives the full
/// `FilterMap<Branch, Limit>` stage as its key, at stream construction or on first poll of a batch.
///
/// Each completion frees a slot, including a skip. The batch retains space
/// proportional to the number of inputs. Dropping it releases stored results,
/// unread inputs and inline futures and requests abort for outstanding tasks.
/// Spawned task failures become item errors.
///
/// ```rust
#[doc = include_str!("../../examples/filter_map.rs")]
/// ```
pub struct FilterMap<Branch, Limit = UseField<Symbol!("map_limit")>, Mode = ()>(
    PhantomData<(Branch, Limit, Mode)>,
);

impl<Branch, Limit, Mode> FilterMap<Branch, Limit, Mode> {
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

#[cgp_impl(FilterMap<Branch, Limit, Mode>)]
#[use_type(HasErrorType.Error)]
impl<Branch, Limit, Mode, Code, Inputs: PipelineInput<Mode>, T> AsyncComputer<Code, Inputs>
where
    Self: HasAsyncExecutor,
    Self::Executor: BindBranches<Self> + StartBranch<Self, Code, Branch, Inputs::Item>,
    Branch: Handler<Self, Code, Inputs::Item, Output = Option<T>>,
    Limit: FieldGetter<Self, FilterMap<Branch, Limit, Mode>, Value = NonZeroUsize>,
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
            run_batch::<Self::Executor, _, Code, Branch, _, _>(
                self,
                || inputs.into_items(),
                limit,
                identity,
            )
            .await
        }
    }
}
