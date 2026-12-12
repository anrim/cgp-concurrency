use alloc::vec::Vec;
use core::convert::identity;
use core::num::NonZeroUsize;

use cgp::field::impls::UseField;
use cgp::field::traits::FieldGetter;
use cgp::prelude::*;
use cgp_handler::{AsyncComputer, AsyncComputerComponent, Handler};

use super::run_batch;
use crate::HasAsyncExecutor;
use crate::executor::{BindBranches, StartBranch};

/// Apply a [handler](Handler) to each input and collect selected values and all errors.
///
/// A handler returning `Result<Option<T>, E>` contributes `Ok(value)` for
/// `Ok(Some(value))` and `Err(error)` for a failure. Only `Ok(None)` disappears.
/// Results keep their relative input order. Carry an identifier if you need
/// the original position.
///
/// Call [`Self::filter_map`] for the unit tag or bind [`AsyncComputerComponent`]
/// for a custom tag. As with [`Map`](crate::Map), bind an [executor](crate::AsyncExecutorComponent)
/// and supply a positive `map_limit`. A custom [`FieldGetter`] receives the full
/// `FilterMap<Branch, Limit>` stage as its key, once on first poll.
///
/// Each completion frees a slot, including a skip. The batch retains space
/// proportional to the number of inputs. Dropping it releases stored results,
/// unread inputs and inline futures and requests abort for outstanding tasks.
/// Spawned task failures become item errors.
///
/// ```rust
#[doc = include_str!("../../examples/filter_map.rs")]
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
            run_batch::<Self::Executor, _, Code, Branch, _, _>(
                self,
                || crate::stream::iter(inputs),
                limit,
                identity,
            )
            .await
        }
    }
}
