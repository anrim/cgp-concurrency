use cgp::base::types::{Cons, Nil};
use cgp::prelude::*;
use cgp_handler::Handler;

use crate::runtime::TaskOutcome;

/// Identifies the ordered product of handlers an execution provider runs.
///
/// [`ParallelHandlers`](crate::ParallelHandlers) and [`HasForkConfig`](crate::HasForkConfig) use this marker to check the job
/// list even when different handlers accept and return the same types.
/// [`Join`](crate::Join) and the built-in fork spawners implement it for their own product.
///
/// Implement this trait for each job list your custom provider supports.
/// The provider may schedule jobs in any order. It must run the declared
/// handlers and return each result in its declared position.
///
/// Both operations check the result types. Here the parallel job list matches,
/// but `ReturnInput` must return the original `u8`. A provider that substitutes
/// a `bool` cannot run this stage.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_concurrency::prelude::*;
/// type Jobs = Product![ReturnInput];
/// impl ExecutesHandlers<Jobs> for WrongOutput {}
///
/// #[cgp_impl(new WrongOutput)]
/// impl AsyncComputer<(), Product![u8]> for ErrorOnly<()> {
///     type Output = Product![Result<bool, ()>];
///
///     async fn compute_async(&self, _: PhantomData<()>, _: Product![u8]) -> Self::Output {
///         product![Ok(true)]
///     }
/// }
///
/// type Stage = ParallelHandlers<Jobs, UseType<WrongOutput>>;
/// fn require_stage<H: Handler<ErrorOnly<()>, (), u8>>() {}
/// require_stage::<Stage>();
/// ```
pub trait ExecutesHandlers<Jobs> {}

pub(crate) trait HandlerList<App, Code, Inputs> {
    type Output;
    type TaskOutcomes;
}

impl<App, Code> HandlerList<App, Code, Nil> for Nil {
    type Output = Nil;
    type TaskOutcomes = Nil;
}

impl<App, Code, Head, Tail, Input, Inputs> HandlerList<App, Code, Cons<Input, Inputs>>
    for Cons<Head, Tail>
where
    App: HasErrorType,
    Head: Handler<App, Code, Input>,
    Tail: HandlerList<App, Code, Inputs>,
{
    type Output = Cons<Result<Head::Output, App::Error>, Tail::Output>;
    type TaskOutcomes = Cons<TaskOutcome<Result<Head::Output, App::Error>>, Tail::TaskOutcomes>;
}
