use cgp::base::types::{Cons, Nil};
use cgp::prelude::*;
use cgp_handler::{AsyncComputer, Handler, HandlerComponent};

use crate::Join;

/// Run a product of handlers on the same input as one fallible pipeline stage.
///
/// The caller polls all branches together, without spawning. Each branch gets a
/// clone of the input except the last, which takes the original. A single branch
/// can therefore consume a non-cloneable input. Use a cheap handle for large data.
///
/// Wait for every branch, then return a product of successes in declaration
/// order, or the first error in that order. Dropping the future drops all branches.
/// Use [`Join`] for distinct inputs or access to individual errors.
///
/// ```rust
/// extern crate cgp_core as cgp;
/// use cgp::prelude::*;
/// use cgp_concurrency::prelude::*;
/// use cgp_handler::PipeHandlers;
///
/// type Both = ParallelHandlers<Product![ReturnInput, ReturnInput]>;
/// type Pipeline = PipeHandlers<Product![ReturnInput, Both]>;
/// let app = ErrorOnly::<()>::default();
/// let product![a, b] = futures_lite::future::block_on(
///     Pipeline::handle(&app, PhantomData::<()>, "image")
/// ).unwrap();
/// assert_eq!((a, b), ("image", "image"));
/// ```
pub struct ParallelHandlers<Jobs>(PhantomData<Jobs>);

#[cgp_impl(ParallelHandlers<Jobs>)]
#[use_type(HasErrorType.Error)]
impl<Code, Input, Jobs: Distribute<Input>, Results: Collect<Error, Output = Outputs>, Outputs>
    Handler<Code, Input>
where
    Join<Jobs>: AsyncComputer<Self, Code, Jobs::Inputs, Output = Results>,
{
    type Output = Outputs;

    async fn handle(&self, code: PhantomData<Code>, input: Input) -> Result<Outputs, Error> {
        Join::<Jobs>::compute_async(self, code, Jobs::distribute(input))
            .await
            .collect_results()
    }
}

trait Distribute<Input> {
    type Inputs;
    fn distribute(input: Input) -> Self::Inputs;
}

impl<Input> Distribute<Input> for Nil {
    type Inputs = Nil;
    fn distribute(_: Input) -> Nil {
        Nil
    }
}

impl<Job, Input> Distribute<Input> for Cons<Job, Nil> {
    type Inputs = Cons<Input, Nil>;
    fn distribute(input: Input) -> Self::Inputs {
        Cons(input, Nil)
    }
}

impl<Job, Next, Tail, Input: Clone> Distribute<Input> for Cons<Job, Cons<Next, Tail>>
where
    Cons<Next, Tail>: Distribute<Input>,
{
    type Inputs = Cons<Input, <Cons<Next, Tail> as Distribute<Input>>::Inputs>;
    fn distribute(input: Input) -> Self::Inputs {
        Cons(input.clone(), Cons::<Next, Tail>::distribute(input))
    }
}

trait Collect<E> {
    type Output;
    fn collect_results(self) -> Result<Self::Output, E>;
}

impl<E> Collect<E> for Nil {
    type Output = Nil;
    fn collect_results(self) -> Result<Nil, E> {
        Ok(Nil)
    }
}

impl<T, E, Tail: Collect<E>> Collect<E> for Cons<Result<T, E>, Tail> {
    type Output = Cons<T, Tail::Output>;
    fn collect_results(self) -> Result<Self::Output, E> {
        Ok(Cons(self.0?, self.1.collect_results()?))
    }
}
