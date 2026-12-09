use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent, HandlerRef};

/// Lend one input to `P`, then move it into `Yes` on true or `No` on false.
///
/// The [predicate](HandlerRef) runs once and may borrow across an await.
/// Both branches handle the same input and return the same output type.
/// All calls use the original code tag and run in the calling task.
/// A predicate error skips both branches. Otherwise the selected handler's
/// result, including any error, is returned unchanged.
///
/// Dropping the call while the predicate is pending releases the input
/// without starting either branch. Once selected, the branch owns the input.
/// Dropping its future cannot undo effects it has already completed.
///
/// ```rust
#[doc = include_str!("../examples/branch.rs")]
/// ```
pub struct BranchHandlers<P, Yes, No>(PhantomData<(P, Yes, No)>);

#[cgp_impl(BranchHandlers<P, Yes, No>)]
#[use_type(HasErrorType.Error)]
impl<P, Yes, No, Code, Input> Handler<Code, Input>
where
    P: HandlerRef<Self, Code, Input, Output = bool>,
    Yes: Handler<Self, Code, Input>,
    No: Handler<Self, Code, Input, Output = Yes::Output>,
{
    type Output = Yes::Output;

    #[expect(
        clippy::manual_async_fn,
        reason = "Construct tags at dispatch to avoid capturing a non-Send marker"
    )]
    fn handle(
        &self,
        _: PhantomData<Code>,
        input: Input,
    ) -> impl Future<Output = Result<Self::Output, Error>> {
        async move {
            if P::handle_ref(self, PhantomData::<Code>, &input).await? {
                Yes::handle(self, PhantomData::<Code>, input).await
            } else {
                No::handle(self, PhantomData::<Code>, input).await
            }
        }
    }
}
