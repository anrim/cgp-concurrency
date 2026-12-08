use cgp::prelude::*;
use cgp_handler::{Computer, Handler, HandlerComponent, HandlerRef, ReturnInput};

use crate::BranchHandlers;

/// Return the original input if the borrowed predicate accepts it.
///
/// On `false`, the synchronous [computer](Computer) `MakeError` consumes the
/// input under the original tag. The context raises its source error through
/// [`CanRaiseError`]. A predicate error passes through without calling
/// `MakeError`. Either error stops a [pipe](cgp_handler::PipeHandlers).
///
/// ```rust
#[doc = include_str!("../examples/validate.rs")]
/// ```
pub struct Validate<P, MakeError>(PhantomData<(P, MakeError)>);

#[cgp_impl(Validate<P, MakeError>)]
#[use_type(HasErrorType.Error)]
#[uses(CanRaiseError<MakeError::Output>)]
impl<P, MakeError, Code, Input> Handler<Code, Input>
where
    P: HandlerRef<Self, Code, Input, Output = bool>,
    MakeError: Computer<Self, Code, Input>,
{
    type Output = Input;

    fn handle(
        &self,
        tag: PhantomData<Code>,
        input: Input,
    ) -> impl Future<Output = Result<Input, Error>> {
        BranchHandlers::<P, ReturnInput, Reject<MakeError>>::handle(self, tag, input)
    }
}

struct Reject<MakeError>(PhantomData<MakeError>);

#[cgp_impl(Reject<MakeError>)]
#[use_type(HasErrorType.Error)]
#[uses(CanRaiseError<MakeError::Output>)]
impl<MakeError, Code, Input> Handler<Code, Input>
where
    MakeError: Computer<Self, Code, Input>,
{
    type Output = Input;

    async fn handle(&self, tag: PhantomData<Code>, input: Input) -> Result<Input, Error> {
        Err(Self::raise_error(MakeError::compute(self, tag, input)))
    }
}
