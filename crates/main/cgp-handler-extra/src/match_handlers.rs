use cgp::base::types::{Cons, Nil};
use cgp::prelude::*;
use cgp_handler::{HandlerRef, HandlerRefComponent};

/// A boolean guard `P` and its arm `H` in an ordered [`MatchHandlers`] policy.
///
/// Both providers implement [`HandlerRef`] for the same context, code tag and input.
pub struct Case<P, H>(PhantomData<(P, H)>);

/// Borrow one input and return the first matching arm's result.
///
/// Supply a `Product!` of [`Case`]s and a required default. Every arm and
/// the default must have the same output type. An empty list or a list of
/// false guards runs the default once. Any error ends the match immediately.
///
/// Each call starts at the first guard on its first poll. Only the current
/// provider's future exists. Dropping the call drops that future and releases
/// the borrow. Earlier effects remain. Matching runs inline without allocating
/// or spawning. A code tag alone need not be `Send` if providers discard it.
///
/// Use [`borrowed`](crate::borrowed) to adapt checks and defaults. A boolean
/// match can guard another match, [`Keep`](crate::Keep) or
/// [`BranchHandlers`](crate::BranchHandlers).
///
/// ```rust
#[doc = include_str!("../examples/match_handlers.rs")]
/// ```
///
/// A default is required even if a guard always succeeds.
///
/// ```compile_fail,E0107
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_handler_extra::{Case, MatchHandlers};
/// type MissingDefault<P, H> = MatchHandlers<Product![Case<P, H>]>;
/// ```
///
/// A guard must return `bool`.
///
/// ```compile_fail,E0271
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_handler::HandlerRef;
/// # use cgp_handler_extra::{Case, MatchHandlers};
/// fn require_handler<A: HasErrorType, P: HandlerRef<A, (), ()>>() {}
///
/// fn invalid<A: HasErrorType, Number: HandlerRef<A, (), (), Output = u8>>() {
///     require_handler::<A, MatchHandlers<Product![Case<Number, Number>], Number>>();
/// }
/// ```
///
/// The selected arm and the default cannot disagree on the output type.
///
/// ```compile_fail,E0271
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_handler::HandlerRef;
/// # use cgp_handler_extra::{Case, MatchHandlers};
/// fn require_handler<A: HasErrorType, P: HandlerRef<A, (), ()>>() {}
///
/// fn invalid<A, Guard, Number>()
/// where
///     A: HasErrorType,
///     Guard: HandlerRef<A, (), (), Output = bool>,
///     Number: HandlerRef<A, (), (), Output = u8>,
/// {
///     require_handler::<A, MatchHandlers<Product![Case<Guard, Number>], Guard>>();
/// }
/// ```
///
/// Every arm must agree, even when the last arm and default already match.
///
/// ```compile_fail,E0271
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_handler::HandlerRef;
/// # use cgp_handler_extra::{Case, MatchHandlers};
/// fn require_handler<A: HasErrorType, P: HandlerRef<A, (), ()>>() {}
///
/// fn invalid<A, Guard, Number>()
/// where
///     A: HasErrorType,
///     Guard: HandlerRef<A, (), (), Output = bool>,
///     Number: HandlerRef<A, (), (), Output = u8>,
/// {
///     type Cases<G, N> = Product![Case<G, N>, Case<G, G>];
///     require_handler::<A, MatchHandlers<Cases<Guard, Number>, Guard>>();
/// }
/// ```
///
/// A provider that keeps a local tag across an await can run inline, but
/// the surrounding match future cannot be sent to a worker.
///
/// ```compile_fail
/// # extern crate cgp_core as cgp;
/// # use std::rc::Rc;
/// # use cgp::prelude::*;
/// # use cgp_handler::{HandlerRef, HandlerRefComponent};
/// # use cgp_handler_extra::{Case, MatchHandlers};
/// # struct App;
/// # impl HasErrorType for App { type Error = (); }
/// type LocalTag = Rc<()>;
/// #[cgp_impl(new Retain)]
/// impl HandlerRef<LocalTag, bool> for App {
///     type Output = bool;
///     async fn handle_ref(&self, tag: PhantomData<LocalTag>, value: &bool) -> Result<bool, ()> {
///         futures_lite::future::yield_now().await;
///         std::hint::black_box(tag);
///         Ok(*value)
///     }
/// }
/// type Policy = MatchHandlers<Product![Case<Retain, Retain>], Retain>;
/// fn require_send(_: impl Future + Send) {}
/// require_send(Policy::handle_ref(&App, PhantomData::<LocalTag>, &true));
/// ```
pub struct MatchHandlers<Cases, Default>(PhantomData<(Cases, Default)>);

#[cgp_impl(MatchHandlers<Nil, Default>)]
#[use_type(HasErrorType.Error)]
impl<Default, Code, Input> HandlerRef<Code, Input>
where
    Default: HandlerRef<Self, Code, Input>,
{
    type Output = Default::Output;

    #[expect(clippy::manual_async_fn, reason = "Construct the tag only when polled")]
    fn handle_ref(
        &self,
        _: PhantomData<Code>,
        input: &Input,
    ) -> impl Future<Output = Result<Self::Output, Error>> {
        async move { Default::handle_ref(self, PhantomData::<Code>, input).await }
    }
}

#[cgp_impl(MatchHandlers<Cons<Case<P, H>, Tail>, Default>)]
#[use_type(HasErrorType.Error)]
impl<P, H, Tail, Default, Code, Input> HandlerRef<Code, Input>
where
    P: HandlerRef<Self, Code, Input, Output = bool>,
    H: HandlerRef<Self, Code, Input>,
    MatchHandlers<Tail, Default>: HandlerRef<Self, Code, Input, Output = H::Output>,
{
    type Output = H::Output;

    #[expect(
        clippy::manual_async_fn,
        reason = "Construct tags at dispatch without capturing Code"
    )]
    fn handle_ref(
        &self,
        _: PhantomData<Code>,
        input: &Input,
    ) -> impl Future<Output = Result<Self::Output, Error>> {
        async move {
            if P::handle_ref(self, PhantomData::<Code>, input).await? {
                H::handle_ref(self, PhantomData::<Code>, input).await
            } else {
                MatchHandlers::<Tail, Default>::handle_ref(self, PhantomData::<Code>, input).await
            }
        }
    }
}
