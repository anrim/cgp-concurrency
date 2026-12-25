use cgp::base::types::{Cons, Nil};
use cgp::prelude::*;
use cgp_handler::{HandlerRef, HandlerRefComponent};

/// A boolean guard `P` and its arm `H` in an ordered [`MatchHandlers`] policy.
///
/// Both providers implement [`HandlerRef`] for the same context, code tag and input.
pub struct Case<P, H>(PhantomData<(P, H)>);

/// The final arm of a [match](MatchHandlers). Run `H` when all guards return false.
///
/// A policy containing only `Wildcard<H>` always runs `H` on first poll.
pub struct Wildcard<H>(PhantomData<H>);

/// Borrow one input and return the first matching arm's result.
///
/// Use `MatchHandlers` when several predicates can hold for the same input.
/// Each predicate is a [`HandlerRef`] returning `bool`. For dispatch by enum
/// variant, [`cgp_dispatch::MatchWithHandlers`](https://docs.rs/cgp-dispatch/0.8.0/cgp_dispatch/struct.MatchWithHandlers.html)
/// checks that the handlers cover every variant.
///
/// Supply a single `Product!` of zero or more [`Case`] arms followed by
/// exactly one [`Wildcard`]. All arms must have the same output type.
/// Only a false guard advances to the next arm. Any error ends the match.
///
/// Each call starts at the first arm on its first poll. Only the current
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
/// # Compile-time checks
///
/// The [`HandlerRef`] bound checks the arms. An empty product has no handler.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_handler::HandlerRef;
/// # use cgp_handler_extra::MatchHandlers;
/// fn require_handler<A: HasErrorType, P: HandlerRef<A, (), ()>>() {}
///
/// fn invalid<A: HasErrorType>() {
///     require_handler::<A, MatchHandlers<Product![]>>();
/// }
/// ```
///
/// A wildcard is required even if a guard always succeeds.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_handler::HandlerRef;
/// # use cgp_handler_extra::{Case, MatchHandlers};
/// fn require_handler<A: HasErrorType, P: HandlerRef<A, (), ()>>() {}
///
/// fn invalid<A: HasErrorType, H: HandlerRef<A, (), (), Output = bool>>() {
///     require_handler::<A, MatchHandlers<Product![Case<H, H>]>>();
/// }
/// ```
///
/// A case cannot follow a wildcard.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_handler::HandlerRef;
/// # use cgp_handler_extra::{Case, MatchHandlers, Wildcard};
/// fn require_handler<A: HasErrorType, P: HandlerRef<A, (), ()>>() {}
///
/// fn invalid<A: HasErrorType, H: HandlerRef<A, (), (), Output = bool>>() {
///     require_handler::<A, MatchHandlers<Product![Wildcard<H>, Case<H, H>]>>();
/// }
/// ```
///
/// A policy cannot contain two wildcards.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_handler::HandlerRef;
/// # use cgp_handler_extra::{MatchHandlers, Wildcard};
/// fn require_handler<A: HasErrorType, P: HandlerRef<A, (), ()>>() {}
///
/// fn invalid<A: HasErrorType, H: HandlerRef<A, (), (), Output = bool>>() {
///     require_handler::<A, MatchHandlers<Product![Wildcard<H>, Wildcard<H>]>>();
/// }
/// ```
///
/// A guard must return `bool`.
///
/// ```compile_fail,E0271
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_handler::HandlerRef;
/// # use cgp_handler_extra::{Case, MatchHandlers, Wildcard};
/// fn require_handler<A: HasErrorType, P: HandlerRef<A, (), ()>>() {}
///
/// fn invalid<A: HasErrorType, Number: HandlerRef<A, (), (), Output = u8>>() {
///     require_handler::<A, MatchHandlers<Product![Case<Number, Number>, Wildcard<Number>]>>();
/// }
/// ```
///
/// The selected arm and the default cannot disagree on the output type.
///
/// ```compile_fail,E0271
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_handler::HandlerRef;
/// # use cgp_handler_extra::{Case, MatchHandlers, Wildcard};
/// fn require_handler<A: HasErrorType, P: HandlerRef<A, (), ()>>() {}
///
/// fn invalid<A, Guard, Number>()
/// where
///     A: HasErrorType,
///     Guard: HandlerRef<A, (), (), Output = bool>,
///     Number: HandlerRef<A, (), (), Output = u8>,
/// {
///     require_handler::<A, MatchHandlers<Product![Case<Guard, Number>, Wildcard<Guard>]>>();
/// }
/// ```
///
/// Every arm must agree, even when the last arm and default already match.
///
/// ```compile_fail,E0271
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_handler::HandlerRef;
/// # use cgp_handler_extra::{Case, MatchHandlers, Wildcard};
/// fn require_handler<A: HasErrorType, P: HandlerRef<A, (), ()>>() {}
///
/// fn invalid<A, Guard, Number>()
/// where
///     A: HasErrorType,
///     Guard: HandlerRef<A, (), (), Output = bool>,
///     Number: HandlerRef<A, (), (), Output = u8>,
/// {
///     type Arms<G, N> = Product![Case<G, N>, Case<G, G>, Wildcard<G>];
///     require_handler::<A, MatchHandlers<Arms<Guard, Number>>>();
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
/// # use cgp_handler_extra::{Case, MatchHandlers, Wildcard};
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
/// type Policy = MatchHandlers<Product![Case<Retain, Retain>, Wildcard<Retain>]>;
/// fn require_send(_: impl Future + Send) {}
/// require_send(Policy::handle_ref(&App, PhantomData::<LocalTag>, &true));
/// ```
#[doc(alias = "MatchWithPredicates")]
#[doc(alias = "predicate")]
pub struct MatchHandlers<Arms>(PhantomData<Arms>);

#[cgp_impl(MatchHandlers<Cons<Wildcard<H>, Nil>>)]
#[use_type(HasErrorType.Error)]
impl<H, Code, Input> HandlerRef<Code, Input>
where
    H: HandlerRef<Self, Code, Input>,
{
    type Output = H::Output;

    #[expect(clippy::manual_async_fn, reason = "Construct the tag only when polled")]
    fn handle_ref(
        &self,
        _: PhantomData<Code>,
        input: &Input,
    ) -> impl Future<Output = Result<Self::Output, Error>> {
        async move { H::handle_ref(self, PhantomData::<Code>, input).await }
    }
}

#[cgp_impl(MatchHandlers<Cons<Case<P, H>, Tail>>)]
#[use_type(HasErrorType.Error)]
impl<P, H, Tail, Code, Input> HandlerRef<Code, Input>
where
    P: HandlerRef<Self, Code, Input, Output = bool>,
    H: HandlerRef<Self, Code, Input>,
    MatchHandlers<Tail>: HandlerRef<Self, Code, Input, Output = H::Output>,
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
                MatchHandlers::<Tail>::handle_ref(self, PhantomData::<Code>, input).await
            }
        }
    }
}
