//! Keep this test in its own binary. The allocator counts the entire process.

use std::hint::black_box;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Waker};

use cgp::prelude::*;
use cgp_handler::{AsyncComputerRef, ComputerRef, HandlerRef, Producer, TryComputerRef};
use cgp_handler_extra::borrowed::{Promote, PromoteAsync, TryPromote};
use cgp_handler_extra::{Case, MatchHandlers, Wildcard};
use mod_alloc::ModAlloc;

#[global_allocator]
static HEAP: ModAlloc = ModAlloc::new();

struct App<'a>(&'a Rc<bool>);

impl<'a> HasErrorType for App<'a> {
    type Error = Token<'a>;
}

struct Request<'a>(&'a Rc<bool>);

#[derive(Debug)]
struct Token<'a>(&'a Rc<bool>);

#[cgp_computer]
fn check<'a>(request: &Request<'a>) -> Result<Token<'a>, Token<'a>> {
    if **request.0 {
        Ok(Token(request.0))
    } else {
        Err(Token(request.0))
    }
}

#[cgp_producer]
fn fallback() -> bool {
    false
}

#[cgp_computer]
fn accepted(request: &Request<'_>) -> bool {
    **request.0
}

#[track_caller]
fn assert_no_allocations<T>(calls: impl AsyncFnOnce() -> T) {
    let mut cx = Context::from_waker(Waker::noop());
    let before = HEAP.snapshot().alloc_count;
    let outcome = pin!(calls()).poll(&mut cx);
    assert!(
        black_box(outcome).is_ready(),
        "ready sources must finish in one poll"
    );
    assert_eq!(HEAP.snapshot().alloc_count, before);
}

#[test]
fn borrowed_promotions_and_matches_do_not_allocate() {
    type Policy =
        MatchHandlers<Product![Case<Fallback, Check>, Case<Accepted, Check>, Wildcard<Check>]>;
    let tag = PhantomData::<Rc<()>>;
    for accepted in [true, false] {
        let value = Rc::new(black_box(accepted));
        let app = App(&value);
        let request = Request(app.0);
        let expected = check(&request);
        assert_eq!(expected.is_ok(), accepted);
        let (Ok(token) | Err(token)) = expected;
        assert!(Rc::ptr_eq(token.0, &value));

        assert_no_allocations(async || {
            (
                Fallback::produce(&app, tag),
                Check::compute_ref(&app, tag, &request),
                Check::try_compute_ref(&app, tag, &request),
                Check::compute_async_ref(&app, tag, &request).await,
                Check::handle_ref(&app, tag, &request).await,
            )
        });
        assert_no_allocations(async || {
            (
                Promote::<Fallback>::compute_ref(&app, tag, &request),
                Promote::<Check>::try_compute_ref(&app, tag, &request),
                Promote::<Check>::handle_ref(&app, tag, &request).await,
                PromoteAsync::<Check>::compute_async_ref(&app, tag, &request).await,
                PromoteAsync::<Check>::handle_ref(&app, tag, &request).await,
                TryPromote::<Check>::try_compute_ref(&app, tag, &request),
                TryPromote::<Check>::compute_ref(&app, tag, &request),
                TryPromote::<Check>::handle_ref(&app, tag, &request).await,
                TryPromote::<Check>::compute_async_ref(&app, tag, &request).await,
            )
        });
        // Skip the first case, then take the second arm or the failing default.
        assert_no_allocations(async || Policy::handle_ref(&app, tag, &request).await);
    }
}
