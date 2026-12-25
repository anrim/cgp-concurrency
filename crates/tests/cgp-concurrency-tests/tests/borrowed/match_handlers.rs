use std::cell::{Cell, RefCell};
use std::future::poll_fn;
use std::pin::pin;
use std::task::{Poll, Waker};

use cgp::prelude::*;
use cgp_concurrency_tests::try_finish;
use cgp_handler::{HandlerRef, HandlerRefComponent};
use cgp_handler_extra::{Case, MatchHandlers, Wildcard};
use futures_lite::future::block_on;

struct Deploy;
const TAG: PhantomData<Deploy> = PhantomData;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Step {
    Rollback,
    Preview,
    SelectRollback,
    SelectGreen,
    DefaultBlue,
}

#[derive(Default)]
struct Gateway {
    calls: RefCell<Vec<(*const Request, Step)>>,
}

impl HasErrorType for Gateway {
    type Error = Step;
}

#[derive(Default)]
struct Request {
    rollback: bool,
    preview: bool,
    fail: Option<Step>,
    pause: Cell<Option<Step>>,
    waker: RefCell<Option<Waker>>,
    active: Cell<Option<Step>>,
    polls: Cell<usize>,
    drops: Cell<usize>,
}

impl Request {
    fn paused(step: Step) -> Self {
        Self {
            pause: Cell::new(Some(step)),
            ..Self::default()
        }
    }

    fn release(&self) {
        self.pause.set(None);
        self.waker.take().unwrap().wake();
    }
}

struct Active<'a>(&'a Request);

impl Drop for Active<'_> {
    fn drop(&mut self) {
        assert!(self.0.active.take().is_some());
        self.0.drops.set(self.0.drops.get() + 1);
    }
}

impl Gateway {
    fn start<T>(
        &self,
        request: &Request,
        step: Step,
        output: T,
    ) -> impl Future<Output = Result<T, Step>> {
        // An eager call must show up even if its future never gets polled.
        self.calls.borrow_mut().push((request, step));
        assert_eq!(request.active.replace(Some(step)), None);
        let active = Active(request);
        async move {
            let _active = active;
            poll_fn(|cx| {
                request.polls.set(request.polls.get() + 1);
                if request.pause.get() == Some(step) {
                    request.waker.replace(Some(cx.waker().clone()));
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })
            .await;
            if request.fail == Some(step) {
                Err(step)
            } else {
                Ok(output)
            }
        }
    }

    #[track_caller]
    fn assert_calls(&self, request: &Request, expected: &[Step]) {
        let calls = self.calls.take();
        assert_eq!(calls.len(), expected.len(), "{calls:?}");
        for (call, step) in calls.into_iter().zip(expected) {
            assert_eq!(call, (std::ptr::from_ref(request), *step));
        }
    }
}

// Use the same probe at every position, including arms with equal outputs.
macro_rules! provider {
    ($name:ident, $output:ty, $request:ident => $value:expr) => {
        #[cgp_impl(new $name)]
        impl HandlerRef<Deploy, Request> for Gateway {
            type Output = $output;

            fn handle_ref(
                &self,
                _: PhantomData<Deploy>,
                $request: &Request,
            ) -> impl Future<Output = Result<$output, Step>> {
                self.start($request, Step::$name, $value)
            }
        }
    };
}

provider!(Rollback, bool, request => request.rollback);
provider!(Preview, bool, request => request.preview);
provider!(SelectRollback, &'static str, request => "Blue");
provider!(SelectGreen, &'static str, request => "Green");
provider!(DefaultBlue, &'static str, request => "Blue");

type Rollout = MatchHandlers<
    Product![
        Case<Rollback, SelectRollback>,
        Case<Preview, SelectGreen>,
        Wildcard<DefaultBlue>,
    ],
>;
type WildcardOnly = MatchHandlers<Product![Wildcard<DefaultBlue>]>;

#[test]
fn hypershell_and_rust_build_the_same_match() {
    use cgp_concurrency::hypershell::hypershell;

    type FromShell = hypershell! {
        MatchHandlers[
            Case<Rollback, SelectRollback>,
            Case<Preview, SelectGreen>,
            Wildcard<DefaultBlue>,
        ]
    };
    type OnlyFromShell = hypershell! { MatchHandlers[Wildcard<DefaultBlue>] };

    let _: PhantomData<Rollout> = PhantomData::<FromShell>;
    let _: PhantomData<WildcardOnly> = PhantomData::<OnlyFromShell>;
}

#[test]
fn construction_is_lazy_even_for_a_wildcard_only_policy() {
    let app = Gateway::default();
    let request = Request::default();
    drop(Rollout::handle_ref(&app, TAG, &request));
    drop(WildcardOnly::handle_ref(&app, TAG, &request));
    app.assert_calls(&request, &[]);

    assert_eq!(
        block_on(WildcardOnly::handle_ref(&app, TAG, &request)),
        Ok("Blue")
    );
    app.assert_calls(&request, &[Step::DefaultBlue]);
}

#[test]
fn the_first_error_stops_dispatch_at_its_source() {
    use Step::*;
    let app = Gateway::default();
    for (failure, expected) in [
        (Rollback, &[Rollback][..]),
        (SelectRollback, &[Rollback, SelectRollback]),
        (Preview, &[Rollback, Preview]),
        (SelectGreen, &[Rollback, Preview, SelectGreen]),
        (DefaultBlue, &[Rollback, Preview, DefaultBlue]),
    ] {
        let request = Request {
            rollback: failure == SelectRollback,
            preview: failure != DefaultBlue,
            fail: Some(failure),
            ..Request::default()
        };
        assert_eq!(
            block_on(Rollout::handle_ref(&app, TAG, &request)),
            Err(failure)
        );
        app.assert_calls(&request, expected);
    }
}

#[track_caller]
fn check_resume(
    request: Request,
    before: &[Step],
    after: &[Step],
    expected: Result<&'static str, Step>,
) {
    let app = Gateway::default();
    let mut call = pin!(Rollout::handle_ref(&app, TAG, &request));
    // Repoll with a different waker. Only the latest one can resume this call.
    assert!(try_finish(call.as_mut()).is_err());
    let wake = try_finish(call.as_mut()).expect_err("the current provider is still gated");
    app.assert_calls(&request, before);
    assert_eq!(request.polls.get(), before.len() + 1);
    assert_eq!(request.drops.get(), before.len() - 1);

    wake.assert_triggered_by(|| request.release());
    assert_eq!(try_finish(call).ok(), Some(expected));
    app.assert_calls(&request, after);
    assert_eq!(request.drops.get(), before.len() + after.len());
}

#[test]
fn only_a_false_guard_advances_after_a_wake() {
    use Step::*;
    for (decision, expected, after) in [
        (Ok(true), Ok("Blue"), &[SelectRollback][..]),
        (Ok(false), Ok("Green"), &[Preview, SelectGreen]),
        (Err(Rollback), Err(Rollback), &[]),
    ] {
        let request = Request {
            rollback: decision == Ok(true),
            preview: true,
            fail: decision.err(),
            ..Request::paused(Rollback)
        };
        check_resume(request, &[Rollback], after, expected);
    }
}

#[test]
fn a_suspended_arm_or_default_finishes_without_restarting_dispatch() {
    use Step::*;
    for (step, output) in [(SelectGreen, "Green"), (DefaultBlue, "Blue")] {
        for result in [Ok(output), Err(step)] {
            let request = Request {
                preview: step == SelectGreen,
                fail: result.err(),
                ..Request::paused(step)
            };
            check_resume(request, &[Rollback, Preview, step], &[], result);
        }
    }
}

#[test]
fn dropping_a_guard_arm_or_default_releases_only_the_active_call() {
    use Step::*;
    let app = Gateway::default();
    for (pause, expected) in [
        (Preview, &[Rollback, Preview][..]),
        (SelectGreen, &[Rollback, Preview, SelectGreen]),
        (DefaultBlue, &[Rollback, Preview, DefaultBlue]),
    ] {
        let mut request = Request {
            preview: pause != DefaultBlue,
            ..Request::paused(pause)
        };
        let wake = {
            let call = pin!(Rollout::handle_ref(&app, TAG, &request));
            let wake = try_finish(call).expect_err("drop while the provider is gated");
            assert_eq!(request.active.get(), Some(pause));
            assert_eq!(request.drops.get(), expected.len() - 1);
            app.assert_calls(&request, expected);
            wake
        };
        assert_eq!(request.active.get(), None);
        assert_eq!(request.drops.get(), expected.len());
        request.rollback = true;
        wake.assert_triggered_by(|| request.release());
        app.assert_calls(&request, &[]);
        assert_eq!(
            block_on(Rollout::handle_ref(&app, TAG, &request)),
            Ok("Blue")
        );
        app.assert_calls(&request, &[Rollback, SelectRollback]);
    }
}

#[test]
fn a_second_request_starts_at_the_first_guard_while_another_waits() {
    use Step::*;
    let app = Gateway::default();
    let first = Request {
        preview: true,
        ..Request::paused(Preview)
    };
    let second = Request::default();
    let mut call = pin!(Rollout::handle_ref(&app, TAG, &first));
    let wake = try_finish(call.as_mut()).expect_err("the first preview is gated");
    app.assert_calls(&first, &[Rollback, Preview]);
    assert_eq!(
        block_on(Rollout::handle_ref(&app, TAG, &second)),
        Ok("Blue")
    );
    app.assert_calls(&second, &[Rollback, Preview, DefaultBlue]);
    wake.assert_triggered_by(|| first.release());
    assert_eq!(try_finish(call).ok(), Some(Ok("Green")));
    app.assert_calls(&first, &[SelectGreen]);
}

mod transfer {
    use std::rc::Rc;

    use cgp::prelude::*;
    use cgp_handler::{HandlerRef, HandlerRefComponent};
    use cgp_handler_extra::{Case, MatchHandlers, Wildcard};
    use futures_lite::future::{block_on, yield_now};

    type LocalTag = Rc<()>;
    const TAG: PhantomData<LocalTag> = PhantomData;

    struct App;

    impl HasErrorType for App {
        type Error = ();
    }

    #[cgp_impl(new Suspend)]
    impl HandlerRef<LocalTag, bool> for App {
        type Output = bool;

        #[expect(
            clippy::manual_async_fn,
            reason = "Discard the tag before creating the future"
        )]
        fn handle_ref(
            &self,
            _: PhantomData<LocalTag>,
            value: &bool,
        ) -> impl Future<Output = Result<bool, ()>> {
            async move {
                yield_now().await;
                Ok(*value)
            }
        }
    }

    #[test]
    fn discarded_local_tag_allows_the_whole_match_to_move() {
        fn run(future: impl Future<Output = Result<bool, ()>> + Send) -> Result<bool, ()> {
            block_on(future)
        }

        type Policy = MatchHandlers<Product![Case<Suspend, Suspend>, Wildcard<Suspend>]>;
        for value in [true, false] {
            assert_eq!(run(Policy::handle_ref(&App, TAG, &value)), Ok(value));
        }
    }

    #[cgp_impl(new Retain)]
    impl HandlerRef<LocalTag, bool> for App {
        type Output = bool;

        async fn handle_ref(&self, tag: PhantomData<LocalTag>, value: &bool) -> Result<bool, ()> {
            yield_now().await;
            std::hint::black_box(tag);
            Ok(*value)
        }
    }

    #[test]
    fn a_provider_retaining_the_tag_still_runs_inline() {
        type Policy = MatchHandlers<Product![Case<Suspend, Retain>, Wildcard<Suspend>]>;
        assert_eq!(block_on(Policy::handle_ref(&App, TAG, &true)), Ok(true));
    }
}
