use cgp_concurrency::runtime::{HasRuntimeType, RuntimeOf};

struct TestContext;
struct TestRuntime;

impl HasRuntimeType for TestContext {
    type Runtime = TestRuntime;
}

#[test]
fn runtime_reexports_resolve_to_the_selected_type() {
    let _: RuntimeOf<TestContext> = TestRuntime;
    #[cfg(feature = "tokio")]
    let _: cgp_concurrency::tokio::runtime::RuntimeOf<TestContext> = TestRuntime;
    #[cfg(feature = "smol")]
    let _: cgp_concurrency::smol::runtime::RuntimeOf<TestContext> = TestRuntime;
}

#[test]
fn task_result_drops_finished_work_before_caller_cleanup() {
    use core::future::{Future, poll_fn};
    use core::pin::pin;
    use std::rc::Rc;

    use cgp_concurrency::runtime::TaskResult;
    use futures_lite::future::{block_on, poll_once, yield_now};

    let value = Rc::new(42);
    let held = Rc::clone(&value);
    let mut gate = pin!(yield_now());
    let work = poll_fn(move |cx| gate.as_mut().poll(cx).map(|()| *held));
    let mut run = pin!(TaskResult::capture(|| work).run());

    assert!(block_on(poll_once(run.as_mut())).is_none());
    assert_eq!(Rc::strong_count(&value), 2);
    let result = block_on(run.as_mut());
    let mut owners_at_cleanup = 0;
    let output = result.finish(|| owners_at_cleanup = Rc::strong_count(&value));
    assert_eq!(output, 42);
    assert_eq!(owners_at_cleanup, 1);
}
