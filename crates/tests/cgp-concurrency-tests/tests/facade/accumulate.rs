use std::rc::Rc;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler_extra::{Fold, Reduce};
use futures_lite::future::{block_on, yield_now};

#[derive(Clone)]
struct App;

impl HasErrorType for App {
    type Error = ();
}

// The tag selects the step. Only the two names live across the await.
type ChooseName = Rc<()>;

#[cgp_impl(new Longer)]
impl<T: AsRef<str>> Handler<ChooseName, (T, T)> for App {
    type Output = T;

    #[expect(
        clippy::manual_async_fn,
        reason = "Leave the non-Send tag out of the step future"
    )]
    fn handle(
        &self,
        _: PhantomData<ChooseName>,
        (first, next): (T, T),
    ) -> impl Future<Output = Result<T, ()>> {
        async move {
            yield_now().await;
            Ok(if next.as_ref().len() > first.as_ref().len() {
                next
            } else {
                first
            })
        }
    }
}

#[test]
fn inline_steps_can_return_a_borrow_from_the_input() {
    let text = String::from("a longest another");
    let tag = PhantomData::<ChooseName>;
    let folded = block_on(Fold::<Longer>::handle(
        &App,
        tag,
        ("b", text.split_whitespace()),
    ));
    let reduced = block_on(Reduce::<Longer>::handle(&App, tag, text.split_whitespace()));
    assert_eq!(folded, Ok("longest"));
    assert_eq!(reduced, Ok(Some("longest")));
}

#[test]
fn dropping_a_pending_fold_releases_the_accumulator_item_and_unread_tail() {
    use std::pin::pin;

    use futures_lite::future::poll_once;

    let [seed, first, last] = ["seed", "first", "last"].map(Rc::<str>::from);
    let owned = [&seed, &first, &last].map(Rc::downgrade);
    let fold = Fold::<Longer>::handle(&App, PhantomData::<ChooseName>, (seed, [first, last]));
    {
        let mut pending = pin!(fold);
        assert!(block_on(poll_once(pending.as_mut())).is_none());
        assert!(owned.iter().all(|item| item.upgrade().is_some()));
    }
    assert!(owned.iter().all(|item| item.upgrade().is_none()));
}

#[cfg(any(feature = "tokio", feature = "smol"))]
mod jobs {
    use cgp_concurrency_tests::executors;

    use super::*;

    type Jobs = Product![Fold<Longer>, Reduce<Longer>];

    async fn local(runtime: impl CanSpawnLocalTask) {
        let parent = SpawnLocalTasks::<Jobs>::on(runtime);
        let names = ["a", "longest", "another"].map(Rc::<str>::from);
        let expected = names[1].clone();
        let inputs = product![(Rc::<str>::from("b"), names.clone()), names];
        let tasks = parent.spawn(PhantomData::<ChooseName>, App, inputs);
        let product![folded, reduced] = tasks.await;
        let TaskOutcome::Completed(Ok(folded)) = folded else {
            panic!("expected a completed fold, got {folded:?}");
        };
        let TaskOutcome::Completed(Ok(Some(reduced))) = reduced else {
            panic!("expected a completed nonempty reduction, got {reduced:?}");
        };
        assert!(Rc::ptr_eq(&folded, &expected));
        assert!(Rc::ptr_eq(&reduced, &expected));
    }

    impl_send_handler!((App, ChooseName, (String, [String; 3])) for Fold<Longer>);
    impl_send_handler!((App, ChooseName, [String; 3]) for Reduce<Longer>);

    async fn worker(runtime: impl CanSpawnTask) {
        let parent = SpawnWorkerTasks::<Jobs>::on(runtime);
        let names = ["a", "longest", "another"].map(String::from);
        let inputs = product![(String::from("b"), names.clone()), names];
        let tasks = parent.spawn(PhantomData::<ChooseName>, App, inputs);
        let product![folded, reduced] = tasks.await;
        assert_eq!(folded, TaskOutcome::Completed(Ok(String::from("longest"))));
        assert_eq!(
            reduced,
            TaskOutcome::Completed(Ok(Some(String::from("longest"))))
        );
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn tokio_local_steps_hold_rc_across_await() {
        executors::tokio_local(async |runtime| local(runtime).await);
    }

    #[cfg(feature = "smol")]
    #[test]
    fn smol_local_steps_hold_rc_across_await() {
        executors::smol_local(async |runtime| local(runtime).await);
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn tokio_workers_run_whole_sequences() {
        executors::tokio_worker(async |runtime| worker(runtime).await);
    }

    #[cfg(feature = "smol")]
    #[test]
    fn smol_workers_run_whole_sequences() {
        executors::smol_worker(async |runtime| worker(runtime).await);
    }
}
