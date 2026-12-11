mod local_step;
mod yielding;

use std::rc::Rc;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler_extra::Reduce;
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
fn reduce_can_return_a_borrow_from_the_input() {
    let text = String::from("a longest another");
    let reduced =
        Reduce::<Longer>::handle(&App, PhantomData::<ChooseName>, text.split_whitespace());
    assert_eq!(block_on(reduced), Ok(Some("longest")));
}

#[test]
fn fold_futures_are_send_with_a_non_send_tag_and_borrowed_input() {
    fn require_send(_: &impl Send) {}

    let text = String::from("a longest another");
    let tag = PhantomData::<ChooseName>;
    let folded = Fold::<Longer>::handle(&App, tag, ("b", text.split_whitespace()));
    require_send(&folded);
    assert_eq!(block_on(folded), Ok("longest"));

    let names = futures_lite::stream::iter(text.split_whitespace());
    let streamed = Fold::<Longer>::handle(&App, tag, ("b", StreamInput(names)));
    require_send(&streamed);
    assert_eq!(block_on(streamed), Ok("longest"));
}

#[test]
fn wrapping_a_dual_input_selects_stream_polling() {
    use core::pin::Pin;
    use core::task::{Context, Poll};

    struct Names(Option<&'static str>);

    impl IntoIterator for Names {
        type Item = &'static str;
        type IntoIter = std::iter::Once<Self::Item>;

        fn into_iter(self) -> Self::IntoIter {
            std::iter::once("iterated")
        }
    }

    impl futures_lite::Stream for Names {
        type Item = &'static str;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Ready(self.0.take())
        }
    }

    type Choose = cgp_concurrency::Fold<Longer>;
    let tag = PhantomData::<ChooseName>;
    let plain = Names(Some("polled"));
    let wrapped = cgp_concurrency::StreamInput(Names(Some("polled")));
    assert_eq!(
        block_on(Choose::handle(&App, tag, ("", plain))),
        Ok("iterated")
    );
    assert_eq!(
        block_on(Choose::handle(&App, tag, ("", wrapped))),
        Ok("polled")
    );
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

#[test]
fn open_stream_fold_wakes_on_input_and_finishes_on_close() {
    use core::pin::pin;

    use cgp_concurrency_tests::try_finish;

    let (send, names) = async_channel::bounded(1);
    let mut fold = pin!(Fold::<Longer>::handle(
        &App,
        PhantomData::<ChooseName>,
        ("seed", StreamInput(names)),
    ));
    try_finish(fold.as_mut())
        .expect_err("waiting for the first item")
        .assert_triggered_by(|| send.try_send("longest").unwrap());
    try_finish(fold.as_mut())
        .expect_err("an empty channel is still open")
        .assert_triggered_by(|| drop(send));
    assert!(matches!(try_finish(fold), Ok(Ok("longest"))));
}

#[test]
fn cancelling_a_pending_stream_step_drops_the_seed_item_and_owned_tail() {
    use core::cell::Cell;

    use futures_lite::future::poll_once;
    use futures_lite::stream::{self, StreamExt};

    let [seed, first, tail] = ["seed", "first", "tail"].map(Rc::<str>::from);
    let owned = [&seed, &first, &tail].map(Rc::downgrade);
    let reads = Cell::new(0);
    let names = stream::iter([first, tail]).inspect(|_| reads.set(reads.get() + 1));
    let fold = Fold::<Longer>::handle(&App, PhantomData::<ChooseName>, (seed, StreamInput(names)));
    // poll_once drops the fold while Longer is suspended with the seed and first item.
    assert!(block_on(poll_once(fold)).is_none());
    assert_eq!(reads.get(), 1);
    assert!(owned.iter().all(|name| name.upgrade().is_none()));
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
