use core::cell::Cell;
use core::pin::pin;
use core::task::{Context, Poll};

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency_tests::wake_channel;
use futures_lite::future::{block_on, poll_once};
use futures_lite::stream::{self, StreamExt};

const ITEMS: u32 = 16_384;

#[derive(Default)]
struct Tally {
    last: Cell<u32>,
}

impl HasErrorType for Tally {
    type Error = ();
}

#[cgp_impl(new Add)]
impl Handler<(), (u32, u32)> for Tally {
    type Output = u32;

    async fn handle(&self, _: PhantomData<()>, (sum, item): (u32, u32)) -> Result<u32, ()> {
        assert_eq!(item, self.last.get() + 1);
        self.last.set(item);
        Ok(sum + item)
    }
}

#[test]
fn long_ready_stream_wakes_and_resumes_to_the_full_sum() {
    let app = Tally::default();
    let input = StreamInput(stream::iter(1..=ITEMS));
    let mut fold = pin!(Fold::<Add>::handle(&app, PhantomData, (0, input)));
    let (waker, wakes) = wake_channel();
    let mut cx = Context::from_waker(&waker);
    let mut previous = 0;
    let result = loop {
        let result = fold.as_mut().poll(&mut cx);
        let processed = app.last.get() - previous;
        // Check the final poll too. Two early yields could otherwise hide a long uninterrupted run.
        assert!(
            processed < ITEMS / 2,
            "one poll processed {processed} items"
        );
        match result {
            Poll::Ready(result) => break result,
            Poll::Pending => {
                wakes.try_recv().expect("fold must wake its caller");
                assert!(processed > 0, "fold woke without making progress");
                previous = app.last.get();
            }
        }
    };
    assert_eq!(result, Ok(ITEMS * (ITEMS + 1) / 2));
}

#[test]
fn dropping_at_a_yield_leaves_the_next_item_in_the_stream() {
    let app = Tally::default();
    let mut items = stream::iter(1..=ITEMS);
    let fold = Fold::<Add>::handle(&app, PhantomData, (0, StreamInput(&mut items)));
    assert!(block_on(poll_once(fold)).is_none());

    let last = app.last.get();
    assert!((1..ITEMS).contains(&last));
    assert_eq!(block_on(items.next()), Some(last + 1));
}

#[test]
fn finite_fold_leaves_the_same_unread_tail_at_a_yield() {
    let app = Tally::default();
    let mut items = 1..=ITEMS;
    let fold = Fold::<Add>::handle(&app, PhantomData, (0, &mut items));
    assert!(block_on(poll_once(fold)).is_none());
    let last = app.last.get();
    assert!((1..ITEMS).contains(&last));
    assert_eq!(items.next(), Some(last + 1));
}

#[test]
fn native_fold_finishes_on_close_after_consuming_a_live_item() {
    let app = Tally::default();
    let (sender, source) = async_channel::bounded(1);
    let mut fold = pin!(Fold::<Add>::fold_stream(&app, PhantomData, 10, source));
    cgp_concurrency_tests::try_finish(fold.as_mut())
        .expect_err("waiting for the first item")
        .assert_triggered_by(|| sender.try_send(1).unwrap());
    let waiting = cgp_concurrency_tests::try_finish(fold.as_mut()).expect_err("waiting for EOF");
    assert_eq!(app.last.get(), 1);
    waiting.assert_triggered_by(|| drop(sender));
    assert!(matches!(
        cgp_concurrency_tests::try_finish(fold),
        Ok(Ok(11))
    ));
}
