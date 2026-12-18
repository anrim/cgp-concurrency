//! Inline stage progress, backpressure and shutdown.

use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::task::{Context, Poll};

use async_channel::{Sender, bounded};
use cgp_concurrency::prelude::ErrorOnly;
use cgp_concurrency::stream::{self, Stream};
use cgp_concurrency_tests::{try_finish, wake_channel};
use futures_lite::future::block_on;
use futures_util::{FutureExt, StreamExt};

type App = ErrorOnly<()>;

fn gated_connection<T>(producer: impl Stream<Item = T>) -> (Sender<()>, impl Stream<Item = T>) {
    let (release, gate) = bounded(1);
    let owner = stream::connect(NonZeroUsize::MIN, producer).start(&App::default(), |input| {
        async move {
            gate.recv().await.unwrap();
            input
        }
        .flatten_stream()
    });
    (release, owner)
}

#[test]
fn custom_stage_can_yield_through_the_facade() {
    use stream::AttachStream;

    let mut source = stream::iter(0..16_384);
    let mut next = 0;
    {
        let mut output = pin!(stream::CooperativeReads.attach(&mut source));
        let (waker, wake) = wake_channel();
        let mut cx = Context::from_waker(&waker);
        while let Poll::Ready(item) = output.as_mut().poll_next(&mut cx) {
            assert_eq!(item, Some(next));
            next += 1;
        }
        assert_eq!(wake.try_recv(), Ok(()));
    }
    assert!(next > 0);
    assert_eq!(block_on(source.next()), Some(next));
}

#[test]
fn forwarding_yields_before_reading_the_borrowed_tail() {
    const ITEMS: usize = 16_384;
    let mut source = stream::iter(0..ITEMS);
    let reads = Cell::new(0);
    {
        // The entire input fits. Only the polling budget can stop intake.
        let feed = (&mut source).inspect(|_| reads.set(reads.get() + 1));
        let owner = stream::connect(NonZeroUsize::new(ITEMS).unwrap(), feed)
            .start(&App::default(), |input| {
                futures_util::stream::pending().chain(input)
            });
        let mut owner = pin!(owner);
        let (waker, wake) = wake_channel();
        assert!(
            pin!(owner.next())
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert_eq!(wake.try_recv(), Ok(()));
        assert!((1..ITEMS).contains(&reads.get()));
    }
    assert_eq!(block_on(source.next()), Some(reads.get()));
}

#[test]
fn interrupted_read_keeps_the_queue_and_pending_send() {
    let (feed, source) = bounded(3);
    for item in ['A', 'B', 'C'] {
        feed.try_send(item).unwrap();
    }
    let reads = Cell::new(0);
    let producer = source.inspect(|_| reads.set(reads.get() + 1));
    let (release, owner) = gated_connection(producer);
    let mut owner = pin!(owner);
    assert_eq!(reads.get(), 0);

    // Drop this read while A occupies the slot and B is waiting for it.
    try_finish(pin!(owner.next())).expect_err("consumer is gated");
    assert_eq!(reads.get(), 2);
    assert_eq!(feed.len(), 1);
    {
        let mut resumed = pin!(owner.next());
        let wake = try_finish(resumed.as_mut()).expect_err("still gated");
        assert_eq!(reads.get(), 2);
        wake.assert_triggered_by(|| release.try_send(()).unwrap());
        assert_eq!(reads.get(), 2, "waking an inline reader does not drive it");

        assert_eq!(block_on(resumed), Some('A'));
    }

    assert_eq!(block_on(owner.next()), Some('B'));
    assert_eq!(reads.get(), 3);
    assert_eq!(block_on(owner.next()), Some('C'));
    let wake = try_finish(pin!(owner.next())).expect_err("feed remains open");
    wake.assert_triggered_by(|| feed.try_send('D').unwrap());
    assert_eq!(block_on(owner.next()), Some('D'));
    assert_eq!(reads.get(), 4);
}

#[test]
fn interrupted_read_keeps_an_item_already_taken_by_the_consumer() {
    let (feed, source) = bounded(2);
    feed.try_send('A').unwrap();
    feed.try_send('B').unwrap();
    let taken = Cell::new(0);
    let pairs = stream::connect(NonZeroUsize::MIN, source).start(&App::default(), |input| {
        input.inspect(|_| taken.set(taken.get() + 1)).chunks(2)
    });
    let mut pairs = pin!(pairs);
    let (waker, notified) = wake_channel();
    let mut cx = Context::from_waker(&waker);

    // The consumer holds A but cannot return a pair yet. Only taking A
    // can wake the blocked send, with no gate or new source item to help.
    assert!(pin!(pairs.next()).poll(&mut cx).is_pending());
    assert_eq!(taken.get(), 1);
    assert_eq!(notified.try_recv(), Ok(()));

    let resumed = pin!(pairs.next()).poll(&mut cx);
    assert_eq!(resumed, Poll::Ready(Some(vec!['A', 'B'])));
    try_finish(pin!(pairs.next())).expect_err("no duplicate pair");
    assert_eq!(taken.get(), 2);
}

struct Tracked<'a>(&'a Cell<usize>);

impl Drop for Tracked<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

#[test]
fn dropping_owner_immediately_releases_both_stages_and_only_admitted_items() {
    let drops = [const { Cell::new(0) }; 3];
    let mut items = drops.iter().map(Tracked);
    let (feed, tail) = bounded(1);
    let producer = stream::iter(items.by_ref()).chain(tail);
    let (release, owner) = gated_connection(producer);
    {
        let mut owner = pin!(owner);
        assert!(try_finish(pin!(owner.next())).is_err());
        assert!(!feed.is_closed() && !release.is_closed());
        assert_eq!(drops.each_ref().map(Cell::get), [0, 0, 0]);
    }
    assert!(feed.is_closed() && release.is_closed());
    assert_eq!(drops.each_ref().map(Cell::get), [1, 1, 0]);
    let unread = items.next().unwrap();
    assert!(core::ptr::eq(unread.0, &drops[2]));
}
