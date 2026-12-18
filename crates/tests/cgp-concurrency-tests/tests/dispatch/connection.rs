//! Inline and owned stage progress, backpressure and shutdown.

mod cancellation;
mod consumer_exit;
mod feeds;
#[cfg(any(feature = "tokio", feature = "smol"))]
mod owned;
mod producer_failure;

use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::task::{Context, Poll};

use async_channel::{Sender, bounded};
use cgp_concurrency::prelude::ErrorOnly;
use cgp_concurrency::stream::{self, Connection, ConnectionOutcome, Stream};
use cgp_concurrency_tests::{try_finish, wake_channel};
use futures_lite::future::{block_on, poll_once};
use futures_util::{FutureExt, StreamExt};

type App = ErrorOnly<()>;

// One caller for all executors. The factory can borrow even when its output
// runs on a worker. Returning the executor's owner preserves its auto traits.
fn start<A, P, T, C, Owner>(
    app: &A,
    source: stream::ConnectionBuilder<P, T>,
    consumer: impl FnOnce(stream::StageInput<T>) -> C,
) -> Owner
where
    A: cgp_concurrency::HasAsyncExecutor,
    P: Future<Output = ()>,
    C: Stream,
    A::Executor: stream::StartConnection<A, P, stream::ConnectionItems<C>, T, Owner = Owner>,
{
    source.start(app, consumer)
}

fn gated_connection<T>(producer: impl Stream<Item = T>) -> (Sender<()>, impl Stream<Item = T>) {
    let (release, gate) = bounded(1);
    let feed = stream::connect(NonZeroUsize::MIN, producer);
    let owner = start(&App::default(), feed, |input| {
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

fn track_exit<T>(exits: &Cell<usize>) -> impl FnMut(&T) + '_ {
    let guard = Tracked(exits);
    move |_| {
        let _ = &guard;
    }
}

#[test]
fn reading_to_eof_releases_both_stages_before_the_first_wait() {
    let exits = [const { Cell::new(0) }; 2];
    let source = stream::once('A').inspect(track_exit(&exits[0]));
    let connection = stream::connect(NonZeroUsize::MIN, source).start(&App::default(), |input| {
        input.inspect(track_exit(&exits[1]))
    });
    let mut owner = pin!(connection);
    assert_eq!(block_on(owner.next()), Some('A'));
    assert_eq!(block_on(owner.next()), None);
    assert_eq!(exits.each_ref().map(Cell::get), [1, 1]);
    assert_eq!(
        block_on(owner.as_mut().wait()),
        Some(ConnectionOutcome::Drained)
    );
    assert_eq!(block_on(owner.as_mut().wait()), None);
}

#[test]
fn wait_preserves_the_last_result_and_drives_both_exits_once() {
    let exits = [const { Cell::new(0) }; 2];
    let (finish, gate) = bounded(1);
    let source = stream::iter(['A', 'B']).inspect(track_exit(&exits[0]));
    let connection = stream::connect(NonZeroUsize::MIN, source).start(&App::default(), |input| {
        let cleanup = async move {
            gate.recv().await.unwrap();
            futures_util::stream::empty()
        };
        input
            .chain(cleanup.flatten_stream())
            .inspect(track_exit(&exits[1]))
    });
    let mut owner = pin!(connection);
    assert_eq!(block_on(owner.next()), Some('A'));
    // No read of B yet. Even a second attempt to wait must leave B intact.
    for _ in 0..2 {
        assert!(block_on(poll_once(owner.as_mut().wait())).is_none());
        assert_eq!(exits.each_ref().map(Cell::get), [1, 0]);
    }
    assert_eq!(block_on(owner.next()), Some('B'));

    try_finish(pin!(owner.as_mut().wait())).expect_err("consumer is still exiting");
    {
        let mut resumed = pin!(owner.as_mut().wait());
        let wake = try_finish(resumed.as_mut()).expect_err("same cleanup is still gated");
        wake.assert_triggered_by(|| finish.try_send(()).unwrap());
        assert_eq!(block_on(resumed), Some(ConnectionOutcome::Drained));
    }
    assert_eq!(exits.each_ref().map(Cell::get), [1, 1]);
    assert_eq!(block_on(owner.next()), None);
    assert_eq!(block_on(owner.as_mut().wait()), None);
}

#[test]
fn interrupted_wait_holds_one_output_and_stops_polling_both_stages() {
    let reads = Cell::new(0);
    let taken = Cell::new(0);
    let source = stream::iter(0..4).inspect(|_| reads.set(reads.get() + 1));
    let connection = stream::connect(NonZeroUsize::MIN, source).start(&App::default(), |input| {
        input.inspect(|_| taken.set(taken.get() + 1))
    });
    let mut owner = pin!(connection);
    for _ in 0..2 {
        assert!(block_on(poll_once(owner.as_mut().wait())).is_none());
        assert_eq!((reads.get(), taken.get()), (2, 1));
    }
    assert_eq!(block_on(owner.next()), Some(0));
    assert_eq!((reads.get(), taken.get()), (2, 1));
    assert_eq!(block_on(owner.by_ref().collect::<Vec<_>>()), [1, 2, 3]);
    assert_eq!(
        block_on(owner.as_mut().wait()),
        Some(ConnectionOutcome::Drained)
    );
}

#[test]
fn repeated_waits_leave_the_next_item_queued_behind_unread_output() {
    let taken = Cell::new(0);
    let source = stream::iter(['A', 'B', 'C']);
    let connection = stream::connect(NonZeroUsize::new(2).unwrap(), source)
        .start(&App::default(), |input| {
            input.inspect(|_| taken.set(taken.get() + 1))
        });
    let mut owner = pin!(connection);
    // A is held for the reader. B is ready if the wait polls the consumer again.
    for _ in 0..2 {
        assert!(block_on(poll_once(owner.as_mut().wait())).is_none());
        assert_eq!(taken.get(), 1);
    }
    assert_eq!(
        block_on(owner.by_ref().collect::<Vec<_>>()),
        ['A', 'B', 'C']
    );
    assert_eq!(
        block_on(owner.as_mut().wait()),
        Some(ConnectionOutcome::Drained)
    );
}

#[test]
fn owner_drop_releases_the_output_held_by_an_interrupted_wait() {
    let drops = Cell::new(0);
    {
        let connection = stream::connect(NonZeroUsize::MIN, stream::once(()))
            .start(&App::default(), |input| input.map(|()| Tracked(&drops)));
        let mut owner = pin!(connection);
        assert!(block_on(poll_once(owner.as_mut().wait())).is_none());
        assert_eq!(drops.get(), 0);
    }
    assert_eq!(drops.get(), 1);
}

#[test]
fn a_wait_can_drive_an_empty_feed_to_completion() {
    let (feed, source) = bounded::<u8>(1);
    let mut owner =
        pin!(stream::connect(NonZeroUsize::MIN, source).start(&App::default(), |input| { input }));
    try_finish(pin!(owner.as_mut().wait())).expect_err("producer is still open");
    let mut resumed = pin!(owner.as_mut().wait());
    let wake = try_finish(resumed.as_mut()).expect_err("producer is still open");
    wake.assert_triggered_by(|| assert!(feed.close()));
    assert_eq!(block_on(resumed), Some(ConnectionOutcome::Drained));
}

#[test]
fn consumer_eof_with_unread_input_is_not_a_successful_drain() {
    for count in [2, 3] {
        // With two inputs the producer can exit before the consumer.
        // With three it is blocked on the last send when the consumer ends.
        let mut owner = pin!(
            stream::connect(NonZeroUsize::MIN, stream::iter(0..count))
                .start(&App::default(), |input| input.take(1))
        );
        assert_eq!(block_on(owner.next()), Some(0));
        assert_eq!(block_on(owner.next()), None);
        assert_eq!(
            block_on(owner.as_mut().wait()),
            Some(ConnectionOutcome::ConsumerEndedEarly)
        );
        assert_eq!(block_on(owner.as_mut().wait()), None);
    }
}

#[test]
fn a_receiver_dropped_during_a_source_read_cannot_report_a_drain() {
    let reader = Cell::new(None);
    let mut items = 0..3;
    {
        // Close the receiving side after the producer has started reading
        // but before it can enqueue the first item.
        let source = stream::iter(&mut items).inspect(|_| drop(reader.take()));
        let connection =
            stream::connect(NonZeroUsize::MIN, source).start(&App::default(), |input| {
                reader.set(Some(input));
                futures_util::stream::empty::<u8>()
            });
        let mut owner = pin!(connection);
        assert_eq!(
            block_on(owner.as_mut().wait()),
            Some(ConnectionOutcome::ConsumerEndedEarly)
        );
    }
    assert_eq!(items.next(), Some(1));
}

#[test]
fn observing_drain_does_not_keep_an_abandoned_reader_open() {
    let mut items = 0..3;
    {
        let connection = stream::connect(NonZeroUsize::MIN, stream::iter(&mut items))
            .start(&App::default(), |_| futures_util::stream::empty::<u8>());
        let mut owner = pin!(connection);
        assert_eq!(
            block_on(owner.as_mut().wait()),
            Some(ConnectionOutcome::ConsumerEndedEarly)
        );
    }
    assert_eq!(items.next(), Some(0));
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
