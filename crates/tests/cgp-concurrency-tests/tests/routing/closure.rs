//! Closing the last output stops the next read. An in-progress read still settles.
use core::cell::Cell;
use core::pin::pin;
use core::task::Poll;

use cgp::core::field::types::Nil;
use cgp_concurrency::prelude::*;
use cgp_concurrency_tests::join_notification;

use super::{App, Deployment, Plain, Request, TAG, ready};

fn idle<T>(polls: &Cell<usize>) -> impl stream::Stream<Item = T> {
    futures_util::stream::poll_fn(move |_| {
        polls.set(polls.get() + 1);
        Poll::Pending
    })
}

fn check_orders<I, D, E, F>(
    polls: &Cell<usize>,
    start: impl Fn() -> (stream::RouteOwner<F>, [Option<stream::RouteReceiver<I>>; 3]),
) where
    F: Future<Output = RouteOutcome<I, D, E>>,
{
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        for drops in 0..8 {
            for poll_between in [false, true] {
                polls.set(0);
                let (owner, mut readers) = start();
                let mut owner = pin!(owner);
                let mut wait = pin!(owner.as_mut().wait());
                let mut wakes = join_notification(&mut wait);
                assert!(wakes.is_empty());
                assert_eq!(polls.get(), 1);
                for (step, index) in order.into_iter().enumerate() {
                    if drops & (1 << index) == 0 {
                        readers[index].as_ref().unwrap().close();
                    } else {
                        drop(readers[index].take().unwrap());
                    }
                    if poll_between && step < 2 {
                        // Only a wake of the latest waiter counts after a repoll.
                        wakes = join_notification(&mut wait);
                        assert!(wakes.is_empty());
                    }
                }
                let before = polls.get();
                assert_eq!(
                    wakes.try_recv(),
                    Ok(()),
                    "{order:?}, drops={drops}, poll_between={poll_between}"
                );
                assert!(matches!(ready(wait), Some(RouteOutcome::OutputsClosed)));
                assert_eq!(polls.get(), before);
            }
        }
    }
}

#[test]
fn every_close_and_drop_order_wakes_idle_intake_without_another_source_poll() {
    let app = App::new();
    let polls = Cell::new(0);
    check_orders(&polls, || {
        let (owner, mut outputs) = Route::<Plain>::start(&app, TAG, idle::<Request>(&polls));
        let readers = [
            Deployment::Blue,
            Deployment::Green(Nil),
            Deployment::Maintenance,
        ]
        .map(|lane| outputs.take(lane));
        (owner, readers)
    });
}

#[test]
fn every_partition_close_and_drop_order_wakes_idle_intake_without_another_source_poll() {
    type Indexed = Partition<(), ByKey<ReturnInput, StableHash>>;
    let app = App::new();
    let polls = Cell::new(0);
    check_orders(&polls, || {
        let (owner, mut outputs) = Indexed::start(&app, TAG, idle::<String>(&polls));
        let mut ids = outputs.ids();
        let readers = core::array::from_fn(|_| outputs.take(ids.next().unwrap()));
        (owner, readers)
    });
}

#[test]
fn closing_before_the_first_poll_leaves_ready_input_for_a_fresh_route() {
    use futures_util::StreamExt;

    let app = App::new();
    let mut source = stream::iter([Request("/")]);
    {
        let (owner, outputs) = Route::<Plain>::start(&app, TAG, &mut source);
        drop(outputs);
        let mut owner = pin!(owner);
        let outcome = ready(owner.as_mut().wait());
        assert!(
            matches!(outcome, Some(RouteOutcome::OutputsClosed)),
            "{outcome:?}"
        );
        assert!(ready(owner.as_mut().wait()).is_none());
    }
    let (owner, mut outputs) = Route::<Plain>::start(&app, TAG, &mut source);
    let mut reader = pin!(outputs.take(Deployment::Blue).unwrap());
    assert!(matches!(
        ready(pin!(owner).as_mut().wait()),
        Some(RouteOutcome::Exhausted)
    ));
    assert_eq!(ready(reader.next()).unwrap().0, "/");
    assert!(ready(reader.next()).is_none());
}

#[test]
fn dropping_a_reader_on_another_thread_before_or_after_acceptance_accounts_for_the_item() {
    use std::sync::Arc;

    use futures_util::FutureExt;

    fn check<F, D, E>(
        owner: stream::RouteOwner<F>,
        reader: stream::RouteReceiver<Arc<[u8]>>,
        feed: async_channel::Sender<Arc<[u8]>>,
        accepted: bool,
        check_destination: impl FnOnce(D),
    ) where
        F: Future<Output = RouteOutcome<Arc<[u8]>, D, E>>,
    {
        let original: Arc<[u8]> = Arc::from("article".as_bytes());
        feed.try_send(original.clone()).unwrap();
        let mut owner = pin!(owner);
        let mut wait = pin!(owner.as_mut().wait());
        if accepted {
            assert!(wait.as_mut().now_or_never().is_none());
        }
        // Keep the sender and both peers alive. No driver poll can help disposal.
        std::thread::spawn(move || drop(reader)).join().unwrap();
        if accepted {
            assert_eq!(Arc::strong_count(&original), 1);
            drop(feed);
            assert!(matches!(ready(wait), Some(RouteOutcome::Exhausted)));
        } else {
            let Some(RouteOutcome::DestinationClosed { item, destination }) = ready(wait) else {
                panic!("expected the original item")
            };
            check_destination(destination);
            assert!(Arc::ptr_eq(&original, &item));
        }
        assert_eq!(Arc::strong_count(&original), 1);
    }

    let app = App::new();
    for accepted in [false, true] {
        let (feed, input) = async_channel::bounded(1);
        let (owner, mut outputs) = Route::<super::Blue>::start(&app, TAG, input);
        let blue = outputs.take(Deployment::Blue).unwrap();
        check(owner, blue, feed, accepted, |lane| {
            assert!(matches!(lane, Deployment::Blue))
        });

        let (feed, input) = async_channel::bounded(1);
        let (owner, mut outputs) =
            Partition::<(), ByKey<ReturnInput, StableHash>>::start(&app, TAG, input);
        let reader = outputs.take(outputs.ids().nth(2).unwrap()).unwrap();
        check(owner, reader, feed, accepted, |id| {
            assert_eq!(id.index(), 2)
        });
    }
}
