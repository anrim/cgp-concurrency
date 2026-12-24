//! Run the same 96 closure schedules on standalone and piped inputs.
use core::cell::Cell;
use core::pin::pin;
use core::task::Poll;

use cgp_concurrency::prelude::*;
use cgp_concurrency_tests::join_notification;
use futures_util::FutureExt;

pub(super) fn idle<T>(polls: &Cell<usize>) -> impl stream::Stream<Item = T> {
    futures_util::stream::poll_fn(move |_| {
        polls.set(polls.get() + 1);
        Poll::Pending
    })
}

pub(super) fn check_orders<I, D, E, F>(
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
                assert!(matches!(
                    wait.now_or_never(),
                    Some(Some(RouteOutcome::OutputsClosed))
                ));
                assert_eq!(polls.get(), before);
            }
        }
    }
}
