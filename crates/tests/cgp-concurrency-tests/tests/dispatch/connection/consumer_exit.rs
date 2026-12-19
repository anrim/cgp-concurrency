//! A blocked send belongs to the producer until the queue accepts it.
use core::num::NonZeroUsize;
use core::pin::pin;
use core::task::Poll;
use std::sync::Arc;

use async_channel::{Receiver, Sender, bounded};
use cgp_concurrency::stream::{self, Connection, ConnectionOutcome, StageSender};
use cgp_concurrency_tests::{join_notification, prefilled_inbox, try_finish};
use futures_lite::future::{block_on, poll_once};
use futures_util::stream::poll_fn;
use futures_util::{FutureExt, StreamExt};

use super::App;
use super::feeds::*;

struct Shutdown {
    blocked: Sender<()>,
    recovered: Sender<Option<Item>>,
    cleanup: Receiver<()>,
    recover: bool,
}

impl Shutdown {
    async fn publish<E>(
        self,
        mut output: StageSender<Item, E>,
        mut source: impl Iterator<Item = Item>,
    ) {
        output.send(source.next().unwrap()).await.unwrap();
        let mut send = Box::pin(output.send(source.next().unwrap()));
        // Only the send's own waker can release this producer.
        let wake = join_notification(&mut send);
        self.blocked.try_send(()).unwrap();
        wake.recv().await.unwrap();
        let rejected = if self.recover {
            let b = send.await.unwrap_err();
            // A second rejection during cleanup cannot change the outcome.
            Some(output.send(b).await.unwrap_err())
        } else {
            drop(send);
            None
        };
        self.recovered.try_send(rejected).unwrap();
        self.cleanup.recv().await.unwrap();
    }
}

// Cell<Item> is Send but neither Sync, Clone nor Debug. The original inbox
// lets us observe the pending item's lifetime without cloning it.
fn forwarding(
    slots: usize,
    recover: bool,
    returned: Sender<[u8; 2]>,
    release: Sender<()>,
) -> stream::ProducerBuilder<impl Future<Output = ()>, core::cell::Cell<Item>, ()> {
    stream::connect_with(NonZeroUsize::new(slots).unwrap(), |mut output| async move {
        let records = (*b"ABCDE").map(prefilled_inbox);
        let held = records[slots].0.clone();
        let mut source = stream::iter(
            records
                .into_iter()
                .take(slots + 2)
                .map(|(_, item)| core::cell::Cell::new(item)),
        );
        let mut forward = Box::pin(output.forward(&mut source));
        assert!(poll_once(forward.as_mut()).await.is_none());
        assert!(!held.is_closed());
        if recover {
            release.try_send(()).unwrap();
            let rejected = forward.await.unwrap_err().into_inner();
            let unread = source.next().await.unwrap().into_inner();
            returned
                .try_send([rejected.try_recv().unwrap(), unread.try_recv().unwrap()])
                .unwrap();
        } else {
            drop(forward);
            assert!(held.is_closed());
            release.try_send(()).unwrap();
            assert!(output.forward(&mut source).await.is_ok());
        }
    })
}

macro_rules! check_forwarding {
    ($app:expr) => {{
        for (slots, tail) in [(1, *b"BC"), (3, *b"DE")] {
            for recover in [true, false] {
                let (returned, items) = bounded(1);
                let (release, gate) = bounded(1);
                let producer = forwarding(slots, recover, returned, release);
                let mut owner = pin!(producer.start($app, |input| {
                    async move {
                        gate.recv().await.unwrap();
                        let items = input.map(|item| Ok(item.into_inner().try_recv().unwrap()));
                        if recover {
                            items.take(0).left_stream()
                        } else {
                            items.right_stream()
                        }
                    }
                    .flatten_stream()
                }));
                if recover {
                    assert_eq!(
                        owner.as_mut().wait().await,
                        Some(ConnectionOutcome::ConsumerEndedEarly)
                    );
                    assert_eq!(items.try_recv(), Ok(tail));
                } else {
                    for queued in b'A'..tail[0] {
                        assert_eq!(owner.next().await, Some(queued));
                    }
                    assert_eq!(owner.next().await, Some(tail[1]));
                    assert_eq!(owner.next().await, None);
                    assert_eq!(
                        owner.as_mut().wait().await,
                        Some(ConnectionOutcome::Drained)
                    );
                }
            }
        }
    }};
}

#[test]
fn forwarding_recovers_or_releases_the_blocked_item() {
    assert!(try_finish(pin!(async { check_forwarding!(&App::default()) })).is_ok());
}

macro_rules! check_borrowed_factories {
    ($app:expr) => {{
        let config = std::rc::Rc::new(7_u8);
        let producer = stream::connect_with(NonZeroUsize::MIN, |mut output| {
            let item = *config;
            async move { output.send(item).await.unwrap() }
        });
        let mut owner = pin!(producer.start($app, |input| {
            let offset = *config;
            input.map(move |item| Ok::<_, ()>(item + offset))
        }));
        drop(config);
        assert_eq!(owner.next().await, Some(14));
        assert_eq!(owner.next().await, None);
        assert_eq!(owner.wait().await, Some(ConnectionOutcome::Drained));
    }};
}

#[test]
fn factories_borrow_local_configuration() {
    block_on(async { check_borrowed_factories!(&App::default()) });
}

macro_rules! run_cases {
    ($app:expr) => {{
        for fail in [false, true] {
            for recover in [false, true] {
                let (left, lines, sent, gate) = log();
                let (_, open) = bounded(1);
                let mut left_owner = pin!(
                    stream::connect_with(NonZeroUsize::MIN, |mut output| async move {
                        forward_log(&mut output, lines, sent).await
                    })
                    .start($app, |input| records(
                        input,
                        gate,
                        AfterThird::Exit(open)
                    ))
                );

                let (right, lines, sent, gate) = log();
                let (exit, ending) = bounded(1);
                let (blocked, waiting) = bounded(1);
                let (recovered, rejected) = bounded(1);
                let (finish, cleanup) = bounded(1);
                let shutdown = Shutdown {
                    blocked,
                    recovered,
                    cleanup,
                    recover,
                };
                let [(a, first), (b, second), (c, last)] = (*b"ABC").map(prefilled_inbox);
                let (read, reads) = bounded(3);
                let source = [first, second, last]
                    .into_iter()
                    .inspect(move |_| read.try_send(()).unwrap());
                let mut owner = pin!(
                    stream::connect_with(NonZeroUsize::MIN, |mut output| async move {
                        forward_log(&mut output, lines, sent).await;
                        shutdown.publish(output, source).await;
                    })
                    .start($app, |input| records(
                        input,
                        gate,
                        AfterThird::Exit(ending)
                    ))
                );

                let fresh = read_feeds(left_owner.as_mut(), owner.as_mut(), left, right).await;
                assert_eq!(
                    left_owner.as_mut().wait().await,
                    Some(ConnectionOutcome::Drained)
                );
                try_finish(pin!(owner.as_mut().wait())).expect_err("B must block");
                waiting.recv().await.unwrap();
                assert_eq!(reads.len(), 2);
                assert!(!a.is_closed() && !b.is_closed() && !c.is_closed());

                let original: Cause = Arc::from("right consumer failed");
                if fail {
                    exit.try_send(original.clone()).unwrap();
                } else {
                    exit.close();
                }
                try_finish(pin!(owner.as_mut().wait())).expect_err("cleanup still gated");
                let unsent = rejected.recv().await.unwrap();
                a.closed().await;
                if recover {
                    let item = unsent.unwrap();
                    assert_eq!(item.try_recv(), Ok(b'B'));
                    assert!(!b.is_closed());
                    drop(item);
                } else {
                    assert!(unsent.is_none());
                    // Interrupt a read after the cause has been recorded.
                    try_finish(pin!(owner.next())).expect_err("EOF must wait for cleanup");
                }
                assert!(b.is_closed());
                assert!(!c.is_closed());
                assert!(poll_once(owner.as_mut().wait()).await.is_none());
                finish.try_send(()).unwrap();
                let outcome = owner.as_mut().wait().await.unwrap();
                if fail {
                    let ConnectionOutcome::ConsumerFailed(error) = outcome else {
                        panic!("missing consumer failure: {outcome:?}");
                    };
                    assert!(Arc::ptr_eq(&error, &original));
                } else {
                    assert_eq!(outcome, ConnectionOutcome::ConsumerEndedEarly);
                }
                assert_eq!(reads.len(), 2);
                assert!(c.is_closed() && finish.is_closed());
                assert_eq!(fresh, 22);
                assert_eq!(owner.as_mut().wait().await, None);
                assert_eq!(owner.next().await, None);
            }
        }

        // A consumer can return a final result after it closes its input.
        let (notify, observed) = bounded(1);
        let mut owner = pin!(
            stream::connect_with(NonZeroUsize::MIN, |output| async move {
                output.closed().await;
                notify.try_send(b'Z').unwrap();
            })
            .start($app, |input: stream::StageInput<()>| {
                drop(input);
                observed.map(Ok::<_, ()>)
            })
        );
        assert_eq!(owner.next().await, Some(b'Z'));
        assert_eq!(
            owner.wait().await,
            Some(ConnectionOutcome::ConsumerEndedEarly)
        );

        // A final result can keep the consumer alive after its only input
        // is gone. Check both orders of producer close and input drop.
        for (producer_first, consume) in [(false, false), (true, false), (true, true)] {
            let (held, item) = prefilled_inbox(b'A');
            let (sent, queued) = bounded(1);
            let mut owner = pin!(
                stream::connect_with(NonZeroUsize::MIN, |mut output| async move {
                    output.send(item).await.unwrap();
                    sent.try_send(output.closed()).unwrap();
                    if !producer_first {
                        output.closed().await;
                    }
                })
                .start($app, |input| {
                    async move {
                        let closed = queued.recv().await.unwrap();
                        if producer_first {
                            closed.await;
                        }
                        if consume {
                            let mut input = pin!(input);
                            assert_eq!(input.next().await.unwrap().try_recv(), Ok(b'A'));
                        } else {
                            drop(input);
                        }
                        Ok::<_, ()>(b'Z')
                    }
                    .into_stream()
                })
            );
            assert_eq!(owner.next().await, Some(b'Z'));
            assert!(held.is_closed());
            let expected = if consume {
                ConnectionOutcome::Drained
            } else {
                ConnectionOutcome::ConsumerEndedEarly
            };
            assert_eq!(owner.wait().await, Some(expected));
        }

        // Keep a listener alive past owner drop. It must wake without
        // retaining the queued item, even if we never poll it again.
        let (item, queued) = prefilled_inbox(b'A');
        let (observe, listener) = bounded(1);
        let mut owner = Box::pin(
            stream::connect_with(NonZeroUsize::MIN, |mut output| async move {
                output.send(queued).await.unwrap();
                observe.try_send(output.closed()).unwrap();
                output.closed().await;
            })
            .start($app, |input| {
                futures_util::stream::pending()
                    .chain(input)
                    .map(Ok::<_, ()>)
            }),
        );
        assert!(poll_once(owner.next()).await.is_none());
        let mut closed = pin!(listener.recv().await.unwrap());
        let wake = join_notification(&mut closed);
        assert!(!item.is_closed());
        drop(owner);
        wake.recv().await.unwrap();
        item.closed().await;
        closed.await;
    }};
}

macro_rules! check_empty_queue_exit {
    ($app:expr) => {{
        for error in [None, Some("consumer")] {
            let (cleanup, consumer_alive) = bounded::<()>(1);
            let mut owner = pin!(
                stream::connect_with(NonZeroUsize::MIN, |mut output| async move {
                    // Wait for the stream to drop. Input closure alone can wake
                    // the producer before the consumer returns EOF or its error.
                    cleanup.closed().await;
                    assert_eq!(output.send(b'A').await, Err(b'A'));
                    output.fail("cleanup");
                })
                .start($app, |input| {
                    let mut input = Some(input);
                    poll_fn(move |_| {
                        assert!(!consumer_alive.is_closed());
                        drop(input.take());
                        Poll::Ready(error.map(Err::<(), _>))
                    })
                })
            );
            let expected = error.map_or(
                ConnectionOutcome::ConsumerEndedEarly,
                ConnectionOutcome::ConsumerFailed,
            );
            assert_eq!(owner.as_mut().wait().await, Some(expected));
            assert_eq!(owner.as_mut().wait().await, None);
            assert_eq!(owner.next().await, None);
        }
    }};
}

#[test]
fn dropping_an_unstarted_builder_releases_queued_input() {
    let (held, item) = prefilled_inbox(b'A');
    let mut listener = None;
    let builder: stream::ProducerBuilder<_, _, ()> =
        stream::connect_with(NonZeroUsize::MIN, |mut output| {
            block_on(output.send(item)).unwrap();
            listener = Some(output.closed());
            core::future::ready(())
        });
    let mut closed = pin!(listener.unwrap());
    let wake = join_notification(&mut closed);
    assert!(!held.is_closed());
    drop(builder);
    assert!(held.is_closed());
    assert!(wake.try_recv().is_ok());
    block_on(closed);
}

#[test]
fn empty_queue_exit_precedes_cleanup_failure() {
    block_on(async { check_empty_queue_exit!(&App::default()) });
}

#[test]
fn inline() {
    // Every inline wake and release must happen on this thread.
    assert!(try_finish(pin!(async { run_cases!(&App::default()) })).is_ok());
}

#[test]
fn consumer_failure_wakes_idle_forwarding_before_more_input_arrives() {
    let (feed, source) = bounded(1);
    let mut source = pin!(source);
    {
        let borrowed = source.as_mut();
        let mut owner = pin!(
            stream::connect_with(NonZeroUsize::MIN, |mut output| async move {
                output.forward(borrowed).await.unwrap()
            })
            .start(&App::default(), |input| input
                .take(0)
                .map(Ok)
                .chain(stream::once(Err("stop"))))
        );
        let mut wait = pin!(owner.as_mut().wait());
        let wake = join_notification(&mut wait);
        wake.try_recv().unwrap();
        feed.try_send(b'C').unwrap();
        assert_eq!(
            block_on(wait),
            Some(ConnectionOutcome::ConsumerFailed("stop"))
        );
    }
    assert_eq!(source.try_recv(), Ok(b'C'));
}

#[test]
fn only_the_outer_error_ends_the_consumer() {
    let cause = String::from("cannot continue");
    let mut owner = pin!(
        stream::connect_with(NonZeroUsize::MIN, |mut output| async move {
            output.send(Err::<u8, _>("bad record")).await.unwrap()
        })
        .start(&App::default(), |input| input
            .map(Ok)
            .chain(stream::once(Err(cause.as_str()))))
    );
    assert_eq!(block_on(owner.next()), Some(Err("bad record")));
    assert_eq!(block_on(owner.next()), None);
    assert_eq!(
        block_on(owner.as_mut().wait()),
        Some(ConnectionOutcome::ConsumerFailed(cause.as_str()))
    );
}

#[test]
fn a_borrowed_source_resumes_at_c_after_recovering_or_dropping_b() {
    for recover in [false, true] {
        let [(a, first), (b, second), (c, last)] = (*b"ABC").map(prefilled_inbox);
        let mut source = [first, second, last].into_iter();
        let (recovered, rejected) = bounded(1);
        let (blocked, waiting) = bounded(1);
        let (finish, cleanup) = bounded(1);
        let shutdown = Shutdown {
            blocked,
            recovered,
            cleanup,
            recover,
        };
        {
            let mut owner = pin!(
                stream::connect_with(NonZeroUsize::MIN, |output| shutdown
                    .publish(output, source.by_ref()))
                .start(&App::default(), |input| input.take(0).map(Ok::<_, ()>))
            );
            try_finish(pin!(owner.as_mut().wait())).expect_err("producer still cleaning up");
            waiting.try_recv().unwrap();
            assert!(a.is_closed());
            let item = rejected.try_recv().unwrap();
            assert_eq!(item.is_some(), recover);
            drop(item);
            assert!(b.is_closed());
            finish.try_send(()).unwrap();
            assert_eq!(
                block_on(owner.as_mut().wait()),
                Some(ConnectionOutcome::ConsumerEndedEarly)
            );
        }
        assert!(!c.is_closed());
        assert_eq!(source.next().unwrap().try_recv(), Ok(b'C'));
        assert!(source.next().is_none());
    }
}

#[cfg(any(feature = "tokio", feature = "smol"))]
macro_rules! cases {
    (true, $worker:literal) => {
        #[test]
        fn factories_borrow_local_configuration() {
            run(1, async |app| check_borrowed_factories!(&*app));
        }

        #[test]
        fn forwarding_recovers_or_releases_the_blocked_item() {
            run(1, async |app| check_forwarding!(&*app));
        }

        #[test]
        fn shutdown() {
            run(2, async |app| run_cases!(&*app));
        }

        #[test]
        fn empty_queue_exit_precedes_cleanup_failure() {
            run(2, async |app| check_empty_queue_exit!(&*app));
        }
    };
}

#[cfg(any(feature = "tokio", feature = "smol"))]
crate::graph_executors::spawned_executors!(cases);
