//! Control shutdown order independently of the executor driving the stages.
use core::future::{pending, ready};
use core::num::NonZeroUsize;
use core::pin::pin;

use async_channel::bounded;
use cgp_concurrency::stream::{self, Connection, ConnectionOutcome};
use cgp_concurrency_tests::{join_notification, prefilled_inbox, try_finish};
use futures_lite::future::poll_once;
use futures_util::{FutureExt, StreamExt};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stop {
    Producer,
    Consumer,
    EarlyExit,
    Cancel,
}

impl Stop {
    fn outcome(self) -> ConnectionOutcome<&'static str> {
        match self {
            Self::Producer => ConnectionOutcome::ProducerFailed("source"),
            Self::Consumer => ConnectionOutcome::ConsumerFailed("sink"),
            Self::EarlyExit => ConnectionOutcome::ConsumerEndedEarly,
            Self::Cancel => ConnectionOutcome::Cancelled,
        }
    }
}

macro_rules! cases {
    ($spawned:literal, $worker:literal) => {
        #[test]
        fn producer_failure_stops_a_filter_before_the_next_queued_record() {
            run(1, async |app| {
                let (handoff, endpoint) = bounded(1);
                let (archive, records) = bounded(2);
                let (held, second) = prefilled_inbox(b'B');
                let owner =
                    stream::connect_with(NonZeroUsize::new(2).unwrap(), |mut output| async move {
                        output.send(prefilled_inbox(b'A').1).await.unwrap();
                        output.send(second).await.unwrap();
                        let closed = output.closed();
                        handoff.try_send(output).unwrap();
                        closed.await;
                    })
                    .start(&*app, |input| {
                        input.filter_map(move |item| {
                            let id = item.try_recv().unwrap();
                            archive.try_send(id).unwrap();
                            let endpoint = endpoint.clone();
                            async move {
                                if id == b'A' {
                                    endpoint.recv().await.unwrap().fail("source");
                                }
                                // Skipping A asks for B inside this same consumer poll.
                                None::<Result<(), _>>
                            }
                        })
                    });
                let mut owner = pin!(owner);
                assert_eq!(owner.next().await, None);
                assert_eq!(
                    owner.as_mut().wait().await,
                    Some(ConnectionOutcome::ProducerFailed("source"))
                );
                assert!(held.is_closed());
                assert_eq!(records.try_recv(), Ok(b'A'));
                assert!(records.is_empty());
                assert_eq!(owner.as_mut().wait().await, None);
            });
        }

        #[test]
        fn unread_output_pauses_only_an_inline_producer() {
            run(1, async |app| {
                let (release, gate) = bounded(1);
                let (publish, published) = bounded(1);
                let owner = stream::connect_with(NonZeroUsize::MIN, |mut output| async move {
                    output.send(b'A').await.unwrap();
                    gate.recv().await.unwrap();
                    output.fail("source");
                })
                .start(&*app, |input| {
                    input
                        .inspect(move |_| publish.try_send(()).unwrap())
                        .map(Ok)
                });
                let mut owner = pin!(owner);
                assert!(poll_once(owner.as_mut().wait()).await.is_none());
                published.recv().await.unwrap();
                release.try_send(()).unwrap();
                if !$spawned {
                    assert!(poll_once(owner.as_mut().wait()).await.is_none());
                    assert_eq!(release.len(), 1);
                    assert_eq!(owner.next().await, Some(b'A'));
                }
                assert_eq!(
                    owner.as_mut().wait().await,
                    Some(ConnectionOutcome::ProducerFailed("source"))
                );
                assert_eq!(owner.next().await, None);
            });
        }

        #[test]
        fn producer_failure_wakes_a_read_blocked_in_a_handler() {
            run(1, async |app| {
                let (handoff, endpoint) = bounded(1);
                let (finish, cleanup) = bounded(1);
                let (start, started) = bounded(1);
                let (held, item) = prefilled_inbox(b'A');
                let mut owner = pin!(
                    stream::connect_with(NonZeroUsize::MIN, |mut output| async move {
                        output.send(item).await.unwrap();
                        handoff.try_send(output).unwrap();
                        cleanup.recv().await.unwrap();
                    })
                    .start(&*app, |input| input.then(move |item| {
                        start.try_send(()).unwrap();
                        async move {
                            pending::<()>().await;
                            Ok(item)
                        }
                    }))
                );
                {
                    let mut read = owner.next();
                    let wake = join_notification(&mut read);
                    started.recv().await.unwrap();
                    let output = endpoint.recv().await.unwrap();
                    assert!(wake.is_empty());
                    output.fail("source");
                    if !$spawned {
                        assert!(!wake.is_empty());
                    }
                    wake.recv().await.unwrap();
                    assert!(poll_once(read).await.is_none());
                }
                held.closed().await;
                finish.try_send(()).unwrap();
                assert_eq!(owner.as_mut().wait().await, Some(Stop::Producer.outcome()));
                assert!(owner.next().await.is_none());
            });
        }

        #[test]
        fn producer_failure_during_a_handler_stops_delivery() {
            run(1, async |app| {
                for handler_ready in [true, false] {
                    let (handoff, endpoint) = bounded(1);
                    let mut owner = pin!(
                        stream::connect_with(NonZeroUsize::MIN, |mut output| async move {
                            output.send(b'A').await.unwrap();
                            handoff.try_send(output).unwrap();
                        })
                        .start(&*app, |input| input.then(move |item| {
                            let endpoint = endpoint.clone();
                            async move {
                                endpoint.recv().await.unwrap().fail("source");
                                if !handler_ready {
                                    pending::<()>().await;
                                }
                                Ok(item)
                            }
                        }))
                    );
                    assert_eq!(owner.next().await, None);
                    assert_eq!(owner.as_mut().wait().await, Some(Stop::Producer.outcome()));
                    assert_eq!(owner.as_mut().wait().await, None);
                }
            });
        }

        #[test]
        fn failure_and_cancellation_with_unread_output() {
            run(1, async |app| {
                for (first, retry_read) in [
                    (Stop::Producer, false),
                    (Stop::Producer, true),
                    (Stop::Cancel, false),
                ] {
                    let (handoff, endpoint) = bounded(1);
                    let (finish, cleanup) = bounded(1);
                    let (published, ready) = bounded(1);
                    let (held, item) = prefilled_inbox(b'A');
                    let mut owner = pin!(
                        stream::connect_with(NonZeroUsize::MIN, |mut output| async move {
                            output.send(item).await.unwrap();
                            // Retain the real endpoint so a late failure still reaches
                            // the connection even if the producer task has exited.
                            handoff.try_send(output).unwrap();
                            cleanup.recv().await.unwrap();
                        })
                        .start(&*app, |input| input
                            .inspect(move |_| published.try_send(()).unwrap())
                            .map(Ok))
                    );
                    assert!(poll_once(owner.as_mut().wait()).await.is_none());
                    ready.recv().await.unwrap();
                    let output = endpoint.recv().await.unwrap();
                    assert!(!held.is_closed());
                    if first == Stop::Producer {
                        {
                            let mut wait = pin!(owner.as_mut().wait());
                            let wake = join_notification(&mut wait);
                            output.fail("source");
                            wake.recv().await.unwrap();
                        }
                        if retry_read {
                            // A read after failure must not return the held item.
                            assert!(poll_once(owner.next()).await.is_none());
                        }
                        assert!(poll_once(owner.as_mut().cancel()).await.is_none());
                        assert!(held.is_closed());
                        finish.try_send(()).unwrap();
                    } else {
                        // Even an unpolled cancellation wait signals immediately.
                        drop(owner.as_mut().cancel());
                        output.fail("source");
                    }
                    assert_eq!(owner.as_mut().wait().await, Some(first.outcome()));
                    assert!(held.is_closed() && finish.is_closed());
                    assert!(owner.next().await.is_none());
                    assert_eq!(owner.as_mut().wait().await, None);
                }
            });
        }

        #[test]
        fn cancel_keeps_delivered_and_archived_records() {
            run(1, async |app| {
                let (archive, records) = bounded(2);
                let (sent, archived) = bounded(1);
                let (a, first) = prefilled_inbox(b'A');
                let (b, last) = prefilled_inbox(b'B');
                let source = stream::iter([(b'A', first), (b'B', last)]);
                let mut owner = pin!(stream::connect(NonZeroUsize::MIN, source).start(
                    &*app,
                    |input| input.inspect(move |(id, _)| {
                        archive.try_send(*id).unwrap();
                        if *id == b'B' {
                            sent.try_send(()).unwrap();
                        }
                    }),
                ));
                let (_, delivered) = owner.next().await.unwrap();
                // Inline the wait can only make progress after yielding its
                // exclusive borrow to a read or a cancellation request.
                assert!(poll_once(owner.as_mut().wait()).await.is_none());
                archived.recv().await.unwrap();
                assert!(poll_once(owner.as_mut().wait()).await.is_none());
                assert!(!b.is_closed());
                owner.as_mut().request_cancel();
                if !$spawned {
                    assert!(b.is_closed());
                }
                assert_eq!(
                    owner.as_mut().wait().await,
                    Some(ConnectionOutcome::Cancelled)
                );
                assert!(b.is_closed() && !a.is_closed());
                assert_eq!(delivered.try_recv(), Ok(b'A'));
                assert_eq!(records.try_recv(), Ok(b'A'));
                assert_eq!(records.try_recv(), Ok(b'B'));
                assert_eq!(owner.as_mut().wait().await, None);
                assert!(owner.next().await.is_none());
            });
        }

        #[test]
        fn stop_with_a_blocked_send_or_receive() {
            run(1, async |app| {
                for full in [false, true] {
                    for cancel in [false, true] {
                        let (producer, sent) = bounded(1);
                        let (consumer, waiting) = bounded(1);
                        let (a, first) = prefilled_inbox(b'A');
                        let (b, second) = prefilled_inbox(b'B');
                        let owner =
                            stream::connect_with(NonZeroUsize::MIN, |mut output| async move {
                                if full {
                                    output.send(first).await.unwrap();
                                    let mut send = pin!(output.send(second));
                                    assert!(poll_once(send.as_mut()).await.is_none());
                                    producer.try_send(()).unwrap();
                                    assert!(send.await.is_err());
                                } else {
                                    producer.try_send(()).unwrap();
                                    output.closed().await;
                                }
                            })
                            .start(&*app, |input| {
                                async move {
                                    let mut input = pin!(input);
                                    if full {
                                        consumer.try_send(()).unwrap();
                                        pending().await
                                    } else {
                                        let mut read = pin!(input.next());
                                        assert!(poll_once(read.as_mut()).await.is_none());
                                        consumer.try_send(()).unwrap();
                                        Ok::<_, ()>(read.await)
                                    }
                                }
                                .into_stream()
                            });
                        let mut owner = Box::pin(owner);
                        try_finish(pin!(owner.as_mut().wait())).expect_err("both stages blocked");
                        sent.recv().await.unwrap();
                        waiting.recv().await.unwrap();
                        assert!(!a.is_closed() && !b.is_closed());
                        if cancel {
                            assert_eq!(
                                owner.as_mut().cancel().await,
                                Some(ConnectionOutcome::Cancelled)
                            );
                            assert!(sent.is_closed() && waiting.is_closed());
                            assert!(a.is_closed() && b.is_closed());
                            assert_eq!(owner.as_mut().cancel().await, None);
                            assert!(owner.next().await.is_none());
                        }
                        drop(owner);
                        if !$spawned {
                            assert!(sent.is_closed() && waiting.is_closed());
                        }
                        assert!(sent.recv().await.is_err() && waiting.recv().await.is_err());
                        a.closed().await;
                        b.closed().await;
                    }
                }
            });
        }

        #[test]
        fn cancel_releases_three_queued_items_and_one_pending_send() {
            run(1, async |app| {
                let (feed, source) = bounded(5);
                let unread = source.clone();
                let held = (*b"ABCDE").map(|id| {
                    let (probe, item) = prefilled_inbox(id);
                    feed.try_send(item).unwrap();
                    probe
                });
                let (blocked, waiting) = bounded(1);
                let producer =
                    stream::connect_with(NonZeroUsize::new(3).unwrap(), |mut output| async move {
                        let mut forward = pin!(output.forward(source));
                        assert!(poll_once(forward.as_mut()).await.is_none());
                        blocked.try_send(()).unwrap();
                        let _ = forward.await;
                    });
                let mut owner = pin!(producer.start(&*app, |input| {
                    futures_util::stream::pending()
                        .chain(input)
                        .map(Ok::<_, ()>)
                }));
                try_finish(pin!(owner.as_mut().wait())).expect_err("consumer is paused");
                waiting.recv().await.unwrap();
                assert_eq!(unread.len(), 1);
                assert!(held.iter().all(|probe| !probe.is_closed()));

                assert_eq!(
                    owner.as_mut().cancel().await,
                    Some(ConnectionOutcome::Cancelled)
                );
                assert!(held[..4].iter().all(|probe| probe.is_closed()));
                assert!(!held[4].is_closed());
                assert_eq!(unread.try_recv().unwrap().try_recv(), Ok(b'E'));
                assert!(owner.next().await.is_none());
                assert_eq!(owner.wait().await, None);
            });
        }

        #[test]
        fn dropping_owner_releases_an_uncollected_error_with_a_retained_sender() {
            run(1, async |app| {
                let (handoff, endpoint) = bounded(1);
                let (held, error) = prefilled_inbox("sink");
                let owner = stream::connect_with(NonZeroUsize::MIN, |mut output| async move {
                    output.send(()).await.unwrap();
                    handoff.try_send(output).unwrap();
                })
                .start(&*app, |input| {
                    input.map(move |()| Err::<(), _>(error.clone()))
                });
                let mut owner = Box::pin(owner);
                assert_eq!(owner.next().await, None);
                let mut sender = endpoint.recv().await.unwrap();
                assert!(!held.is_closed());
                drop(owner);
                assert!(held.is_closed());
                assert_eq!(sender.send(()).await, Err(()));
            });
        }

        #[test]
        fn cancellation_after_eof_preserves_the_uncollected_outcome() {
            run(1, async |app| {
                let mut owner = pin!(
                    stream::connect(NonZeroUsize::MIN, stream::once(b'A'))
                        .start(&*app, |input| input)
                );
                assert_eq!(owner.next().await, Some(b'A'));
                assert_eq!(owner.next().await, None);

                owner.as_mut().request_cancel();
                assert_eq!(
                    owner.as_mut().wait().await,
                    Some(ConnectionOutcome::Drained)
                );
                assert_eq!(owner.as_mut().cancel().await, None);
            });
        }

        #[test]
        fn first_cause_survives_interrupted_cleanup() {
            use Stop::*;
            run(1, async |app| {
                for (left, right) in [
                    (Producer, Consumer),
                    (Producer, EarlyExit),
                    (Producer, Cancel),
                    (Consumer, Cancel),
                    (EarlyExit, Cancel),
                ] {
                    for (first, second) in [(left, right), (right, left)] {
                        let (fail, failure) = bounded(1);
                        let (finish, cleanup) = bounded(1);
                        let (exit, events) = bounded(1);
                        let (reported, observed) = bounded(1);
                        let mut owner = pin!(
                            stream::connect_with(NonZeroUsize::MIN, |output| async move {
                                if failure.recv().await.is_ok() {
                                    output.fail("source");
                                    reported.try_send(()).unwrap();
                                }
                                let _ = cleanup.recv().await;
                            })
                            .start(&*app, |input: stream::StageInput<u8>| {
                                let mut input = Some(input);
                                events
                                    .take(1)
                                    .filter_map(move |error: Option<&'static str>| {
                                        drop(input.take());
                                        ready(error.map(Err::<(), _>))
                                    })
                            })
                        );
                        try_finish(pin!(owner.as_mut().wait())).expect_err("both gates closed");
                        for event in [first, second] {
                            let accepted = match event {
                                Producer => fail.try_send(()).is_ok(),
                                Consumer => exit.try_send(Some("sink")).is_ok(),
                                EarlyExit => exit.try_send(None).is_ok(),
                                Cancel => {
                                    owner.as_mut().request_cancel();
                                    true
                                }
                            };
                            // Only a later signal to a stopped stage can be rejected.
                            if !accepted {
                                assert_eq!(event, second);
                                assert!(first == Cancel || first == Producer);
                            }
                            if first != Cancel {
                                try_finish(pin!(owner.as_mut().wait())).expect_err("cleanup gated");
                                // The stream is dropped only after its outcome is fixed.
                                exit.closed().await;
                                if event == Producer {
                                    observed.recv().await.unwrap();
                                }
                            }
                        }
                        if first != Cancel {
                            fail.close();
                            assert!(poll_once(owner.as_mut().wait()).await.is_none());
                            finish.try_send(()).unwrap();
                        }
                        assert_eq!(
                            owner.as_mut().wait().await,
                            Some(first.outcome()),
                            "{first:?} then {second:?}"
                        );
                        assert!(finish.is_closed() && exit.is_closed());
                        assert_eq!(owner.as_mut().wait().await, None);
                        assert_eq!(owner.next().await, None);
                    }
                }
            });
        }
    };
}

crate::graph_executors::graph_executors!(cases);
