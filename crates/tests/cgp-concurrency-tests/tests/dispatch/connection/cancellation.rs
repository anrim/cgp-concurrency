//! Control shutdown order independently of the executor driving the stages.
use core::future::pending;
use core::num::NonZeroUsize;
use core::pin::pin;

use async_channel::bounded;
use cgp_concurrency::stream::{self, Connection, ConnectionOutcome};
use cgp_concurrency_tests::{join_notification, prefilled_inbox};
use futures_lite::future::poll_once;
use futures_util::StreamExt;

macro_rules! cases {
    ($spawned:literal, $worker:literal) => {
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
                assert_eq!(
                    owner.as_mut().wait().await,
                    Some(ConnectionOutcome::ProducerFailed("source"))
                );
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
                    assert_eq!(
                        owner.as_mut().wait().await,
                        Some(ConnectionOutcome::ProducerFailed("source"))
                    );
                    assert_eq!(owner.as_mut().wait().await, None);
                }
            });
        }
    };
}

crate::graph_executors::graph_executors!(cases);
