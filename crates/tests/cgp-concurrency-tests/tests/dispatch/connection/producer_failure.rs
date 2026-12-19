//! Failure stops the right feed while its producer still owns cleanup.
use core::num::NonZeroUsize;
use core::pin::pin;
use std::sync::Arc;

use async_channel::bounded;
use cgp_concurrency::stream::{self, Connection, ConnectionOutcome};
use cgp_concurrency_tests::try_finish;
use futures_util::StreamExt;

use super::App;
use super::feeds::*;

macro_rules! run_cases {
    ($app:expr) => {{
        let (left, lines, sent, gate) = log();
        let (_, open) = bounded(1);
        let mut left_owner = pin!(
            stream::connect_with(NonZeroUsize::MIN, |mut output| async move {
                forward_log(&mut output, lines, sent).await
            })
            .start($app, |input| records(input, gate, AfterThird::Exit(open)))
        );

        let (right, lines, sent, gate) = log();
        let (fail, failure) = bounded(1);
        let (finish, cleanup) = bounded(1);
        let (probe, blocked) = bounded(1);
        let (archive, accepted) = bounded(3);
        let mut owner = pin!(
            stream::connect_with(NonZeroUsize::MIN, |mut output| async move {
                forward_log(&mut output, lines, sent).await;
                output.fail(failure.recv().await.unwrap());
                cleanup.recv().await.unwrap();
            })
            .start($app, |input| records(
                input,
                gate,
                AfterThird::Receive(probe)
            )
            .inspect(move |record| {
                archive.try_send(*record.as_ref().unwrap()).unwrap();
            }))
        );

        let fresh = read_feeds(left_owner.as_mut(), owner.as_mut(), left, right).await;
        try_finish(pin!(owner.as_mut().wait())).expect_err("right input still open");
        let wake = blocked.recv().await.unwrap();
        assert!(wake.is_empty());
        let original: Cause = Arc::from("right producer failed");
        fail.try_send(original.clone()).unwrap();
        try_finish(pin!(owner.as_mut().wait())).expect_err("producer still cleaning up");
        // The queue's blocked receive has its own waker. The consumer also
        // drops the probe before the producer's cleanup gate opens.
        wake.recv().await.unwrap();
        assert!(blocked.recv().await.is_err());
        assert_eq!(
            left_owner.as_mut().wait().await,
            Some(ConnectionOutcome::Drained)
        );
        assert_eq!(fresh, 22);

        {
            let mut resumed = pin!(owner.as_mut().wait());
            try_finish(resumed.as_mut()).expect_err("cleanup still gated");
            finish.try_send(()).unwrap();
            let Some(ConnectionOutcome::ProducerFailed(error)) = resumed.await else {
                panic!("missing producer failure");
            };
            assert!(Arc::ptr_eq(&error, &original));
        }
        assert!(finish.is_closed());
        assert_eq!(owner.as_mut().wait().await, None);
        assert_eq!(owner.next().await, None);
        for id in [20, 21, 22] {
            assert_eq!(accepted.try_recv(), Ok(id));
        }
        assert!(accepted.is_empty());
    }};
}

#[test]
fn inline() {
    assert!(try_finish(pin!(async { run_cases!(&App::default()) })).is_ok());
}

#[cfg(any(feature = "tokio", feature = "smol"))]
macro_rules! cases {
    (true, $worker:literal) => {
        #[test]
        fn shutdown() {
            run(2, async |app| run_cases!(&*app));
        }
    };
}

#[cfg(any(feature = "tokio", feature = "smol"))]
crate::graph_executors::spawned_executors!(cases);
