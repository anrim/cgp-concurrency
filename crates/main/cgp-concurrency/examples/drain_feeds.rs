use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::task::{Context, Poll};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Wake, Waker};

use async_channel::{Receiver, bounded};
use cgp_concurrency::prelude::*;
use futures_lite::future::{block_on, poll_once};
use futures_util::stream::{Stream, StreamExt, poll_fn, select, unfold};

struct Notification(AtomicBool);

impl Wake for Notification {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

pub fn main() {
    block_on(async {
        let (left_log, left_source) = bounded(1);
        let (right_log, right_source) = bounded(1);
        let feeds = [left_log, right_log];
        let mut sent = [Vec::new(), Vec::new()];
        let mut received = [Vec::new(), Vec::new()];
        let mut send = |side: usize, id| {
            feeds[side].try_send(id).unwrap();
            sent[side].push(id);
        };

        let app = ErrorOnly::<()>::default();
        let connect = |side: usize, source: Receiver<u64>| {
            // Allow one record through, then pause before taking the next.
            let (resume, permits) = bounded(1);
            resume.try_send(()).unwrap();
            let tagged = source.map(move |id| (side, id));
            let owner = stream::connect(NonZeroUsize::MIN, tagged).start(&app, |input| {
                unfold(
                    (Box::pin(input), permits),
                    |(mut input, permits)| async move {
                        // Closing the permit channel lets every subsequent record through.
                        let _ = permits.recv().await;
                        let record = input.next().await?;
                        Some((record, (input, permits)))
                    },
                )
            });
            (resume, owner)
        };

        let (resume_left, left) = connect(0, left_source);
        let (resume_right, right) = connect(1, right_source);
        let mut left = pin!(left);
        let mut right = pin!(right);
        {
            let left_done = Cell::new(false);
            let watch_left = poll_fn(|cx| {
                let item = left.as_mut().poll_next(cx);
                if matches!(item, Poll::Ready(None)) {
                    left_done.set(true);
                }
                item
            });
            let mut merged = select(watch_left, right.as_mut());
            send(0, 10);
            send(1, 20);
            for _ in 0..2 {
                let (side, id) = merged.next().await.unwrap();
                received[side].push(id);
            }
            assert_eq!(received, [vec![10], vec![20]]);

            send(0, 11);
            send(1, 21);
            assert!(poll_once(merged.next()).await.is_none());
            assert!(feeds.iter().all(|feed| feed.is_empty()));
            feeds[0].close();
            resume_left.close();
            resume_right.close();
            for _ in 0..2 {
                let (side, id) = merged.next().await.unwrap();
                received[side].push(id);
            }

            // Left reaches EOF. Right stays open and wakes the pending read.
            let wake = Arc::new(Notification(AtomicBool::new(false)));
            let waker = Waker::from(wake.clone());
            let mut next = pin!(merged.next());
            assert!(
                next.as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            assert!(left_done.get());
            assert!(!wake.0.load(Ordering::Relaxed));
            send(1, 22);
            assert!(wake.0.load(Ordering::Relaxed));
            let record = next.await.unwrap();
            assert_eq!(record, (1, 22));
            received[1].push(record.1);

            feeds[1].close();
            assert_eq!(merged.next().await, None);
        }
        assert_eq!(received, sent);
        assert_eq!(left.as_mut().wait().await, Some(ConnectionOutcome::Drained));
        assert_eq!(
            right.as_mut().wait().await,
            Some(ConnectionOutcome::Drained)
        );
    });
}
