//! Control two independent feeds through the fresh record on the right.
use core::pin::{Pin, pin};
use core::task::{Poll, ready};
use std::sync::Arc;

use async_channel::{Receiver, Sender, bounded};
use cgp_concurrency::stream::{self, StageSender, Stream};
use cgp_concurrency_tests::{join_notification, prefilled_inbox};
use futures_lite::future::poll_once;
use futures_util::stream::{StreamExt, poll_fn, select};

pub(super) type Item = Receiver<u8>;
pub(super) type Cause = Arc<str>;

pub(super) enum AfterThird {
    Exit(Receiver<Cause>),
    Receive(Sender<Receiver<()>>),
}

pub(super) struct Log {
    feed: Sender<u8>,
    sent: Receiver<u8>,
    resume: Sender<()>,
}

pub(super) fn log() -> (Log, Receiver<u8>, Sender<u8>, Receiver<()>) {
    let (feed, lines) = bounded(1);
    let (signal, sent) = bounded(1);
    let (resume, gate) = bounded(1);
    (Log { feed, sent, resume }, lines, signal, gate)
}

pub(super) async fn forward_log(
    output: &mut StageSender<Item, Cause>,
    lines: Receiver<u8>,
    sent: Sender<u8>,
) {
    while let Ok(id) = lines.recv().await {
        output.send(prefilled_inbox(id).1).await.unwrap();
        sent.try_send(id).unwrap();
    }
}

// Pause each consumer after one record. The right consumer either waits
// for its own exit or blocks on the next input after the fresh record.
pub(super) fn records(
    input: stream::StageInput<Item>,
    gate: Receiver<()>,
    after: AfterThird,
) -> impl Stream<Item = Result<u8, Cause>> {
    let mut input = Box::pin(input);
    let mut gate = Box::pin(gate);
    let (mut exit, probe) = match after {
        AfterThird::Exit(exit) => (Some(Box::pin(exit)), None),
        AfterThird::Receive(probe) => (None, Some(probe)),
    };
    let mut count = 0;
    poll_fn(move |cx| {
        if count == 1 {
            ready!(gate.as_mut().poll_next(cx));
        }
        if count >= 3 {
            if let Some(exit) = &mut exit {
                return exit.as_mut().poll_next(cx).map(|cause| cause.map(Err));
            }
            if count == 3 {
                let probe = probe.as_ref().unwrap();
                probe
                    .try_send(join_notification(&mut input.next()))
                    .unwrap();
                count += 1;
            }
            return Poll::Pending;
        }
        let item = ready!(input.as_mut().poll_next(cx));
        count += 1;
        Poll::Ready(item.map(|item| Ok(item.try_recv().unwrap())))
    })
}

pub(super) async fn read_feeds(
    left: Pin<&mut impl Stream<Item = u8>>,
    right: Pin<&mut impl Stream<Item = u8>>,
    a: Log,
    b: Log,
) -> u8 {
    let observed = left.map(Some).chain(stream::once(None));
    let mut merged = select(observed, right.map(Some));
    a.feed.try_send(10).unwrap();
    b.feed.try_send(20).unwrap();
    let mut first = [merged.next().await, merged.next().await];
    first.sort();
    assert_eq!(first, [Some(Some(10)), Some(Some(20))]);
    assert_eq!(a.sent.recv().await, Ok(10));
    assert_eq!(b.sent.recv().await, Ok(20));
    a.feed.try_send(11).unwrap();
    b.feed.try_send(21).unwrap();
    assert!(poll_once(merged.next()).await.is_none());
    assert_eq!(a.sent.recv().await, Ok(11));
    assert_eq!(b.sent.recv().await, Ok(21));
    a.feed.close();
    a.resume.close();
    assert_eq!(merged.next().await, Some(Some(11)));
    assert_eq!(merged.next().await, Some(None));
    b.resume.close();
    assert_eq!(merged.next().await, Some(Some(21)));
    let mut next = pin!(merged.next());
    assert!(poll_once(next.as_mut()).await.is_none());
    b.feed.try_send(22).unwrap();
    let fresh = next.await.unwrap().unwrap();
    assert_eq!(b.sent.recv().await, Ok(22));
    fresh
}
