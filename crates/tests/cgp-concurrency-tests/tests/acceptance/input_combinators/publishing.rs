//! Caller ownership at the boundary of a completed filter batch.

use core::pin::pin;
use std::rc::Rc;

use async_channel::bounded;
use futures_lite::stream::{self, StreamExt};

use super::*;
use crate::fixture::try_finish;

#[test]
fn closing_a_full_inbox_returns_the_unsent_match_and_leaves_the_batch_tail() {
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let docs = ["queued", "draft", "unsent", "", "last"].map(Document);
    let batch = block_on(Decisions::compute_async(&app, PhantomData::<Publish>, docs));
    let mut remaining = batch.into_iter();

    let (tx, rx) = bounded(1);
    tx.try_send(remaining.next().unwrap()).unwrap();
    let mut send = pin!(tx.send(remaining.next().unwrap()));
    let wake = try_finish(send.as_mut()).unwrap_err();
    wake.assert_triggered_by(|| assert!(rx.close()));

    let sent = try_finish(send).unwrap_or_else(|_| panic!("send stayed pending after closure"));
    assert_eq!(sent.unwrap_err().0, Ok(Document("unsent")));
    assert_eq!(rx.try_recv(), Ok(Ok(Document("queued"))));
    assert_eq!(
        remaining.as_slice(),
        [Err("missing title"), Ok(Document("last"))]
    );
}

#[test]
fn dropping_a_batch_stream_releases_only_undelivered_matches() {
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let titles = ["delivered", "draft", "", "waiting"].map(Rc::<str>::from);
    let [delivered, skipped, failed, waiting] = titles.each_ref().map(Rc::downgrade);
    let (tx, batches) = bounded(1);
    tx.try_send(titles.map(Document)).unwrap();

    type KeepDocument = Keep<PromoteRef<Publishable>>;

    // The input stays open. Each finite batch finishes before its first result
    // reaches the consumer, and the iterator holds the rest between polls.
    let mut results = Box::pin(
        batches
            .then(|docs| {
                FilterMap::<KeepDocument>::compute_async(&app, PhantomData::<Publish>, docs)
            })
            .flat_map(stream::iter),
    );
    let mut next = || {
        try_finish(pin!(results.next()))
            .unwrap_or_else(|_| panic!("delivery waited for another batch"))
            .expect("the current batch still has results")
    };
    let first = next().unwrap();
    assert!(skipped.upgrade().is_none());
    assert!(failed.upgrade().is_none());
    assert_eq!(next(), Err("missing title"));
    assert!(!tx.is_closed());
    assert!(waiting.upgrade().is_some());

    drop(results);
    assert!(tx.is_closed());
    assert!(waiting.upgrade().is_none());
    assert!(Rc::ptr_eq(&first.0, &delivered.upgrade().unwrap()));
}
