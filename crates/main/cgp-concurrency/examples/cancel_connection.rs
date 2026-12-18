use core::num::NonZeroUsize;
use core::pin::pin;

use cgp_concurrency::prelude::*;
use futures_lite::StreamExt;
use futures_lite::future::{block_on, poll_once};

fn main() {
    let app = ErrorOnly::<()>::default();
    let records = stream::iter(["accepted", "unread", "pending"]);
    let mut feed = pin!(stream::connect(NonZeroUsize::MIN, records).start(&app, |input| input));
    block_on(async {
        let delivered = feed.next().await;
        // Normal shutdown waits for the reader to take the next result.
        assert!(poll_once(feed.as_mut().wait()).await.is_none());
        feed.as_mut().request_cancel();
        assert_eq!(
            feed.as_mut().wait().await,
            Some(ConnectionOutcome::Cancelled)
        );
        assert_eq!(delivered, Some("accepted"));
        assert_eq!(feed.next().await, None);
        assert_eq!(feed.as_mut().wait().await, None);
    });
}
