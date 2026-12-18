//! One unread result. Only the reader can grant the next consumer poll.
use core::pin::Pin;
use core::task::{Context, Poll, ready};

use async_channel::{Receiver, Sender, bounded};
use futures_util::Stream;
use pin_project_lite::pin_project;

use super::super::{Report, discard_queued};
use crate::runtime::discard;

pub(super) fn channel<T>() -> (Publisher<T>, Delivery<T>) {
    let (results, output) = bounded(1);
    let (delivered, receipt) = bounded(1);
    let publisher = Publisher {
        results,
        receipt,
        unread: output.clone(),
    };
    (publisher, Delivery { output, delivered })
}

pub(super) struct Publisher<T> {
    results: Sender<T>,
    receipt: Receiver<()>,
    unread: Receiver<T>,
}

impl<T> Publisher<T> {
    // The consumer must wait here, before polling its stream again.
    pub(super) async fn publish(&mut self, item: T) -> Result<(), ()> {
        if let Err(error) = self.results.try_send(item) {
            discard(error.into_inner());
            return Err(());
        }
        self.receipt.recv().await.map_err(|_| ())
    }
}

impl<T> Drop for Publisher<T> {
    fn drop(&mut self) {
        // A producer failure can interrupt publication with the reader idle.
        discard_queued(&self.unread);
    }
}

pin_project! {
    pub(super) struct Delivery<T> {
        #[pin]
        output: Receiver<T>,
        delivered: Sender<()>,
    }
}

impl<T> Delivery<T> {
    pub(super) fn poll_take<E>(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        report: &Report<E>,
    ) -> Poll<Option<T>> {
        let this = self.project();
        // Only an item returned to the reader gets a receipt.
        let item = ready!(this.output.poll_next(cx)).and_then(|item| report.deliver(item));
        if item.is_some() {
            let _ = this.delivered.try_send(());
        }
        Poll::Ready(item)
    }

    pub(super) fn close(&self) {
        discard_queued(&self.output);
        self.delivered.close();
    }
}

#[cfg(test)]
mod tests {
    use core::future::poll_fn;
    use core::pin::pin;

    use futures_lite::future::{block_on, poll_once};

    use super::*;
    use crate::stream::connection::{ConnectionOutcome, Shutdown};

    #[test]
    fn shutdown_discards_without_acknowledging_the_item() {
        for receive_first in [false, true] {
            let (mut publisher, delivery) = channel();
            let mut delivery = pin!(delivery);
            let (held, item) = bounded::<()>(1);
            let mut publish = pin!(publisher.publish(item));
            assert!(block_on(poll_once(publish.as_mut())).is_none());
            assert!(!held.is_closed());

            if receive_first {
                let shutdown = Shutdown::<()>::new();
                assert!(
                    shutdown
                        .report
                        .record(ConnectionOutcome::ConsumerEndedEarly)
                );
                let take = poll_fn(|cx| delivery.as_mut().poll_take(cx, &shutdown.report));
                assert!(block_on(take).is_none());
                assert!(held.is_closed());
                assert!(block_on(poll_once(publish.as_mut())).is_none());
            }
            delivery.close();
            assert!(held.is_closed());
            assert!(block_on(publish).is_err());
        }
    }
}
