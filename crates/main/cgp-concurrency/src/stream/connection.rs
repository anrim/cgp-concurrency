use core::future::poll_fn;
use core::num::NonZeroUsize;
use core::pin::{Pin, pin};
use core::task::{Context, Poll, ready};

use async_channel::{Receiver, Sender, bounded};
use cgp_handler_extra::stream::{AttachStream, CooperativeReads};
use futures_util::{Stream, StreamExt};
use pin_project_lite::pin_project;

/// A bounded source ready to start on an inline application.
#[must_use = "call start with the application and consumer"]
pub struct ConnectionBuilder<P, T> {
    producer: P,
    receiver: Receiver<T>,
    queue: Sender<T>,
}

/// Run two stream stages in the reader's task with a bounded queue between them.
///
/// Pass the first stage's output as `producer`. The second stage receives a
/// single [`StageInput`]. Its closure runs once at construction. Polling the
/// returned stream drives both stages, which may borrow local, non-`Send` data.
///
/// A slot counts from enqueue until the second stage takes the item. While
/// the queue is full, the connection can hold one additional item waiting
/// to enter. It won't poll the producer again until that send succeeds.
/// Work buffered inside either stage has its own limits.
///
/// Dropping a pending read leaves both stages in the owner. Dropping the
/// owner releases its queue, pending send and both inline stages immediately.
/// After the source closes, read the remaining output and call
/// [`InlineConnection::wait`] to collect the final outcome.
/// Bind `InlineExecution` on the application. No runtime is needed.
///
/// ```rust
#[doc = include_str!("../../examples/connect_inline.rs")]
/// ```
pub fn connect<T>(
    capacity: NonZeroUsize,
    producer: impl Stream<Item = T>,
) -> ConnectionBuilder<impl Future<Output = ()>, T> {
    let (sender, receiver) = bounded(capacity.get());
    let queue = sender.clone();
    let forward = async move {
        let mut source = pin!(CooperativeReads.attach(producer));
        while let Some(item) = source.next().await {
            if sender.send(item).await.is_err() {
                break;
            }
        }
    };
    ConnectionBuilder {
        producer: forward,
        receiver,
        queue,
    }
}

impl<P: Future<Output = ()>, T> ConnectionBuilder<P, T> {
    /// Build the consumer once. Poll the returned stream to drive both stages.
    pub fn start<App: crate::HasAsyncExecutor<Executor = crate::InlineExecution>, C: Stream>(
        self,
        _app: &App,
        consumer: impl FnOnce(StageInput<T>) -> C,
    ) -> InlineConnection<P, C, T> {
        let Self {
            producer: forward,
            receiver,
            queue,
        } = self;
        InlineConnection {
            stages: Some(Stages {
                producer: forward,
                producer_closed_queue: false,
                queue,
                consumer: consumer(StageInput { receiver }),
            }),
            unread: None,
            outcome: None,
        }
    }
}

pin_project! {
    /// The receiving side of [`connect`]. Each read frees one queue slot.
    pub struct StageInput<T> {
        #[pin]
        receiver: Receiver<T>,
    }
}

impl<T> Stream for StageInput<T> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        self.project().receiver.poll_next(cx)
    }
}

/// How a connection ended. Individual output items travel through the reader.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConnectionOutcome {
    /// Both stages finished and the reader received all output.
    Drained,
    /// The consumer ended with input outstanding.
    ConsumerEndedEarly,
}

pin_project! {
    struct Stages<P, C, T> {
        #[pin]
        producer: P,
        producer_closed_queue: bool,
        #[pin]
        consumer: C,
        // A sender can inspect the queue without keeping an abandoned reader alive.
        queue: Sender<T>,
    }
}

pin_project! {
    /// Owns both stages created by [`connect`]. Pin it once and borrow
    /// it for each read or [wait](Self::wait).
    #[must_use = "poll the connection to drive both stages"]
    pub struct InlineConnection<P, C: Stream, T> {
        #[pin]
        stages: Option<Stages<P, C, T>>,
        unread: Option<C::Item>,
        outcome: Option<ConnectionOutcome>,
    }
}

impl<P: Future<Output = ()>, C: Stream, T> InlineConnection<P, C, T> {
    /// Drive shutdown without consuming output. Returns the outcome once,
    /// then `None` on subsequent waits.
    ///
    /// If output remains, the wait stays pending. It borrows the owner
    /// exclusively, so drop the wait to read again. The owner keeps the
    /// next item and both stages across interruptions. After reading to
    /// EOF, `owner.as_mut().wait().await` completes immediately.
    ///
    /// Merge two live feeds, close one, and keep reading the other.
    ///
    /// ```rust
    #[doc = include_str!("../../examples/drain_feeds.rs")]
    /// ```
    pub async fn wait(mut self: Pin<&mut Self>) -> Option<ConnectionOutcome> {
        poll_fn(|cx| {
            // Only a read can remove this item. Further polls of the wait
            // must not advance either stage while the reader is blocked.
            if self.unread.is_some() {
                return Poll::Pending;
            }
            match ready!(self.as_mut().poll_stages(cx)) {
                Some(item) => {
                    *self.as_mut().project().unread = Some(item);
                    Poll::Pending
                }
                None => Poll::Ready(self.as_mut().project().outcome.take()),
            }
        })
        .await
    }

    fn poll_stages(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<C::Item>> {
        let mut this = self.project();
        let Some(stages) = this.stages.as_mut().as_pin_mut() else {
            return Poll::Ready(None);
        };
        let stages = stages.project();
        if !stages.queue.is_closed() && stages.producer.poll(cx).is_ready() {
            // A failed send also finishes the producer. Only a successful
            // close here means the producer reached EOF before the reader left.
            *stages.producer_closed_queue = stages.queue.close();
        }
        if let Some(item) = ready!(stages.consumer.poll_next(cx)) {
            return Poll::Ready(Some(item));
        }

        // Consumer EOF alone does not prove the producer or queue drained.
        let drained = *stages.producer_closed_queue && stages.queue.is_empty();
        this.stages.set(None);
        *this.outcome = Some(if drained {
            ConnectionOutcome::Drained
        } else {
            ConnectionOutcome::ConsumerEndedEarly
        });
        Poll::Ready(None)
    }
}

impl<P: Future<Output = ()>, C: Stream, T> Stream for InlineConnection<P, C, T> {
    type Item = C::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(item) = self.as_mut().project().unread.take() {
            return Poll::Ready(Some(item));
        }
        self.poll_stages(cx)
    }
}

#[cfg(test)]
mod tests {
    use core::cell::OnceCell;

    use futures_lite::future::block_on;

    use super::*;

    #[test]
    fn pending_item_enters_the_queue_before_the_next_source_read() {
        // Observe occupancy at the source boundary without exposing queue
        // internals to callers. Repeat with more than one slot.
        for slots in [1, 3] {
            let queue = OnceCell::<Receiver<usize>>::new();
            let source = crate::stream::iter(0..slots + 2).inspect(|&index| {
                if index == slots + 1 {
                    assert_eq!(queue.get().unwrap().len(), slots);
                }
            });
            let connection = connect(NonZeroUsize::new(slots).unwrap(), source).start(
                &cgp::error::ErrorOnly::<()>::default(),
                |input| {
                    queue.set(input.receiver.clone()).unwrap();
                    input
                },
            );
            let mut reader = pin!(connection);
            for index in 0..slots + 2 {
                assert_eq!(block_on(reader.next()), Some(index));
            }
        }
    }
}
