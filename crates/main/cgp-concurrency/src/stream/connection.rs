use core::num::NonZeroUsize;
use core::pin::{Pin, pin};
use core::task::{Context, Poll};

use async_channel::{Receiver, bounded};
use cgp_handler_extra::stream::{AttachStream, CooperativeReads};
use futures_util::future::{Fuse, FutureExt};
use futures_util::{Stream, StreamExt};
use pin_project_lite::pin_project;

/// A bounded source ready to start on an inline application.
#[must_use = "call start with the application and consumer"]
pub struct ConnectionBuilder<P, T> {
    producer: P,
    receiver: Receiver<T>,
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
    }
}

impl<P: Future<Output = ()>, T> ConnectionBuilder<P, T> {
    /// Build the consumer once. Poll the returned stream to drive both stages.
    pub fn start<App: crate::HasAsyncExecutor<Executor = crate::InlineExecution>, C: Stream>(
        self,
        _app: &App,
        consumer: impl FnOnce(StageInput<T>) -> C,
    ) -> InlineConnection<P, C> {
        let Self {
            producer: forward,
            receiver,
        } = self;
        InlineConnection {
            producer: forward.fuse(),
            consumer: consumer(StageInput { receiver }),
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

pin_project! {
    /// Owns both stages created by [`connect`]. Pin it once and borrow
    /// it for each read. Only the consumer's items reach the reader.
    #[must_use = "poll the connection to drive both stages"]
    pub struct InlineConnection<P, C> {
        #[pin]
        producer: Fuse<P>,
        #[pin]
        consumer: C,
    }
}

impl<P: Future<Output = ()>, C: Stream> Stream for InlineConnection<P, C> {
    type Item = C::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        // Fuse drops the finished producer while the consumer can still
        // return queued items on later polls.
        let _ = this.producer.poll(cx);

        // Taking an item wakes a blocked send, including when the consumer
        // needs another item before it can return its own result.
        this.consumer.poll_next(cx)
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
