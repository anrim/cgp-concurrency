use alloc::sync::Arc;
use core::convert::{Infallible, identity};
use core::future::poll_fn;
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::{Context, Poll, ready};

use async_channel::{Receiver, SendError, Sender, bounded};
use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent};
use futures_util::{Stream, StreamExt, TryStream, TryStreamExt};
use pin_project_lite::pin_project;

use super::{AttachStream, Calls};
use crate::runtime::{TaskFailure, discard};

mod execution;
mod owned;
pub use execution::{ConnectionItems, StartConnection, connect};
pub use owned::OwnedConnection;

/// A result stream that owns the two connected stages. Pin it once,
/// then borrow it for each read or shutdown wait.
#[must_use = "read the connection or wait for its outcome"]
pub trait Connection: Stream {
    /// Application error shared by the two stages.
    type Error;

    /// Drive shutdown without consuming output. Returns the outcome once,
    /// then `None` on subsequent waits.
    ///
    /// On normal shutdown, unread output holds the wait open. It borrows the owner
    /// exclusively. Reborrow with `owner.as_mut().wait()` and drop the
    /// pending wait to read again. The owner keeps the
    /// next item and both stages across interruptions. After reading to
    /// EOF, `owner.wait().await` completes immediately. A task failure releases unread output without another read.
    ///
    /// Merge two live feeds, close one, and keep reading the other.
    ///
    /// ```rust
    #[doc = include_str!("../../examples/drain_feeds.rs")]
    /// ```
    fn wait(self: Pin<&mut Self>) -> impl Future<Output = Option<ConnectionOutcome<Self::Error>>>;
}

/// The single producer endpoint of a [bounded connection](connect_with).
/// Each send borrows it exclusively until the send completes or is dropped.
pub struct StageSender<T> {
    sender: Sender<T>,
}

// Keep the handler context private. Only the producer's exclusive borrow
// can start a send. SendError carries the rejected item without a Debug bound.
struct Intake<'a, T>(&'a StageSender<T>);

impl<T> HasErrorType for Intake<'_, T> {
    type Error = SendError<T>;
}

#[cgp_impl(new Enqueue)]
impl<'a, T> Handler<(), T> for Intake<'a, T> {
    type Output = ();

    async fn handle(&self, _: PhantomData<()>, item: T) -> Result<(), SendError<T>> {
        self.0.sender.send(item).await
    }
}

impl<T> StageSender<T> {
    /// Wait for a queue slot. Recover the original item if intake has stopped.
    /// Dropping a pending send drops the item instead.
    pub async fn send(&mut self, item: T) -> Result<(), T> {
        Enqueue::handle(&Intake(self), PhantomData, item)
            .await
            .map_err(SendError::into_inner)
    }

    /// Wait for the queue to close. The consumer can drop its input and
    /// still produce a final result. Use [`Connection::wait`] for both exits.
    /// Keeping this future alive does not retain queued items after shutdown.
    pub fn closed(&self) -> impl Future<Output = ()> + use<T> {
        let sender = self.sender.clone();
        async move { sender.closed().await }
    }

    /// Forward one item at a time until EOF or shutdown. Recover the
    /// unsent item if a send fails. Both EOF and shutdown while waiting
    /// for input return `Ok(())`. Check [`Connection::wait`] for the outcome.
    pub async fn forward(&mut self, source: impl Stream<Item = T>) -> Result<(), T> {
        let source = source.take_until(self.sender.closed());
        // One pending send, regardless of queue capacity. A rejected send
        // ends forwarding before the adapter can read another item.
        let intake = Intake(self);
        Calls(&intake, |app, item| Enqueue::handle(app, PhantomData, item))
            .attach(source)
            .then(identity)
            .try_collect::<()>()
            .await
            .map_err(SendError::into_inner)
    }
}

pin_project! {
    // Keep each shutdown handle alive exactly as long as its stage.
    struct Stage<W, Q> {
        #[pin]
        work: W,
        queue: Q,
    }
}

/// The pair of stages supplied to the selected executor.
#[must_use]
pub struct ConnectionStages<P, C: TryStream, T> {
    producer: Stage<P, Sender<T>>,
    consumer: Stage<C, QueueGuard<T>>,
    shutdown: Shutdown<C::Error>,
}

/// A bounded stream source. Call [`start`](Self::start) with the application and consumer.
#[must_use = "call start to supply the context and consumer"]
pub struct ConnectionBuilder<P, T> {
    producer: ProducerBuilder<P, T, Infallible>,
}

/// Configure a custom producer that can recover a rejected send.
/// Pass the consumer to [`start`](ProducerBuilder::start). Both factories
/// run on the caller. Only the resulting stages run on the chosen executor.
///
/// The producer receives a [`StageSender`]. Stop after a failed send and
/// finish any cleanup before returning. Use [`StageSender::forward`] or
/// watch [`StageSender::closed`] when waiting on an open source.
///
/// The consumer returns a stream of `Result<Output, Error>`. Its first
/// `Err` ends the stage and reaches the owner's wait as
/// [`ConnectionOutcome::ConsumerFailed`]. Use a nested result for item
/// errors, or [`connect`] when every output is data.
///
/// ```rust
#[doc = include_str!("../../examples/recover_send.rs")]
/// ```
pub fn connect_with<T, E, P: Future<Output = ()>>(
    capacity: NonZeroUsize,
    producer: impl FnOnce(StageSender<T>) -> P,
) -> ProducerBuilder<P, T, E> {
    let (sender, receiver) = bounded(capacity.get());
    let queue = QueueGuard {
        receiver,
        abandoned: Arc::new(AtomicBool::new(false)),
    };
    let shutdown = Shutdown::new();
    ProducerBuilder {
        producer: Stage {
            work: producer(StageSender {
                sender: sender.clone(),
            }),
            queue: sender,
        },
        queue,
        shutdown,
    }
}

/// A custom producer ready to [start](Self::start) with a fallible consumer.
#[must_use = "call start with the application and consumer"]
pub struct ProducerBuilder<P, T, E> {
    producer: Stage<P, Sender<T>>,
    queue: QueueGuard<T>,
    shutdown: Shutdown<E>,
}

impl<P: Future<Output = ()>, T, E> ProducerBuilder<P, T, E> {
    /// Start both stages on the application's executor. The first outer
    /// error from the consumer stops the connection.
    pub fn start<App, C>(
        self,
        app: &App,
        consumer: impl FnOnce(StageInput<T>) -> C,
    ) -> <App::Executor as StartConnection<App, P, C, T>>::Owner
    where
        App: crate::HasAsyncExecutor,
        C: TryStream<Error = E>,
        App::Executor: StartConnection<App, P, C, T>,
    {
        App::Executor::start(app, self.attach(consumer))
    }

    fn attach<C: TryStream<Error = E>>(
        self,
        consumer: impl FnOnce(StageInput<T>) -> C,
    ) -> ConnectionStages<P, C, T> {
        ConnectionStages {
            producer: self.producer,
            consumer: Stage {
                work: consumer(StageInput {
                    receiver: self.queue.receiver.clone(),
                    abandoned: self.queue.abandoned.clone(),
                }),
                queue: self.queue,
            },
            shutdown: self.shutdown,
        }
    }
}

pin_project! {
    /// The receiving side of a connection. Each read frees one queue slot.
    pub struct StageInput<T> {
        #[pin]
        receiver: Receiver<T>,
        abandoned: Arc<AtomicBool>,
    }

    impl<T> PinnedDrop for StageInput<T> {
        fn drop(this: Pin<&mut Self>) {
            // Dropping input can precede the consumer's final result or error.
            // Remember who closed the queue, but decide the outcome at EOF.
            if this.receiver.close() {
                this.abandoned.store(true, Ordering::Release);
            }
        }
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
pub enum ConnectionOutcome<E = Infallible> {
    /// Both stages finished and the reader received all output.
    Drained,
    /// The consumer ended with input outstanding.
    ConsumerEndedEarly,
    /// The consumer ended with a terminal application error.
    ConsumerFailed(E),
    /// A spawned task panicked, was cancelled or lost its executor.
    TaskFailed(TaskFailure),
}

// Keep the first cause separate from output. A failure can arrive while
// the single output slot is full. Only the final wait removes the cause.
struct Shutdown<E> {
    report: Report<E>,
    cause: Receiver<ConnectionOutcome<E>>,
}

impl<E> Shutdown<E> {
    fn new() -> Self {
        let (report, cause) = bounded(1);
        Self {
            report: Report(report),
            cause,
        }
    }
}

struct Report<E>(Sender<ConnectionOutcome<E>>);

impl<E> Clone for Report<E> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<E> Report<E> {
    fn recorded(&self) -> bool {
        // The first cause occupies the slot before its sender closes.
        // After the wait collects it, the sender stays closed.
        self.0.is_full() || self.0.is_closed()
    }

    fn closed(&self) -> impl Future<Output = ()> {
        self.0.closed()
    }

    // Only the winner can start shutdown.
    fn record(&self, cause: ConnectionOutcome<E>) -> bool {
        if let Err(later) = self.0.try_send(cause) {
            discard(later.into_inner());
            false
        } else {
            self.0.close();
            true
        }
    }

    // Shutdown can win while a handler is being polled or an item is unread.
    fn deliver<T>(&self, item: T) -> Option<T> {
        if self.recorded() {
            discard(item);
            None
        } else {
            Some(item)
        }
    }
}

fn discard_queued<T>(queue: &Receiver<T>) {
    queue.close();
    while let Ok(item) = queue.try_recv() {
        discard(item);
    }
}

// The builder owns accepted input until it hands the guard to the consumer.
// A closed() listener can keep the channel alive beyond either owner.
struct QueueGuard<T> {
    receiver: Receiver<T>,
    abandoned: Arc<AtomicBool>,
}

impl<T> QueueGuard<T> {
    fn drained(&self) -> bool {
        self.receiver.is_closed()
            && self.receiver.is_empty()
            && !self.abandoned.load(Ordering::Acquire)
    }
}

impl<T> Drop for QueueGuard<T> {
    fn drop(&mut self) {
        discard_queued(&self.receiver);
    }
}

pin_project! {
    /// Owns both inline stages. Pin it once and borrow it for each read
    /// or [wait](Self::wait).
    #[must_use = "poll the connection to drive both stages"]
    pub struct InlineConnection<P, C: TryStream, T> {
        #[pin]
        producer: Option<Stage<P, Sender<T>>>,
        #[pin]
        consumer: Option<Stage<C, QueueGuard<T>>>,
        producer_closed: bool,
        unread: Option<C::Ok>,
        shutdown: Shutdown<C::Error>,
    }
}

impl<P: Future<Output = ()>, C: TryStream, T> Connection for InlineConnection<P, C, T> {
    type Error = C::Error;

    async fn wait(mut self: Pin<&mut Self>) -> Option<ConnectionOutcome<C::Error>> {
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
                None => Poll::Ready(self.shutdown.cause.try_recv().ok()),
            }
        })
        .await
    }
}

impl<P: Future<Output = ()>, C: TryStream, T> InlineConnection<P, C, T> {
    fn poll_stages(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<C::Ok>> {
        let mut this = self.project();
        if let Some(mut producer) = this.producer.as_mut().as_pin_mut()
            && producer.as_mut().project().work.poll(cx).is_ready()
        {
            *this.producer_closed = producer.queue.close();
            this.producer.set(None);
        }
        if this.shutdown.report.recorded() {
            this.consumer.set(None);
        } else if let Some(consumer) = this.consumer.as_mut().as_pin_mut() {
            let consumer = consumer.project();
            let error = match ready!(consumer.work.try_poll_next(cx)) {
                Some(Ok(item)) => return Poll::Ready(Some(item)),
                Some(Err(error)) => Some(error),
                None => None,
            };
            let cause = match error {
                Some(error) => ConnectionOutcome::ConsumerFailed(error),
                None if *this.producer_closed && consumer.queue.drained() => {
                    ConnectionOutcome::Drained
                }
                None => ConnectionOutcome::ConsumerEndedEarly,
            };
            this.shutdown.report.record(cause);
            this.consumer.set(None);
        }
        // Closing the queue wakes the pending send. Let the producer observe
        // its result and finish cleanup, even across interrupted waits.
        if this.producer.is_some() {
            return Poll::Pending;
        }
        Poll::Ready(None)
    }
}

impl<P: Future<Output = ()>, C: TryStream, T> Stream for InlineConnection<P, C, T> {
    type Item = C::Ok;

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
    use core::pin::pin;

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
