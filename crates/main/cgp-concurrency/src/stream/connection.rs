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
use futures_util::stream::Peekable;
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

    /// Stop both stages now without waiting for cleanup. The first outcome
    /// wins. Call [`wait`](Self::wait) later to observe it after both exits.
    fn request_cancel(self: Pin<&mut Self>);

    /// Request cancellation immediately, then wait for both stages to exit.
    ///
    /// If cancellation wins, release unread output and stop both stages.
    /// Inline work drops on the caller. Spawned work stops at a poll boundary
    /// as the executor runs. If a stage already started shutdown, its cleanup
    /// continues and the original outcome wins. Drop the returned future
    /// to interrupt the wait and resume with [`wait`](Self::wait).
    ///
    /// ```rust
    #[doc = include_str!("../../examples/cancel_connection.rs")]
    /// ```
    fn cancel(
        mut self: Pin<&mut Self>,
    ) -> impl Future<Output = Option<ConnectionOutcome<Self::Error>>> {
        self.as_mut().request_cancel();
        self.wait()
    }

    /// Drive shutdown without consuming output. Returns the outcome once,
    /// then `None` on subsequent waits.
    ///
    /// Unread output holds a normal wait open. The wait borrows the owner
    /// exclusively. Use `owner.as_mut().wait()` and drop the pending wait to
    /// read the held item. After EOF, `owner.wait().await` completes immediately.
    ///
    /// Unread output pauses both inline stages. If the producer needs another
    /// poll to report failure, read the item first. A retained sender can
    /// still report failure from outside the paused stage. Spawned producers
    /// keep running. A reported failure releases the item without a read.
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
pub struct StageSender<T, E = Infallible> {
    sender: Sender<T>,
    report: Report<E>,
}

// Keep the handler context private. Only the producer's exclusive borrow
// can start a send. SendError carries the rejected item without a Debug bound.
struct Intake<'a, T, E>(&'a StageSender<T, E>);

impl<T, E> HasErrorType for Intake<'_, T, E> {
    type Error = SendError<T>;
}

#[cgp_impl(new Enqueue)]
impl<'a, T, E> Handler<(), T> for Intake<'a, T, E> {
    type Output = ();

    async fn handle(&self, _: PhantomData<()>, item: T) -> Result<(), SendError<T>> {
        if self.0.report.recorded() {
            return Err(SendError(item));
        }
        self.0.sender.send(item).await
    }
}

impl<T, E> StageSender<T, E> {
    async fn forward_all(mut self, source: impl Stream<Item = T>) {
        let _ = self.forward(source).await;
    }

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
    pub fn closed(&self) -> impl Future<Output = ()> + use<T, E> {
        let sender = self.sender.clone();
        async move { sender.closed().await }
    }

    /// Stop delivery and release unfinished consumer work. The caller keeps
    /// records already delivered or accepted elsewhere. Finish any producer
    /// cleanup before returning. The owner's wait reports the first cause
    /// once both stages have exited.
    ///
    /// ```rust
    #[doc = include_str!("../../examples/producer_failure.rs")]
    /// ```
    pub fn fail(self, error: E) {
        self.report.record(ConnectionOutcome::ProducerFailed(error));
        self.sender.close();
    }

    /// Forward one item at a time until EOF or shutdown. Recover the
    /// unsent item if a send fails. Both EOF and shutdown while waiting
    /// for input return `Ok(())`. Check [`Connection::wait`] for the outcome.
    pub async fn forward(&mut self, source: impl Stream<Item = T>) -> Result<(), T> {
        let source = source
            .take_until(self.sender.closed())
            .take_until(self.report.closed());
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

// Configure maps on the caller. Only the resulting stream moves into the task.
pub(super) fn connect_from<T: 'static, S: Stream<Item = T> + 'static>(
    capacity: NonZeroUsize,
    prepare: impl FnOnce(IntakeStop) -> S,
) -> ConnectionBuilder<impl Future<Output = ()> + 'static, T> {
    ConnectionBuilder {
        producer: connect_with(capacity, |output| {
            let source = prepare(output.report.intake.clone());
            output.forward_all(source)
        }),
    }
}

/// Configure a custom producer that can recover a rejected send.
/// Pass the consumer to [`start`](ProducerBuilder::start). Both factories
/// run on the caller. Only the resulting stages run on the chosen executor.
///
/// The producer receives a [`StageSender`]. Stop after a failed send and
/// finish any cleanup before returning. Use [`StageSender::forward`] or
/// watch [`StageSender::closed`] when waiting on an open source.
/// Call [`StageSender::fail`] to report a producer error. Both stages use
/// the same application error type. Returning normally closes the feed.
///
/// The consumer returns a stream of `Result<Output, Error>`. Its first
/// `Err` ends the stage and reaches the owner's wait as
/// [`ConnectionOutcome::ConsumerFailed`]. Use a nested result for item
/// errors, or [`connect`] when every output is data.
///
/// ```rust
#[doc = include_str!("../../examples/recover_send.rs")]
/// ```
///
/// If neither stage reports an error, annotate the sender as `StageSender<_>`
/// to select [`Infallible`]. Here the inline consumer takes one record.
/// The queue accepts B before the consumer exits, so only C is returned.
///
/// ```rust
/// use core::{num::NonZeroUsize, pin::pin};
/// use cgp_concurrency::prelude::*;
/// use futures_lite::{StreamExt, future::block_on};
///
/// let mut retry = None;
/// {
///     let producer = stream::connect_with(NonZeroUsize::MIN, async |mut out: stream::StageSender<_>| {
///         retry = out.forward(stream::iter(['A', 'B', 'C'])).await.err();
///     });
///     let mut owner = pin!(producer.start(&ErrorOnly::<()>::default(), |input| input.take(1).map(Ok)));
///     assert_eq!(block_on(owner.next()), Some('A'));
///     assert_eq!(block_on(owner.wait()), Some(ConnectionOutcome::ConsumerEndedEarly));
/// }
/// assert_eq!(retry, Some('C'));
/// ```
pub fn connect_with<T, E, P: Future<Output = ()>>(
    capacity: NonZeroUsize,
    producer: impl FnOnce(StageSender<T, E>) -> P,
) -> ProducerBuilder<P, T, E> {
    let (sender, receiver) = bounded(capacity.get());
    let shutdown = Shutdown::new();
    let queue = QueueGuard {
        receiver,
        intake: shutdown.report.intake.clone(),
    };
    ProducerBuilder {
        producer: Stage {
            work: producer(StageSender {
                sender: sender.clone(),
                report: shutdown.report.clone(),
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
                    intake: self.queue.intake.clone(),
                }),
                queue: self.queue,
            },
            shutdown: self.shutdown,
        }
    }
}

// A single stop flag covers the queue receiver and all owned map inputs.
#[derive(Clone, Default)]
pub(super) struct IntakeStop(Arc<AtomicBool>);

impl IntakeStop {
    fn stop(&self) {
        self.0.store(true, Ordering::Release);
    }

    fn stopped(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

impl<S: Stream> AttachStream<S> for IntakeStop {
    type Item = S::Item;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        GuardedInput {
            source,
            intake: self,
        }
    }
}

pin_project! {
    struct GuardedInput<S> {
        #[pin]
        source: S,
        intake: IntakeStop,
    }
}

impl<S: Stream> Stream for GuardedInput<S> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        if this.intake.stopped() {
            return Poll::Ready(None);
        }
        // A source can request cancellation inside poll_next. Do not start a
        // handler for that item or let the map fill more slots in this poll.
        let item = ready!(this.source.poll_next(cx));
        if this.intake.stopped() {
            discard(item);
            return Poll::Ready(None);
        }
        Poll::Ready(item)
    }
}

pin_project! {
    /// The receiving side of a connection. Each read frees one queue slot.
    /// Dropping the input releases queued items immediately. The consumer
    /// can still produce a final result or report an error.
    pub struct StageInput<T> {
        #[pin]
        receiver: Receiver<T>,
        pub(super) intake: IntakeStop,
    }

    impl<T> PinnedDrop for StageInput<T> {
        fn drop(this: Pin<&mut Self>) {
            // Even if the producer closed first, discarding buffered items
            // is an early exit. Remember it before emptying the queue.
            if this.receiver.close() || !this.receiver.is_empty() {
                this.intake.stop();
                discard_buffered(&this.receiver);
            }
        }
    }
}

impl<T> Stream for StageInput<T> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        // A filter can request another item in the same poll that started
        // shutdown, before the executor can abort the consumer.
        if self.intake.stopped() {
            return Poll::Ready(None);
        }
        self.project().receiver.poll_next(cx)
    }
}

/// How a connection ended. Individual output items travel through the reader.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConnectionOutcome<E = Infallible> {
    /// Both stages finished and the reader received all output.
    Drained,
    /// The caller stopped both stages before another outcome was recorded.
    Cancelled,
    /// The consumer ended with input outstanding.
    ConsumerEndedEarly,
    /// The producer stopped the connection with [`StageSender::fail`].
    ProducerFailed(E),
    /// The consumer ended with a terminal application error.
    ConsumerFailed(E),
    /// A spawned task panicked, was cancelled or lost its executor.
    TaskFailed(TaskFailure),
}

// Keep the first cause separate from output. A failure can arrive while
// the single output slot is full. The owner collects or discards the cause.
struct Shutdown<E> {
    report: Report<E>,
    cause: Cause<E>,
}

impl<E> Shutdown<E> {
    fn new() -> Self {
        let (sender, cause) = bounded(1);
        Self {
            report: Report {
                sender,
                intake: IntakeStop::default(),
            },
            cause: Cause { receiver: cause },
        }
    }
}

pin_project! {
    // A retained StageSender can outlive the only reader of the cause.
    // Close before draining so a concurrent report cannot refill the slot.
    struct Cause<E> {
        #[pin]
        receiver: Receiver<ConnectionOutcome<E>>,
    }

    impl<E> PinnedDrop for Cause<E> {
        fn drop(this: Pin<&mut Self>) {
            discard_queued(&this.receiver);
        }
    }
}

impl<E> Stream for Cause<E> {
    type Item = ConnectionOutcome<E>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().receiver.poll_next(cx)
    }
}

struct Report<E> {
    sender: Sender<ConnectionOutcome<E>>,
    intake: IntakeStop,
}

impl<E> Clone for Report<E> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            intake: self.intake.clone(),
        }
    }
}

impl<E> Report<E> {
    fn recorded(&self) -> bool {
        // The first cause occupies the slot before its sender closes.
        // After the wait collects it, the sender stays closed.
        self.sender.is_full() || self.sender.is_closed()
    }

    fn closed(&self) -> impl Future<Output = ()> {
        self.sender.closed()
    }

    // try_send can wake the owner before the reporting thread calls close.
    // The owner also closes the channel so removing the cause cannot
    // leave a free slot for another outcome.
    fn close(&self) {
        // Publish the stop before waking peers. Normal producer EOF only
        // closes the data channel so buffered input can still drain.
        self.intake.stop();
        self.sender.close();
    }

    fn poll_closed(&self, cause: Pin<&mut Peekable<Cause<E>>>, cx: &mut Context<'_>) -> Poll<()> {
        ready!(cause.poll_peek(cx));
        self.close();
        Poll::Ready(())
    }

    // Only the winner can start shutdown.
    fn record(&self, cause: ConnectionOutcome<E>) -> bool {
        if let Err(later) = self.sender.try_send(cause) {
            discard(later.into_inner());
            false
        } else {
            self.close();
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
    discard_buffered(queue);
}

fn discard_buffered<T>(queue: &Receiver<T>) {
    while let Ok(item) = queue.try_recv() {
        discard(item);
    }
}

// The builder owns accepted input until it hands the guard to the consumer.
// A closed() listener can keep the channel alive beyond either owner.
struct QueueGuard<T> {
    receiver: Receiver<T>,
    intake: IntakeStop,
}

impl<T> QueueGuard<T> {
    fn drained(&self) -> bool {
        self.receiver.is_closed() && self.receiver.is_empty() && !self.intake.stopped()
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
        report: Report<C::Error>,
        #[pin]
        cause: Peekable<Cause<C::Error>>,
    }
}

impl<P: Future<Output = ()>, C: TryStream, T> Connection for InlineConnection<P, C, T> {
    type Error = C::Error;

    fn request_cancel(self: Pin<&mut Self>) {
        let mut this = self.project();
        if this.report.record(ConnectionOutcome::Cancelled) {
            this.consumer.set(None);
            this.producer.set(None);
            discard(this.unread.take());
        }
    }

    async fn wait(mut self: Pin<&mut Self>) -> Option<ConnectionOutcome<C::Error>> {
        loop {
            if self.unread.is_some() {
                // A retained producer endpoint can fail while the reader is
                // paused. Keep both stages paused until then or a new read.
                self.report.closed().await;
                discard(self.as_mut().project().unread.take());
            }
            let Some(item) = poll_fn(|cx| self.as_mut().poll_stages(cx)).await else {
                self.report.close();
                return self.as_mut().project().cause.next().await;
            };
            *self.as_mut().project().unread = Some(item);
        }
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
        if !this.report.recorded()
            && let Some(consumer) = this.consumer.as_mut().as_pin_mut()
        {
            let consumer = consumer.project();
            match consumer.work.try_poll_next(cx) {
                Poll::Pending => {
                    // A handler may be waiting on something other than input.
                    ready!(this.report.poll_closed(this.cause, cx));
                }
                Poll::Ready(Some(Ok(item))) => {
                    if let Some(item) = this.report.deliver(item) {
                        return Poll::Ready(Some(item));
                    }
                }
                Poll::Ready(Some(Err(error))) => {
                    this.report.record(ConnectionOutcome::ConsumerFailed(error));
                }
                Poll::Ready(None) => {
                    let cause = if *this.producer_closed && consumer.queue.drained() {
                        ConnectionOutcome::Drained
                    } else {
                        ConnectionOutcome::ConsumerEndedEarly
                    };
                    this.report.record(cause);
                }
            }
        }
        this.consumer.set(None);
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
        if let Some(item) = self.as_mut().project().unread.take()
            && let Some(item) = self.report.deliver(item)
        {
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
    fn shutdown_during_a_read_discards_the_item_before_map_admission() {
        let intake = IntakeStop::default();
        let source = futures_util::stream::iter([1, 2]).inspect(|_| intake.stop());
        let mut guarded = pin!(intake.clone().attach(source));
        assert_eq!(block_on(guarded.next()), None);
    }

    #[test]
    fn cancellation_cannot_replace_a_failure_collected_before_close() {
        let producer = connect_with(NonZeroUsize::MIN, |_| core::future::ready(()));
        let mut owner = pin!(producer.start(
            &cgp::error::ErrorOnly::<()>::default(),
            |input: StageInput<()>| input.map(Ok)
        ));
        // A retained endpoint can wake the reader inside try_send, before close.
        let failure = ConnectionOutcome::ProducerFailed("source");
        owner.report.sender.try_send(failure).unwrap();
        assert_eq!(
            block_on(owner.as_mut().wait()),
            Some(ConnectionOutcome::ProducerFailed("source"))
        );
        assert_eq!(block_on(owner.as_mut().cancel()), None);
    }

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
