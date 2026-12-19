use alloc::vec::Vec;
use core::convert::Infallible;
use core::future::poll_fn;
use core::num::NonZeroUsize;
use core::pin::{Pin, pin};
use core::task::{Context, Poll, ready};

use async_channel::Sender;
use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent};
use delivery::{Delivery, Publisher};
use futures_util::future::select;
use futures_util::{Stream, StreamExt, TryStream, TryStreamExt};
use pin_project_lite::pin_project;

use super::{
    Connection, ConnectionOutcome, ConnectionStages, IntakeStop, QueueGuard, Report, Shutdown,
    Stage, StageInput, StartConnection,
};
use crate::runtime::{CanSpawnLocalTask, CanSpawnTask, TaskHandle};
use crate::stream::Fold;
use crate::{LocalExecution, WorkerExecution};

mod delivery;

// The original cause stays with the owner. The fold only needs to know
// whether to stop polling the stream.
impl<E> HasErrorType for Report<E> {
    type Error = ();
}

#[cgp_impl(new Publish)]
impl<'a, T, E> Handler<(), (&'a mut Publisher<T>, Result<T, E>)> for Report<E> {
    type Output = &'a mut Publisher<T>;

    async fn handle(
        &self,
        _: PhantomData<()>,
        (publisher, result): (&'a mut Publisher<T>, Result<T, E>),
    ) -> Result<Self::Output, ()> {
        // Record an outer error before dropping the stream can close the queue.
        let item = result.map_err(|error| {
            self.record(ConnectionOutcome::ConsumerFailed(error));
        })?;
        publisher.publish(item).await?;
        Ok(publisher)
    }
}

struct Reader<T, E> {
    delivery: Delivery<T>,
    shutdown: Shutdown<E>,
}

impl<App, P, C, T> StartConnection<App, P, C, T> for LocalExecution
where
    App: CanSpawnLocalTask,
    P: Future<Output = ()> + 'static,
    C: TryStream + 'static,
    C::Ok: 'static,
    C::Error: 'static,
    T: 'static,
{
    type Owner = OwnedConnection<C::Ok, App::LocalJoinHandle<bool>, C::Error>;

    fn start(app: &App, stages: ConnectionStages<P, C, T>) -> Self::Owner {
        let (produce, consume, reader) = stages.prepare();
        reader.start(
            [app.spawn_local_task(produce), app.spawn_local_task(consume)],
            Vec::new(),
        )
    }
}

impl<App, P, C, T> StartConnection<App, P, C, T> for WorkerExecution
where
    App: CanSpawnTask,
    P: Future<Output = ()> + Send + 'static,
    C: TryStream + Send + 'static,
    C::Ok: Send + 'static,
    C::Error: Send + 'static,
    T: Send + 'static,
{
    type Owner = OwnedConnection<C::Ok, App::JoinHandle<bool>, C::Error>;

    fn start(app: &App, stages: ConnectionStages<P, C, T>) -> Self::Owner {
        let (produce, consume, reader) = stages.prepare();
        reader.start(
            [app.spawn_task(produce), app.spawn_task(consume)],
            Vec::new(),
        )
    }
}

impl<P: Future<Output = ()>, C: TryStream, T> ConnectionStages<P, C, T> {
    fn prepare(
        self,
    ) -> (
        impl Future<Output = bool>,
        impl Future<Output = bool>,
        Reader<C::Ok, C::Error>,
    ) {
        let Self {
            producer,
            consumer,
            shutdown,
        } = self;
        let (produce, consume, delivery) = stage_work(producer, consumer, shutdown.report.clone());
        (produce, consume, Reader { delivery, shutdown })
    }
}

fn stage_work<P: Future<Output = ()>, C: TryStream, T>(
    producer: Stage<P, Sender<T>>,
    consumer: Stage<C, QueueGuard<T>>,
    report: Report<C::Error>,
) -> (
    impl Future<Output = bool>,
    impl Future<Output = bool>,
    Delivery<C::Ok>,
) {
    let produce = async move {
        producer.work.await;
        producer.queue.close()
    };
    let (mut publisher, delivery) = delivery::channel();
    let consume = async move {
        let mut work = pin!(consumer.work.into_stream());
        let deliver = async {
            let result = Fold::<Publish>::fold_stream(
                &report,
                PhantomData::<()>,
                &mut publisher,
                work.as_mut(),
            )
            .await;
            if result.is_ok() && !consumer.queue.drained() {
                report.record(ConnectionOutcome::ConsumerEndedEarly);
            }
        };
        // Stop even when the consumer is awaiting a handler or a receipt.
        // The reader need not poll to release the pending output.
        let _ = select(pin!(report.closed()), pin!(deliver)).await;
        consumer.queue.drained()
    };
    (produce, consume, delivery)
}

impl<T, E> Reader<T, E> {
    fn start<H>(self, tasks: [H; 2], nested: Vec<Option<H>>) -> OwnedConnection<T, H, E> {
        OwnedConnection {
            delivery: self.delivery,
            tasks: tasks.map(Some),
            nested,
            shutdown: self.shutdown,
            drained: true,
        }
    }
}

// Build the whole pipe on the caller. Only the reader crosses the next
// handoff. One owner keeps the first cause and every stage handle.
pub(in crate::stream) struct QueueScope<H> {
    shutdown: Shutdown<Infallible>,
    nested: Vec<Option<H>>,
}

// Only the delivery endpoint moves to the next stage. The owner joins both handles.
pub(in crate::stream) type QueuePair<T, H> = (Delivery<T>, [H; 2]);

impl<H> QueueScope<H> {
    pub(in crate::stream) fn new() -> Self {
        Self {
            shutdown: Shutdown::new(),
            nested: Vec::new(),
        }
    }

    pub(in crate::stream) fn intake(&self) -> IntakeStop {
        self.shutdown.report.intake.clone()
    }

    pub(in crate::stream) fn prepare<'a, T: 'static, U: 'static, C: Stream<Item = U> + 'static>(
        &'a mut self,
        capacity: NonZeroUsize,
        source: impl Stream<Item = T> + 'static,
        downstream: impl FnOnce(StageInput<T>, &'a mut Self) -> C,
    ) -> (
        impl Future<Output = bool> + 'static,
        impl Future<Output = bool> + 'static,
        Delivery<U>,
    ) {
        let report = self.shutdown.report.clone();
        let (producer, queue) = report.producer(capacity, |output| output.forward_all(source));
        let consumer = queue.attach(|input| downstream(input, self).map(Ok));
        stage_work(producer, consumer, report)
    }

    pub(in crate::stream) fn link<T>(
        &mut self,
        (delivery, tasks): QueuePair<T, H>,
    ) -> impl Stream<Item = T> + use<T, H> {
        self.nested.extend(tasks.map(Some));
        Intermediate {
            delivery,
            report: self.shutdown.report.clone(),
        }
    }

    pub(in crate::stream) fn finish<T>(
        self,
        (delivery, tasks): QueuePair<T, H>,
    ) -> OwnedConnection<T, H> {
        Reader {
            delivery,
            shutdown: self.shutdown,
        }
        .start(tasks, self.nested)
    }
}

pin_project! {
    struct Intermediate<T> {
        #[pin]
        delivery: Delivery<T>,
        report: Report<Infallible>,
    }
}

impl<T> Stream for Intermediate<T> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let this = self.project();
        this.delivery.poll_take(cx, this.report)
    }
}

pin_project! {
    /// The final reader and all stage handles. Dropping the owner requests abort of every stage.
    /// Drive the executor to complete cleanup. Dropping a borrowed read or
    /// [wait](Self::wait) leaves the tasks with this owner.
    #[must_use = "dropping the connection aborts all stages"]
    pub struct OwnedConnection<T, H, E = core::convert::Infallible> {
        #[pin]
        delivery: Delivery<T>,
        // A single queue keeps both handles inline without a heap allocation.
        tasks: [Option<H>; 2],
        nested: Vec<Option<H>>,
        shutdown: Shutdown<E>,
        drained: bool,
    }

    impl<T, H, E> PinnedDrop for OwnedConnection<T, H, E> {
        fn drop(this: Pin<&mut Self>) {
            // A task can still be filling a map when its handle requests abort.
            this.shutdown.report.intake.stop();
        }
    }
}

impl<T, E, H: TaskHandle<bool>> Connection for OwnedConnection<T, H, E> {
    type Error = E;

    fn request_cancel(self: Pin<&mut Self>) {
        if self.shutdown.report.record(ConnectionOutcome::Cancelled) {
            self.abort_remaining();
        }
    }

    /// Borrow the owner until all stage tasks exit. During normal shutdown an
    /// unread result holds the consumer open. Drop the wait to read it,
    /// then wait again. A producer or task failure releases any unread result.
    /// The outcome is returned once, even after reading to EOF.
    async fn wait(mut self: Pin<&mut Self>) -> Option<ConnectionOutcome<E>> {
        poll_fn(|cx| self.as_mut().poll_exits(cx)).await;
        self.shutdown.report.close();
        self.shutdown.cause.receiver.try_recv().ok()
    }
}

impl<T, E, H: TaskHandle<bool>> OwnedConnection<T, H, E> {
    fn abort_remaining(&self) {
        for task in self.tasks.iter().chain(&self.nested).flatten() {
            task.abort();
        }
        self.delivery.close();
    }

    fn poll_exits(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.as_mut().project();
        let mut pending = false;
        let mut abort = false;
        for slot in this.tasks.iter_mut().chain(this.nested) {
            let Some(task) = slot else {
                continue;
            };
            let Poll::Ready(exit) = Pin::new(task.drain()).poll(cx) else {
                pending = true;
                continue;
            };
            *slot = None;
            match exit.into_result() {
                Ok(drained) => *this.drained &= drained,
                // Aborted peers can also report a failed join. Only the
                // first failure may trigger abort or close delivery.
                Err(error) => {
                    abort |= this
                        .shutdown
                        .report
                        .record(ConnectionOutcome::TaskFailed(error))
                }
            }
        }
        if abort {
            self.abort_remaining();
        }
        if pending {
            return Poll::Pending;
        }
        if !self.shutdown.report.recorded() {
            let cause = if self.drained {
                ConnectionOutcome::Drained
            } else {
                ConnectionOutcome::ConsumerEndedEarly
            };
            self.shutdown.report.record(cause);
        }
        Poll::Ready(())
    }
}

impl<T, E, H: TaskHandle<bool>> Stream for OwnedConnection<T, H, E> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let exits = self.as_mut().poll_exits(cx);
        let this = self.project();
        match ready!(this.delivery.poll_take(cx, &this.shutdown.report)) {
            Some(item) => Poll::Ready(Some(item)),
            None => exits.map(|()| None),
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::boxed::Box;
    use core::cell::Cell;
    use core::convert::Infallible;
    use core::num::NonZeroUsize;

    use async_channel::bounded;
    use futures_lite::future::{block_on, poll_once};
    use futures_util::StreamExt;

    use super::super::{connect, connect_with};
    use super::*;
    use crate::runtime::{CanAbortTask, CanRequestTaskCancellation, TaskOutcome};

    // Control completion separately from abort without blocking an executor thread.
    struct GatedExit<'a> {
        aborts: &'a Cell<usize>,
        release: Pin<Box<async_channel::Receiver<()>>>,
    }

    impl CanAbortTask for GatedExit<'_> {
        fn abort_task(&self) {
            self.aborts.set(self.aborts.get() + 1);
        }
    }

    impl CanRequestTaskCancellation for GatedExit<'_> {
        fn request_task_cancellation(&self) {
            panic!("stage futures need not cooperate with cancellation");
        }
    }

    impl Future for GatedExit<'_> {
        type Output = TaskOutcome<bool>;

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            ready!(self.release.as_mut().poll_next(cx)).unwrap();
            Poll::Ready(TaskOutcome::Cancelled)
        }
    }

    #[test]
    fn drain_cannot_replace_a_failure_collected_before_close() {
        // Both task handles have been drained. Pause a retained endpoint
        // between publishing the error and closing the channel.
        let mut owner = pin!(OwnedConnection {
            delivery: delivery::channel::<()>().1,
            tasks: [None::<GatedExit>, None],
            nested: Vec::new(),
            shutdown: Shutdown::new(),
            drained: true,
        });
        let failure = ConnectionOutcome::ProducerFailed("source");
        owner.shutdown.report.sender.try_send(failure).unwrap();
        assert_eq!(
            block_on(owner.as_mut().wait()),
            Some(ConnectionOutcome::ProducerFailed("source"))
        );
        assert_eq!(block_on(owner.as_mut().wait()), None);
    }

    #[test]
    fn interrupted_cancellation_waits_for_the_last_exit() {
        let (_, _, reader) = connect(NonZeroUsize::MIN, crate::stream::once(1))
            .producer
            .attach(|input| input.map(Ok::<_, Infallible>))
            .prepare();
        let aborts = [const { Cell::new(0) }; 4];
        let [
            (first, producer),
            (second, consumer),
            (third, inner_producer),
            (last, inner_consumer),
        ] = aborts.each_ref().map(|aborts| {
            let (release, gate) = bounded(1);
            (
                release,
                GatedExit {
                    aborts,
                    release: Box::pin(gate),
                },
            )
        });
        let owner = reader.start(
            [producer, consumer],
            alloc::vec![Some(inner_producer), Some(inner_consumer)],
        );
        let mut owner = pin!(owner);
        let cancel = owner.as_mut().cancel();
        assert_eq!(aborts.each_ref().map(Cell::get), [1; 4]);
        first.try_send(()).unwrap();
        assert!(block_on(poll_once(cancel)).is_none());
        assert!(first.is_closed() && !last.is_closed());
        second.try_send(()).unwrap();
        third.try_send(()).unwrap();
        assert!(block_on(poll_once(owner.as_mut().wait())).is_none());
        assert!(second.is_closed() && third.is_closed() && !last.is_closed());
        last.try_send(()).unwrap();
        assert_eq!(
            block_on(owner.as_mut().wait()),
            Some(ConnectionOutcome::Cancelled)
        );
        assert_eq!(block_on(owner.as_mut().wait()), None);
        assert_eq!(aborts.each_ref().map(Cell::get), [1; 4]);
    }

    #[test]
    fn a_closed_queue_with_unread_input_is_not_drained() {
        let (produce, consume, _reader) = connect(NonZeroUsize::MIN, crate::stream::once(1))
            .producer
            .attach(|input| input.take(0).map(Ok::<_, Infallible>))
            .prepare();
        assert!(block_on(produce));
        assert!(!block_on(consume));
    }

    #[test]
    fn producer_failure_releases_an_output_awaiting_its_receipt() {
        let (fail, trigger) = bounded(1);
        let (held, item) = bounded::<()>(1);
        let taken = Cell::new(false);
        let (produce, consume, reader) = connect_with(NonZeroUsize::MIN, |mut output| async move {
            output.send(item).await.unwrap();
            trigger.recv().await.unwrap();
            output.fail("broken feed");
        })
        .attach(|input| input.inspect(|_| taken.set(true)).map(Ok))
        .prepare();
        let mut produce = pin!(produce);
        let mut consume = pin!(consume);
        assert!(block_on(poll_once(produce.as_mut())).is_none());
        assert!(block_on(poll_once(consume.as_mut())).is_none());
        assert!(taken.get() && !held.is_closed());
        fail.try_send(()).unwrap();
        assert!(!block_on(produce));
        block_on(consume);
        assert!(held.is_closed());
        assert_eq!(
            reader.shutdown.cause.receiver.try_recv(),
            Ok(ConnectionOutcome::ProducerFailed("broken feed"))
        );
    }

    #[test]
    fn another_consumer_poll_requires_a_receipt() {
        let taken = Cell::new(0);
        let (produce, consume, reader) =
            connect(NonZeroUsize::new(2).unwrap(), crate::stream::iter([1, 2]))
                .producer
                .attach(|input| {
                    input
                        .inspect(|_| taken.set(taken.get() + 1))
                        .map(Ok::<_, Infallible>)
                })
                .prepare();
        assert!(block_on(produce));
        let mut consume = pin!(consume);
        let mut delivery = pin!(reader.delivery);
        for expected in 1..=2 {
            for _ in 0..2 {
                assert!(block_on(poll_once(consume.as_mut())).is_none());
                assert_eq!(taken.get(), expected);
            }
            let take = poll_fn(|cx| delivery.as_mut().poll_take(cx, &reader.shutdown.report));
            assert_eq!(block_on(take), Some(expected));
        }
        assert!(block_on(consume));
    }
}
