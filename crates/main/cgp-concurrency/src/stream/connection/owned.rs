use core::future::poll_fn;
use core::pin::{Pin, pin};
use core::task::{Context, Poll, ready};

use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent};
use delivery::{Delivery, Publisher};
use futures_util::future::select;
use futures_util::{Stream, TryStream, TryStreamExt};
use pin_project_lite::pin_project;

use super::{Connection, ConnectionOutcome, ConnectionStages, Report, Shutdown, StartConnection};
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
        reader.start(app.spawn_local_task(produce), app.spawn_local_task(consume))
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
        reader.start(app.spawn_task(produce), app.spawn_task(consume))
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
        let produce = async move {
            producer.work.await;
            producer.queue.close()
        };
        let (mut publisher, delivery) = delivery::channel();
        let report = shutdown.report.clone();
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
        (produce, consume, Reader { delivery, shutdown })
    }
}

impl<T, E> Reader<T, E> {
    fn start<H>(self, producer: H, consumer: H) -> OwnedConnection<T, H, E> {
        OwnedConnection {
            delivery: self.delivery,
            tasks: [Some(producer), Some(consumer)],
            shutdown: self.shutdown,
            drained: true,
        }
    }
}

pin_project! {
    /// The reader and both task handles. Dropping the owner requests abort of both tasks.
    /// Drive the executor to complete cleanup. Dropping a borrowed read or
    /// [wait](Self::wait) leaves the tasks with this owner.
    #[must_use = "dropping the connection aborts both stages"]
    pub struct OwnedConnection<T, H, E = core::convert::Infallible> {
        #[pin]
        delivery: Delivery<T>,
        tasks: [Option<H>; 2],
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
        self.abort_remaining(ConnectionOutcome::Cancelled);
    }

    /// Borrow the owner until both tasks exit. During normal shutdown an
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
    fn abort_remaining(&self, cause: ConnectionOutcome<E>) {
        // An aborted task also reports a failed join. Only the first cause
        // can stop the remaining work or close delivery.
        if self.shutdown.report.record(cause) {
            for task in self.tasks.iter().flatten() {
                task.abort();
            }
            self.delivery.close();
        }
    }

    fn poll_exits(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        for index in 0..self.tasks.len() {
            let this = self.as_mut().project();
            let Some(task) = &mut this.tasks[index] else {
                continue;
            };
            let Poll::Ready(exit) = Pin::new(task.drain()).poll(cx) else {
                continue;
            };
            this.tasks[index] = None;
            match exit.into_result() {
                Ok(drained) => *this.drained &= drained,
                Err(error) => self.abort_remaining(ConnectionOutcome::TaskFailed(error)),
            }
        }
        if self.tasks.iter().any(Option::is_some) {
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
        let aborts = [Cell::new(0), Cell::new(0)];
        let [(first, producer), (last, consumer)] = aborts.each_ref().map(|aborts| {
            let (release, gate) = bounded(1);
            (
                release,
                GatedExit {
                    aborts,
                    release: Box::pin(gate),
                },
            )
        });
        let mut owner = pin!(reader.start(producer, consumer));
        let cancel = owner.as_mut().cancel();
        assert_eq!(aborts.each_ref().map(Cell::get), [1, 1]);
        first.try_send(()).unwrap();
        assert!(block_on(poll_once(cancel)).is_none());
        assert!(first.is_closed() && !last.is_closed());
        assert!(block_on(poll_once(owner.as_mut().wait())).is_none());
        last.try_send(()).unwrap();
        assert_eq!(
            block_on(owner.as_mut().wait()),
            Some(ConnectionOutcome::Cancelled)
        );
        assert_eq!(block_on(owner.as_mut().wait()), None);
        assert_eq!(aborts.each_ref().map(Cell::get), [1, 1]);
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
