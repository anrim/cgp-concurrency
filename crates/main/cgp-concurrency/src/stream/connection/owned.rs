use core::future::poll_fn;
use core::pin::{Pin, pin};
use core::task::{Context, Poll, ready};

use async_channel::{Receiver, Sender, bounded};
use futures_util::future::select;
use futures_util::{Stream, TryStream};
use pin_project_lite::pin_project;

use super::{Connection, ConnectionOutcome, ConnectionStages, Shutdown, StartConnection, record};
use crate::runtime::{CanSpawnLocalTask, CanSpawnTask, TaskHandle, discard};
use crate::{LocalExecution, WorkerExecution};

struct Reader<T, E> {
    output: Receiver<T>,
    delivered: Sender<()>,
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
        let (results, output) = bounded(1);
        let (delivered, receipt) = bounded(1);
        let report = shutdown.report.clone();
        let unread = output.clone();
        let consume = async move {
            let mut work = pin!(consumer.work);
            let deliver = async {
                while let Some(result) = poll_fn(|cx| work.as_mut().try_poll_next(cx)).await {
                    let item = match result {
                        Ok(item) => item,
                        Err(error) => {
                            record(&report, ConnectionOutcome::ConsumerFailed(error));
                            return;
                        }
                    };
                    if results.try_send(item).is_err() || receipt.recv().await.is_err() {
                        return;
                    }
                }
                if !consumer.queue.drained() {
                    record(&report, ConnectionOutcome::ConsumerEndedEarly);
                }
            };
            // Stop even when the consumer is awaiting a handler or a receipt.
            // The reader need not poll to release the pending output.
            let _ = select(pin!(report.closed()), pin!(deliver)).await;
            if let Ok(item) = unread.try_recv() {
                discard(item);
            }
            consumer.queue.drained()
        };
        (
            produce,
            consume,
            Reader {
                output,
                delivered,
                shutdown,
            },
        )
    }
}

impl<T, E> Reader<T, E> {
    fn start<H>(self, producer: H, consumer: H) -> OwnedConnection<T, H, E> {
        OwnedConnection {
            output: self.output,
            delivered: self.delivered,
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
        output: Receiver<T>,
        delivered: Sender<()>,
        tasks: [Option<H>; 2],
        shutdown: Shutdown<E>,
        drained: bool,
    }
}

impl<T, E, H: TaskHandle<bool>> Connection for OwnedConnection<T, H, E> {
    type Error = E;

    /// Borrow the owner until both tasks exit. During normal shutdown an
    /// unread result holds the consumer open. Drop the wait to read it,
    /// then wait again. A task failure releases any unread result.
    /// The outcome is returned once, even after reading to EOF.
    async fn wait(mut self: Pin<&mut Self>) -> Option<ConnectionOutcome<E>> {
        poll_fn(|cx| self.as_mut().poll_exits(cx)).await;
        self.shutdown.cause.try_recv().ok()
    }
}

impl<T, E, H: TaskHandle<bool>> OwnedConnection<T, H, E> {
    fn poll_exits(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        for index in 0..2 {
            let Some(task) = &mut this.tasks[index] else {
                continue;
            };
            let Poll::Ready(exit) = Pin::new(task.drain()).poll(cx) else {
                continue;
            };
            this.tasks[index] = None;
            match exit.into_result() {
                Ok(drained) => *this.drained &= drained,
                Err(error) => {
                    record(&this.shutdown.report, ConnectionOutcome::TaskFailed(error));
                    if let Some(peer) = &this.tasks[1 - index] {
                        peer.abort();
                    }
                    this.output.close();
                    if let Ok(item) = this.output.try_recv() {
                        discard(item);
                    }
                }
            }
        }
        if this.tasks.iter().all(Option::is_none) {
            if !this.shutdown.report.is_closed() {
                let cause = if *this.drained {
                    ConnectionOutcome::Drained
                } else {
                    ConnectionOutcome::ConsumerEndedEarly
                };
                record(&this.shutdown.report, cause);
            }
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

impl<T, E, H: TaskHandle<bool>> Stream for OwnedConnection<T, H, E> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let exits = self.as_mut().poll_exits(cx);
        let this = self.project();
        if let Some(item) = ready!(this.output.poll_next(cx)) {
            if this.shutdown.report.is_full() || this.shutdown.report.is_closed() {
                discard(item);
            } else {
                let _ = this.delivered.try_send(());
                return Poll::Ready(Some(item));
            }
        }
        exits.map(|()| None)
    }
}

#[cfg(test)]
mod tests {
    use alloc::rc::Rc;
    use core::cell::Cell;
    use core::convert::Infallible;
    use core::num::NonZeroUsize;

    use futures_lite::future::{block_on, poll_once};
    use futures_util::StreamExt;

    use super::super::connect;
    use super::*;

    #[test]
    fn a_closed_queue_with_unread_input_is_not_drained() {
        let (produce, consume, _reader) = connect(NonZeroUsize::MIN, crate::stream::once(1))
            .attach(|input| input.take(0).map(Ok::<_, Infallible>))
            .prepare();
        assert!(block_on(produce));
        assert!(!block_on(consume));
    }

    #[test]
    fn another_consumer_poll_requires_a_receipt() {
        let taken = Rc::new(Cell::new(0));
        let count = taken.clone();
        let (produce, consume, reader) =
            connect(NonZeroUsize::new(2).unwrap(), crate::stream::iter([1, 2]))
                .attach(|input| {
                    input
                        .inspect(move |_| count.set(count.get() + 1))
                        .map(Ok::<_, Infallible>)
                })
                .prepare();
        assert!(block_on(produce));
        let mut consume = pin!(consume);
        for expected in 1..=2 {
            assert!(block_on(poll_once(consume.as_mut())).is_none());
            assert_eq!(taken.get(), expected);
            assert_eq!(reader.output.try_recv(), Ok(expected));
            assert!(block_on(poll_once(consume.as_mut())).is_none());
            assert_eq!(taken.get(), expected);
            reader.delivered.try_send(()).unwrap();
        }
        assert!(block_on(consume));
    }
}
