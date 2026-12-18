//! Hold the second submitted task before its first poll on either executor.
use core::cell::Cell;
use core::ops::Deref;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use cgp_concurrency_tests::join_notification;
use futures_util::stream::LocalBoxStream;

use super::*;
use crate::executor::App;

impl_send_handler!([R: Send + Sync] (App<Arc<R>>, Log, GatedItem) for Read);

pub(super) struct Paused<R> {
    runtime: R,
    submitted: AtomicUsize,
    gate: Receiver<()>,
}

// The borrowed coordinator stops polling while the tasks run. This isolates
// a retained task outcome from the owned reader's output.
pub(super) async fn check<R, Shared>(
    runtime: R,
    share: impl FnOnce(Paused<R>) -> Shared,
    error: bool,
) where
    Shared: Clone + Deref<Target = Paused<R>>,
    for<'a> stream::OwnedMap<App<Shared>, Log, Read>:
        AttachStream<LocalBoxStream<'a, GatedItem>, Item = Record>,
{
    let (resume, gate) = bounded(1);
    let runtime = share(Paused {
        runtime,
        submitted: AtomicUsize::new(0),
        gate,
    });
    let app = App::new(runtime.clone());
    let (feed, source) = feed();
    let [a, b, c, d, e] = &feed.jobs;
    let admitted = Cell::new(0);
    let map = Map::<Read>::owned(app, PhantomData::<Log>);
    let mut owner = Box::pin(stream::connect(NonZeroUsize::MIN, source).start(
        &ErrorOnly::<()>::default(),
        |input| {
            // The map keeps this non-Send borrow even when calls cross threads.
            let source = input.inspect(|_| admitted.set(admitted.get() + 1));
            map.attach(source.boxed_local())
        },
    ));
    let mut next = owner.next();
    try_finish(Pin::new(&mut next)).expect_err("both slots reserved");
    a.started.recv().await.unwrap();
    assert_eq!(runtime.submitted.load(Ordering::Relaxed), 2);
    assert!(b.started.is_empty());
    assert_eq!((admitted.get(), feed.input.len()), (2, 1));
    resume.try_send(()).unwrap();
    b.started.recv().await.unwrap();
    let published = join_notification(&mut next);
    assert!(published.is_empty());
    let expected = finish_b(b, error);
    published.recv().await.unwrap();
    assert!(b.value.is_closed());
    assert_eq!((admitted.get(), feed.input.len()), (2, 1));
    assert_eq!(next.await, Some(expected));
    assert_eq!((admitted.get(), feed.input.len()), (2, 1));
    try_finish(pin!(owner.next())).expect_err("only C can replace B");
    c.started.recv().await.unwrap();
    assert_eq!(runtime.submitted.load(Ordering::Relaxed), 3);
    assert_eq!((admitted.get(), feed.input.len()), (3, 0));
    drop(owner);
    for probe in [a, c, d, e] {
        probe.assert_released(true).await;
    }
    assert!(d.started.is_empty() && e.started.is_empty());
}

impl<R> Paused<R> {
    fn schedule<F: Future + 'static>(&self, work: F) -> impl Future<Output = F::Output> + 'static {
        let second = self.submitted.fetch_add(1, Ordering::Relaxed) == 1;
        let gate = self.gate.clone();
        async move {
            if second {
                gate.recv().await.unwrap();
            }
            work.await
        }
    }
}

delegate_components! {
    <R> Paused<R> {
        LocalTaskSpawnerComponent: Schedule,
        TaskSpawnerComponent: Schedule,
    }
}

#[cgp_impl(new Schedule)]
impl<R: CanSpawnLocalTask> LocalTaskSpawner for Paused<R> {
    type LocalJoinHandle<T: 'static> = R::LocalJoinHandle<T>;

    fn spawn_local_task<F: Future<Output = T> + 'static, T: 'static>(
        &self,
        work: F,
    ) -> Self::LocalJoinHandle<T> {
        self.runtime.spawn_local_task(self.schedule(work))
    }

    fn try_spawn_local_task<F, T>(
        &self,
        token: &CancellationToken,
        work: F,
    ) -> Result<Self::LocalJoinHandle<T>, SpawnError>
    where
        F: Future<Output = Result<T, Cancelled>> + 'static,
        T: 'static,
    {
        self.runtime
            .try_spawn_local_task(token, self.schedule(work))
    }
}

#[cgp_impl(Schedule)]
impl<R: CanSpawnTask> TaskSpawner for Paused<R> {
    type JoinHandle<T: Send + 'static> = R::JoinHandle<T>;

    fn spawn_task<F: Future<Output = T> + Send + 'static, T: Send + 'static>(
        &self,
        work: F,
    ) -> Self::JoinHandle<T> {
        self.runtime.spawn_task(self.schedule(work))
    }

    fn try_spawn_task<F, T>(
        &self,
        token: &CancellationToken,
        work: F,
    ) -> Result<Self::JoinHandle<T>, SpawnError>
    where
        F: Future<Output = Result<T, Cancelled>> + Send + 'static,
        T: Send + 'static,
    {
        self.runtime.try_spawn_task(token, self.schedule(work))
    }
}
