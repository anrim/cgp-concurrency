use core::cell::Cell;
use core::fmt::Debug;
use core::num::NonZeroUsize;
use core::pin::{Pin, pin};
use std::rc::Rc;

use cgp::field::traits::HasField;
use cgp_concurrency::stream::AttachStream;
use cgp_concurrency_tests::{join_notification, prefilled_inbox};
use cgp_handler::Computer;
use futures_lite::future::poll_once;
use futures_util::stream::{self, Stream, StreamExt};

use super::*;
use crate::stream_map::ownership::mapped_graphs::{self, GatedGraph};
use crate::stream_map::ownership::{self, GatedItem, WaitForRelease};
use crate::stream_map::{PlacementMap, PlacementTag, ReadOnThread};

impl<R> HasField<Symbol!("map_limit")> for App<R> {
    type Value = NonZeroUsize;

    fn get_field(&self, _: PhantomData<Symbol!("map_limit")>) -> &NonZeroUsize {
        const TWO: NonZeroUsize = NonZeroUsize::new(2).unwrap();
        &TWO
    }
}

impl_send_handler!([R: Send + Sync] (Worker<R>, PlacementTag, Receiver<u8>) for ReadOnThread);
impl_send_handler!([R: Send + Sync] (Worker<R>, (), GatedItem) for WaitForRelease);
impl_send_handler!([R: Send + Sync] (Worker<R>, (), GatedItem) for ownership::SelectReleased);
impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (Worker<R>, (), [GatedItem; 2]) for GraphHandlers<GatedGraph>);

type JobResult<T> = Result<(ThreadId, T), String>;

fn placed_value<T>(result: JobResult<T>, worker: bool) -> T {
    let (job_thread, value) = result.unwrap();
    assert_eq!(job_thread != thread::current().id(), worker);
    value
}

fn collect_send<T: Send>(source: impl Stream<Item = JobResult<T>> + Send, worker: bool) -> Vec<T> {
    thread::scope(|scope| {
        scope
            .spawn(move || block_on(source.map(|result| placed_value(result, worker)).collect()))
            .join()
            .unwrap()
    })
}

#[test]
fn inline_coordinator_transfers_with_a_local_tag_and_refills_without_cloning() {
    let app = App::<()>::default();
    let items = [1, 2, 3];
    let source = stream::iter(items.each_ref().map(|item| prefilled_inbox(item).1));
    let output = PlacementMap::stream(&app, PhantomData::<PlacementTag>, source);
    let mut values = collect_send(output, false);
    values.sort_unstable();
    assert_eq!(values, items.each_ref());
    assert_eq!(app.clones.0.load(Ordering::Relaxed), 0);
}

type BorrowedSource<'a, T> = Pin<&'a mut dyn Stream<Item = Receiver<T>>>;

async fn check_spawned<R: 'static, T: Debug + Eq + From<u8> + 'static>(app: &App<R>, worker: bool)
where
    for<'a> PlacementMap: Computer<
            &'a App<R>,
            PlacementTag,
            (),
            Output: AttachStream<BorrowedSource<'a, T>, Item = JobResult<T>>,
        >,
{
    let (a, inbox_a) = bounded(1);
    let (b, inbox_b) = bounded(1);
    let (c, inbox_c) = bounded(1);
    drop(c); // C panics when it is admitted after B's delivery.
    let (_, inbox_d) = prefilled_inbox(T::from(4));

    let caller = thread::current().id();
    let reads = Cell::new(0); // The source borrows this non-Sync counter.
    let source = stream::iter([inbox_a, inbox_b, inbox_c, inbox_d]).inspect(|_| {
        assert_eq!(thread::current().id(), caller);
        reads.set(reads.get() + 1);
    });
    let source: BorrowedSource<'_, T> = pin!(source);
    let mut output = pin!(PlacementMap::stream(
        app,
        PhantomData::<PlacementTag>,
        source
    ));
    assert_eq!(app.clones.0.load(Ordering::Relaxed), 0);

    let mut next = pin!(output.next());
    assert!(poll_once(next.as_mut()).await.is_none());
    assert_eq!(reads.get(), 2);
    assert_eq!(app.clones.0.load(Ordering::Relaxed), 1);

    // Both jobs are gated and the map is full. Only B's task can wake this
    // reader while the coordinator stays unpolled.
    let ready = join_notification(&mut next);
    assert!(ready.is_empty());
    b.try_send(T::from(2)).unwrap();
    ready.recv().await.unwrap();
    assert!(
        b.is_closed(),
        "B finished and released its inbox without another map poll"
    );
    assert_eq!(reads.get(), 2);
    assert_eq!(placed_value(next.await.unwrap(), worker), T::from(2));
    assert_eq!(reads.get(), 2);

    let failure = TaskFailure::Panicked(Some("job inbox closed".into()));
    assert_eq!(output.next().await, Some(Err(failure.to_string())));
    assert_eq!(reads.get(), 3);
    assert_eq!(
        placed_value(output.next().await.unwrap(), worker),
        T::from(4)
    );
    a.try_send(T::from(1)).unwrap();
    assert_eq!(
        placed_value(output.next().await.unwrap(), worker),
        T::from(1)
    );
    assert_eq!(output.next().await, None);
    assert_eq!(app.clones.0.load(Ordering::Relaxed), 1);
}

fn check_worker<R: CanSpawnTask + Send + Sync + 'static>(runtime: Arc<R>) {
    let app = Worker::new(runtime);
    block_on(check_spawned::<_, u8>(&app, true));

    let source = stream::iter([prefilled_inbox(5_u8).1]);
    let output = PlacementMap::stream(&app, PhantomData::<PlacementTag>, source);
    assert_eq!(collect_send(output, true), [5]);
    assert_eq!(app.clones.0.load(Ordering::Relaxed), 2);
}

// Each Branch stays inside its poll until the observer sees both worker threads.
fn check_worker_overlap<R: CanSpawnTask + Send + Sync + 'static>(runtime: Arc<R>) {
    parallel::overlap(runtime, |app| {
        let inputs = stream::iter([Arc::new(40), Arc::new(41)]);
        let output = Map::<UseContext>::stream(app, PhantomData::<Branch<1>>, inputs);
        let mut values = block_on(
            output
                .map(|result| result.unwrap().get())
                .collect::<Vec<_>>(),
        );
        values.sort_unstable();
        assert_eq!(values, [41, 42]);
    });
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_stream_items_overlap_on_distinct_workers() {
    check_worker_overlap(parallel::tokio_pool());
}

#[cfg(feature = "smol")]
#[test]
fn smol_stream_items_overlap_on_distinct_workers() {
    parallel::with_smol(check_worker_overlap);
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_places_local_and_worker_stream_jobs() {
    local::on_tokio(async |app| check_spawned::<_, Rc<u8>>(app, false).await);
    check_worker(parallel::tokio_pool());
}

#[cfg(feature = "smol")]
#[test]
fn smol_places_local_and_worker_stream_jobs() {
    local::on_smol(async |app| check_spawned::<_, Rc<u8>>(app, false).await);
    parallel::with_smol(check_worker);
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_stream_work_follows_the_map_owner() {
    local::on_tokio(async |app| ownership::check(app, true).await);
    block_on(ownership::check(&Worker::new(parallel::tokio_pool()), true));
}

#[cfg(feature = "smol")]
#[test]
fn smol_stream_work_follows_the_map_owner() {
    local::on_smol(async |app| ownership::check(app, true).await);
    parallel::with_smol(|pool| block_on(ownership::check(&Worker::new(pool), true)));
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_mapped_graphs_release_nodes_on_owner_drop() {
    local::on_tokio(async |app| mapped_graphs::check_owner_drop(app, true).await);
    block_on(mapped_graphs::check_owner_drop(
        &Worker::new(parallel::tokio_pool()),
        true,
    ));
}

#[cfg(feature = "smol")]
#[test]
fn smol_mapped_graphs_release_nodes_on_owner_drop() {
    local::on_smol(async |app| mapped_graphs::check_owner_drop(app, true).await);
    parallel::with_smol(|pool| block_on(mapped_graphs::check_owner_drop(&Worker::new(pool), true)));
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_mapped_graphs_drain_on_parent_cancellation() {
    local::on_tokio(async |app| mapped_graphs::check_cancellation(app.clone()).await);
    block_on(mapped_graphs::check_cancellation(Worker::new(
        parallel::tokio_pool(),
    )));
}

#[cfg(feature = "smol")]
#[test]
fn smol_mapped_graphs_drain_on_parent_cancellation() {
    local::on_smol(async |app| mapped_graphs::check_cancellation(app.clone()).await);
    parallel::with_smol(|pool| block_on(mapped_graphs::check_cancellation(Worker::new(pool))));
}
