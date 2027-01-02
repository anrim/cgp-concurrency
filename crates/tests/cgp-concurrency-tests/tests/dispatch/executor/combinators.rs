//! Keep the same handler types and inputs. Only the application wiring changes.
use core::num::NonZeroUsize;

use cgp::field::traits::HasField;
use cgp_concurrency::stream::{self, AttachStream, iter};
use cgp_handler::{HandlerRef, HandlerRefComponent, Promote, PromoteRef};
use futures_lite::StreamExt;

use super::*;

type Both = Product![UseContext, UseContext];
type Report = PipeHandlers<Product![ReturnInput, ParallelHandlers<Both>]>;
type Pair = Promote<Join<Both>>;
type Batch = stream::Map<UseContext, UseContext>;

impl<R> HasField<Batch> for App<R> {
    type Value = NonZeroUsize;

    fn get_field(&self, _: PhantomData<Batch>) -> &NonZeroUsize {
        const TWO: NonZeroUsize = NonZeroUsize::new(2).unwrap();
        &TWO
    }
}

// The complete pipe can itself cross a worker boundary.
impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (Worker<R>, Branch<1>, Arc<u8>) for Report);

// A promoted join and a promoted map can themselves be jobs. Here the join
// runs a pipe containing a parallel group, so the worker boundary is nested.
type Nested = Promote<Join<Product![Report, Promote<Batch>]>>;
type PairStream<T> = futures_lite::stream::Iter<std::array::IntoIter<T, 2>>;
type Inputs = Product![Arc<u8>, PairStream<Arc<u8>>];
impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (Worker<R>, Branch<1>, PairStream<Arc<u8>>) for Promote<Batch>);
impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (Worker<R>, Branch<1>, Inputs) for Nested);

fn block_on_send<F: Future + Send>(work: F) -> F::Output {
    block_on(work)
}

// The outer job can move to a worker even when its branches run inline.
// Only dispatch uses the tag. The handler future owns just the value.
type LocalTag = std::rc::Rc<()>;

#[cgp_impl(new EchoValue)]
impl Handler<LocalTag, u8> for App {
    type Output = u8;

    fn handle(
        &self,
        _: PhantomData<LocalTag>,
        value: u8,
    ) -> impl Future<Output = Result<u8, String>> {
        core::future::ready(Ok(value))
    }
}

type InlinePair = Product![EchoValue, EchoValue];
impl_send_handler!((App, LocalTag, u8) for ParallelHandlers<InlinePair>);

#[test]
fn inline_branches_preserve_send_with_a_non_send_tag() {
    let app = App::default();
    let tag = PhantomData::<LocalTag>;
    let joined = Join::<InlinePair>::compute_async(&app, tag, product![1, 2]);
    assert_eq!(block_on_send(joined), product![Ok(1), Ok(2)]);
    let group = ParallelHandlers::<InlinePair>::handle_send(&app, tag, 3);
    assert_eq!(block_on_send(group), Ok(product![3, 3]));
    type EchoBatch = stream::Map<EchoValue, cgp::field::impls::UseField<Batch>>;
    let mapped = EchoBatch::compute_async(&app, tag, iter([4, 5]));
    assert_eq!(block_on_send(mapped), [Ok(4), Ok(5)]);
}

fn check_tag<R: CanSpawnTask + Send + Sync + 'static>(worker: &Worker<R>) {
    // The command is only a type. No Rc crosses a thread.
    let tag = PhantomData::<std::rc::Rc<()>>;
    type Jobs = Product![ReturnInput, ReturnInput];
    let joined = Join::<Jobs>::compute_async(worker, tag, product![1, 2]);
    assert_eq!(block_on_send(joined), product![Ok(1), Ok(2)]);
    let group = ParallelHandlers::<Jobs>::handle(worker, tag, 3);
    assert_eq!(block_on_send(group), Ok(product![3, 3]));
    type Echo = stream::Map<ReturnInput, cgp::field::impls::UseField<Batch>>;
    let mapped = Echo::compute_async(worker, tag, iter([4, 5]));
    assert_eq!(block_on_send(mapped), [Ok(4), Ok(5)]);
}

fn compare<R: CanSpawnTask + Send + Sync + 'static>(runtime: Arc<R>) {
    let inline = App::<()>::default();
    let code = PhantomData::<Branch<1>>;
    let expected = block_on(Report::handle(&inline, code, Arc::new(40))).unwrap();
    parallel::overlap(runtime.clone(), |app| {
        assert_eq!(
            block_on(Report::handle(app, code, Arc::new(40))).unwrap(),
            expected
        );
    });

    let pair = || product![Arc::new(40), Arc::new(41)];
    let expected = block_on(Pair::handle(&inline, code, pair())).unwrap();
    parallel::overlap(runtime.clone(), |app| {
        assert_eq!(block_on(Pair::handle(app, code, pair())).unwrap(), expected);
    });

    let batch = || iter([Arc::new(40), Arc::new(41)]);
    let expected = block_on(Promote::<Batch>::handle(&inline, code, batch())).unwrap();
    parallel::overlap(runtime.clone(), |app| {
        assert_eq!(
            block_on(Promote::<Batch>::handle(app, code, batch())).unwrap(),
            expected
        );
    });

    let worker = Worker::new(runtime);
    check_tag(&worker);

    let input = || product![Arc::new(40), batch()];
    let expected = block_on(Nested::handle(&inline, code, input())).unwrap();
    let parent = SpawnWorkerTasks::<Product![Nested]>::on(worker.clone());
    let product![outcome] = block_on(parent.spawn(code, worker.clone(), product![input()]));
    assert_eq!(outcome, TaskOutcome::Completed(Ok(expected)));

    let panic = PhantomData::<Branch<0>>;
    let error = TaskFailure::Panicked(Some("branch failed".into())).to_string();
    let results = block_on(Batch::compute_async(&worker, panic, batch()));
    assert_eq!(results, [Err(error.clone()), Err(error.clone())]);
    assert_eq!(
        block_on(Report::handle(&worker, panic, Arc::new(40))),
        Err(error)
    );
}

type Serial = stream::Map<Check, UseContext>;
impl<R> HasField<Serial> for App<R> {
    type Value = NonZeroUsize;
    fn get_field(&self, _: PhantomData<Serial>) -> &NonZeroUsize {
        &NonZeroUsize::MIN
    }
}

pub(super) async fn abort<R>(app: App<R>, worker: bool)
where
    App<R>: HasAsyncExecutor,
    Join<Product![Check, Check]>: AsyncComputer<
            App<R>,
            (),
            Product![CheckInput, CheckInput],
            Output = Product![Result<char, String>, Result<char, String>],
        >,
    Serial: AsyncComputer<App<R>, (), PairStream<CheckInput>, Output = Vec<Result<char, String>>>,
{
    // A fixed join owns both children. Dropping it must wake both gates.
    let (send, events) = unbounded();
    let inputs = product![('a', send.clone()), ('b', send)];
    let mut join = Box::pin(Join::<Product![Check, Check]>::join(&app, inputs));
    assert!(futures_lite::future::poll_once(&mut join).await.is_none());
    if !worker {
        // The caller has returned from polling the join. Only the executor
        // can start the two local tasks while we wait for their events.
        assert!(events.is_empty());
    }
    let (_, first) = start(&events, worker).await;
    let (_, second) = start(&events, worker).await;
    drop(join);
    first.closed().await;
    second.closed().await;
    assert!(events.recv().await.is_err());

    // A bounded map must also discard the queued input without starting it.
    let (send, events) = unbounded();
    let mut run = Box::pin(Serial::map(&app, iter([('a', send.clone()), ('b', send)])));
    assert!(futures_lite::future::poll_once(&mut run).await.is_none());
    let (name, gate) = start(&events, worker).await;
    assert_eq!(name, 'a');
    drop(run);
    gate.closed().await;
    assert!(events.recv().await.is_err());
}

type EchoResult = Result<u8, String>;
type EchoPair = Join<Product![ReturnInput, ReturnInput]>;
type EchoSerial = stream::Map<ReturnInput, cgp::field::impls::UseField<Serial>>;

async fn check_context_binding<R: Clone>(app: &App<R>, clones_per_call: usize)
where
    EchoPair:
        AsyncComputer<App<R>, (), Product![u8, u8], Output = Product![EchoResult, EchoResult]>,
    EchoSerial: AsyncComputer<App<R>, (), PairStream<u8>, Output = Vec<EchoResult>>,
    stream::OwnedMap<App<R>, LocalTag, ReturnInput>:
        AttachStream<PairStream<u8>, Item = EchoResult>,
{
    let clones = || app.clones.0.load(Ordering::Relaxed);
    let join = EchoPair::join(app, product![1, 2]);
    assert_eq!(clones(), 0);
    assert_eq!(join.await, product![Ok(1), Ok(2)]);
    assert_eq!(clones(), clones_per_call);

    // A limit of one forces a refill. It must reuse the same bound context.
    let batch = EchoSerial::map(app, iter([3, 4]));
    assert_eq!(clones(), clones_per_call);
    assert_eq!(batch.await, [Ok(3), Ok(4)]);
    assert_eq!(clones(), 2 * clones_per_call);

    // Share the runtime, but count copies of the moved application separately.
    let owned = App::new(app.runtime.clone());
    let copies = Arc::clone(&owned.clones.0);
    let map = EchoSerial::owned(owned, PhantomData::<LocalTag>);
    let results = map.attach(iter([5, 6]));
    assert_eq!(results.collect::<Vec<_>>().await, [Ok(5), Ok(6)]);
    assert_eq!(copies.load(Ordering::Relaxed), 0);
}

#[test]
fn inline_calls_borrow_the_context() {
    block_on(check_context_binding(&App::new(()), 0));
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_calls_share_one_context_clone() {
    local::on_tokio(async |app| check_context_binding(app, 1).await);
    block_on(check_context_binding(
        &Worker::new(parallel::tokio_pool()),
        1,
    ));
}

#[cfg(feature = "smol")]
#[test]
fn smol_calls_share_one_context_clone() {
    local::on_smol(async |app| check_context_binding(app, 1).await);
    parallel::with_smol(|pool| block_on(check_context_binding(&Worker::new(pool), 1)));
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_runs_wired_combinators() {
    let pool = parallel::tokio_pool();
    compare(pool.clone());
    block_on(abort(Worker::new(pool.clone()), true));
}

#[cfg(feature = "smol")]
#[test]
fn smol_runs_wired_combinators() {
    parallel::with_smol(|pool| {
        compare(pool.clone());
        block_on(abort(Worker::new(pool), true));
    });
}

impl<R> App<R> {
    async fn accept(&self, value: u8) -> Result<bool, String> {
        self.meet().await;
        match value {
            0 => panic!("selection failed"),
            1 => Ok(false),
            3 => Err("invalid item".into()),
            _ => Ok(true),
        }
    }
}

delegate_components! { Select { stream::StreamLifecycleComponent: stream::Inherit } }

// The tag selects this operation, but only the input and context survive dispatch.
#[cgp_impl(new Select)]
impl<R, T: core::ops::Deref<Target = u8>> Handler<LocalTag, T> for App<R> {
    type Output = Option<T>;

    #[expect(
        clippy::manual_async_fn,
        reason = "Keep the non-Send tag out of the future"
    )]
    fn handle(
        &self,
        _: PhantomData<LocalTag>,
        item: T,
    ) -> impl Future<Output = Result<Option<T>, String>> {
        async move {
            futures_lite::future::yield_now().await;
            Ok(self.accept(*item).await?.then_some(item))
        }
    }
}

impl_send_handler!([R: Send + Sync] (Worker<R>, LocalTag, Arc<u8>) for Select);

type Selected = stream::FilterMap<Select, cgp::field::impls::UseField<Batch>>;

// Implement HandlerRef directly so the tag selects the predicate without
// being captured by an async adapter.
#[cgp_impl(new Accept)]
impl<R, T: core::ops::Deref<Target = u8>> HandlerRef<LocalTag, T> for App<R> {
    type Output = bool;

    #[expect(
        clippy::manual_async_fn,
        reason = "Keep the non-Send tag out of the future"
    )]
    fn handle_ref(
        &self,
        _: PhantomData<LocalTag>,
        item: &T,
    ) -> impl Future<Output = Result<bool, String>> {
        async move {
            futures_lite::future::yield_now().await;
            self.accept(**item).await
        }
    }
}

// Register the extension directly. Filter must dispatch this same type on both runtimes.
impl_send_handler!([R: Send + Sync] (Worker<R>, LocalTag, Arc<u8>) for cgp_handler_extra::Keep<Accept>);

type Matches = stream::Filter<Accept, cgp::field::impls::UseField<Batch>>;

#[test]
fn worker_filter_can_own_a_non_sync_item_when_the_predicate_ends_its_borrow() {
    use core::cell::Cell;

    #[cgp_impl(new Nonzero)]
    impl<R> HandlerRef<(), Cell<u8>> for App<R> {
        type Output = bool;

        fn handle_ref(
            &self,
            _: PhantomData<()>,
            item: &Cell<u8>,
        ) -> impl Future<Output = Result<bool, String>> {
            // Only the copied byte enters the future. Holding &Cell here would require Sync.
            let value = item.get();
            async move {
                futures_lite::future::yield_now().await;
                Ok(value != 0)
            }
        }
    }

    impl_send_handler!([R: Send + Sync] (Worker<R>, (), Cell<u8>) for Keep<Nonzero>);

    fn check<R: CanSpawnTask + Send + Sync + 'static>(runtime: Arc<R>) {
        type Stage = stream::Filter<Nonzero, cgp::field::impls::UseField<Batch>>;
        let worker = Worker::new(runtime);
        let matches = block_on(Stage::filter(&worker, iter([Cell::new(0), Cell::new(1)])));
        assert_eq!(matches, [Ok(Cell::new(1))]);
    }

    #[cfg(feature = "tokio")]
    check(parallel::tokio_pool());
    #[cfg(feature = "smol")]
    parallel::with_smol(check);
}

#[test]
fn filters_overlap_on_distinct_worker_threads() {
    fn check<R: CanSpawnTask + Send + Sync + 'static>(runtime: Arc<R>) {
        let tag = PhantomData::<LocalTag>;
        let items = || [Arc::new(1), Arc::new(2)];
        parallel::overlap(runtime.clone(), |app| {
            assert_eq!(
                block_on_send(Selected::compute_async(app, tag, iter(items()))),
                [Ok(Arc::new(2))]
            );
        });
        parallel::overlap(runtime, |app| {
            assert_eq!(
                block_on_send(Matches::compute_async(app, tag, iter(items()))),
                [Ok(Arc::new(2))]
            );
        });
    }

    #[cfg(feature = "tokio")]
    check(parallel::tokio_pool());
    #[cfg(feature = "smol")]
    parallel::with_smol(check);
}

#[test]
fn filters_preserve_a_non_send_tag_across_worker_bindings() {
    fn check<R: CanSpawnTask + Send + Sync + 'static>(runtime: Arc<R>) {
        let worker = Worker::new(runtime);
        let tag = PhantomData::<LocalTag>;
        let items = [1, 2, 3, 4];
        let inline = App::<()>::default();
        let borrowed = block_on_send(Selected::compute_async(
            &inline,
            tag,
            iter(items.each_ref()),
        ));
        assert_eq!(borrowed, [Ok(&2), Err("invalid item".into()), Ok(&4)]);

        assert_eq!(
            block_on_send(Matches::compute_async(&inline, tag, iter(items.each_ref()))),
            borrowed
        );

        // Drive both inline batches inside a worker with the same dispatch-only tag.
        let job = worker.spawn_task(async move {
            let selected = Selected::compute_async(
                &inline,
                PhantomData::<LocalTag>,
                iter(items.map(Arc::new)),
            )
            .await;
            let matches =
                Matches::compute_async(&inline, PhantomData::<LocalTag>, iter(items.map(Arc::new)))
                    .await;
            assert_eq!(selected, matches);
            matches
        });
        let selected = block_on_send(Selected::compute_async(
            &worker,
            tag,
            iter(items.map(Arc::new)),
        ));
        assert_eq!(
            selected,
            [Ok(Arc::new(2)), Err("invalid item".into()), Ok(Arc::new(4))]
        );
        assert_eq!(
            block_on_send(Matches::compute_async(
                &worker,
                tag,
                iter(items.map(Arc::new))
            )),
            selected
        );
        assert_eq!(block_on(job), TaskOutcome::Completed(selected));
    }

    #[cfg(feature = "tokio")]
    check(parallel::tokio_pool());
    #[cfg(feature = "smol")]
    parallel::with_smol(check);
}

#[test]
fn filters_keep_worker_panics_in_order_with_handler_errors() {
    fn check<R: CanSpawnTask + Send + Sync + 'static>(runtime: Arc<R>) {
        let worker = Worker::new(runtime);
        let tag = PhantomData::<LocalTag>;
        let items = || [3, 1, 0, 4].map(Arc::new);
        let panic = TaskFailure::Panicked(Some("selection failed".into())).to_string();
        let expected = [Err("invalid item".into()), Err(panic), Ok(Arc::new(4))];
        assert_eq!(
            block_on_send(Selected::compute_async(&worker, tag, iter(items()))),
            expected
        );
        assert_eq!(
            block_on_send(Matches::compute_async(&worker, tag, iter(items()))),
            expected
        );
    }

    #[cfg(feature = "tokio")]
    check(parallel::tokio_pool());
    #[cfg(feature = "smol")]
    parallel::with_smol(check);
}

#[test]
fn dropping_worker_filters_aborts_pending_work_and_stops_intake() {
    fn check<R: CanSpawnTask + Send + Sync + 'static>(runtime: Arc<R>) {
        let worker = Worker::new(runtime);
        block_on(drop_filter::<SerialFilterMap, _>(
            &worker,
            Placement::Worker,
        ));
        block_on(drop_filter::<SerialFilter, _>(&worker, Placement::Worker));
    }

    #[cfg(feature = "tokio")]
    check(parallel::tokio_pool());
    #[cfg(feature = "smol")]
    parallel::with_smol(check);
}

pub(super) async fn local_predicate<R: CanSpawnLocalTask + 'static>(app: &App<std::rc::Rc<R>>) {
    use crate::input_combinators::LocalMinimum;

    type Minimum = stream::Filter<PromoteRef<LocalMinimum>, cgp::field::impls::UseField<Batch>>;
    assert_eq!(Minimum::filter(app, iter([0, 1])).await, [Ok(1)]);
}

pub(super) async fn local_filter<R: CanSpawnLocalTask + 'static>(app: &App<std::rc::Rc<R>>) {
    use std::rc::Rc;

    let items = [1, 2, 3, 4].map(Rc::new);
    let kept = items[1].clone();
    let selected = Selected::compute_async(app, PhantomData::<LocalTag>, iter(items.clone())).await;
    let matches = Matches::compute_async(app, PhantomData::<LocalTag>, iter(items)).await;
    assert_eq!(
        selected,
        [Ok(kept.clone()), Err("invalid item".into()), Ok(Rc::new(4))]
    );
    assert!(Rc::ptr_eq(selected[0].as_ref().unwrap(), &kept));
    assert_eq!(matches, selected);
    assert!(Rc::ptr_eq(matches[0].as_ref().unwrap(), &kept));
}

pub(super) async fn drop_local_filters<R: CanSpawnLocalTask + 'static>(app: &App<std::rc::Rc<R>>) {
    drop_filter::<SerialFilterMap, _>(app, Placement::Local).await;
    drop_filter::<SerialFilter, _>(app, Placement::Local).await;
}

type Tracked = (CheckInput, Sender<()>);
#[cgp_impl(new Wait)]
impl<R> Handler<(), &Tracked> for App<R> {
    type Output = bool;

    async fn handle(&self, _: PhantomData<()>, item: &Tracked) -> Result<bool, String> {
        Check::handle(self, PhantomData, item.0.clone()).await?;
        Ok(true)
    }
}

impl_send_handler!([R: Send + Sync] (Worker<R>, (), Tracked) for Keep<PromoteRef<Wait>>);
type SerialFilter = stream::Filter<PromoteRef<Wait>, cgp::field::impls::UseField<Serial>>;

type SerialFilterMap =
    stream::FilterMap<Keep<PromoteRef<Wait>>, cgp::field::impls::UseField<Serial>>;

#[test]
fn dropping_inline_filters_releases_the_batch() {
    let app = App::<()>::default();
    block_on(drop_filter::<SerialFilterMap, _>(&app, Placement::Inline));
    block_on(drop_filter::<SerialFilter, _>(&app, Placement::Inline));
}

type TrackedStream = std::pin::Pin<Box<dyn stream::Stream<Item = Tracked>>>;

enum Placement {
    Inline,
    Local,
    Worker,
}

async fn drop_filter<Stage, R>(app: &App<R>, placement: Placement)
where
    Stage: AsyncComputer<App<R>, (), TrackedStream>,
{
    use std::rc::Rc;

    use futures_lite::future::{or, poll_once};

    let (send, events) = unbounded();
    let (mark, released) = bounded(1);
    let items = ['a', 'b', 'c'].map(|name| ((name, send.clone()), mark.clone()));
    drop(mark);
    drop(send);
    let reads = Rc::new(core::cell::Cell::new(0));
    let count = reads.clone();
    let inputs = items
        .into_iter()
        .inspect(move |_| count.set(count.get() + 1));
    let inputs: TrackedStream = Box::pin(iter(inputs));
    let mut batch = Box::pin(Stage::compute_async(app, PhantomData, inputs));
    assert!(poll_once(&mut batch).await.is_none());
    // An inline call has started. A local task can start only after we yield,
    // while the batch remains unpolled. A worker can race the first poll.
    match placement {
        Placement::Inline => assert!(!events.is_empty()),
        Placement::Local => assert!(events.is_empty()),
        Placement::Worker => {}
    }
    let worker = matches!(placement, Placement::Worker);
    let (name, first) = start(&events, worker).await;
    assert_eq!((name, reads.get()), ('a', 1));
    first.try_send(Ok(())).unwrap();

    let gate = or(
        async {
            (&mut batch).await;
            panic!("the second item is still gated")
        },
        async {
            finish(&events, 'a').await;
            let (name, gate) = start(&events, worker).await;
            assert_eq!((name, reads.get()), ('b', 2));
            gate
        },
    )
    .await;
    // One retained result, one gated call and one unread input.
    assert_eq!(released.sender_count(), 3);
    drop(batch);
    gate.closed().await;
    assert!(events.recv().await.is_err());
    assert_eq!(reads.get(), 2);
    assert!(released.recv().await.is_err());
}
