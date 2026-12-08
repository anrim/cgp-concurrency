//! Keep the same handler types and inputs. Only the application wiring changes.
use core::num::NonZeroUsize;

use cgp::field::traits::HasField;
use cgp_handler::Promote;

use super::*;

type Both = Product![UseContext, UseContext];
type Report = PipeHandlers<Product![ReturnInput, ParallelHandlers<Both>]>;
type Pair = Promote<Join<Both>>;
type Batch = Map<UseContext, UseContext>;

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
type Inputs = Product![Arc<u8>, [Arc<u8>; 2]];
impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (Worker<R>, Branch<1>, [Arc<u8>; 2]) for Promote<Batch>);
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
    type EchoBatch = Map<EchoValue, cgp::field::impls::UseField<Batch>>;
    let mapped = EchoBatch::compute_async(&app, tag, [4, 5]);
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
    type Echo = Map<ReturnInput, cgp::field::impls::UseField<Batch>>;
    let mapped = Echo::compute_async(worker, tag, [4, 5]);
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

    let batch = || [Arc::new(40), Arc::new(41)];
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

type Serial = Map<Check, UseContext>;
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
            Product![Node, Node],
            Output = Product![Result<char, String>, Result<char, String>],
        >,
    Serial: AsyncComputer<App<R>, (), [Node; 2], Output = Vec<Result<char, String>>>,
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
    let mut run = Box::pin(Serial::map(&app, [('a', send.clone()), ('b', send)]));
    assert!(futures_lite::future::poll_once(&mut run).await.is_none());
    let (name, gate) = start(&events, worker).await;
    assert_eq!(name, 'a');
    drop(run);
    gate.closed().await;
    assert!(events.recv().await.is_err());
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
