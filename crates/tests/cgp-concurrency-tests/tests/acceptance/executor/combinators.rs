//! Keep the same handler types and inputs. Only the application wiring changes.

use cgp_handler::Promote;

use super::*;

type Both = Product![UseContext, UseContext];
type Report = PipeHandlers<Product![ReturnInput, ParallelHandlers<Both>]>;
type Pair = Promote<Join<Both>>;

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
}

fn check_tag<R: CanSpawnTask + Send + Sync + 'static>(worker: &Worker<R>) {
    // The command is only a type. No Rc crosses a thread.
    let tag = PhantomData::<std::rc::Rc<()>>;
    type Jobs = Product![ReturnInput, ReturnInput];
    let joined = Join::<Jobs>::compute_async(worker, tag, product![1, 2]);
    assert_eq!(block_on_send(joined), product![Ok(1), Ok(2)]);
    let group = ParallelHandlers::<Jobs>::handle(worker, tag, 3);
    assert_eq!(block_on_send(group), Ok(product![3, 3]));
}

fn compare<R: CanSpawnTask + Send + Sync + 'static>(runtime: Arc<R>) {
    let local = App::<()>::default();
    let code = PhantomData::<Branch<1>>;
    let expected = block_on(Report::handle(&local, code, Arc::new(40))).unwrap();
    parallel::overlap(runtime.clone(), |app| {
        assert_eq!(
            block_on(Report::handle(app, code, Arc::new(40))).unwrap(),
            expected
        );
    });

    let pair = || product![Arc::new(40), Arc::new(41)];
    let expected = block_on(Pair::handle(&local, code, pair())).unwrap();
    parallel::overlap(runtime.clone(), |app| {
        assert_eq!(block_on(Pair::handle(app, code, pair())).unwrap(), expected);
    });

    let worker = Worker::new(runtime);
    check_tag(&worker);
    let panic = PhantomData::<Branch<0>>;
    let error = TaskFailure::Panicked(Some("branch failed".into())).to_string();
    assert_eq!(
        block_on(Report::handle(&worker, panic, Arc::new(40))),
        Err(error)
    );
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_runs_wired_combinators() {
    compare(parallel::tokio_pool());
}

#[cfg(feature = "smol")]
#[test]
fn smol_runs_wired_combinators() {
    parallel::with_smol(compare);
}
