//! A local task can make progress while its coordinator is unpolled.
use core::num::NonZeroUsize;
use std::rc::Rc;

use cgp::field::traits::HasField;
use futures_lite::future::yield_now;

use super::*;

type Local<R> = App<Rc<R>>;

impl<R> HasRuntime for Local<R> {
    fn runtime(&self) -> &R {
        &self.runtime
    }
}

delegate_components! {
    <R> Local<R> {
        RuntimeTypeProviderComponent: UseType<R>,
        LocalTaskSpawnerComponent: UseRuntime,
        AsyncExecutorComponent: LocalExecution,
        HandlerComponent: UseDelegate<Commands>,
    }
}

#[cgp_impl(new Read)]
impl<R> Handler<(), Rc<u8>> for Local<R> {
    type Output = Rc<u8>;

    async fn handle(&self, _: PhantomData<()>, value: Rc<u8>) -> Result<Rc<u8>, String> {
        yield_now().await;
        assert!(*value != 0, "bad item");
        Ok(value)
    }
}

type Batch = Map<Read, UseContext>;
impl<R> HasField<Batch> for Local<R> {
    type Value = NonZeroUsize;

    fn get_field(&self, _: PhantomData<Batch>) -> &NonZeroUsize {
        &NonZeroUsize::MIN
    }
}

async fn groups<R: CanSpawnLocalTask + 'static>(app: &Local<R>) {
    type Pair = ParallelHandlers<Product![Read, Read]>;
    let item = Rc::new(3);
    let product![a, b] = Pair::handle(app, PhantomData, item.clone()).await.unwrap();
    assert!(Rc::ptr_eq(&a, &b));

    let error = TaskFailure::Panicked(Some("bad item".into())).to_string();
    let results = Batch::map(
        app,
        cgp_concurrency::stream::iter([Rc::new(0), item.clone()]),
    )
    .await;
    assert_eq!(results, [Err(error), Ok(item.clone())]);

    // Poll each owner once to admit work. Both children must start on this thread
    // without another poll of the owner. Dropping it must abort the gated tasks.
    combinators::abort(app.clone(), false).await;
}

#[cfg(feature = "tokio")]
pub(crate) fn on_tokio(run: impl AsyncFnOnce(&Local<cgp_concurrency::tokio::LocalExecutor>)) {
    let runtime = Rc::new(cgp_concurrency::tokio::LocalExecutor::new().unwrap());
    runtime.block_on(run(&Local::new(runtime.clone())));
}

#[cfg(feature = "smol")]
pub(crate) fn on_smol(run: impl AsyncFnOnce(&Local<cgp_concurrency::smol::LocalExecutor>)) {
    let runtime = Rc::new(cgp_concurrency::smol::LocalExecutor::new());
    runtime.block_on(run(&Local::new(runtime.clone())));
}

#[test]
fn filters_keep_owned_rc_inputs_in_local_tasks() {
    #[cfg(feature = "tokio")]
    on_tokio(combinators::local_filter);
    #[cfg(feature = "smol")]
    on_smol(combinators::local_filter);
}

#[test]
fn filter_allows_a_local_predicate_to_hold_rc_across_await() {
    #[cfg(feature = "tokio")]
    on_tokio(combinators::local_predicate);
    #[cfg(feature = "smol")]
    on_smol(combinators::local_predicate);
}

#[test]
fn dropping_local_filters_aborts_pending_work_and_stops_intake() {
    #[cfg(feature = "tokio")]
    on_tokio(combinators::drop_local_filters);
    #[cfg(feature = "smol")]
    on_smol(combinators::drop_local_filters);
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_runs_owned_local_branches() {
    on_tokio(groups);
}

#[cfg(feature = "smol")]
#[test]
fn smol_runs_owned_local_branches() {
    on_smol(groups);
}
