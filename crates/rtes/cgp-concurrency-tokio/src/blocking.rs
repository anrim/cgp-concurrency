use core::borrow::Borrow;

use cgp::prelude::*;
use tokio::runtime::{Handle, Runtime};

use crate::runtime::{
    BlockOn, BlockOnComponent, BlockingLimit, BlockingRuntime, BlockingTask, HasRuntime,
    HasRuntimeType, Unblock, UnblockComponent,
};
use crate::runtime_handle::HasTokioHandle;

/// Drives futures on a Tokio runtime and offloads closures to its blocking pool.
pub type Blocking<R = Runtime> = BlockingRuntime<R, BlockingProvider>;

/// A cloneable, offload-only pool for callers that have a Tokio handle.
pub type TokioBlockingPool = Blocking<Handle>;

/// Wire either blocking component to the application's selected Tokio runtime.
#[derive(Clone, Copy)]
pub struct BlockingProvider;

#[cgp_impl(BlockingProvider)]
#[use_type(HasRuntimeType.Runtime as SelectedRuntime)]
impl BlockOn
where
    Self: HasRuntime,
    SelectedRuntime: Borrow<Runtime>,
{
    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.runtime().borrow().block_on(future)
    }
}

#[cgp_impl(BlockingProvider)]
#[use_type(HasRuntimeType.Runtime as SelectedRuntime)]
impl Unblock
where
    Self: HasRuntime,
    SelectedRuntime: HasTokioHandle,
{
    type BlockingHandle<T: Send + 'static> = BlockingTask<T, tokio::task::JoinHandle<()>>;

    fn unblock<F, T>(
        &self,
        work: F,
        #[implicit] blocking_limit: &BlockingLimit,
    ) -> Self::BlockingHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let handle = self.runtime().tokio_handle();
        let worker = handle.clone();
        blocking_limit.submit(work, |submission| {
            handle.spawn(async move {
                if let Some(work) = submission.admit().await {
                    let _ = worker.spawn_blocking(work).await;
                }
            })
        })
    }
}
