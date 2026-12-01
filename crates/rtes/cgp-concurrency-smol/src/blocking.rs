use core::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::Arc;

use cgp::prelude::*;
use smol::{Executor, LocalExecutor};

use crate::runtime::{
    BlockOn, BlockOnComponent, BlockingLimit, BlockingRuntime, BlockingTask, HasRuntime,
    HasRuntimeType, Unblock, UnblockComponent,
};

/// Drives the selected Smol executor and offloads closures to the native blocking pool.
pub type Blocking<R = Executor<'static>> = BlockingRuntime<R, BlockingProvider>;

/// Wire either blocking component on an application using Smol.
#[derive(Clone, Copy)]
pub struct BlockingProvider;

trait DriveExecutor {
    fn drive<F: Future>(&self, future: F) -> F::Output;
}

impl DriveExecutor for Executor<'_> {
    fn drive<F: Future>(&self, future: F) -> F::Output {
        smol::block_on(self.run(future))
    }
}

impl DriveExecutor for LocalExecutor<'_> {
    fn drive<F: Future>(&self, future: F) -> F::Output {
        smol::block_on(self.run(future))
    }
}

impl<R: DriveExecutor> DriveExecutor for &R {
    fn drive<F: Future>(&self, future: F) -> F::Output {
        (**self).drive(future)
    }
}

impl<R: DriveExecutor> DriveExecutor for Arc<R> {
    fn drive<F: Future>(&self, future: F) -> F::Output {
        (**self).drive(future)
    }
}

impl<R: DriveExecutor> DriveExecutor for Rc<R> {
    fn drive<F: Future>(&self, future: F) -> F::Output {
        (**self).drive(future)
    }
}

#[cgp_impl(BlockingProvider)]
#[use_type(HasRuntimeType.Runtime)]
impl BlockOn
where
    Self: HasRuntime,
    Runtime: DriveExecutor,
{
    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.runtime().drive(future)
    }
}

/// A cloneable, offload-only pool for callers using Smol's global blocking workers.
#[derive(Clone, HasField)]
pub struct SmolBlockingPool {
    blocking_limit: BlockingLimit,
}

impl SmolBlockingPool {
    pub fn new(slots: NonZeroUsize) -> Self {
        Self {
            blocking_limit: BlockingLimit::new(slots),
        }
    }
}

delegate_and_check_components! {
    SmolBlockingPool {
        UnblockComponent: BlockingProvider,
    }
}

#[cgp_impl(BlockingProvider)]
impl Unblock {
    type BlockingHandle<T: Send + 'static> = BlockingTask<T, smol::Task<()>>;

    fn unblock<F, T>(
        &self,
        work: F,
        #[implicit] blocking_limit: &BlockingLimit,
    ) -> Self::BlockingHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        blocking_limit.submit(work, |submission| {
            smol::spawn(async move {
                if let Some(work) = submission.admit().await {
                    smol::unblock(work).await;
                }
            })
        })
    }
}
