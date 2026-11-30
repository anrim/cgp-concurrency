use std::rc::Rc;
use std::sync::Arc;

use cgp::prelude::*;
use smol::{Executor, LocalExecutor};

use crate::runtime::{BlockOn, BlockOnComponent, HasRuntime, HasRuntimeType};

/// Drives futures on the application's selected Smol executor.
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
