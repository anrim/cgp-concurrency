// Argument bounds adapted from contextgeneric/cgp (Apache-2.0).
use core::future::Future;

use cgp::prelude::*;

use crate::{HasRuntime, HasRuntimeType, TaskHandle, UseRuntime};

/// Drives a future from a synchronous entry point on the calling thread.
#[cgp_component(BlockOn)]
pub trait CanBlockOn {
    /// Returns the output. Both future and output may borrow local data and may be non-`Send`.
    fn block_on<F: Future>(&self, future: F) -> F::Output;
}

/// Offloads an owned closure to a blocking worker.
#[cgp_component(Unblock)]
pub trait CanUnblock {
    /// Owns the submission from its wait for capacity through the closure's exit.
    type BlockingHandle<T: Send + 'static>: TaskHandle<T> + Send + 'static;

    /// Returns an owner without blocking the caller on capacity or execution.
    /// Cancellation, abort, or owner drop can prevent the closure from starting.
    /// Once started, it runs to completion or unwind and holds its slot until exit.
    /// Borrow the owner with [`TaskHandle::drain`] to observe its terminal outcome.
    #[must_use = "keep the owner to await the blocking result. Dropping it requests cancellation"]
    fn unblock<F, T>(&self, work: F) -> Self::BlockingHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static;
}

#[cgp_impl(UseRuntime)]
#[use_type(HasRuntimeType.Runtime)]
impl BlockOn
where
    Self: HasRuntime,
    Runtime: CanBlockOn,
{
    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.runtime().block_on(future)
    }
}

#[cgp_impl(UseRuntime)]
#[use_type(HasRuntimeType.Runtime)]
impl Unblock
where
    Self: HasRuntime,
    Runtime: CanUnblock,
{
    type BlockingHandle<T: Send + 'static> = <Runtime as CanUnblock>::BlockingHandle<T>;

    fn unblock<F, T>(&self, work: F) -> Self::BlockingHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.runtime().unblock(work)
    }
}
