use core::num::NonZeroUsize;
use core::ops::Deref;
use std::io;

use cgp::prelude::*;

use crate::{
    BlockOnComponent, CanUnblock, HasRuntime, LocalTaskSpawnerComponent,
    RuntimeTypeProviderComponent, TaskSpawnerComponent, Unblock, UnblockComponent, UseRuntime,
};

/// An executor with a bounded blocking pool. Construct it with the adapter's `with_blocking`.
pub struct BlockingExecutor<E, Pool> {
    runtime: E,
    pool: Pool,
}

impl<E, Pool: CanUnblock> BlockingExecutor<E, Pool> {
    /// Attach a pool to the selected executor. Zero slots returns [`io::ErrorKind::InvalidInput`].
    pub fn new(
        runtime: E,
        slots: usize,
        make_pool: impl FnOnce(&E, NonZeroUsize) -> Pool,
    ) -> io::Result<Self> {
        let slots = NonZeroUsize::new(slots).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "blocking limit must be positive",
            )
        })?;
        let pool = make_pool(&runtime, slots);
        Ok(Self { runtime, pool })
    }

    /// Returns a handle that shares this executor's blocking limit and can move into a task.
    pub fn blocking_pool(&self) -> Pool
    where
        Pool: Clone,
    {
        self.pool.clone()
    }

    /// Submit an owned closure to this executor's blocking pool.
    #[must_use = "keep the owner to await the blocking result. Dropping it requests cancellation"]
    pub fn unblock<F, T>(&self, work: F) -> Pool::BlockingHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        CanUnblock::unblock(self, work)
    }
}

// Preserve the selected executor's inherent spawn and block_on methods.
impl<E, Pool> Deref for BlockingExecutor<E, Pool> {
    type Target = E;

    fn deref(&self) -> &E {
        &self.runtime
    }
}

impl<E, Pool> HasRuntime for BlockingExecutor<E, Pool> {
    fn runtime(&self) -> &E {
        &self.runtime
    }
}

#[cgp_impl(new UseBlockingPool)]
impl<E, Pool: CanUnblock> Unblock for BlockingExecutor<E, Pool> {
    type BlockingHandle<T: Send + 'static> = Pool::BlockingHandle<T>;

    fn unblock<F, T>(&self, work: F) -> Self::BlockingHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.pool.unblock(work)
    }
}

delegate_components! {
    <E, Pool> BlockingExecutor<E, Pool> {
        RuntimeTypeProviderComponent: UseType<E>,
        [BlockOnComponent, TaskSpawnerComponent, LocalTaskSpawnerComponent]: UseRuntime,
        UnblockComponent: UseBlockingPool,
    }
}
