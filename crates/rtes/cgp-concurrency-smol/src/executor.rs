use std::io;

use cgp::prelude::*;

use crate::runtime::{
    BlockOnComponent, BlockingExecutor, CanBlockOn, CanSpawnLocalTask, CanSpawnTask, HasRuntime,
    LocalTaskSpawnerComponent, RuntimeTypeProviderComponent, TaskSpawnerComponent,
};
use crate::{BlockingProvider, SmolBlockingPool, SmolLocalTask, SmolTask, SpawnOnSmol};

/// Owns a Smol executor for `Send` tasks. Calling `block_on` drives its scheduled tasks.
#[derive(Default)]
pub struct Executor(smol::Executor<'static>);

impl Executor {
    /// Creates an empty executor.
    pub fn new() -> Self {
        Self::default()
    }

    /// Enable bounded blocking work on Smol's blocking pool. The limit must be positive.
    pub fn with_blocking(
        self,
        slots: usize,
    ) -> io::Result<BlockingExecutor<Self, SmolBlockingPool>> {
        BlockingExecutor::new(self, slots, |_, slots| SmolBlockingPool::new(slots))
    }

    /// Submits an owned task to this executor.
    pub fn spawn<F>(&self, future: F) -> SmolTask<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.spawn_task(future)
    }

    /// Drives a possibly borrowed, non-`Send` future alongside scheduled tasks.
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        CanBlockOn::block_on(self, future)
    }
}

impl HasRuntime for Executor {
    fn runtime(&self) -> &smol::Executor<'static> {
        &self.0
    }
}

delegate_and_check_components! {
    Executor {
        RuntimeTypeProviderComponent: UseType<smol::Executor<'static>>,
        BlockOnComponent: BlockingProvider,
        TaskSpawnerComponent: SpawnOnSmol,
    }
}

/// Owns a single-threaded Smol executor. Local tasks can hold `Rc` across awaits.
#[derive(Default)]
pub struct LocalExecutor(smol::LocalExecutor<'static>);

impl LocalExecutor {
    /// Creates an empty local executor.
    pub fn new() -> Self {
        Self::default()
    }

    /// Enable bounded blocking work alongside this local executor.
    pub fn with_blocking(
        self,
        slots: usize,
    ) -> io::Result<BlockingExecutor<Self, SmolBlockingPool>> {
        BlockingExecutor::new(self, slots, |_, slots| SmolBlockingPool::new(slots))
    }

    /// Submits an owned task to this executor's thread.
    pub fn spawn<F>(&self, future: F) -> SmolLocalTask<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        self.spawn_local_task(future)
    }

    /// Drives the future and local tasks together on the calling thread.
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        CanBlockOn::block_on(self, future)
    }
}

impl HasRuntime for LocalExecutor {
    fn runtime(&self) -> &smol::LocalExecutor<'static> {
        &self.0
    }
}

delegate_and_check_components! {
    LocalExecutor {
        RuntimeTypeProviderComponent: UseType<smol::LocalExecutor<'static>>,
        BlockOnComponent: BlockingProvider,
        LocalTaskSpawnerComponent: SpawnOnSmol,
    }
}
