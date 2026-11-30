use std::io;

use cgp::prelude::*;
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::task::LocalSet;

use crate::runtime::{
    BlockingExecutor, CanBlockOn, CanSpawnLocalTask, CanSpawnTask, HasRuntime,
    LocalTaskSpawnerComponent, RuntimeTypeProviderComponent, TaskSpawnerComponent,
};
use crate::{SpawnOnTokio, TokioBlockingPool, TokioLocalTask, TokioTask};

/// Owns a Tokio runtime for spawning `Send` tasks and driving futures from synchronous code.
pub struct Executor(Runtime);

fn current_thread_runtime() -> io::Result<Runtime> {
    Builder::new_current_thread().enable_all().build()
}

impl Executor {
    /// Creates a current-thread runtime with the compiled-in Tokio drivers enabled.
    /// Use `Executor::from(runtime)` to select a configured runtime.
    pub fn new() -> io::Result<Self> {
        current_thread_runtime().map(Self)
    }

    /// Enable bounded blocking work on this runtime. The limit must be positive.
    pub fn with_blocking(
        self,
        slots: usize,
    ) -> io::Result<BlockingExecutor<Self, TokioBlockingPool>> {
        BlockingExecutor::new(self, slots, |executor, slots| {
            TokioBlockingPool::new(executor.0.handle().clone(), slots)
        })
    }

    /// Submits an owned task to this runtime, including from outside its async context.
    pub fn spawn<F>(&self, future: F) -> TokioTask<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.spawn_task(future)
    }

    /// Drives a possibly borrowed, non-`Send` future from outside a Tokio async context.
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        CanBlockOn::block_on(self, future)
    }
}

impl From<Runtime> for Executor {
    fn from(runtime: Runtime) -> Self {
        Self(runtime)
    }
}

impl CanBlockOn for Executor {
    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.0.block_on(future)
    }
}

impl HasRuntime for Executor {
    fn runtime(&self) -> &Handle {
        self.0.handle()
    }
}

delegate_and_check_components! {
    Executor {
        RuntimeTypeProviderComponent: UseType<Handle>,
        TaskSpawnerComponent: SpawnOnTokio,
    }
}

/// Owns a Tokio local task set and its driving runtime. Local tasks can hold `Rc` across awaits.
pub struct LocalExecutor {
    local: LocalSet,
    runtime: Runtime,
}

impl LocalExecutor {
    /// Creates a local task set on a new current-thread runtime.
    pub fn new() -> io::Result<Self> {
        current_thread_runtime().map(Self::from)
    }

    /// Enable bounded blocking work on the runtime that drives this local set.
    pub fn with_blocking(
        self,
        slots: usize,
    ) -> io::Result<BlockingExecutor<Self, TokioBlockingPool>> {
        BlockingExecutor::new(self, slots, |executor, slots| {
            TokioBlockingPool::new(executor.runtime.handle().clone(), slots)
        })
    }

    /// Submits an owned task to this executor's local set.
    pub fn spawn<F>(&self, future: F) -> TokioLocalTask<F::Output>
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

impl From<Runtime> for LocalExecutor {
    fn from(runtime: Runtime) -> Self {
        Self {
            local: LocalSet::new(),
            runtime,
        }
    }
}

impl CanBlockOn for LocalExecutor {
    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.local.block_on(&self.runtime, future)
    }
}

impl HasRuntime for LocalExecutor {
    fn runtime(&self) -> &LocalSet {
        &self.local
    }
}

delegate_and_check_components! {
    LocalExecutor {
        RuntimeTypeProviderComponent: UseType<LocalSet>,
        LocalTaskSpawnerComponent: SpawnOnTokio,
    }
}
