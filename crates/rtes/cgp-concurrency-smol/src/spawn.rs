use core::borrow::Borrow;

use cgp::prelude::*;
use smol::{Executor, LocalExecutor};

use crate::runtime::{
    BlockOnComponent, CancellationToken, Cancelled, HasRuntime, HasRuntimeType, LocalTaskSpawner,
    LocalTaskSpawnerComponent, RuntimeTypeProviderComponent, SpawnError, TaskCompletion,
    TaskControl, TaskSpawner, TaskSpawnerComponent,
};
use crate::{BlockingProvider, SmolLocalTask, SmolTask};

/// Submits owned tasks on the native Smol executor borrowed through [`HasRuntime`].
pub struct SpawnOnSmol;

/// Submits owned tasks to the caller's Smol local executor.
pub struct SmolLocalSpawner<'a, 'tasks>(pub &'a LocalExecutor<'tasks>);

impl<'tasks> HasRuntime for SmolLocalSpawner<'_, 'tasks> {
    fn runtime(&self) -> &LocalExecutor<'tasks> {
        self.0
    }
}

delegate_and_check_components! {
    <'a, 'tasks> SmolLocalSpawner<'a, 'tasks> {
        RuntimeTypeProviderComponent: UseType<LocalExecutor<'tasks>>,
        BlockOnComponent: BlockingProvider,
        LocalTaskSpawnerComponent: SpawnOnSmol,
    }
}

#[cgp_impl(SpawnOnSmol)]
#[use_type(HasRuntimeType.Runtime)]
impl<'tasks> LocalTaskSpawner
where
    Self: HasRuntime,
    Runtime: Borrow<LocalExecutor<'tasks>>,
{
    type LocalJoinHandle<T: 'static> = SmolLocalTask<T>;

    fn spawn_local_task<F, T>(&self, future: F) -> SmolLocalTask<T>
    where
        F: Future<Output = T> + 'static,
        T: 'static,
    {
        SpawnOnSmol::try_spawn_local_task(
            self,
            &CancellationToken::new(),
            TaskControl::returning_value(future),
        )
        .expect("fresh token permits admission")
    }

    fn try_spawn_local_task<F, T>(
        &self,
        token: &CancellationToken,
        future: F,
    ) -> Result<SmolLocalTask<T>, SpawnError>
    where
        F: Future<Output = Result<T, Cancelled>> + 'static,
        T: 'static,
    {
        let (control, work) = TaskControl::prepare(token, future)?;
        let (completion, work) = TaskCompletion::track(work);
        Ok(SmolTask {
            control,
            completion,
            join: self.runtime().borrow().spawn(work).fallible(),
        })
    }
}

/// Submits owned `Send` tasks to the caller's Smol executor.
pub struct SmolSpawner<'a, 'tasks>(pub &'a Executor<'tasks>);

impl<'tasks> HasRuntime for SmolSpawner<'_, 'tasks> {
    fn runtime(&self) -> &Executor<'tasks> {
        self.0
    }
}

delegate_and_check_components! {
    <'a, 'tasks> SmolSpawner<'a, 'tasks> {
        RuntimeTypeProviderComponent: UseType<Executor<'tasks>>,
        BlockOnComponent: BlockingProvider,
        TaskSpawnerComponent: SpawnOnSmol,
    }
}

#[cgp_impl(SpawnOnSmol)]
#[use_type(HasRuntimeType.Runtime)]
impl<'tasks> TaskSpawner
where
    Self: HasRuntime,
    Runtime: Borrow<Executor<'tasks>>,
{
    type JoinHandle<T: Send + 'static> = SmolTask<T>;

    fn spawn_task<F, T>(&self, future: F) -> SmolTask<T>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        SpawnOnSmol::try_spawn_task(
            self,
            &CancellationToken::new(),
            TaskControl::returning_value(future),
        )
        .expect("fresh token permits admission")
    }

    fn try_spawn_task<F, T>(
        &self,
        token: &CancellationToken,
        future: F,
    ) -> Result<SmolTask<T>, SpawnError>
    where
        F: Future<Output = Result<T, Cancelled>> + Send + 'static,
        T: Send + 'static,
    {
        let (control, work) = TaskControl::prepare(token, future)?;
        let (completion, work) = TaskCompletion::track(work);
        Ok(SmolTask {
            control,
            completion,
            join: self.runtime().borrow().spawn(work).fallible(),
        })
    }
}
