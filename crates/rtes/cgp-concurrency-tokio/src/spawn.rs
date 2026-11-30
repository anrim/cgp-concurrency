use core::borrow::Borrow;

use cgp::prelude::*;
use tokio::runtime::Handle;
use tokio::task::LocalSet;

use crate::runtime::{
    CanSpawnTask, CancellationToken, Cancelled, HasRuntime, HasRuntimeType, LocalTaskSpawner,
    LocalTaskSpawnerComponent, RuntimeTypeProviderComponent, SpawnError, TaskCompletion,
    TaskControl, TaskSpawner, TaskSpawnerComponent,
};
use crate::runtime_handle::HasTokioHandle;
use crate::{TokioLocalTask, TokioTask};

/// Submits an owned `Send` task to the current Tokio runtime.
/// Dropping its pending handle requests abort.
///
/// # Panics
///
/// Panics outside an entered Tokio runtime. Use [`crate::Executor::spawn`] to select one explicitly.
pub fn spawn<F>(future: F) -> TokioTask<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    TokioSpawner(&Handle::current()).spawn_task(future)
}

/// Submits owned tasks on the native Tokio executor borrowed through [`HasRuntime`].
/// Workers use the selected runtime or handle. Local tasks use the selected [`LocalSet`].
pub struct SpawnOnTokio;

/// Submits owned tasks to the caller's Tokio local set.
pub struct TokioLocalSpawner<'a>(pub &'a LocalSet);

impl HasRuntime for TokioLocalSpawner<'_> {
    fn runtime(&self) -> &LocalSet {
        self.0
    }
}

delegate_and_check_components! {
    <'a> TokioLocalSpawner<'a> {
        RuntimeTypeProviderComponent: UseType<LocalSet>,
        LocalTaskSpawnerComponent: SpawnOnTokio,
    }
}

#[cgp_impl(SpawnOnTokio)]
#[use_type(HasRuntimeType.Runtime as SelectedRuntime)]
impl LocalTaskSpawner
where
    Self: HasRuntime,
    SelectedRuntime: Borrow<LocalSet>,
{
    type LocalJoinHandle<T: 'static> = TokioLocalTask<T>;

    fn spawn_local_task<F, T>(&self, future: F) -> TokioLocalTask<T>
    where
        F: Future<Output = T> + 'static,
        T: 'static,
    {
        SpawnOnTokio::try_spawn_local_task(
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
    ) -> Result<TokioLocalTask<T>, SpawnError>
    where
        F: Future<Output = Result<T, Cancelled>> + 'static,
        T: 'static,
    {
        let (control, work) = TaskControl::prepare(token, future)?;
        let (completion, work) = TaskCompletion::track(work);
        Ok(TokioTask {
            control,
            completion,
            join: self.runtime().borrow().spawn_local(work),
        })
    }
}

/// Submits owned `Send` tasks to the Tokio runtime selected by the caller.
pub struct TokioSpawner<'a>(pub &'a Handle);

impl HasRuntime for TokioSpawner<'_> {
    fn runtime(&self) -> &Handle {
        self.0
    }
}

delegate_and_check_components! {
    <'a> TokioSpawner<'a> {
        RuntimeTypeProviderComponent: UseType<Handle>,
        TaskSpawnerComponent: SpawnOnTokio,
    }
}

#[cgp_impl(SpawnOnTokio)]
#[use_type(HasRuntimeType.Runtime as SelectedRuntime)]
impl TaskSpawner
where
    Self: HasRuntime,
    SelectedRuntime: HasTokioHandle,
{
    type JoinHandle<T: Send + 'static> = TokioTask<T>;

    fn spawn_task<F, T>(&self, future: F) -> TokioTask<T>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        SpawnOnTokio::try_spawn_task(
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
    ) -> Result<TokioTask<T>, SpawnError>
    where
        F: Future<Output = Result<T, Cancelled>> + Send + 'static,
        T: Send + 'static,
    {
        let (control, work) = TaskControl::prepare(token, future)?;
        let (completion, work) = TaskCompletion::track(work);
        Ok(TokioTask {
            control,
            completion,
            join: self.runtime().tokio_handle().spawn(work),
        })
    }
}
