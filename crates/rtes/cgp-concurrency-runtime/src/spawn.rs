// Local spawn signature adapted from contextgeneric/cgp (Apache-2.0).
use core::future::Future;

use cgp::prelude::*;

use crate::{CancellationToken, Cancelled, HasRuntime, HasRuntimeType, TaskHandle};

/// Failure to admit work. No task owner was created.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum SpawnError {
    /// Cancellation had already been requested at admission.
    Cancelled,
}

impl core::fmt::Display for SpawnError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Cancelled => f.write_str("cancelled before task admission"),
        }
    }
}

impl core::error::Error for SpawnError {}

/// Submits owned futures to a local executor. The future, output, and handle may be non-`Send`.
#[cgp_component(LocalTaskSpawner)]
pub trait CanSpawnLocalTask {
    /// Owns the submitted task and yields its terminal outcome once.
    ///
    /// Wait through a mutable borrow to retain ownership if the wait is interrupted.
    /// Dropping the owner while work is pending requests abortion. Reclamation may
    /// require further executor progress.
    type LocalJoinHandle<T: 'static>: TaskHandle<T> + 'static;

    /// Schedules a task that can progress whenever the local executor is driven,
    /// including before the caller polls the returned handle.
    fn spawn_local_task<F, T>(&self, future: F) -> Self::LocalJoinHandle<T>
    where
        F: Future<Output = T> + 'static,
        T: 'static;

    /// Attempts admission with a cooperative token. Return `Err(Cancelled)` from work
    /// to acknowledge a request. Wrap application results in `Ok` to preserve them as output.
    fn try_spawn_local_task<F, T>(
        &self,
        token: &CancellationToken,
        future: F,
    ) -> Result<Self::LocalJoinHandle<T>, SpawnError>
    where
        F: Future<Output = Result<T, Cancelled>> + 'static,
        T: 'static;
}

/// Submits owned work to an executor that may move the task between threads.
#[cgp_component(TaskSpawner)]
pub trait CanSpawnTask {
    /// Owns the task and can be moved to another thread to await its outcome.
    /// Dropping a pending owner requests abortion. The executor must run to reclaim the task.
    type JoinHandle<T: Send + 'static>: TaskHandle<T> + Send + 'static;

    /// Schedules the future immediately. Await a mutable borrow to retain ownership across waits.
    fn spawn_task<F, T>(&self, future: F) -> Self::JoinHandle<T>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static;

    /// Attempts admission with a cooperative token. Return `Err(Cancelled)` from work
    /// to acknowledge a request. Wrap application results in `Ok` to preserve them as output.
    fn try_spawn_task<F, T>(
        &self,
        token: &CancellationToken,
        future: F,
    ) -> Result<Self::JoinHandle<T>, SpawnError>
    where
        F: Future<Output = Result<T, Cancelled>> + Send + 'static,
        T: Send + 'static;
}

/// Forwards local or worker task submission to the adapter selected by [`HasRuntime`].
/// Wire each spawn component independently according to the capabilities of that adapter.
pub struct SpawnOnRuntime;

#[cgp_impl(SpawnOnRuntime)]
#[use_type(HasRuntimeType.Runtime)]
impl LocalTaskSpawner
where
    Self: HasRuntime,
    Runtime: CanSpawnLocalTask,
{
    type LocalJoinHandle<T: 'static> = <Runtime as CanSpawnLocalTask>::LocalJoinHandle<T>;

    fn spawn_local_task<F, T>(&self, future: F) -> Self::LocalJoinHandle<T>
    where
        F: Future<Output = T> + 'static,
        T: 'static,
    {
        self.runtime().spawn_local_task(future)
    }

    fn try_spawn_local_task<F, T>(
        &self,
        token: &CancellationToken,
        future: F,
    ) -> Result<Self::LocalJoinHandle<T>, SpawnError>
    where
        F: Future<Output = Result<T, Cancelled>> + 'static,
        T: 'static,
    {
        self.runtime().try_spawn_local_task(token, future)
    }
}

#[cgp_impl(SpawnOnRuntime)]
#[use_type(HasRuntimeType.Runtime)]
impl TaskSpawner
where
    Self: HasRuntime,
    Runtime: CanSpawnTask,
{
    type JoinHandle<T: Send + 'static> = <Runtime as CanSpawnTask>::JoinHandle<T>;

    fn spawn_task<F, T>(&self, future: F) -> Self::JoinHandle<T>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        self.runtime().spawn_task(future)
    }

    fn try_spawn_task<F, T>(
        &self,
        token: &CancellationToken,
        future: F,
    ) -> Result<Self::JoinHandle<T>, SpawnError>
    where
        F: Future<Output = Result<T, Cancelled>> + Send + 'static,
        T: Send + 'static,
    {
        self.runtime().try_spawn_task(token, future)
    }
}
