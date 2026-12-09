use core::future::Ready;

use cgp::base::types::{Cons, Nil};
use cgp::prelude::*;
use cgp_handler::Handler;
use futures_util::future::{Either, FutureExt, join};

use super::{
    Fork, HandlerTaskSpawner, HandlerTaskSpawnerComponent, HandlerTasks, TryHandlerTaskSpawner,
    TryHandlerTaskSpawnerComponent,
};
use crate::SendHandler;
use crate::executor::{Guard, local_handler_task, worker_handler_task};
use crate::group::{BranchList, JoinBranches, TaskBranches};
use crate::runtime::{
    CanSpawnLocalTask, CanSpawnTask, CancellationToken, HasRuntime, HasRuntimeType,
    LocalTaskSpawnerComponent, SpawnError, TaskControl, TaskHandle, TaskOutcome,
    TaskSpawnerComponent, discard,
};

#[cgp_impl(Fork<Handlers, Spawner>)]
#[uses(HasRuntime)]
#[use_type(HasRuntimeType.Runtime)]
impl<Handlers, Spawner, Child, Code, Inputs, Outcomes, Tasks>
    HandlerTaskSpawner<Code, Child, Inputs>
where
    Handlers: SpawnList<Spawner, Runtime, Child, Code, Inputs, Tasks = Tasks>,
    Tasks: BranchList<Output = Outcomes> + 'static,
{
    type Outcomes = Outcomes;
    type Join = JoinBranches<Tasks>;

    fn spawn(
        &self,
        code: PhantomData<Code>,
        child: Child,
        inputs: Inputs,
    ) -> HandlerTasks<Self::Join> {
        let tasks = Handlers::spawn(self.runtime(), child, code, inputs);
        HandlerTasks::new(JoinBranches::new(tasks))
    }
}

#[cgp_impl(Fork<Handlers, Spawner>)]
#[uses(HasRuntime)]
#[use_type(HasRuntimeType.Runtime)]
impl<Handlers, Spawner, Child, Code, Inputs, Outcomes, Tasks>
    TryHandlerTaskSpawner<Code, Child, Inputs>
where
    Handlers: SpawnList<Spawner, Runtime, Child, Code, Inputs, Tasks = Tasks>,
    Tasks: BranchList<Output = Outcomes> + 'static,
{
    type Outcomes = Outcomes;
    type Join = JoinBranches<Tasks>;

    fn try_spawn(
        &self,
        token: &CancellationToken,
        code: PhantomData<Code>,
        child: Child,
        inputs: Inputs,
    ) -> impl Future<Output = Result<HandlerTasks<Self::Join>, SpawnError>> {
        // Acquire ownership before creating the lazy submission. Dropping it without
        // polling must dispose of each capture independently, without touching the runtime.
        let child = Guard::new(child, discard);
        let inputs = Guard::new(inputs, Handlers::discard_inputs);
        async move {
            match Handlers::try_spawn(self.runtime(), token, child.take(), code, inputs.take()) {
                Ok(tasks) => Ok(HandlerTasks::new(JoinBranches::new(tasks))),
                Err(cleanup) => Err(cleanup.await),
            }
        }
    }
}

trait SpawnBranch<R, Child, Code, H, Input> {
    type Value: 'static;
    type Handle: TaskHandle<Self::Value> + 'static;

    fn spawn(runtime: &R, child: Child, code: PhantomData<Code>, input: Input) -> Self::Handle;

    fn try_spawn(
        runtime: &R,
        token: &CancellationToken,
        child: Child,
        code: PhantomData<Code>,
        input: Input,
    ) -> Result<Self::Handle, SpawnError>;
}

impl<R, Child, Code, H, Input> SpawnBranch<R, Child, Code, H, Input> for LocalTaskSpawnerComponent
where
    R: CanSpawnLocalTask,
    Child: HasErrorType + 'static,
    H: Handler<Child, Code, Input>,
    Input: 'static,
    H::Output: 'static,
    Child::Error: 'static,
{
    type Value = Result<H::Output, Child::Error>;
    type Handle = R::LocalJoinHandle<Self::Value>;

    fn spawn(runtime: &R, child: Child, _: PhantomData<Code>, input: Input) -> Self::Handle {
        runtime.spawn_local_task(local_handler_task::<H, Code, Child, _>(child, input))
    }

    fn try_spawn(
        runtime: &R,
        token: &CancellationToken,
        child: Child,
        _: PhantomData<Code>,
        input: Input,
    ) -> Result<Self::Handle, SpawnError> {
        let work = local_handler_task::<H, Code, Child, _>(child, input);
        runtime.try_spawn_local_task(token, TaskControl::returning_value(work))
    }
}

impl<R, Child, Code, H, Input> SpawnBranch<R, Child, Code, H, Input> for TaskSpawnerComponent
where
    R: CanSpawnTask,
    Child: HasErrorType + Send + 'static,
    H: SendHandler<Child, Code, Input>,
    Input: Send + 'static,
    H::Output: Send + 'static,
    Child::Error: Send + 'static,
{
    type Value = Result<H::Output, Child::Error>;
    type Handle = R::JoinHandle<Self::Value>;

    fn spawn(runtime: &R, child: Child, _: PhantomData<Code>, input: Input) -> Self::Handle {
        runtime.spawn_task(worker_handler_task::<H, Code, Child, _>(child, input))
    }

    fn try_spawn(
        runtime: &R,
        token: &CancellationToken,
        child: Child,
        _: PhantomData<Code>,
        input: Input,
    ) -> Result<Self::Handle, SpawnError> {
        let work = worker_handler_task::<H, Code, Child, _>(child, input);
        runtime.try_spawn_task(token, TaskControl::returning_value(work))
    }
}

trait SpawnList<Spawner, R, Child, Code, Inputs> {
    type Tasks: BranchList + 'static;

    fn spawn(runtime: &R, child: Child, code: PhantomData<Code>, inputs: Inputs) -> Self::Tasks;

    fn discard_inputs(inputs: Inputs);

    // Admission and abort are synchronous. Only draining a refused group's accepted prefix can wait.
    fn try_spawn(
        runtime: &R,
        token: &CancellationToken,
        child: Child,
        code: PhantomData<Code>,
        inputs: Inputs,
    ) -> Result<Self::Tasks, impl Future<Output = SpawnError>>;
}

impl<Spawner, R, Child, Code> SpawnList<Spawner, R, Child, Code, Nil> for Nil {
    type Tasks = Nil;

    fn spawn(_: &R, child: Child, _: PhantomData<Code>, _: Nil) -> Self::Tasks {
        discard(child);
        Nil
    }

    fn discard_inputs(_: Nil) {}

    fn try_spawn(
        _: &R,
        _: &CancellationToken,
        child: Child,
        _: PhantomData<Code>,
        _: Nil,
    ) -> Result<Nil, impl Future<Output = SpawnError>> {
        discard(child);
        Ok::<_, Ready<SpawnError>>(Nil)
    }
}

impl<Spawner, R, Child, Code, Head, Tail, Input, Inputs>
    SpawnList<Spawner, R, Child, Code, Cons<Input, Inputs>> for Cons<Head, Tail>
where
    Child: Clone,
    Spawner: SpawnBranch<R, Child, Code, Head, Input>,
    Tail: SpawnList<Spawner, R, Child, Code, Inputs>,
{
    type Tasks = TaskBranches<Spawner::Handle, Tail::Tasks>;

    fn spawn(
        runtime: &R,
        child: Child,
        code: PhantomData<Code>,
        inputs: Cons<Input, Inputs>,
    ) -> Self::Tasks {
        let head = Spawner::spawn(runtime, child.clone(), code, inputs.0);
        TaskBranches::new(head, Tail::spawn(runtime, child, code, inputs.1))
    }

    fn discard_inputs(inputs: Cons<Input, Inputs>) {
        discard(inputs.0);
        Tail::discard_inputs(inputs.1);
    }

    fn try_spawn(
        runtime: &R,
        token: &CancellationToken,
        child: Child,
        code: PhantomData<Code>,
        inputs: Cons<Input, Inputs>,
    ) -> Result<Self::Tasks, impl Future<Output = SpawnError>> {
        let head = match Spawner::try_spawn(runtime, token, child.clone(), code, inputs.0) {
            Ok(head) => head,
            Err(error) => {
                // Let every enclosing branch signal abort before running user destructors.
                return Err(Either::Left(async move {
                    discard(child);
                    Tail::discard_inputs(inputs.1);
                    error
                }));
            }
        };
        match Tail::try_spawn(runtime, token, child, code, inputs.1) {
            Ok(tail) => Ok(TaskBranches::new(head, tail)),
            Err(cleanup) => {
                head.abort();
                let drains = join(cleanup, head.map(TaskOutcome::discard));
                Err(Either::Right(drains.map(|(error, ())| error)))
            }
        }
    }
}
