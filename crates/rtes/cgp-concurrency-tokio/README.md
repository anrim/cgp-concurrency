# cgp-concurrency-tokio

Run local and worker tasks on a Tokio runtime through the portable task traits.

## Quick start

Inside an existing Tokio application, call `cgp_concurrency::tokio::spawn`. It submits
to the entered runtime and returns an owner that requests abort on drop.

```rust
use cgp_concurrency_tokio::{runtime::TaskOutcome, spawn};

# tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
use futures_lite::{stream, StreamExt};
let outcomes = stream::iter([21, 42]).then(|value| spawn(async move { value }));
assert_eq!(outcomes.collect::<Vec<_>>().await,
    [TaskOutcome::Completed(21), TaskOutcome::Completed(42)]);
# });
```

From synchronous code, use `Executor::new()?` for `Send` tasks or `LocalExecutor::new()?`
for tasks that hold local state. Both create a current-thread runtime. Use
`Executor::from(runtime)` or `LocalExecutor::from(runtime)` with your own Tokio configuration.
With the facade's `tokio` feature, import these types from `cgp_concurrency::tokio`.

```rust
use cgp_concurrency_tokio::{LocalExecutor, runtime::TaskOutcome};
use std::rc::Rc;

let executor = LocalExecutor::new()?;
use futures_lite::{stream, StreamExt};
let outcomes = stream::once(Rc::new(42)).then(|value| executor.spawn(async move { value }));
assert_eq!(executor.block_on(core::pin::pin!(outcomes).next()), Some(TaskOutcome::Completed(Rc::new(42))));
# Ok::<(), std::io::Error>(())
```

## Blocking work

Enable blocking on an `Executor` or `LocalExecutor` with a positive limit.

```rust
use cgp_concurrency_tokio::{Executor, runtime::{CanUnblock, TaskOutcome}};

let executor = Executor::new()?.with_blocking(2)?;
let pool = executor.blocking_pool();
let task = executor.spawn(async move { pool.unblock(|| 42).await });
assert_eq!(executor.block_on(task).into_result().unwrap(), TaskOutcome::Completed(42));
# Ok::<(), std::io::Error>(())
```

## Local and worker adapters

`SpawnOnTokio` implements both spawn operations. The consumer traits are in `runtime`.

| Consumer trait | Provider trait | Adapter | Returned handle |
| --- | --- | --- | --- |
| `CanSpawnLocalTask` | `LocalTaskSpawner` | `TokioLocalSpawner(&local_set)` | `TokioLocalTask<T>` |
| `CanSpawnTask` | `TaskSpawner` | `TokioSpawner(runtime.handle())` | `TokioTask<T>` |

Local spawning accepts an owned or borrowed `LocalSet`, including an `Rc<LocalSet>`.
Drive the set on its owning thread for tasks that can hold non-`Send` values. The
selected Tokio runtime drives worker tasks. Its `Handle` accepts submissions from outside
the runtime.

`TokioLocalTask<T>` is an alias for `TokioTask<T>`. Await either owner for
`TaskOutcome<T>`, or call `cancel().await` to signal and drain. Dropping a pending owner requests abort.

## Wire a worker provider

Worker spawning accepts a Tokio `Runtime` or `Handle`, including borrowed and `Arc`-shared
forms. An application that owns the runtime can use the same field to drive its tasks.

```rust
extern crate cgp_core as cgp;
use cgp::component::UseFields;
use cgp::prelude::*;
use cgp_concurrency_tokio::{runtime::*, BlockingProvider, SpawnOnTokio};
use tokio::runtime::{Builder, Runtime};

#[derive(HasField)]
struct App { runtime: Runtime }

delegate_and_check_components! {
    App {
        RuntimeTypeProviderComponent: UseType<Runtime>,
        RuntimeGetterComponent: UseFields,
        TaskSpawnerComponent: SpawnOnTokio,
        BlockOnComponent: BlockingProvider,
    }
}

let app = App { runtime: Builder::new_current_thread().build().unwrap() };
let task = app.spawn_task(async { 42 });
assert_eq!(app.block_on(task), TaskOutcome::Completed(42));
```
