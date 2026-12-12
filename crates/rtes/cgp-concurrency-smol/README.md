# cgp-concurrency-smol

Run local and worker tasks on a Smol executor through the portable task traits.

## Quick start

Use `Executor::new()` for `Send` tasks or `LocalExecutor::new()` for tasks that hold local
state. With the facade's `smol` feature, import these types from `cgp_concurrency::smol`.

```rust
use cgp_concurrency_smol::{LocalExecutor, runtime::TaskOutcome};
use std::rc::Rc;

let executor = LocalExecutor::new();
use smol::stream::{self, StreamExt};

let requests = stream::iter([Rc::new(21), Rc::new(42)]);
let outcomes = requests.then(|value| executor.spawn(async move { value }));
assert_eq!(executor.block_on(outcomes.collect::<Vec<_>>()),
    [TaskOutcome::Completed(Rc::new(21)), TaskOutcome::Completed(Rc::new(42))]);
```

## Blocking work

Call `executor.with_blocking(2)?` on either executor. Submit closures with `executor.unblock(work)`
or move `executor.blocking_pool()` into a task to share its limit. For a native Smol executor,
use `Blocking::new(&executor, slots)` with a `NonZeroUsize` limit.

## Local and worker adapters

`SpawnOnSmol` accepts an owned or borrowed native executor, including an `Arc<Executor>`
for workers or an `Rc<LocalExecutor>` for local tasks. The consumer traits are in `runtime`.

| Consumer trait | Provider trait | Adapter | Returned handle |
| --- | --- | --- | --- |
| `CanSpawnLocalTask` | `LocalTaskSpawner` | `SmolLocalSpawner(&local_executor)` | `SmolLocalTask<T>` |
| `CanSpawnTask` | `TaskSpawner` | `SmolSpawner(&executor)` | `SmolTask<T>` |

`SmolLocalTask<T>` is an alias for `SmolTask<T>`. Await either owner for
`TaskOutcome<T>`, or call `cancel().await` to signal and drain. Dropping a pending owner requests abort.

## Wire a local provider

An application that stores a Smol local executor can select `SpawnOnSmol` for non-`Send` work.

```rust
extern crate cgp_core as cgp;
use cgp::component::UseFields;
use cgp::prelude::*;
use cgp_concurrency_smol::{runtime::*, SpawnOnSmol};
use smol::LocalExecutor;
use std::rc::Rc;

#[derive(HasField)]
struct App<'tasks> { runtime: LocalExecutor<'tasks> }

delegate_and_check_components! {
    <'tasks> App<'tasks> {
        RuntimeTypeProviderComponent: UseType<LocalExecutor<'tasks>>,
        RuntimeGetterComponent: UseFields,
        LocalTaskSpawnerComponent: SpawnOnSmol,
    }
}

let app = App { runtime: LocalExecutor::new() };
let value = Rc::new(42);
let task = app.spawn_local_task(async move { value });
assert_eq!(smol::block_on(app.runtime.run(task)), TaskOutcome::Completed(Rc::new(42)));
```
