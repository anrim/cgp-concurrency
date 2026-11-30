# cgp-concurrency-smol

Run local and worker tasks on a Smol executor through the portable task traits.

## Quick start

This example uses Smol 2 and the adapter crate directly. With the facade’s
`smol` feature, import the same API from `cgp_concurrency::smol`.

```rust
use cgp_concurrency_smol::{runtime::{CanSpawnLocalTask, TaskOutcome}, SmolLocalSpawner};
use smol::LocalExecutor;

fn main() {
    let executor = LocalExecutor::new();
    let task = SmolLocalSpawner(&executor).spawn_local_task(async { 42 });
    assert_eq!(smol::block_on(executor.run(task)), TaskOutcome::Completed(42));
}
```

## Local and worker adapters

`SpawnOnSmol` implements both spawn operations. The consumer traits are in `runtime`.

| Consumer trait | Provider trait | Adapter | Returned handle |
| --- | --- | --- | --- |
| `CanSpawnLocalTask` | `LocalTaskSpawner` | `SmolLocalSpawner(&local_executor)` | `SmolLocalTask<T>` |
| `CanSpawnTask` | `TaskSpawner` | `SmolSpawner(&executor)` | `SmolTask<T>` |

Drive the `LocalExecutor` on its owning thread for tasks that can hold non-`Send`
values. Drive the `Executor` on one or more threads for `Send` worker tasks.

`SmolLocalTask<T>` is an alias for `SmolTask<T>`. Both implement `TaskHandle<T>`.
Await the handle for a `TaskOutcome<T>`, or use `request_cancel()`, `abort()`, and
`drain().await` to manage its lifetime. Dropping a pending handle requests abort.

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
