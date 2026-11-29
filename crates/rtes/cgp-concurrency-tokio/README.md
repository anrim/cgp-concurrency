# cgp-concurrency-tokio

Run local and worker tasks on a Tokio runtime through the portable task traits.

## Quick start

This example uses Tokio 1 with `rt` and the adapter crate directly. With the facade’s
`tokio` feature, import the same API from `cgp_concurrency::tokio`.

```rust
use cgp_concurrency_tokio::{runtime::{CanSpawnTask, TaskOutcome}, TokioSpawner};
use tokio::runtime::Builder;

fn main() {
    let runtime = Builder::new_current_thread().build().unwrap();
    let task = TokioSpawner(runtime.handle()).spawn_task(async { 42 });
    assert_eq!(runtime.block_on(task), TaskOutcome::Completed(42));
}
```

## Local and worker adapters

`SpawnOnTokio` implements both spawn operations. The consumer traits are in `runtime`.

| Consumer trait | Provider trait | Adapter | Returned handle |
| --- | --- | --- | --- |
| `CanSpawnLocalTask` | `LocalTaskSpawner` | `TokioLocalSpawner(&local_set)` | `TokioLocalTask<T>` |
| `CanSpawnTask` | `TaskSpawner` | `TokioSpawner(runtime.handle())` | `TokioTask<T>` |

Drive the `LocalSet` on its owning thread for tasks that can hold non-`Send` values. The
selected Tokio runtime drives worker tasks. Its `Handle` accepts submissions from outside
the runtime.

`TokioLocalTask<T>` is an alias for `TokioTask<T>`. Both implement `TaskHandle<T>`.
Await the handle for a `TaskOutcome<T>`, or use `request_cancel()`, `abort()`, and
`drain().await` to manage its lifetime. Dropping a pending handle requests abort.

## Wire a worker provider

An application that stores a Tokio runtime handle can select `SpawnOnTokio` directly.

```rust
extern crate cgp_core as cgp;
use cgp::component::UseFields;
use cgp::prelude::*;
use cgp_concurrency_tokio::{runtime::*, SpawnOnTokio};
use tokio::runtime::{Builder, Handle};

#[derive(HasField)]
struct App { runtime: Handle }

delegate_and_check_components! {
    App {
        RuntimeTypeProviderComponent: UseType<Handle>,
        RuntimeGetterComponent: UseFields,
        TaskSpawnerComponent: SpawnOnTokio,
    }
}

let runtime = Builder::new_current_thread().build().unwrap();
let app = App { runtime: runtime.handle().clone() };
let task = app.spawn_task(async { 42 });
assert_eq!(runtime.block_on(task), TaskOutcome::Completed(42));
```
