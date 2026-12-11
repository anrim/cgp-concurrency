# cgp-concurrency-runtime

This `no_std` crate defines traits for spawning, blocking, and task ownership. Import them
through `cgp_concurrency::runtime`. Runtime selection comes from CGP’s `cgp-runtime`.

## Quick start

A caller can accept any runtime that implements `CanSpawnTask`. Awaiting its handle
yields the task’s terminal outcome.

```rust
use cgp_concurrency_runtime::{CanSpawnTask, TaskOutcome};

use futures_lite::{Stream, StreamExt};

fn answers(runtime: &impl CanSpawnTask, requests: impl Stream<Item = u32>)
    -> impl Stream<Item = TaskOutcome<u32>>
{
    requests.then(move |value| runtime.spawn_task(async move { value }))
}
```

## Runtime consumer traits

| Consumer trait | Provider trait | Caller API |
| --- | --- | --- |
| `HasRuntimeType` | `RuntimeTypeProvider` | `RuntimeOf<App>` names the runtime selected for `App`. |
| `HasRuntime` | `RuntimeGetter` | `app.runtime()` borrows that runtime. |
| `CanSpawnLocalTask` | `LocalTaskSpawner` | `spawn_local_task` and `try_spawn_local_task` submit work with a `LocalJoinHandle<T>`. |
| `CanSpawnTask` | `TaskSpawner` | `spawn_task` and `try_spawn_task` submit work with a `JoinHandle<T>`. |
| `CanBlockOn` | `BlockOn` | `block_on(future)` drives a borrowed, possibly non-`Send` future on the calling thread. |
| `CanUnblock` | `Unblock` | `unblock(work)` returns a `BlockingHandle<T>`. The closure and result must be `Send + 'static`. |
| `CanRequestTaskCancellation` | `TaskCancellationRequester` | `request_task_cancellation()` signals cooperative cancellation. |
| `CanAbortTask` | `TaskAborter` | `abort_task()` requests abort independently of cooperative cancellation. |
| `TaskHandle<T>` | Available on an `Unpin` outcome future with both controls. | Use `cancel().await` to signal and drain together, or call `request_cancel()` or `abort()` and drain later. |

Both spawn traits accept `'static` futures and outputs. Worker futures, outputs, and handles
must also be `Send`. Accepted work can run before the handle is polled.

## Cancellation and outcomes

Create a token with `CancellationToken::new()` and give a clone to the work submitted
with `try_spawn_local_task` or `try_spawn_task`. A prior request rejects admission with
`SpawnError::Cancelled`. After admission, `request_cancel()` on the token or owner signals every clone.
Use `child_token()` for a one-way link. The child observes a request on any ancestor,
including a request made before the child was created. A child request affects its own subtree.
`is_cancelled()` stays true and `cancelled().await` yields `Cancelled`, including for
later waiters. The task can clean up and return `Err(Cancelled)` or finish with `Ok(value)`.
With ordinary `spawn_task` or `spawn_local_task`, returning `Err(Cancelled)` yields
`TaskOutcome::Completed(Err(Cancelled))`. Both methods preserve the entire return value.

| `TaskOutcome<T>` | Meaning |
| --- | --- |
| `Completed(T)` | The task returned its value, including any application-level `Result`. |
| `Cancelled` | Work acknowledged cancellation, was aborted, or was cancelled before startup. |
| `Panicked(Option<String>)` | The task unwound. String payloads retain their message. |
| `RuntimeFailure` | The executor discarded accepted work before it produced an outcome. |

Call `outcome.into_result()` to propagate a `TaskFailure` with `?`. For a task that
returns `Result<T, E>`, the conversion yields `Result<Result<T, E>, TaskFailure>`, so
the caller can handle an application error separately from a failed task.

For spawned futures, `abort()` stops pending work at a poll boundary. For blocking work,
abort can prevent startup. A running closure keeps its slot through exit. Dropping a pending
owner requests abort. Keep the executor running for cleanup. Dropping a pending `drain()`
preserves the owner for another wait. Each owner yields one terminal outcome.
Call `outcome.discard()` for an unwanted result or `discard(value)` for an unused input.
With `std` and unwinding enabled, each call contains a panic from dropping that value so
cleanup can continue.

## Implementing a provider

### Forward spawn to the selected runtime

Wire `LocalTaskSpawnerComponent` or `TaskSpawnerComponent` to `UseRuntime` to submit
through `app.runtime()`. The same provider can forward `BlockOnComponent` and
`UnblockComponent` independently. Each operation requires only its own consumer trait on
the selected adapter and preserves its return type. Existing `SpawnOnRuntime` wiring works
through the same provider.

```rust
extern crate cgp_core as cgp;
use cgp::component::UseFields;
use cgp::prelude::*;
use cgp_concurrency_runtime::*;

#[derive(HasField)]
struct App<R> { runtime: R }

delegate_and_check_components! {
    <R: CanSpawnLocalTask> App<R> {
        RuntimeTypeProviderComponent: UseType<R>,
        RuntimeGetterComponent: UseFields,
        LocalTaskSpawnerComponent: UseRuntime,
    }
}
```

### Implement a native handle

1. **Wire the owner.** Select providers for `TaskCancellationRequesterComponent` and
   `TaskAborterComponent`. They can signal a token and a native abort handle independently.
   An `Unpin` owner implementing both operations and `Future<Output = TaskOutcome<T>>`
   gets `TaskHandle<T>` automatically. Arrange for owner drop to abort pending work.
2. **Prepare the work.** To reuse the stock signals, call `TaskControl::prepare` at admission,
   implement `AsRef<TaskControl>` on the owner, and wire `UseTaskControl` for either operation.
   `TaskControl::returning_value` adapts an ordinary future to cancellation-aware submission.
3. **Release borrowed context.** When a handler borrows task-owned context, construct it with
   `TaskResult::capture`, await `run()`, and call `finish(|| drop(context))`. For a nested
   future, `await_with_cleanup` destroys the future before returning its output or resuming a
   captured panic.
4. **Publish the outcome.** Both native adapters enable `std`. They wrap the work with
   `TaskCompletion::track`, which guards its `UnclaimedOutput<T>`, and call
   `TaskCompletion::finish` after destruction. `TaskOutcome::from_panic` converts a native
   unwind and `panic_message` extracts its optional message.

With unwinding enabled, a polling panic takes precedence over a cleanup panic. If only cleanup
panics, drain reports that panic and the adapter discards the value.
