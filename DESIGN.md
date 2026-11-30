# Design

A CGP handler takes a context, a code tag, and an input. Its future yields a typed result.
Use **join** to run different handlers together, **map** to apply one handler to a collection, or
**fork** to give each handler its own task. The caller drives join and map by polling their
futures. An executor drives forked children, which can run before the caller polls their handles.

## Design goals

- **Keep work owned.** Every spawned task has an owner and one terminal outcome. Dropping a
  pending owner requests abort. Keeping it lets the caller wait for cleanup.
- **Allow borrowed and local data.** Caller-driven handlers can borrow across an await.
  Require `Send` where work crosses threads and `Sync` where shared references cross threads.
- **Make concurrency predictable.** Each combinator defines when work starts, what counts
  toward capacity, how results are ordered, and what happens to remaining work on failure or drop.
- **Keep executors replaceable.** Applications select providers at compile time. Handler and
  caller code use the same operations with Tokio, Smol, or a custom provider.

## Dependency direction and ownership

| Layer | What it owns |
| --- | --- |
| `cgp-concurrency` | Handler composition, admission policy, result ordering, and group cleanup. The facade optionally re-exports either adapter. |
| `cgp-concurrency-runtime` | Portable spawn, blocking operations, task control, and outcomes. It reuses runtime selection from CGP’s `cgp-runtime`. |
| Tokio and Smol adapters | Scheduling and joining tasks on the application’s native executor. Both implement the portable runtime contract. |

For example, an application wires `HandlerTaskSpawnerComponent` to `SpawnWorkerTasks<Jobs>`.
When it calls `parent.spawn(…)`, that provider borrows the parent’s runtime through
`HasRuntime` and submits each child through `CanSpawnTask`. The selected adapter schedules
the child. To change how the runtime accepts work, replace its spawn provider.
[Runnable fork example](crates/main/cgp-concurrency/examples/fork_handlers.rs)

## How handlers run

Join and map can run non-`Send` futures. Dropping either operation drops its pending futures
and retained results. A handler panic unwinds through the caller when unwinding is enabled.

### Join a fixed set of handlers

`JoinHandlers<Jobs>` pairs each handler with its input. It polls pending branches and keeps
each result, including an application error, until all finish. The caller gets a typed product
in declaration order, so one branch can return a borrowed title and another a word count.
[Join example](crates/main/cgp-concurrency/examples/join_handlers.rs)

### Map finite collections in the caller's task

`BoundedParallel<Branch, LIMIT>` reads one item per free slot, assigns it an input index,
and polls the in-flight handlers with `FuturesUnordered`. Any completion, including an
error, frees a slot for the next item. Storing each result at its index preserves input order
even if the first item finishes last. The positive limit bounds active handlers. The result
vector grows with the batch. Dropping the map also releases unread input.
[Map example](crates/main/cgp-concurrency/examples/map_collections.rs)

The task runner sets its two-job cap at compile time. Revisit `--jobs N` if one binary needs
different caps per invocation. A positive runtime value such as `NonZeroUsize` would change
how many handlers can overlap while preserving the same ordering and ownership.

### Fork owned tasks

Each child owns its input and a clone of the child context, so the group can outlive its
parent. Local spawning accepts `'static` futures and outputs, including non-`Send` values.
Worker spawning also requires a `Send` future, output, and handle. `SendHandler` expresses
the worker future bound. Awaiting the group collects one `TaskOutcome<Result<Output, Error>>`
per child in declaration order.

| Operation | When work starts and how it ends |
| --- | --- |
| `spawn` | Submits all children before returning the owned group. |
| `try_spawn` | Submits in declaration order on first poll. An empty group succeeds. On the first refusal, it stops submission, aborts all accepted children, drains them together, then returns the admission error. |
| `spawn_cancellable` | Gives the child constructor a fresh token. Calling `tasks.cancel()` signals it immediately and returns the join. Children may acknowledge cancellation or finish normally. |

Dropping the group or an unfinished join requests abort for remaining children. Dropping an
unpolled submission releases its inputs before any child starts.
[Fork API and examples](crates/main/cgp-concurrency/README.md#fork-handlers)

## Cancellation and outcomes

Fallible spawn rejects a task with `SpawnError::Cancelled` if its token was already signalled.
After admission, `request_cancel()` signals every clone of the token and lets the work clean
up. Each owner can independently request `abort()`. A pending spawned future stops at a poll boundary,
and a completed task keeps its outcome. The executor must run to reclaim the task.
A caller can drop a pending `drain()` and borrow the owner again to
observe termination after the task future is destroyed.

A handler error is a completed result, `TaskOutcome::Completed(Err(error))`. The other task
outcomes are `Cancelled`, `Panicked` with an optional message, and `RuntimeFailure` if the
executor discards accepted work. Cancellation and abort have separate CGP components, so an
owner can combine a cooperative token with a native abort handle.
[Runtime contract and panic handling](crates/rtes/cgp-concurrency-runtime/README.md#cancellation-and-outcomes)

## Blocking work

`BlockOnComponent` drives a future on the calling thread. The future may hold non-`Send`
values across an await, and its output may borrow from the caller.

`UnblockComponent` returns a task owner immediately. The closure and result must be
`Send + 'static`. For example, draining `app.unblock(move || std::fs::read(path))`
yields `TaskOutcome<std::io::Result<Vec<u8>>>`.

- **Admission.** Clones share a positive limit. Each submission waits asynchronously for
  a slot and holds it from native submission through closure exit, including time in the queue.
- **Cancellation.** A request, abort, or owner drop while waiting prevents submission.
  A worker also checks for cancellation immediately before calling user code. In either
  case, cancellation drops the closure and yields `Cancelled`, or `Panicked` if its destructor
  unwinds. Once user code starts, it can finish normally or unwind.
- **Drain.** The worker releases its slot before publishing the outcome, even if the owner
  has been dropped. Normal return yields `Completed(T)`, including a typed application error.
  An unwind yields `Panicked`. Dropping a pending `drain()` leaves the owner available to
  await the terminal outcome once.

## Extending the design

The facade and portable runtime are `no_std`. Adapters may use `std`. The facade builds with
neither, either, or both runtime features. All crates forbid unsafe code. Bare-metal support
requires a compatible dependency chain and a successful target build.

Add a portable operation when a public feature needs it and both adapters can honor its
contract. Leave storage to the provider. When a contract changes,
update the public guide and verify the behavior through the facade. Exercise a replaceable
component with a second representation. [Testing strategy](TESTING.md) · [Release tasks](TASKS.md)
