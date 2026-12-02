# Design

A CGP handler takes a context, code tag, and input and yields a typed result. The caller
polls **join** for a fixed group and **map** for a collection. **Fork** submits each handler
to an executor, where it can run before the caller polls its handle.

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

`SpawnWorkerTasks<Jobs>` implements `HandlerTaskSpawnerComponent` by borrowing the parent's
runtime through `HasRuntime` and submitting each child through `CanSpawnTask`. Replace the
runtime’s spawn provider to change admission. [Fork example](crates/main/cgp-concurrency/examples/fork.rs)

Both adapters expose an `Executor` for owned `Send` tasks and a `LocalExecutor` for
owned tasks that can hold thread-local state. Their `block_on` drives the selected
executor and accepts a borrowed future. Tokio's local executor drives its own `LocalSet`.
Inside an entered Tokio runtime, the facade's `tokio::spawn` uses the current handle
and returns the same abort-on-drop task owner.

## How handlers run

Join and map can run non-`Send` futures. Dropping either operation drops its pending futures
and retained results. A handler panic unwinds through the caller when unwinding is enabled.

### Validate a dependency graph

`HandlerGraph` assigns a new graph-scoped ID to each registration, including repeated uses of
one handler. An ordering edge reuses an ID. A typed value edge consumes the predecessor's
single output handle and requires a handler accepting that output type.

Use `graph.then::<Compile, _>(source)` for one value or
`graph.then::<Package, _>(product![object, assets])` for several. Registration consumes the
handles. When the consumer runs, it receives the values in edge order. `order(before, after)`
adds a prerequisite between existing nodes and leaves their values available.

`output.share()` consumes the owned handle and returns a cloneable `SharedNodeOutput<T>`
with the same node ID. Each dependent waits for that producer and receives an `Arc<T>` to
the same allocation. A caller can also request a shared output in the graph result. The slot
keeps the value until its last registered read. Value inputs and result requests each count
once per occurrence. Ordering edges and handles retained by the builder's caller count zero.

Registration retains the inputs. Validation checks a positive concurrency limit, resolves every
edge within the graph, and checks all components for cycles. Both operations leave every handler
unstarted. [Graph example](crates/main/cgp-concurrency/examples/validate_graph.rs)

`HandlerGraph::run` consumes the builder and validates the graph, limit, and requested outputs
before invoking the application's `GraphRunnerComponent` provider. `RunDependencyGraph` polls ready
handlers in the caller's task up to the limit. Each success frees a slot and releases dependents
whose last prerequisite succeeded. On the first observed handler error, `RunDependencyGraph` stops
admitting nodes and releases skipped inputs and unclaimed outputs. Admitted siblings keep
their inputs and run to completion before the caller receives that error.
A successful run covers every registered node. Value inputs arrive in edge order and the result
product follows the caller's request order.
[Runner example](crates/main/cgp-concurrency/examples/run_graph.rs)

Dropping an unpolled run releases its registered inputs. Once polled, the run owns its active
handler futures and retained outputs. Dropping it releases those resources even during an error
drain. If a handler is awaiting an offloaded closure that has already started, the worker holds
the slot until the closure exits. [Blocking work](#blocking-work)

`graph.run(...)` returns an awaitable `GraphRun`. Calling `run.cancel()` signals its
`CancellationToken` immediately and borrows the run to wait for cleanup. The caller can
also keep a clone from `graph.cancellation_token()` before registering handlers and pass
it to handlers that need to wake and clean up. Validation still precedes cancellation.
A valid run cancelled before its first poll returns before binding the application
context, invoking the runner, or starting handlers.

Once cancellation is observed, the facade stops the configured runner, releases queued
inputs and unclaimed outputs, and polls admitted handlers to completion. It returns
`GraphRunError::Cancelled`. An error recorded by `ValidatedGraph::drain_after_error` takes
precedence. The graph keeps the first such error through provider cleanup and returns it to
the caller. Wrapping providers can borrow the error through `handler_error()`.
Each nested `Dag` has a child token. Cancelling an ancestor signals all its
descendants immediately. Each graph closes admission and drains its admitted handlers as it
is polled. Cancelling a child leaves its parent and siblings' tokens independent. Once that
child returns its cancellation as a handler error, the parent's usual error policy applies.

### Composite DAG handler

`Dag<Definition>` implements CGP’s `Handler<App, Code, Input>`. A caller can put a DAG
between two ordinary handlers or register that same DAG as a node in another graph.

```rust
type Release = PipeHandlers<Product![ReadSources, Dag<BuildRelease>, PublishRelease]>;
```

On each call, `Dag` creates a fresh `HandlerGraph<App, Code>`. The definition’s
`DefineGraph::register` method takes the application, builder, and stage input, registers
the nodes, and returns a concurrency limit and typed output handles. A single handle requests
one value. A product requests values in the specified order. For example, if `BuildRelease`
requests a `NodeOutput<Archive>`, then `PublishRelease` receives an `Archive`.

`Dag` calls `HandlerGraph::run` to validate the definition’s graph and requests before
invoking the application’s runner. It returns child errors directly. The application’s
`CanRaiseError<GraphRunError<Infallible>>` implementation translates validation failures,
cancellation, and incomplete runs into handler errors. A nested DAG occupies one outer slot until it returns.
Its inner limit bounds its own active children. Applications using the default scope binding wire
`WithGraphScope<Runner>` and carry a `graph_scope: GraphScope` field. Each run binds its
token on a clone of the application context. Services and mutable state can be shared
across those clones. A custom `NestedGraphScope` binding supplies the invocation context
and exposes its current token to `Dag`. Separate top-level calls on the same application get independent
tokens. The context carries the scope through ordinary CGP handlers, including pipeline
stages, with no change to their inputs. A definition can take child provider types
as parameters, so different application contexts can reuse the same graph shape.
[Pipeline and nested graph example](crates/main/cgp-concurrency/examples/graph_stage.rs)

### Join a fixed set of handlers

`JoinHandlers<Jobs>` pairs each handler with its input. It polls pending branches and keeps
each result, including an application error, until all finish. The caller gets a typed product
in declaration order, so one branch can return a borrowed title and another a word count.
[Join example](crates/main/cgp-concurrency/examples/join.rs)

### Map finite collections in the caller's task

`BoundedParallel<Branch, LIMIT>` reads one input per free slot. Success or error frees the
slot immediately. Results accumulate in input order, so the compile-time limit bounds active
handlers and the result vector grows with the batch. Dropping the map releases unread input.
[Map example](crates/main/cgp-concurrency/examples/map.rs)

The runner uses a compile-time limit of two. Revisit a runtime limit if callers need to
choose `--jobs N` per invocation.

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

Call `executor.with_blocking(slots)?` on either adapter's `Executor` or `LocalExecutor`.
Zero slots returns `io::ErrorKind::InvalidInput`. The configured executor drives and spawns
on the same runtime. Its `blocking_pool()` handle shares the offload limit with the executor.
To use a native runtime directly, wrap it with the adapter’s `Blocking::new(runtime, slots)`.
Custom CGP contexts can wire either component to `BlockingProvider`.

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
  If the runtime discards the job before startup, drain yields `RuntimeFailure`. An unwind
  during execution or cleanup yields `Panicked`. Dropping a pending `drain()` leaves the
  owner available to await the terminal outcome once.

## Extending the design

The facade and portable runtime are `no_std`. Adapters may use `std`. The facade builds with
neither, either, or both runtime features. All crates forbid unsafe code. Bare-metal support
requires a compatible dependency chain and a successful target build.

Add a portable operation when a public feature needs it and both adapters can honor its
contract. Leave storage to the provider. When a contract changes,
update the public guide and verify the behavior through the facade. Exercise a replaceable
component with a second representation. [Testing strategy](TESTING.md) · [Release tasks](TASKS.md)
