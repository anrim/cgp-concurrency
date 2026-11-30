# CGP Concurrency

Runtime-neutral structured concurrency for
[Context-Generic Programming](https://contextgeneric.dev/), with Tokio and Smol providers.

```rust
let tasks = parent.spawn(code, child, inputs);
let product![first, second] = tasks.join().await;
```

## Installation

This checkout targets Rust 1.89 or later and CGP v0.8.0. From an application next to the
`cgp-concurrency` checkout, add the facade with your preferred runtime feature.

```sh
cargo add --path ../cgp-concurrency/crates/main/cgp-concurrency --features smol
```

Use `tokio` for the Tokio adapter. You can enable both features, or omit `--features`
for caller-driven joins and collection maps.

## Usage

| Task | API |
| --- | --- |
| Start owned handlers now and collect their outcomes later | `parent.spawn(…)`, then `tasks.join().await`. Outcomes follow handler declaration order. [Fork handlers](crates/main/cgp-concurrency/README.md#fork-handlers) |
| Handle a refusal during submission | `parent.try_spawn(&token, code, child, inputs).await?` returns an owned group after admission. On refusal it aborts and drains the accepted children. [Fallible submission](crates/main/cgp-concurrency/README.md#fallible-submission) |
| Give the handlers time to clean up | `parent.spawn_cancellable(…)`, then `tasks.cancel().await`. [Cancel and drain a group](crates/main/cgp-concurrency/README.md#cancel-and-drain-a-group) |
| Run handlers that borrow caller data | `JoinHandlers` polls each branch in the caller’s task. [Join typed handlers](crates/main/cgp-concurrency/README.md#join-typed-handlers) |
| Run the same handler for a list of jobs | `BoundedParallel<Branch, LIMIT>` returns one result per job in input order. [Run a batch of jobs](#run-a-batch-of-jobs) |
| Submit a single future | `spawn_local_task` accepts local work. `spawn_task` accepts `Send` work. [Spawn owned tasks](crates/main/cgp-concurrency/README.md#spawn-owned-tasks) |

Local handlers can hold an `Rc` across an await. Worker handlers must produce a `Send`
future. Use `impl_send_handler!` for a custom worker handler. [Worker handler example](crates/main/cgp-concurrency/README.md#worker-handlers)

### Run a batch of jobs

Suppose your task runner has a `RunJob` handler that starts one check and awaits its result.
Wire the runner’s `AsyncComputerComponent` to `BoundedParallel<RunJob, 2>`, then pass it the jobs.

```rust
let jobs = ["fmt", "clippy", "test"];
let reports = runner.compute_async(PhantomData::<()>, jobs).await;
```

Up to two checks run at once. If `clippy` fails while `fmt` is still running, `test` can start.
When the batch finishes, `reports[1]` holds the `clippy` error. [Complete wiring example](crates/main/cgp-concurrency/README.md#map-collections)

The runner sets its cap at build time. [Why v0.4 uses a compile-time limit](DESIGN.md#map-finite-collections-in-the-callers-task)

### Run the examples

Run these from the workspace root.

| Milestone | What the caller can do | Command |
| --- | --- | --- |
| [v0.1 · Spawn](crates/main/cgp-concurrency/examples/spawn_owned_task.rs) | Start one worker, request cancellation, and drain its owner to confirm shutdown. | `cargo run --locked -p cgp-concurrency --features smol --example spawn_owned_task` |
| [v0.2 · Join](crates/main/cgp-concurrency/examples/join_handlers.rs) | Borrow a draft and collect its title and word count as different types. | `cargo run --locked -p cgp-concurrency --example join_handlers` |
| [v0.3 · Fork](crates/main/cgp-concurrency/examples/fork_handlers.rs) | Submit workers, feed them a build log, then join to collect the build name and warning count. | `cargo run --locked -p cgp-concurrency --features smol --example fork_handlers` |
| [v0.4 · Map](crates/main/cgp-concurrency/examples/map_collections.rs) | Read a batch of logs with a cap of two and keep the good counts when one log fails. [Admission test](crates/tests/cgp-concurrency-tests/tests/acceptance/map_collections.rs) | `cargo run --locked -p cgp-concurrency --example map_collections` |

## Workspace

| Crate | Provides |
| --- | --- |
| [`cgp-concurrency`](crates/main/cgp-concurrency/README.md#handler-traits) | Handler groups, cooperative cancellation, caller-task joins, and bounded collection maps |
| [`cgp-concurrency-runtime`](crates/rtes/cgp-concurrency-runtime/README.md#runtime-consumer-traits) | Runtime selection, task submission, cancellation, abort, and outcomes |
| [`cgp-concurrency-tokio`](crates/rtes/cgp-concurrency-tokio) | Local tasks on a `LocalSet`, worker tasks through a `Handle` |
| [`cgp-concurrency-smol`](crates/rtes/cgp-concurrency-smol) | Local tasks on a `LocalExecutor`, worker tasks on an `Executor` |
| [`cgp-concurrency-tests`](crates/tests/cgp-concurrency-tests) | Shared conformance tests for both providers |

## Project guides

| Guide | Use it to |
| --- | --- |
| [Design](DESIGN.md) | Understand ownership, scheduling, and failure guarantees. |
| [Release tasks](TASKS.md) and [changelog](CHANGELOG.md) | Find planned work and release changes. |
| [Contributing](CONTRIBUTING.md) | Set up the toolchain and verify a change before review. |
| [Testing strategy](TESTING.md) | Choose a test boundary and make concurrency observable. |

## License

Licensed under the [Apache License 2.0](LICENSE).
