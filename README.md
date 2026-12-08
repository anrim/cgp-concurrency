# CGP Concurrency

CGP Concurrency extends inline handler composition in
[Context-Generic Programming (CGP)](https://contextgeneric.dev/) with
structured concurrency and parallel execution.

## Installation

Requires Rust 1.89 or later and CGP v0.8.0. Run this from an application beside the checkout.

```sh
cargo add --path ../cgp-concurrency/crates/main/cgp-concurrency --features smol
```

Use `tokio` for the Tokio adapter. You can enable both features, or omit `--features`
for borrowed local execution.

**Execution is selected through CGP wiring.** Bind `AsyncExecutorComponent` to
`InlineExecution` or `WorkerExecution` for joins, maps, default parallel groups and graphs.
A pipe sequences its stages. Explicit forks use a spawner selected per job list.
[Design goals and worker bounds](DESIGN.md#design-goals)

## Usage

The [operation guide](crates/main/cgp-concurrency/README.md#choose-a-concurrency-operation)
compares inputs, error handling and when to keep an owned task group.

| To | Use |
| --- | --- |
| Drive a borrowed future from synchronous code | `executor.block_on(future)` · [Block on a future](crates/main/cgp-concurrency/README.md#drive-a-future-from-synchronous-code) |
| Run a blocking closure within a shared limit | `app.unblock(work)` · [Offload a closure](crates/main/cgp-concurrency/README.md#offload-a-blocking-closure) · [Application wiring](crates/tests/cgp-concurrency-tests/tests/blocking/native.rs) |
| Start one owned task | `executor.spawn(future)` · [Spawn owned tasks](crates/main/cgp-concurrency/README.md#spawn-owned-tasks) |
| Run several checks on one input | `ParallelHandlers` · [Parallel branches](crates/main/cgp-concurrency/README.md#run-parallel-branches-in-a-pipe) |
| Give different handlers one input each | `Join::join` · [Join typed handlers](crates/main/cgp-concurrency/README.md#join-typed-handlers) |
| Run one handler over a finite collection | `Map::map` · [Run a batch of jobs](#run-a-batch-of-jobs) |
| Schedule dependencies under one limit | `HandlerGraph::run` · [Run a graph](crates/main/cgp-concurrency/README.md#run-a-handler-graph) |
| Run independent nodes on worker threads | `AsyncExecutorComponent: WorkerExecution` · [Parallel nodes](DESIGN.md#graphs-on-workers) |
| Use a graph as a pipeline stage | `GraphHandlers<Definition>` · [Use a graph as a handler](DESIGN.md#use-a-graph-as-a-handler) |
| Start handlers as independent tasks | `Fork::<Jobs>::fork(&app, inputs)`, then `tasks.await` · [Fork handlers](crates/main/cgp-concurrency/README.md#fork-handlers) |
| Handle an admission refusal | `Fork::<Jobs>::try_fork(&app, &token, inputs).await?` · [Fallible submission](crates/main/cgp-concurrency/README.md#fallible-submission) |
| Cancel and drain a group | `Fork::<Jobs>::fork_cancellable(&app, make_child, inputs)`, then `tasks.cancel().await` · [Cancellable groups](crates/main/cgp-concurrency/README.md#cancel-and-drain-a-group) |

### Run a batch of jobs

By default, give the runner a `map_limit: NonZeroUsize` field with `#[derive(HasField)]`.
You can [choose a different limit for each stage](crates/main/cgp-concurrency/README.md#choose-a-limit-per-stage).
Set it to two to admit two jobs at a time. `InlineExecution` polls them in the caller.
`WorkerExecution` submits a task for each admitted job.

```rust
use cgp_concurrency::prelude::Map;

let jobs = ["fmt", "clippy", "test"];
let reports = Map::<RunJob>::map(&runner, jobs).await;
```

If `clippy` fails while `fmt` is pending, `test` can start. The error stays in `reports[1]`.
To run several handlers on each item, map a `ParallelHandlers` group as in the
[provider selection example](crates/main/cgp-concurrency/examples/provider_selection.rs).
[Map calls and limits](crates/main/cgp-concurrency/README.md#map-collections)

### Run the examples

Run these from the workspace root.

| Example | What it shows | Command |
| --- | --- | --- |
| [Nested map limits](crates/main/cgp-concurrency/examples/map_limits.rs) | Admit two batches with up to three readers each on the same context. | `cargo run --locked -p cgp-concurrency --no-default-features --example map_limits` |
| [Provider selection](crates/main/cgp-concurrency/examples/provider_selection.rs) | Choose checks directly or through a binding. Both read the limit from the context. | `cargo run --locked -p cgp-concurrency --no-default-features --example provider_selection` |
| [Parallel execution](crates/main/cgp-concurrency/examples/parallel.rs) | Run one pipe on two contexts. One counts each parallel group before joining it. | `cargo run --locked -p cgp-concurrency --no-default-features --example parallel` |
| [Spawn](crates/main/cgp-concurrency/examples/spawn.rs) | Cancel and drain a worker. | `cargo run --locked -p cgp-concurrency --features smol --example spawn` |
| [Join](crates/main/cgp-concurrency/examples/join.rs) | Borrow a title and count words. | `cargo run --locked -p cgp-concurrency --example join` |
| [Fork a pipeline](crates/main/cgp-concurrency/examples/fork_pipeline.rs) | Run the same pipe directly, in a local task and in a worker task with inline checks. | `cargo run --locked -p cgp-concurrency --features tokio,smol --example fork_pipeline` |
| [Fork](crates/main/cgp-concurrency/examples/fork.rs) | Join build workers, stop two groups with one token and reject late work. | `cargo run --locked -p cgp-concurrency --features smol --example fork` |
| [Map](crates/main/cgp-concurrency/examples/map.rs) | Borrow log data, read up to two logs at once and keep results in input order. | `cargo run --locked -p cgp-concurrency --no-default-features --example map` |
| [Graph validation](crates/main/cgp-concurrency/examples/validate_graph.rs) | Validate dependencies and catch a cycle before starting any handler. | `cargo run --locked -p cgp-concurrency --no-default-features --example validate_graph` |
| [Graph](crates/main/cgp-concurrency/examples/run_graph.rs) | Run dependencies with a configured provider and collect typed outputs. | `cargo run --locked -p cgp-concurrency --no-default-features --example run_graph` |
| [Graph cancellation](crates/main/cgp-concurrency/examples/cancel_graph.rs) | Signal a waiting sibling and recover the first handler error. | `cargo run --locked -p cgp-concurrency --no-default-features --example cancel_graph` |
| [Two-root graph](crates/main/cgp-concurrency/examples/graph_checks.rs) | Start smoke before the policy arrives, scan the same build and publish after both checks pass. | `cargo run --locked -p cgp-concurrency --no-default-features --example graph_checks` |
| [Graph stage](crates/main/cgp-concurrency/examples/graph_stage.rs) | Use the same graph in a handler pipeline and as a nested node. | `cargo run --locked -p cgp-concurrency --no-default-features --example graph_stage` |
| [Parallel graph](crates/main/cgp-concurrency/examples/parallel_graph.rs) | Verify two siblings run simultaneously on distinct worker threads on Tokio and Smol. | `cargo run --locked -p cgp-concurrency --features tokio,smol --example parallel_graph` |
| [Fork a nested graph](crates/main/cgp-concurrency/examples/graph_registration.rs) | Run one pipe with borrowed local input and submit it as one owned job on Tokio and Smol. | `cargo run --locked -p cgp-concurrency --features tokio,smol --example graph_registration` |
| [Hypershell](crates/main/cgp-concurrency/examples/hypershell.rs) | Share a hostname between two local commands. | `cargo run --locked -p cgp-concurrency --no-default-features --example hypershell` |
| [Container release](crates/main/cgp-concurrency/examples/build/README.md) | Check, sign and publish one image to a local registry. Follow the setup in the guide. | `cargo run --locked -p cgp-concurrency --features smol --example build` |
| [Unblock](crates/main/cgp-concurrency/examples/unblock.rs) | Offload a file read and preserve its I/O error. | `cargo run --locked -p cgp-concurrency --features smol --example unblock -- Cargo.toml` |

## Workspace

The table lists the current crates. [v0.8](TASKS.md#v080--graphs-on-workers)
adds worker graph execution to the existing concurrency crates.
[v0.9](TASKS.md#v090--input-combinators) will introduce `cgp-handler-extra`
with branching and validation. The [package plan](DESIGN.md#planned-packages)
reserves `cgp-workflow` for shared orchestration.

| Crate | Provides |
| --- | --- |
| [`cgp-concurrency`](crates/main/cgp-concurrency/README.md#handler-traits) | Handler groups, cancellation, joins, bounded maps and dependency graphs |
| [`cgp-concurrency-macros`](crates/macros/cgp-concurrency-macros) | Compile Hypershell graph definitions through the facade's `#[graph]` attribute |
| [`cgp-concurrency-runtime`](crates/rtes/cgp-concurrency-runtime/README.md#runtime-consumer-traits) | Runtime selection, spawning, blocking, cancellation, and outcomes |
| [`cgp-concurrency-tokio`](crates/rtes/cgp-concurrency-tokio) | Local tasks on a `LocalSet`, worker tasks through a `Handle` |
| [`cgp-concurrency-smol`](crates/rtes/cgp-concurrency-smol) | Local tasks on a `LocalExecutor`, worker tasks on an `Executor` |
| [`cgp-concurrency-tests`](crates/tests/cgp-concurrency-tests) | Shared conformance tests for both providers |

## Project guides

| Guide | Use it to |
| --- | --- |
| [Design](DESIGN.md) | Understand ownership, scheduling, and failure guarantees. |
| [Release tasks](TASKS.md) and [changelog](CHANGELOG.md) | Find planned work and release changes. |
| [Contributing](CONTRIBUTING.md) | Prepare a change or cut a release. |
| [Testing strategy](TESTING.md) | Choose a test boundary and make concurrency observable. |

## License

Licensed under the [Apache License 2.0](LICENSE).
