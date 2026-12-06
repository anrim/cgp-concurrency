# CGP Concurrency

Runtime-neutral structured concurrency for
[Context-Generic Programming](https://contextgeneric.dev/), with Tokio and Smol providers.

## Installation

Requires Rust 1.89 or later and CGP v0.8.0. Run this from an application beside the checkout.

```sh
cargo add --path ../cgp-concurrency/crates/main/cgp-concurrency --features smol
```

Use `tokio` for the Tokio adapter. You can enable both features, or omit `--features`
for caller-driven joins, collection maps and dependency graphs.

## Usage

The [operation guide](crates/main/cgp-concurrency/README.md#choose-a-concurrency-operation)
compares inputs, error handling and when to keep an owned task group.

| To | Use |
| --- | --- |
| Drive a borrowed future from synchronous code | `executor.block_on(future)` · [Block on a future](crates/main/cgp-concurrency/README.md#drive-a-future-from-synchronous-code) |
| Run a blocking closure within a shared limit | `app.unblock(work)` · [Offload a closure](crates/main/cgp-concurrency/README.md#offload-a-blocking-closure) · [Application wiring](crates/tests/cgp-concurrency-tests/tests/blocking/native.rs) |
| Start one owned task | `executor.spawn(future)` · [Spawn owned tasks](crates/main/cgp-concurrency/README.md#spawn-owned-tasks) |
| Run several checks on one input | `ParallelHandlers` · [Parallel branches](crates/main/cgp-concurrency/README.md#run-parallel-branches-in-a-pipe) |
| Run different handlers that borrow caller data | `Join::join` · [Join typed handlers](crates/main/cgp-concurrency/README.md#join-typed-handlers) |
| Run one handler over a finite collection | `BoundedParallel::map` · [Run a batch of jobs](#run-a-batch-of-jobs) |
| Schedule dependencies under one limit | `HandlerGraph::run` · [Run a graph](crates/main/cgp-concurrency/README.md#run-a-handler-graph) |
| Use a graph as a pipeline stage | `GraphHandlers<Definition>` · [Use a graph as a handler](DESIGN.md#use-a-graph-as-a-handler) |
| Start handlers as independent tasks | `parent.spawn(…)`, then `tasks.await` · [Fork handlers](crates/main/cgp-concurrency/README.md#fork-handlers) |
| Handle an admission refusal | `parent.try_spawn(…).await?` · [Fallible submission](crates/main/cgp-concurrency/README.md#fallible-submission) |
| Cancel and drain a group | `parent.spawn_cancellable(…)`, then `tasks.cancel().await` · [Cancellable groups](crates/main/cgp-concurrency/README.md#cancel-and-drain-a-group) |

### Run a batch of jobs

Given a runner with a `RunJob` handler, run two checks at a time.

```rust
let jobs = ["fmt", "clippy", "test"];
let reports = BoundedParallel::<RunJob, 2>::map(&runner, jobs).await;
```

If `clippy` fails while `fmt` is pending, `test` can start. The error stays in `reports[1]`. [Map example](crates/main/cgp-concurrency/README.md#map-collections)

### Run the examples

Run these from the workspace root.

| Example | What it shows | Command |
| --- | --- | --- |
| [Parallel execution](crates/main/cgp-concurrency/examples/parallel.rs) | Run one pipe on two contexts. One counts each parallel group before joining it. | `cargo run --locked -p cgp-concurrency --no-default-features --example parallel` |
| [Spawn](crates/main/cgp-concurrency/examples/spawn.rs) | Cancel and drain a worker. | `cargo run --locked -p cgp-concurrency --features smol --example spawn` |
| [Join](crates/main/cgp-concurrency/examples/join.rs) | Borrow a title and count words. | `cargo run --locked -p cgp-concurrency --example join` |
| [Fork](crates/main/cgp-concurrency/examples/fork.rs) | Collect two typed outcomes in declaration order. | `cargo run --locked -p cgp-concurrency --features smol --example fork` |
| [Map](crates/main/cgp-concurrency/examples/map.rs) | Read two logs at a time and keep each result. | `cargo run --locked -p cgp-concurrency --example map` |
| [Graph validation](crates/main/cgp-concurrency/examples/validate_graph.rs) | Validate dependencies and catch a cycle before starting any handler. | `cargo run --locked -p cgp-concurrency --no-default-features --example validate_graph` |
| [Graph](crates/main/cgp-concurrency/examples/run_graph.rs) | Run dependencies with a configured provider and collect typed outputs. | `cargo run --locked -p cgp-concurrency --no-default-features --example run_graph` |
| [Graph cancellation](crates/main/cgp-concurrency/examples/cancel_graph.rs) | Signal a waiting sibling and recover the first handler error. | `cargo run --locked -p cgp-concurrency --no-default-features --example cancel_graph` |
| [Two-root graph](crates/main/cgp-concurrency/examples/graph_checks.rs) | Start smoke before the policy arrives, scan the same build and publish after both checks pass. | `cargo run --locked -p cgp-concurrency --no-default-features --example graph_checks` |
| [Graph stage](crates/main/cgp-concurrency/examples/graph_stage.rs) | Use the same graph in a handler pipeline and as a nested node. | `cargo run --locked -p cgp-concurrency --no-default-features --example graph_stage` |
| [Hypershell](crates/main/cgp-concurrency/examples/hypershell.rs) | Declare a graph with `#[graph]`, share a hostname and return two results. | `cargo run --locked -p cgp-concurrency --no-default-features --example hypershell` |
| [Container release](crates/main/cgp-concurrency/examples/build/README.md) | Check, sign and publish one image to a local registry. Follow the setup in the guide. | `cargo run --locked -p cgp-concurrency --features smol --example build` |
| [Unblock](crates/main/cgp-concurrency/examples/unblock.rs) | Offload a file read and preserve its I/O error. | `cargo run --locked -p cgp-concurrency --features smol --example unblock -- Cargo.toml` |

## Workspace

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
