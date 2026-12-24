# CGP Concurrency

CGP Concurrency is a general-purpose concurrency framework for Rust applications. Use it to route requests to handlers, process streams with a limit on how many inputs are in flight, and run workflows with dependent steps. [Intended use](docs/REQUIREMENTS.md#intended-use)

[Context-Generic Programming (CGP)](https://contextgeneric.dev/) already
composes handlers **inline**. In CGP’s `cgp-handler` crate,
`ComposeHandlers<A, B>` awaits `A` and passes its successful output to `B`
in the same task. `PipeHandlers` extends this to a sequence of stages.
Neither combinator spawns tasks or needs an executor binding.

CGP Concurrency adds **concurrent branches**. The caller can poll several
branches inline, or the application can choose one of two ways to spawn
them. **Local execution** keeps each task on the thread driving the local
executor. **Worker execution** lets tasks move between threads and run in
parallel. Tokio and Smol support both spawning modes.

Each join, map or graph owns the work it starts. It waits for its branches
and requests abort for unfinished tasks if you drop it.

For a live feed, a direct pipe passes results along when the next stage
is ready. A [type-level queue](crates/main/cgp-concurrency/examples/queue.rs)
lets the first stage send results ahead until the queue fills.

```rust
type Logs = stream::Queue<Map<Decode>, Map<Report>>;
let logs = Logs::start(&app, PhantomData::<Log>, lines);
```

The application sets `queue_capacity` independently of `map_limit`.
Pin `logs` to read results, wait for both stages or cancel.
[Choosing a direct pipe or a bounded queue](docs/DESIGN.md#stream-queue)

[See the collection combinators](#collection-combinators-at-a-glance) ·
[Choose how branches run](#choose-how-branches-run) ·
[Run the examples](#run-the-examples)

## Project guides

| Question | Guide |
| --- | --- |
| What does the caller need, and what behavior can they rely on? | [Requirements and use cases](docs/REQUIREMENTS.md) |
| Where can I find the design, implementation and checks for a requirement? | [Traceability matrix](docs/TRACEABILITY.md) |
| Why does the implementation work this way? | [Design](docs/DESIGN.md) |
| Which checks exercise a requirement or a caller’s workflow? | [Testing and coverage](docs/TESTING.md#caller-coverage) |
| What will the next features deliver? | [Roadmap and backlog](docs/ROADMAP.md) |
| What changed in a particular version? | [Changelog](CHANGELOG.md) |
| How do I propose, review or release a change? | [Contributing](docs/CONTRIBUTING.md) |

## Which crate should I use?

| If you need to | Use |
| --- | --- |
| Chain handlers or adapt a computation | Upstream `cgp-handler` provides `ComposeHandlers`, `PipeHandlers` and `Promote`. |
| Select, route or validate one item, accumulate or search in order | [`cgp-handler-extra`](crates/main/cgp-handler-extra/README.md) extends those handlers with `Keep`, `BranchHandlers`, `Validate`, `Fold`, `Reduce`, `Find`, `Any` and `All`. These are candidates for upstream CGP. |
| Run several calls concurrently and control their execution | [`cgp-concurrency`](crates/main/cgp-concurrency/README.md) provides `Map`, `FilterMap`, `Filter`, `stream::Queue`, `ParallelHandlers`, task groups and graphs. |

For example, `Keep<P>` owns one item, lends it to a predicate and returns
the original on a match. `Filter<P>` runs that same handler over a stream,
limits active calls and delivers matches and errors as they become ready. The concurrency facade
re-exports `Keep` so a worker binding can name it directly.

## Installation

Requires Rust 1.89 or later and CGP v0.8.0. Run this from an application beside the checkout.

```sh
cargo add --path ../cgp-concurrency/crates/main/cgp-concurrency --features smol
```

Enable `tokio`, `smol` or both to make the corresponding runtime adapters
available. Inline execution needs no runtime feature.

For reusable extensions to upstream `cgp-handler`, add `cgp-handler-extra`
directly. Its providers need no executor binding.

```sh
cargo add --path ../cgp-concurrency/crates/main/cgp-handler-extra
```

## Choose how branches run

Bind `AsyncExecutorComponent` on your application. Joins, maps, filters,
queued stages, default parallel groups and graph nodes use that binding. Choose it based on
what each branch needs to carry.

| Provider | When to use it | Spawner binding with Tokio or Smol |
| --- | --- | --- |
| `InlineExecution` | Poll branches in the calling task. They can borrow a local `&str` or share an `Rc`. | None |
| `LocalExecution` | Spawn each branch on the local executor’s thread. Tasks stay there across awaits and can keep an owned `Rc<String>`. | `LocalTaskSpawnerComponent: UseRuntime` |
| `WorkerExecution` | Spawn tasks that can move between threads. Send an owned `String` or share an `Arc<String>`. | `TaskSpawnerComponent: UseRuntime` |

Both spawning modes require `'static` task data, so a branch cannot borrow a
local variable from its caller. Workers also require `Send` for the task future
and transferred values. `Send` lets ownership move between threads. `Sync`
lets threads share a reference. The shared worker context needs both.
An inline branch inherits any requirements of its enclosing task.

`UseRuntime` forwards spawning to the executor your context exposes through
`HasRuntime`. Both `cgp_concurrency::tokio` and `cgp_concurrency::smol` provide
`LocalExecutor` for local tasks and `Executor` for worker tasks. Parallel
execution requires multiple runtime threads and at least two independent branches
ready to run.
See [how to wire each mode and check `Send`](crates/main/cgp-concurrency/README.md#choose-how-branches-run)
and [one graph with all three bindings](crates/main/cgp-concurrency/examples/graph_registration.rs).

For example, a pipe can map a reader over several files and then build a
report. Worker execution lets the reads run in parallel. The pipe still
waits for the map to finish before starting the report. You can also
[fork the whole pipeline](crates/main/cgp-concurrency/README.md#run-a-whole-pipeline-as-one-task)
as one local or worker job. The child context chooses how branches run
inside that job. [Design goals and ownership bounds](docs/DESIGN.md#design-goals)

## Usage

The [operation guide](crates/main/cgp-concurrency/README.md#choose-a-concurrency-operation)
compares inputs, error handling and when to keep an owned task group.

| To | Use |
| --- | --- |
| Drive a borrowed future from synchronous code | `executor.block_on(future)` · [Block on a future](crates/main/cgp-concurrency/README.md#drive-a-future-from-synchronous-code) |
| Run a blocking closure within a shared limit | `app.unblock(work)` · [Offload a closure](crates/main/cgp-concurrency/README.md#offload-a-blocking-closure) · [Application wiring](crates/tests/cgp-concurrency-tests/tests/blocking/native.rs) |
| Start one owned task | `executor.spawn(future)` · [Spawn owned tasks](crates/main/cgp-concurrency/README.md#spawn-owned-tasks) |
| Choose one handler for an input | [`BranchHandlers<P, Yes, No>`](#choose-one-branch) from `cgp-handler-extra` |
| Reject an input before the next stage | [`Validate<P, MakeError>`](crates/main/cgp-handler-extra/README.md#validate-before-starting-work) from `cgp-handler-extra` |
| Run several checks on one input | `ParallelHandlers` · [Parallel branches](crates/main/cgp-concurrency/README.md#run-parallel-branches-in-a-pipe) |
| Give different handlers one input each | `Join::join` · [Join typed handlers](crates/main/cgp-concurrency/README.md#join-typed-handlers) |
| Keep matching inputs and predicate errors | `Filter::stream` · [Compare batch operations](crates/main/cgp-concurrency/README.md#choose-a-batch-operation) |
| Keep selected values and every error | `FilterMap::stream` · [Select results](crates/main/cgp-concurrency/README.md#select-results-with-filtermap) |
| Run one handler per stream item | `Map::stream` for ready results or `CollectMap::compute_async` for an ordered report · [Run a batch of jobs](#run-a-batch-of-jobs) |
| Stop at the first match, rejection or predicate error | [`Find<P>`, `Any<P>` and `All<P>`](crates/main/cgp-handler-extra/README.md#search-in-order) from `cgp-handler-extra` |
| Accumulate in input order | [`Fold<H>` and `Reduce<H>`](crates/main/cgp-handler-extra/README.md) from `cgp-handler-extra` |
| Schedule dependencies under one limit | `HandlerGraph::run` · [Run a graph](crates/main/cgp-concurrency/README.md#run-a-handler-graph) |
| Run independent nodes on worker threads | `AsyncExecutorComponent: WorkerExecution` · [Parallel nodes](docs/DESIGN.md#graphs-on-workers) |
| Use a graph as a pipeline stage | `GraphHandlers<Definition>` · [Use a graph as a handler](docs/DESIGN.md#use-a-graph-as-a-handler) |
| Start handlers as independent tasks | `Fork::<Jobs>::fork(&app, inputs)`, then `tasks.await` · [Fork handlers](crates/main/cgp-concurrency/README.md#fork-handlers) |
| Handle an admission refusal | `Fork::<Jobs>::try_fork(&app, &token, inputs).await?` · [Fallible submission](crates/main/cgp-concurrency/README.md#fallible-submission) |
| Cancel and drain a group | `Fork::<Jobs>::fork_cancellable(&app, make_child, inputs)`, then `tasks.cancel().await` · [Cancellable groups](crates/main/cgp-concurrency/README.md#cancel-and-drain-a-group) |

### Run a batch of jobs

By default, give the runner a `map_limit: NonZeroUsize` field with `#[derive(HasField)]`.
You can [choose a different limit for each stage](crates/main/cgp-concurrency/README.md#choose-a-limit-per-stage).
Set it to two to admit two jobs at a time. `InlineExecution` polls them in the caller.
Both spawning providers submit one task per admitted job.

```rust
use core::marker::PhantomData;
use cgp_concurrency::{prelude::*, stream};

let jobs = stream::iter(["fmt", "clippy", "test"]);
let reports = CollectMap::<RunJob>::compute_async(&runner, PhantomData::<()>, jobs).await;
```

If `clippy` fails while `fmt` is pending, `test` can start. The error stays in `reports[1]`.
To run several handlers on each item, map a `ParallelHandlers` group as in the
[provider selection example](crates/main/cgp-concurrency/examples/provider_selection.rs).
[Map calls and limits](crates/main/cgp-concurrency/README.md#map-collections)

## Choose one branch

In the [document example](crates/main/cgp-handler-extra/examples/branch.rs),
`BranchHandlers<PromoteRef<Ready>, Publish, Review>` lends one document to
`Ready`. Each row shows a separate call under the `Submit` tag.

![Ready borrows the Report and returns true, so Publish takes it. Notes goes to Review on false. A missing title returns an error and neither branch runs.](docs/diagrams/branch.svg)

The selected handler takes ownership and returns its result directly. Both
handlers must agree on the output type. Neither needs to clone the document.

To continue a pipe only when the predicate succeeds with `true`, use
[`Validate<P, MakeError>`](crates/main/cgp-handler-extra/examples/validate.rs).
It returns the accepted input unchanged. On `false`, `MakeError` can keep
the rejected document in the error for a retry. A predicate error also
stops the pipe and skips `MakeError`.
The [downstream example](docs/DESIGN.md#validating-before-a-pipe-continues) uses the same
check before a parallel group and a graph with inline, local and worker execution.

## Collection combinators at a glance

Read each row from left to right. The diagrams show input order. Concurrent
calls can finish in a different order.

### Transform or select

These [batch operations](crates/main/cgp-concurrency/README.md#choose-a-batch-operation)
use the same executor and concurrency limit. In this example, each handler
reports an error for a negative number. A crossed-out item was checked and
skipped. Each other output is an `Ok` value or an `Err`.

![For 1, 2, −1 and 4, Map doubles to 2, 4, Err and 8. Filter keeps 2, Err and 4. FilterMap doubles the even values to 4 and 8 with Err between them.](docs/diagrams/batch.svg)

`Filter` lends each item to its predicate and keeps the original on a match.
`FilterMap` can change the output type. It skips only `Ok(None)`.
Use `stream::Filter` or `stream::FilterMap` with `compute_async` for an ordered report and with `StreamPipeline::stream` for a live preview.

### Accumulate

[Fold and Reduce](crates/main/cgp-handler-extra/README.md#accumulate-in-order)
await one step at a time in the calling task. Both rows add the same inputs
`[2, 3, 4]`. On empty input, `Fold` returns the seed and `Reduce` returns
`Ok(None)`. Either stops at the first step error.

Import the facade prelude and bind the command tag to
`PipeHandlers<Product![Fold<Accumulate>, ValidateReport, SaveReport]>`.
Call `app.handle(tag, (seed, source))` with a live stream, or pass
`stream::iter(samples)` as the source for a finite report. To save after
1,000 readings from an open feed, pass `source.take(1000)`. Validation and
saving each run once after the fold succeeds.
[Runnable report](crates/tests/cgp-concurrency-tests/examples/stream_fold/main.rs) · [Failure cases](crates/tests/cgp-concurrency-tests/examples/stream_fold/tests.rs)

![Fold starts at 10 and adds 2, 3 and 4 to reach 19. Reduce starts at 2 and adds 3 and 4 to reach Some(9).](docs/diagrams/accumulate.svg)

### Search

[Find, Any and All](crates/main/cgp-handler-extra/README.md#search-in-order)
test whether each number is even. Gold marks the deciding item. Dashed
items remain unread. A predicate error also stops the search immediately.

![Find returns 6 and Any returns true at the first even number, leaving 8 unread. All returns false at 3, leaving both 6 and 8 unread.](docs/diagrams/search.svg)

### Combine operations

These [four examples](crates/main/cgp-concurrency/README.md#pair-inputs-and-expand-batches)
run handlers over native streams. Zip pairs arriving values until one source ends.
FlatMap yields the lines from each ready log and carries read errors through. Partition keeps
each group in input order. ForEach attempts every delivery. Both Partition
and ForEach report failures by the original zero-based index.

![Zip pairs a with 1 and b with 2. FlatMap emits a, b and an error. Partition separates even and odd values. ForEach reports that the second delivery failed at index 1.](docs/diagrams/compose.svg)

See the [throughput and heap measurements](crates/tests/cgp-concurrency-tests/benches/README.md#finite-combinators)
for these operations at four batch sizes.

## Run the examples

Run these from the workspace root.

| Example | What it shows | Command |
| --- | --- | --- |
| [Choose a branch](crates/main/cgp-handler-extra/examples/branch.rs) | Move each document to publication or review after one borrowed check. | `cargo run --locked -p cgp-handler-extra --example branch` |
| [Validate an article](crates/main/cgp-handler-extra/examples/validate.rs) | Recover an oversized article from a rejection and retry with a larger limit. | `cargo run --locked -p cgp-handler-extra --example validate` |
| [Ordered search](crates/main/cgp-handler-extra/examples/search.rs) | Reuse a document predicate with `Find`, `Any` and `All`, then resume the borrowed stream after a match. | `cargo run --locked -p cgp-handler-extra --example search` |
| [Fold and Reduce](crates/main/cgp-handler-extra/examples/accumulate.rs) | Subtract charges in order using a supplied balance or the first amount. | `cargo run --locked -p cgp-handler-extra --example accumulate` |
| [HTTP logs](crates/tests/cgp-concurrency-tests/examples/http_logs/main.rs) | Preview a ready sample on an open feed, resume a failed read and compare three reports over the same finite window. | `cargo run --locked -p cgp-concurrency-tests --example http_logs` |
| [Log preview](crates/main/cgp-handler-extra/examples/log_preview.rs) | Preview one warning from an open feed, leave later lines queued, and resume when a new warning arrives. | `cargo run --locked -p cgp-handler-extra --example log_preview` |
| [Stream fold](crates/tests/cgp-concurrency-tests/examples/stream_fold/main.rs) | Validate and save the same latency report from a stream and an iterable. | `cargo run --locked -p cgp-concurrency-tests --example stream_fold` |
| [Publish summary](crates/tests/cgp-concurrency-tests/examples/publish_summary.rs) | Filter documents and count matches and errors under one command tag. | `cargo run --locked -p cgp-concurrency-tests --no-default-features --example publish_summary` |
| [Preview a site](crates/tests/cgp-concurrency-tests/examples/publish_site/README.md) | Print pages and issues in order while limiting how many sections and articles can run at once. | `cargo run --locked -p cgp-concurrency-tests --no-default-features --example publish_site` |
| [Nested map limits](crates/main/cgp-concurrency/examples/map_limits.rs) | Admit two batches with up to three readers each on the same context. | `cargo run --locked -p cgp-concurrency --no-default-features --example map_limits` |
| [Provider selection](crates/main/cgp-concurrency/examples/provider_selection.rs) | Choose checks directly or through a binding. Both read the limit from the context. | `cargo run --locked -p cgp-concurrency --no-default-features --example provider_selection` |
| [Parallel execution](crates/main/cgp-concurrency/examples/parallel.rs) | Run one pipe on two contexts. One counts each parallel group before joining it. | `cargo run --locked -p cgp-concurrency --no-default-features --example parallel` |
| [Spawn](crates/main/cgp-concurrency/examples/spawn.rs) | Cancel and drain a worker. | `cargo run --locked -p cgp-concurrency --features smol --example spawn` |
| [Join](crates/main/cgp-concurrency/examples/join.rs) | Borrow a title and count words. | `cargo run --locked -p cgp-concurrency --example join` |
| [Fork a pipeline](crates/main/cgp-concurrency/examples/fork_pipeline.rs) | Run the same pipe directly, in a local task and in a worker task with inline checks. | `cargo run --locked -p cgp-concurrency --features tokio,smol --example fork_pipeline` |
| [Fork](crates/main/cgp-concurrency/examples/fork.rs) | Join build workers, stop two groups with one token and reject late work. | `cargo run --locked -p cgp-concurrency --features smol --example fork` |
| [Filter](crates/main/cgp-concurrency/examples/filter.rs) | Borrow documents for a predicate and move matching documents into the result. | `cargo run --locked -p cgp-concurrency --no-default-features --example filter` |
| [FilterMap](crates/main/cgp-concurrency/examples/filter_map.rs) | Parse ports, skip comments and deliver values and errors as they become ready. | `cargo run --locked -p cgp-concurrency --no-default-features --example filter_map` |
| [Queue between maps](crates/main/cgp-concurrency/examples/queue.rs) | Use `stream::Queue<Map<Decode>, Map<Report>>` to read HTTP reports with capacity and execution set by the application. | `cargo run --locked -p cgp-concurrency --no-default-features --example queue` |
| [Inline connection](crates/main/cgp-concurrency/examples/connect_inline.rs) | Read HTTP statuses through two borrowed handler stages with a one-slot queue while the feed stays open. | `cargo run --locked -p cgp-concurrency --no-default-features --example connect_inline` |
| [Two live feeds](crates/main/cgp-concurrency/examples/drain_feeds.rs) | Drain one log while the other keeps delivering records, then collect both outcomes. | `cargo run --locked -p cgp-concurrency --no-default-features --example drain_feeds` |
| [Owned stages](crates/main/cgp-concurrency/examples/connect_owned.rs) | Let both stages advance before the first read on a local executor. | `cargo run --locked -p cgp-concurrency --features smol --example connect_owned` |
| [Connected map](crates/main/cgp-concurrency/examples/connect_map.rs) | Read an item error and a later success while an earlier log record waits. | `cargo run --locked -p cgp-concurrency --features smol --example connect_map` |
| [Recover a send](crates/main/cgp-concurrency/examples/recover_send.rs) | Keep the unsent log record after a consumer error and resume at the first unread line. | `cargo run --locked -p cgp-concurrency --no-default-features --example recover_send` |
| [Producer failure](crates/main/cgp-concurrency/examples/producer_failure.rs) | Keep the delivered log record and collect the source error once. | `cargo run --locked -p cgp-concurrency --no-default-features --example producer_failure` |
| [Cancel a connection](crates/main/cgp-concurrency/examples/cancel_connection.rs) | Stop with unread output and resume the wait for both exits. | `cargo run --locked -p cgp-concurrency --no-default-features --example cancel_connection` |
| [Map](crates/main/cgp-concurrency/examples/map.rs) | Stream two log reads at a time and compare their ready results with the ordered batch. | `cargo run --locked -p cgp-concurrency --no-default-features --example map` |
| [Zip](crates/main/cgp-concurrency/examples/zip/main.rs) | Pair hosts and ports and reject unequal lengths when every item needs a partner. | `cargo run --locked -p cgp-concurrency --no-default-features --example zip` |
| [FlatMap](crates/main/cgp-concurrency/examples/flat_map/main.rs) | Read lines from each ready log before EOF, or collect an input-ordered report. | `cargo run --locked -p cgp-concurrency --no-default-features --example flat_map` |
| [Partition](crates/main/cgp-concurrency/examples/partition/main.rs) | Check each source once and move it into one of two ordered groups or report its error position. | `cargo run --locked -p cgp-concurrency --no-default-features --example partition` |
| [Route files](crates/main/cgp-concurrency/examples/route_files.rs) | Resume after rejection, drain queued files after completion or cancel a blocked send and restart at the next file. | `cargo run --locked -p cgp-concurrency --no-default-features --example route_files` |
| [Route release events](crates/main/cgp-concurrency/examples/route_events.rs) | Route Build, Test and Publish by variant and stop when the last reader closes on an open feed. | `cargo run --locked -p cgp-concurrency --no-default-features --example route_events` |
| [Partition articles](crates/main/cgp-concurrency/examples/partition_articles.rs) | Keep revisions of each article together, drain colliding keys in order and resize on the next run. | `cargo run --locked -p cgp-concurrency --no-default-features --example partition_articles` |
| [Publish revisions](crates/main/cgp-concurrency/examples/publish_revisions.rs) | Send drafts to review and partition approved revisions by article while both stages run. | `cargo run --locked -p cgp-concurrency --no-default-features --example publish_revisions` |
| [ForEach](crates/main/cgp-concurrency/examples/for_each/main.rs) | Limit active notifications and report every failed recipient by position. | `cargo run --locked -p cgp-concurrency --no-default-features --example for_each` |
| [Graph validation](crates/main/cgp-concurrency/examples/validate_graph.rs) | Validate dependencies and catch a cycle before starting any handler. | `cargo run --locked -p cgp-concurrency --no-default-features --example validate_graph` |
| [Graph](crates/main/cgp-concurrency/examples/run_graph.rs) | Run dependencies with a configured provider and collect typed outputs. | `cargo run --locked -p cgp-concurrency --no-default-features --example run_graph` |
| [Graph cancellation](crates/main/cgp-concurrency/examples/cancel_graph.rs) | Signal a waiting sibling and recover the first handler error. | `cargo run --locked -p cgp-concurrency --no-default-features --example cancel_graph` |
| [Two-root graph](crates/main/cgp-concurrency/examples/graph_checks.rs) | Start smoke before the policy arrives, scan the same build and publish after both checks pass. | `cargo run --locked -p cgp-concurrency --no-default-features --example graph_checks` |
| [Graph stage](crates/main/cgp-concurrency/examples/graph_stage.rs) | Use the same graph in a handler pipeline and as a nested node. | `cargo run --locked -p cgp-concurrency --no-default-features --example graph_stage` |
| [Parallel graph](crates/main/cgp-concurrency/examples/parallel_graph.rs) | Verify two siblings run simultaneously on distinct worker threads on Tokio and Smol. | `cargo run --locked -p cgp-concurrency --features tokio,smol --example parallel_graph` |
| [Three executor bindings](crates/main/cgp-concurrency/examples/graph_registration.rs) | Run the same nested graph inline, in local tasks and on workers with Tokio and Smol. | `cargo run --locked -p cgp-concurrency --features tokio,smol --example graph_registration` |
| [Hypershell](crates/main/cgp-concurrency/examples/hypershell.rs) | Share a hostname between two inline commands. | `cargo run --locked -p cgp-concurrency --no-default-features --example hypershell` |
| [Container release](crates/main/cgp-concurrency/examples/build/README.md) | Check, sign and publish one image to a local registry. Follow the setup in the guide. | `cargo run --locked -p cgp-concurrency --features smol --example build` |
| [Unblock](crates/main/cgp-concurrency/examples/unblock.rs) | Offload a file read and preserve its I/O error. | `cargo run --locked -p cgp-concurrency --features smol --example unblock -- Cargo.toml` |

## Workspace

| Crate | Provides |
| --- | --- |
| [`cgp-concurrency`](crates/main/cgp-concurrency/README.md#handler-traits) | Handler groups, cancellation, joins, bounded batches and dependency graphs |
| [`cgp-handler-extra`](crates/main/cgp-handler-extra/README.md) | General CGP handler extensions that run in the calling task |
| [`cgp-concurrency-macros`](crates/macros/cgp-concurrency-macros) | Compile Hypershell graph definitions through the facade's `#[graph]` attribute |
| [`cgp-concurrency-runtime`](crates/rtes/cgp-concurrency-runtime/README.md#runtime-consumer-traits) | Runtime selection, spawning, blocking, cancellation, and outcomes |
| [`cgp-concurrency-tokio`](crates/rtes/cgp-concurrency-tokio/README.md) | Local tasks on a `LocalSet`, worker tasks through a `Handle` |
| [`cgp-concurrency-smol`](crates/rtes/cgp-concurrency-smol/README.md) | Local tasks on a `LocalExecutor`, worker tasks on an `Executor` |
| [`cgp-concurrency-tests`](crates/tests/cgp-concurrency-tests/README.md) | Shared conformance tests for both runtimes |

## License

Licensed under the [Apache License 2.0](LICENSE).
