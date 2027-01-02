# CGP Concurrency

Build Rust pipelines with [Context-Generic Programming (CGP)](https://contextgeneric.dev/).
Run independent handlers together, limit work in flight and read results
before a feed closes.

[Install](#installation) · [Choose an operation](#usage) · [Executors](#choose-how-branches-run) ·
[Compare batch operations](#collection-combinators-at-a-glance) ·
[Run examples](#run-the-examples) · [Project guides](#project-guides)

Use `PipeHandlers` for direct handoff. Add a [bounded queue](crates/main/cgp-concurrency/examples/queue.rs)
when one stage should run ahead of the next. For example, decode log
lines while the reporter handles earlier results.

```rust
type Logs = stream::Queue<Map<Decode>, Map<Report>>;
let logs = Logs::start(&app, PhantomData::<Log>, lines);
```

Set `queue_capacity` independently of the per-stage `map_limit`. Pin `logs`
to read, wait for both stages or cancel. [Compare pipes and queues](docs/DESIGN.md#stream-queue)

## Project guides

| Find | Guide |
| --- | --- |
| Caller scenarios and expected behavior | [Scope](docs/REQUIREMENTS.md#intended-use) · [Requirements](docs/REQUIREMENTS.md#user-needs) |
| Design, code and tests for a requirement | [Traceability](docs/TRACEABILITY.md) |
| Composition, ownership and limits | [Design](docs/DESIGN.md) |
| Workflows and local checks | [Testing](docs/TESTING.md#caller-coverage) |
| Planned work and shipped changes | [Roadmap](docs/ROADMAP.md) · [Changelog](CHANGELOG.md) |
| Proposals, reviews and releases | [Contributing](docs/CONTRIBUTING.md) |

## Which crate should I use?

| Goal | Crate |
| --- | --- |
| Chain handlers in the calling task | Upstream `cgp-handler` provides `ComposeHandlers`, `PipeHandlers` and `Promote`. |
| Route, validate, fold or search without an executor | [`cgp-handler-extra`](crates/main/cgp-handler-extra/README.md) |
| Run branches, bound streams or own tasks | [`cgp-concurrency`](crates/main/cgp-concurrency/README.md) |
| Start each handler when its inputs are ready | [`cgp-graph`](crates/main/cgp-graph/README.md) |

For example, `Keep<P>` tests one borrowed item and returns the original
on a match. The facade re-exports `Keep` and uses it in `Filter<P>` to
deliver matches and errors as they become ready.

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

To [run a graph of handlers](crates/main/cgp-graph/README.md), add
`cgp-graph`. Omit `--features execution` to check dependencies without an executor.

```sh
cargo add --path ../cgp-concurrency/crates/main/cgp-graph --features execution
```

## Choose how branches run

Bind `AsyncExecutorComponent` on your application. Joins, maps, filters,
queued stages and default parallel groups use that binding. Choose it based on
what each branch needs to carry.

| Provider | When to use it | Spawner binding with Tokio or Smol |
| --- | --- | --- |
| `InlineExecution` | Poll branches in the calling task. They can borrow a local `&str` or share an `Rc`. | None |
| `LocalExecution` | Spawn each branch on the local executor’s thread. Tasks stay there across awaits and can keep an owned `Rc<String>`. | `LocalTaskSpawnerComponent: UseRuntime` |
| `WorkerExecution` | Spawn tasks that can move between threads. Send an owned `String` or share an `Arc<String>`. | `TaskSpawnerComponent: UseRuntime` |

Spawned tasks own `'static` data. Workers also require `Send` futures and
transferred values, plus `Send + Sync` on the shared context. Inline
branches inherit the enclosing task’s bounds.

`UseRuntime` forwards to the `HasRuntime` binding. Both adapters provide
`LocalExecutor` for local tasks and `Executor` for workers. Parallelism
requires multiple runtime threads and independent work ready to run.
[Wire each mode and check `Send`](crates/main/cgp-concurrency/README.md#choose-how-branches-run)

A join or map owns its branches. Dropping it requests abort of unfinished
tasks. You can also [fork the pipe](crates/main/cgp-concurrency/README.md#run-a-whole-pipeline-as-one-task)
as one job. Its child context [chooses where branches run](docs/DESIGN.md#design-goals).

## Usage

[Operation guide](crates/main/cgp-concurrency/README.md#choose-a-concurrency-operation) ·
[Handler traits](crates/main/cgp-concurrency/README.md#handler-traits)

| To | Use |
| --- | --- |
| Drive a borrowed future from synchronous code | `executor.block_on(future)` · [Block on a future](crates/main/cgp-concurrency/README.md#drive-a-future-from-synchronous-code) |
| Run a blocking closure within a shared limit | `app.unblock(work)` · [Offload a closure](crates/main/cgp-concurrency/README.md#offload-a-blocking-closure) · [Application wiring](crates/tests/cgp-concurrency-tests/tests/blocking/native.rs) |
| Start one owned task | `executor.spawn(future)` · [Spawn owned tasks](crates/main/cgp-concurrency/README.md#spawn-owned-tasks) |
| Choose one handler for an input | [`BranchHandlers<P, Yes, No>`](#choose-one-branch) from `cgp-handler-extra` |
| Reject an input before the next stage | [`Validate<P, MakeError>`](crates/main/cgp-handler-extra/README.md#validate-before-starting-work) from `cgp-handler-extra` |
| Run several checks on one input | `ParallelHandlers` · [Parallel branches](crates/main/cgp-concurrency/README.md#run-parallel-branches-in-a-pipe) |
| Run the checks for each stream item | [`Checks::stream`](crates/main/cgp-concurrency/README.md#run-checks-on-a-feed) for one request at a time or `Map::<Checks>::stream` to overlap requests |
| Start jobs as dependencies arrive | [`DagHandlers`](crates/main/cgp-graph/README.md#run-one-request-or-a-stream) with `execution` |
| Give different handlers one input each | `Join::join` · [Join typed handlers](crates/main/cgp-concurrency/README.md#join-typed-handlers) |
| Keep matching inputs and predicate errors | `Filter::stream` · [Compare batch operations](crates/main/cgp-concurrency/README.md#choose-a-batch-operation) |
| Keep selected values and every error | `FilterMap::stream` · [Select results](crates/main/cgp-concurrency/README.md#select-results-with-filtermap) |
| Run one handler per stream item | `Map::stream` for ready results or `CollectMap::compute_async` for an ordered report · [Run a batch of jobs](#run-a-batch-of-jobs) |
| Stop at the first match, rejection or predicate error | [`Find<P>`, `Any<P>` and `All<P>`](crates/main/cgp-handler-extra/README.md#search-in-order) from `cgp-handler-extra` |
| Accumulate in input order | [`Fold<H>` and `Reduce<H>`](crates/main/cgp-handler-extra/README.md) from `cgp-handler-extra` |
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
check before a parallel group with inline, local and worker execution.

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

Run from the workspace root.

[Graphs and handlers](#graphs-and-handlers) · [Reports](#reports) ·
[Tasks and execution](#tasks-and-execution) · [Queues](#queues) ·
[Collections and routes](#collections-and-routes)

### Graphs and handlers

| Example | What it shows | Command |
| --- | --- | --- |
| [Run a DAG](crates/main/cgp-graph/examples/publish.rs) | Inspect an image while policy loads, then approve both results. | `cargo run --locked -p cgp-graph --features execution --example publish` |
| [Check revisions](crates/main/cgp-graph/examples/revisions.rs) | Resume an interrupted graph read. | `cargo run --locked -p cgp-graph --features execution --example revisions` |
| [Choose a branch](crates/main/cgp-handler-extra/examples/branch.rs) | Send a document to publication or review. | `cargo run --locked -p cgp-handler-extra --example branch` |
| [Validate an article](crates/main/cgp-handler-extra/examples/validate.rs) | Retry a rejected article with a larger limit. | `cargo run --locked -p cgp-handler-extra --example validate` |
| [Ordered search](crates/main/cgp-handler-extra/examples/search.rs) | Reuse a predicate and resume after a match. | `cargo run --locked -p cgp-handler-extra --example search` |
| [Fold and Reduce](crates/main/cgp-handler-extra/examples/accumulate.rs) | Start with a seed or the first amount. | `cargo run --locked -p cgp-handler-extra --example accumulate` |

### Reports

| Example | What it shows | Command |
| --- | --- | --- |
| [HTTP logs](crates/tests/cgp-concurrency-tests/examples/http_logs/main.rs) | Resume a failed read and compare three reports. | `cargo run --locked -p cgp-concurrency-tests --example http_logs` |
| [Log preview](crates/main/cgp-handler-extra/examples/log_preview.rs) | Pause and resume an open warning feed. | `cargo run --locked -p cgp-handler-extra --example log_preview` |
| [Stream fold](crates/tests/cgp-concurrency-tests/examples/stream_fold/main.rs) | Validate and save a latency report. | `cargo run --locked -p cgp-concurrency-tests --example stream_fold` |
| [Publish summary](crates/tests/cgp-concurrency-tests/examples/publish_summary.rs) | Count matches and errors under one tag. | `cargo run --locked -p cgp-concurrency-tests --no-default-features --example publish_summary` |
| [Preview a site](crates/tests/cgp-concurrency-tests/examples/publish_site/README.md) | Bound concurrent sections and articles. | `cargo run --locked -p cgp-concurrency-tests --no-default-features --example publish_site` |

### Tasks and execution

| Example | What it shows | Command |
| --- | --- | --- |
| [Nested map limits](crates/main/cgp-concurrency/examples/map_limits.rs) | Run two batches with three readers each. | `cargo run --locked -p cgp-concurrency --no-default-features --example map_limits` |
| [Provider selection](crates/main/cgp-concurrency/examples/provider_selection.rs) | Select checks directly or by binding. | `cargo run --locked -p cgp-concurrency --no-default-features --example provider_selection` |
| [Parallel execution](crates/main/cgp-concurrency/examples/parallel.rs) | Count groups on one of two contexts. | `cargo run --locked -p cgp-concurrency --no-default-features --example parallel` |
| [Spawn](crates/main/cgp-concurrency/examples/spawn.rs) | Cancel and drain a worker. | `cargo run --locked -p cgp-concurrency --features smol --example spawn` |
| [Join](crates/main/cgp-concurrency/examples/join.rs) | Borrow a title and count words. | `cargo run --locked -p cgp-concurrency --example join` |
| [Fork a pipeline](crates/main/cgp-concurrency/examples/fork_pipeline.rs) | Compare inline, local and worker placement. | `cargo run --locked -p cgp-concurrency --features tokio,smol --example fork_pipeline` |
| [Fork](crates/main/cgp-concurrency/examples/fork.rs) | Stop two groups with one token and reject late work. | `cargo run --locked -p cgp-concurrency --features smol --example fork` |
| [Unblock](crates/main/cgp-concurrency/examples/unblock.rs) | Offload a file read and preserve its I/O error. | `cargo run --locked -p cgp-concurrency --features smol --example unblock -- Cargo.toml` |
| [Container release](crates/main/cgp-concurrency/examples/build/README.md) | Check, sign and publish locally. Read the setup first. | `cargo run --locked -p cgp-concurrency --features smol --example build` |

### Queues

| Example | What it shows | Command |
| --- | --- | --- |
| [Queue between maps](crates/main/cgp-concurrency/examples/queue.rs) | Queue decoded HTTP records before reporting. | `cargo run --locked -p cgp-concurrency --no-default-features --example queue` |
| [Inline connection](crates/main/cgp-concurrency/examples/connect_inline.rs) | Borrow two stages with a one-slot queue. | `cargo run --locked -p cgp-concurrency --no-default-features --example connect_inline` |
| [Two live feeds](crates/main/cgp-concurrency/examples/drain_feeds.rs) | Drain one feed while the other stays open. | `cargo run --locked -p cgp-concurrency --no-default-features --example drain_feeds` |
| [Owned stages](crates/main/cgp-concurrency/examples/connect_owned.rs) | Advance both stages before the first read. | `cargo run --locked -p cgp-concurrency --features smol --example connect_owned` |
| [Connected map](crates/main/cgp-concurrency/examples/connect_map.rs) | Read an error and a success past a stalled call. | `cargo run --locked -p cgp-concurrency --features smol --example connect_map` |
| [Recover a send](crates/main/cgp-concurrency/examples/recover_send.rs) | Recover an unsent record and resume the feed. | `cargo run --locked -p cgp-concurrency --no-default-features --example recover_send` |
| [Producer failure](crates/main/cgp-concurrency/examples/producer_failure.rs) | Keep delivered data and collect the source error once. | `cargo run --locked -p cgp-concurrency --no-default-features --example producer_failure` |
| [Cancel a connection](crates/main/cgp-concurrency/examples/cancel_connection.rs) | Cancel with unread output and resume the wait. | `cargo run --locked -p cgp-concurrency --no-default-features --example cancel_connection` |

### Collections and routes

| Example | What it shows | Command |
| --- | --- | --- |
| [Map](crates/main/cgp-concurrency/examples/map.rs) | Compare ready delivery and ordered collection. | `cargo run --locked -p cgp-concurrency --no-default-features --example map` |
| [Filter](crates/main/cgp-concurrency/examples/filter.rs) | Borrow for the check and move matches. | `cargo run --locked -p cgp-concurrency --no-default-features --example filter` |
| [FilterMap](crates/main/cgp-concurrency/examples/filter_map.rs) | Parse ports, skip comments and keep errors. | `cargo run --locked -p cgp-concurrency --no-default-features --example filter_map` |
| [Zip](crates/main/cgp-concurrency/examples/zip/main.rs) | Pair hosts and ports and reject unequal lengths. | `cargo run --locked -p cgp-concurrency --no-default-features --example zip` |
| [FlatMap](crates/main/cgp-concurrency/examples/flat_map/main.rs) | Read lines before EOF or collect in order. | `cargo run --locked -p cgp-concurrency --no-default-features --example flat_map` |
| [Partition](crates/main/cgp-concurrency/examples/partition/main.rs) | Group inputs in order and retain error positions. | `cargo run --locked -p cgp-concurrency --no-default-features --example partition` |
| [Route files](crates/main/cgp-concurrency/examples/route_files.rs) | Recover rejected files or cancel a blocked send. | `cargo run --locked -p cgp-concurrency --no-default-features --example route_files` |
| [Route release events](crates/main/cgp-concurrency/examples/route_events.rs) | Route by variant until all readers close. | `cargo run --locked -p cgp-concurrency --no-default-features --example route_events` |
| [Partition articles](crates/main/cgp-concurrency/examples/partition_articles.rs) | Keep article revisions together across collisions. | `cargo run --locked -p cgp-concurrency --no-default-features --example partition_articles` |
| [Publish revisions](crates/main/cgp-concurrency/examples/publish_revisions.rs) | Route drafts and partition approved revisions. | `cargo run --locked -p cgp-concurrency --no-default-features --example publish_revisions` |
| [ForEach](crates/main/cgp-concurrency/examples/for_each/main.rs) | Report failed deliveries by position. | `cargo run --locked -p cgp-concurrency --no-default-features --example for_each` |

## Workspace

See [the main crates](#which-crate-should-i-use) above. These packages provide runtime support and shared tests.

| Package | Responsibility |
| --- | --- |
| [`cgp-concurrency-runtime`](crates/rtes/cgp-concurrency-runtime/README.md#runtime-consumer-traits) | Portable task ownership, spawning, blocking and cancellation |
| [`cgp-concurrency-tokio`](crates/rtes/cgp-concurrency-tokio/README.md) | Local tasks on a `LocalSet` and worker tasks through a `Handle` |
| [`cgp-concurrency-smol`](crates/rtes/cgp-concurrency-smol/README.md) | Local tasks on a `LocalExecutor` and worker tasks on an `Executor` |
| [`cgp-concurrency-tests`](crates/tests/cgp-concurrency-tests/README.md) | Shared runtime checks and caller workflows |

## License

Licensed under the [Apache License 2.0](LICENSE).
