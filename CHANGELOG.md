# Changelog

[Task records through v0.10](https://github.com/anrim/cgp-concurrency/blob/v0.10.0/TASKS.md) · [Roadmap](docs/ROADMAP.md)

## Unreleased

### Added

[**Run a graph of handlers**](crates/main/cgp-graph/README.md) on one
request or a stream. Each job can start as soon as its inputs and a slot
are available. Here `Inspect` can start while `LoadPolicy` runs.

```rust
type Nodes = Product![Build, LoadPolicy, Inspect, Approve];
type Edges = Product![(Build, Inspect), (Inspect, Approve), (LoadPolicy, Approve)];
type ReleaseGraph = Graph![Nodes, Edges];
type Release = DagHandlers<ReleaseGraph>;
const _: () = Release::check::<App, Publish, Revision, Receipt>();
```

- [Check dependencies](crates/main/cgp-graph/README.md#check-explicit-dependencies)
  without an executor. Edges select producers and input order, even when
  results have the same type. Each result can move once.
- [Select handlers by role](crates/main/cgp-graph/README.md#select-handlers-by-role)
  with `UseContext`. Change a binding without changing the graph.
- Ordinary products default to 16 nodes and 16 edges. Raise either limit
  or [index the nodes](crates/main/cgp-graph/README.md#find-a-node-by-type)
  with `#[cgp_index]` to remove both limits and
  [export generic graphs](crates/main/cgp-graph/README.md#export-a-generic-graph).

Enable [`cgp-graph/execution`](crates/main/cgp-graph/examples/publish.rs)
and bind `HandlerComponent: Release`. Choose an `AsyncExecutorComponent`,
provide `cancel: CancellationToken` and implement `CanRaiseError<Cancelled>`.
Worker jobs need `SendHandler`.

For multiple jobs, set `max_parallelism: NonZeroUsize` per request.
`Map::<Release>::stream` runs up to `map_limit` requests at once. On
cancellation it stops reading. Keep polling to finish admitted requests.
Graphs compose with `PipeHandlers` and `ParallelHandlers`.
The first error or cancellation stops new jobs for that request.
Piped graphs wait for active jobs and report the first cause once
per request, even through a map or filter.
Cancellation skips queued calls and lets running calls finish.
Inline graphs can return borrowed errors.
A generic stage can
[forward results between graphs](crates/main/cgp-graph/README.md#compose-stages)
with an `Item: Clone` bound when the result is cloneable.
If a result-only logger precedes a generic stage, use
`Forwarded<Log>` to carry cancellation through both stages.
Use CGP’s `PipeHandlers` for nested stages. Attach a source directly
with `Feed::compute(&&app, tag, ()).attach(source)`.

[**Run parallel checks on a feed**](crates/main/cgp-concurrency/README.md#run-checks-on-a-feed)
with `ParallelHandlers::stream`. Each item yields one ordered product or
one error. Use `Map<Checks>` to overlap requests and receive ready results first.
Put a group before or after a graph in `PipeHandlers`. After a graph, each
branch receives its whole result, including ordinary errors. Cancellation
stops intake through maps and generic adapters, waits for active branches
and keeps the first observed cause.

**Breaking for custom stream stages.** Bind `StreamLifecycleComponent`
to `Inherit` on ordinary live `Map`, `Map::owned` and `FilterMap` jobs and
parallel branches. A generic
adapter that forwards its prepared input `P` uses `FromStage<P>`.
Graphs propagate cancellation through maps, groups and queues of maps
or filters on both attachment paths.

For a separately attached producer that stops its own intake, start the
next pipe with `PipeHandlers<Product![stream::DrainResults, Next]>`.
A raw source can be interrupted even when it shares the cancellation token.

An inline `Queue` can run a parallel group on either side. Let Rust infer
the attachment path. Callers that specify every type argument to
`Queue::start` need one more trailing `_`.

Before a graph or parallel group,
[declare how a prepared input handles cancellation](crates/main/cgp-graph/README.md#compose-stages).
Bind `StreamCancellationComponent` to `Interruptible` for a source or
to `Propagate` and implement `ForwardStop` for a stage that holds work.
Typed result adapters that pass a group's signal upstream implement
`AttachWithMode`. Standalone maps still work without a token.

### Removed

**Breaking.** Removed dynamic graph registration (`HandlerGraph`, `DefineGraph`
and `GraphHandlers`), node handles, custom runners and the dependency scheduler.
The facade no longer ships `#[graph]` or depends on `cgp-concurrency-macros`.
Existing graph users can stay on v0.13.0. Pipes, parallel handlers, streams
and the `hypershell!` macro remain available.

## v0.13.0 — 2026-12-25

Choose the first matching handler and reuse the same policy on a live
stream. Route each item to one bounded output by predicate, event variant
or key. Existing applications can keep their runtime bindings.

### Reuse borrowed checks and defaults

`cgp_handler_extra::borrowed` adds `Promote`, `PromoteAsync` and `TryPromote`.
Await an existing borrowed check, propagate its error or inspect the result
and choose a producer default. The [gateway example](crates/main/cgp-handler-extra/examples/borrowed.rs)
corrects and retries the same request without cloning it. No executor binding
or changes to existing providers are required.

### Choose the first matching handler

`cgp_handler_extra::MatchHandlers` runs the first matching `Case`.
End the list with one `Wildcard` for inputs that match no case, as in
`MatchHandlers<Product![Case<P, H>, Wildcard<D>]>`. HyperShell can
express the same policy with its existing bracket syntax.
The [rollout example](crates/main/cgp-handler-extra/examples/match_handlers.rs)
skips preview during rollback and keeps the request available for retry on
error. A [boolean policy](crates/tests/cgp-concurrency-tests/examples/eligible.rs)
works unchanged in `Keep` and `BranchHandlers`. No executor binding is needed.

### Route a live feed to bounded named outputs

Use `stream::Route` with `StartRoute` to send each original item to the
output chosen by a borrowed handler. Set `route_capacity` on the application
and poll the owner alongside the readers. The [release events example](crates/main/cgp-concurrency/examples/route_events.rs)
uses `cgp-dispatch` to distinguish variants with the same payload type.
No executor binding is required.

A full output pauses intake. Reading frees a slot for the waiting item.
Closing that receiver returns the item and its destination. If selection
fails, the caller gets the item and its error. The [file example](crates/main/cgp-concurrency/examples/route_files.rs)
resumes the same pinned feed at the next unread file and shows how to
drain accepted files after `Exhausted`.

### Stop intake when the last output closes

When all readers close or drop, an idle `Route` wakes and reports
`RouteOutcome::OutputsClosed` before another read. An item already being
routed still returns with its selection error or refused destination.
The [release events example](crates/main/cgp-concurrency/examples/route_events.rs)
closes each reader in turn while the feed stays open.

### Cancel a route and collect its outcome once

Drop any pending wait and call `owner.as_mut().request_cancel()` to
release a held item and close the senders immediately. Readers keep
accepted items. The [file example](crates/main/cgp-concurrency/examples/route_files.rs)
drains them before collecting `RouteOutcome::Cancelled` and restarting
at the next unread file. The first completed wait returns the outcome.
Later waits return `None`.

### Partition by a stable key

Use `stream::Partition` with `ByKey` and `StableHash` to route equal keys
to the same bounded reader for a run. Provide a `stream::Layout` with a
positive count and a `u64` seed, plus a separate positive `route_capacity`.
The [article example](crates/main/cgp-concurrency/examples/partition_articles.rs)
borrows each key, preserves order when keys collide and changes the
layout on the next run. Extraction errors and invalid custom indices
return the original item. No executor binding or changes to named
routes are required.

### Publish revisions through named and keyed outputs

The [publisher](crates/main/cgp-concurrency/examples/publish_revisions.rs)
routes drafts to review and sends approved revisions to one reader per
article partition. Use `StartRoute` with a terminal `Route` or `Partition`
after a map, filter or queue. Selection stays on the caller with the
existing upstream executor bindings. Lend a pinned output to `Find` to
resume after a match or error. Keep a separate queue owner when you need
to distinguish upstream failure from normal exhaustion.

## v0.12.0 — 2026-12-19

### Connect two stages with a bounded queue

Read results before the feed closes. A full queue pauses the producer.

#### Declare a reusable pipeline

Pair any two `Map`, `Filter` or `FilterMap` stages. The application sets
`queue_capacity` separately from `map_limit` and selects inline, Tokio or Smol execution.

```rust
type Logs = stream::Queue<Map<Decode>, Map<Report>>;
```

Use `Logs::stream` to read results. [`Logs::start`](crates/main/cgp-concurrency/examples/queue.rs)
also lets you cancel or wait for both stages.

#### Work with live feeds

Drain one feed while another stays live with [`stream::connect`](crates/main/cgp-concurrency/examples/drain_feeds.rs).
Use [`stream::connect_with`](crates/main/cgp-concurrency/examples/recover_send.rs)
to recover an unsent item if the consumer exits.

#### Fixes

Filters stop reading after cancellation or producer failure.
Dropping the consumer’s input releases queued items immediately.
If the consumer exits successfully with items still queued, `wait()` reports `ConsumerEndedEarly`.

## v0.11.0 — 2026-12-15

### Run more than one request at once

The [build approval example](https://github.com/anrim/cgp-concurrency/blob/v0.11.0/crates/main/cgp-concurrency/examples/graph_checks.rs)
runs the same dependency graph for multiple requests on the inline executor.
A singleton yields the same approval as a direct call. With `map_limit` set to
two, the caller receives B’s approval while A waits for smoke, then A’s
approval on the same open feed. If A’s scan rejects its build, A finishes
its admitted smoke check and yields its policy error. B can still earn approval.
After dropping a pending read and closing the request sender, the caller can
resume the map and receive both admitted graphs’ outcomes before EOF.
Each graph applies its own node limit to its ready nodes.

[Limit examples](https://github.com/anrim/cgp-concurrency/blob/v0.11.0/DESIGN.md#scope-of-concurrency-limits) · [Singleton latency and allocations](https://github.com/anrim/cgp-concurrency/blob/v0.11.0/crates/tests/cgp-concurrency-tests/benches/README.md#singleton-approval) · [Overlapping graph throughput](https://github.com/anrim/cgp-concurrency/blob/v0.11.0/crates/tests/cgp-concurrency-tests/benches/README.md#overlapping-approvals)

Dropping the owning map releases blocked inline nodes and the values held for
their dependents. For local and worker tasks on Tokio and Smol, drop requests
abort. Keep the executor running to finish cleanup. To cancel cooperatively,
supply a parent token with `GraphScope::from_token`, close the request feed,
and signal the token. Keep reading the map as each cancelled run drains its
admitted nodes. The default runner preserves a previously recorded handler
failure and otherwise reports cancellation.

The same seven request behaviors are verified inline and on Tokio and Smol
local and worker executors. [Mapped graph checks](https://github.com/anrim/cgp-concurrency/blob/v0.11.0/TESTING.md#mapped-graph-requests)

In the inline benchmark, sending one request through a stream used three more
allocations than calling the graph directly. With one response released each
time the reader stalled, raising the request limit from one to two increased
throughput from 537,780 to 554,870 approvals per second.
[Workload and results](https://github.com/anrim/cgp-concurrency/blob/v0.11.0/crates/tests/cgp-concurrency-tests/benches/README.md#mapped-request-graphs)

## v0.10.0 — 2026-12-12

### Stream-native combinators and pipelines

Preparing and polling an identity pipeline takes zero heap allocations for the measured owned stream.

A tagged pipeline can now process one request, a batch of requests, or an open
feed with the same handler. Pass `stream::once(request)`, `stream::iter(requests)`,
or a stream directly. Each item is one request, even when the item is itself a
collection. Named sources convert once and prepared stages attach on the first
poll. [Source and stage example](crates/main/cgp-handler-extra/examples/log_preview.rs)

- Fold and reduce inputs in order. `Find`, `Any`, and `All` can return while the
  feed is open. An early decision or error leaves the tail of a borrowed source
  available to its caller. Long runs of immediately ready items yield before
  the next read. [Wired fold](crates/tests/cgp-concurrency-tests/examples/stream_fold/main.rs) · [Search](crates/main/cgp-handler-extra/examples/search.rs)
- Use `Map`, `Filter`, or `FilterMap` with a concurrency limit on inline, local,
  or worker executors. Call `stream` to receive ready values and errors, or
  `compute_async` to collect results in input order after the source closes and
  admitted work drains. `CollectMap` names the ordered map use case. Long runs
  of skipped items and immediately ready ordered collections yield so the
  caller can cancel. [HTTP report](crates/tests/cgp-concurrency-tests/examples/http_logs/main.rs) · [Live site preview](crates/tests/cgp-concurrency-tests/examples/publish_site/README.md)

On an open feed, a ready match or predicate error can arrive while an earlier check waits. A caller can interrupt a read and resume the stream. Dropping the owner stops intake and requests abort of spawned calls.

The facade prelude now selects stream-input providers. To keep an existing
iterable pipeline, import its providers from the crate root. Ordinary
`Computer`, `AsyncComputer`, and `Handler` nodes still process one request per
invocation. [Stream input and migration](docs/DESIGN.md#stream-inputs)

The three stream changes also migrated the workspace examples. HTTP reports agree on event buckets and malformed rows when fed the same records. The migration caught regressions in ordered collection and optional header handling. [HTTP acceptance](crates/tests/cgp-concurrency-tests/tests/acceptance/http_logs.rs) · [Tagged migration inventory](https://github.com/anrim/cgp-concurrency/blob/v0.10.0/TESTING.md#migration-progress-on-the-integration-candidate)

## v0.9.0 — 2026-12-08

### Combinators

You can now filter a batch, search or summarize its items, and decide which
handler runs next. The [site preview](crates/tests/cgp-concurrency-tests/examples/publish_site/README.md)
combines these operations to select approved revisions, validate titles and
render pages. It processes up to six articles at once and reports pages and
errors in input order.

### Filter finite batches

- [`Filter<P>`](crates/main/cgp-concurrency/examples/filter.rs) borrows each
  item to check it and returns matching items without cloning them.
- [`FilterMap<H>`](crates/main/cgp-concurrency/examples/filter_map.rs) lets
  the handler transform an item or skip it. Only `Ok(None)` is omitted.

Both keep errors in input order. Use the same `AsyncExecutorComponent`
binding and `map_limit` as `Map`, or select a limit per stage. The limit
bounds active calls. The batch collects its results before returning.
Call `filter` or `filter_map` directly, or dispatch by code tag through `AsyncComputerComponent`. For worker execution with `Filter`, check `Keep<P>`
with `impl_send_handler!`.

### Compose handlers in the calling task

The new [`cgp-handler-extra` crate](crates/main/cgp-handler-extra/README.md)
extends upstream CGP. Its handlers forward the code tag and need no executor
binding. Add the crate directly to use these operations.

- `Keep<P>` returns `Ok(Some(item))` for a match and `Ok(None)` otherwise.
  Predicate errors pass through unchanged.
  Use `PromoteRef` to adapt a handler that takes a reference.
- [`Fold` and `Reduce`](crates/main/cgp-handler-extra/examples/accumulate.rs)
  combine items in order. `Fold` starts with a supplied value. `Reduce`
  starts with the first item and returns `Ok(None)` for empty input.
- [`Find`, `Any` and `All`](crates/main/cgp-handler-extra/examples/search.rs)
  stop at the first decisive answer or error. Pass a mutable iterator
  reference to keep the unread items.
- [`BranchHandlers`](crates/main/cgp-handler-extra/examples/branch.rs)
  checks one predicate and moves the input to the selected handler.
  Both branches return the same output type.
- [`Validate`](crates/main/cgp-handler-extra/examples/validate.rs) passes
  accepted inputs through unchanged. Supply a `Computer` and `CanRaiseError`
  to turn rejected inputs into application errors. Predicate errors pass
  through unchanged.

### Examples and compatibility

- The [publishing summary](crates/tests/cgp-concurrency-tests/examples/publish_summary.rs)
  combines `Filter` and `Fold`. Four more examples show how to
  [pair](crates/main/cgp-concurrency/examples/zip/main.rs),
  [expand](crates/main/cgp-concurrency/examples/flat_map/main.rs),
  [partition](crates/main/cgp-concurrency/examples/partition/main.rs) and
  [process](crates/main/cgp-concurrency/examples/for_each/main.rs) items
  with existing handlers. The pairing example rejects unequal lengths before reading either list.
- In the bounded-inbox example, closing the receiver lets the sender recover the unsent item and retain the unread tail. Dropping the pending send releases the undelivered item.
- The [facade reorganization](docs/DESIGN.md#inside-the-concurrency-facade)
  preserves existing imports and executor bindings. The crate root and
  prelude now also export `Filter`, `FilterMap` and `Keep`.
  Rust 1.89 and upstream CGP v0.8.0 remain supported.

The log expansion example removed a temporary vector per log. The partition example reduced peak heap from 8 to 7 MiB at 131,072 inputs. [Measurements](crates/tests/cgp-concurrency-tests/benches/README.md#results-across-combinators)

## v0.8.0 — 2026-12-07

### Graphs on workers

Spawned graph steps report task failures through the application’s error conversion.

Independent nodes of one graph can now run simultaneously on different Tokio
or Smol worker threads. Define the graph once and choose where its nodes run
through CGP wiring. The same choice applies to joins, default parallel groups
and bounded maps. Sequential stages in a CGP pipe still run in order in the
task that owns the pipe. [Execution contracts](docs/DESIGN.md#design-goals)

### Breaking changes

- Bind `AsyncExecutorComponent` on application contexts that use `Join`, default
  `ParallelHandlers`, `Map` or graphs. Choose `InlineExecution` for borrowed
  inputs and futures polled by the caller, `LocalExecution` for owned tasks that
  can hold `Rc`, or `WorkerExecution` for tasks that can move between threads.
- For spawned branches, provide a cloneable context, raise task failures through
  `CanRaiseError<TaskFailure>` and wire `LocalTaskSpawnerComponent` or
  `TaskSpawnerComponent` to the corresponding spawner. Rust checks `Send` on
  each worker operation. A command tag can be non-`Send` when the future and
  transferred values meet the worker bounds.
- Bind `HandlerGraphRunnerComponent` for graph scheduling with any executor.
  The runner controls admission limits and dependency order. Custom runners
  that support all three executors take `ValidatedGraph<'_, Error, App::Executor>`.
  [Custom runners](https://github.com/anrim/cgp-concurrency/blob/v0.8.0/crates/main/cgp-concurrency/README.md#write-a-custom-graph-runner)

### Sharing, nesting and cancellation

- Share a root and nest the same graph across all three providers. Use
  `WithGraphScope` for composition. A moved worker result needs `Send`.
  Sharing it through `Arc` also requires `Sync`.
  [Registration guide](https://github.com/anrim/cgp-concurrency/blob/v0.8.0/crates/main/cgp-concurrency/README.md#one-graph-with-three-executors)
  · [Parallel graph](https://github.com/anrim/cgp-concurrency/blob/v0.8.0/crates/main/cgp-concurrency/examples/parallel_graph.rs)
- Submit a graph coordinator or its enclosing pipe as one owned `Fork` job on Tokio or Smol.
  Wire the executor on the child context. For a worker job, check the entire
  graph or pipe with `impl_send_handler!`. The caller can drop the
  submitting context before joining.
  [Worker graph example](https://github.com/anrim/cgp-concurrency/blob/v0.8.0/crates/main/cgp-concurrency/README.md#fork-a-graph-as-one-owned-job)
- Connect a cancellable group to its graphs with `GraphScope::from_token(token)`
  on the child context. Calling `tasks.cancel()` signals the group immediately.
  Await the join to drain admitted nodes after nested admission stops. Each
  graph preserves any failure it recorded before cancellation. Spare
  output handles can outlive the run without retaining unused values.
  [Cancel a worker graph](https://github.com/anrim/cgp-concurrency/blob/v0.8.0/crates/main/cgp-concurrency/README.md#cancel-a-worker-graph)
- Keep the same Hypershell alias, command bindings and `limit_from` key across
  all three providers. Use `impl_send_handler!` to check one worker operation
  or group several `(Code, Input)` pairs under the same context and provider.
  Hypershell commands use `UseContext`.
  [Hypershell guide](https://github.com/anrim/cgp-concurrency/blob/v0.8.0/crates/main/cgp-concurrency/README.md#declare-a-graph-with-hypershell)

## v0.7.0 — 2026-12-06

### Composable concurrency

Compose a pipe once and let each application choose how its parallel stages run.
Use `ParallelHandlers` for several checks on one input, `Map` for a finite batch
and `Fork` for owned jobs that the caller can await later.

### Breaking changes

- Rename `JoinHandlers<Jobs>` to `Join<Jobs>` in imports and CGP bindings.
  [`Join::join`](crates/main/cgp-concurrency/README.md#join-typed-handlers)
  still takes one input per handler and returns every result in declaration order.
- Replace `BoundedParallel<H, N>` with [`Map<H>`](crates/main/cgp-concurrency/README.md#map-collections).
  Move `N` into the context as `map_limit: NonZeroUsize`. Each invocation
  reads its limit once and retains results in input order. Use
  [`Map<H, Limit>`](crates/main/cgp-concurrency/README.md#choose-a-limit-per-stage)
  to select a different limit per stage.

### Parallel stages and owned jobs

- Run several branches on one input with [`ParallelHandlers<Jobs>`](crates/main/cgp-concurrency/README.md#run-parallel-branches-in-a-pipe).
  The default `Join` waits for every branch. Each extra branch needs one input clone. The pipe receives the ordered outputs
  or stops on the first error in declaration order.
  [Container release example](crates/main/cgp-concurrency/examples/build/README.md)
- Let the application [select execution per stage](crates/main/cgp-concurrency/README.md#choose-how-parallel-branches-run)
  with `ParallelHandlers<Jobs, UseContext>`. For branches with different
  dependencies, the [two-root graph](https://github.com/anrim/cgp-concurrency/blob/v0.7.0/crates/main/cgp-concurrency/examples/graph_checks.rs)
  starts each check as soon as its own inputs are ready.
- Choose jobs at the call site with [`Fork::<Jobs>::fork`](crates/main/cgp-concurrency/README.md#fork-handlers).
  The application selects a spawner and child context per job list. Existing
  parent methods and both built-in spawners' `::on(runtime)` constructors remain available.
- Use [`try_fork`](crates/main/cgp-concurrency/README.md#fallible-submission) for
  fallible admission. On refusal the built-in spawners abort and drain accepted
  children. Use `fork_cancellable` for a fresh token or `fork_cancellable_with`
  to share cancellation across groups.
- Custom parallel providers and fork spawners declare their ordered jobs with
  `ExecutesHandlers<Jobs>`. Rust checks the result type at each position.
  Generic callers can name the fork outcome product with
  [`ForkOutcomes`](crates/main/cgp-concurrency/README.md#handler-traits).

## v0.6.0 — 2026-12-06

### Graph Handlers

Run a typed dependency graph directly or use it as one stage in `PipeHandlers`.
Each node can start as soon as its own prerequisites finish and a slot is free.
Graphs can borrow caller data and run without a Tokio or Smol adapter.

- **Connect handlers.** Build a `HandlerGraph` with `root` and `then`. Move one
  output or an ordered product into the next handler, use `share()` for multiple
  readers, or use `order` to wait without passing a value.
  Request just the outputs you need and receive them in the order you chose. [Run a graph](https://github.com/anrim/cgp-concurrency/blob/v0.6.0/crates/main/cgp-concurrency/examples/run_graph.rs)
- **Validate before starting work.** Rust checks input types and ownership.
  Before any handler starts, the graph rejects cycles, unknown nodes, references
  to another graph and a zero limit.
  [Validation example](https://github.com/anrim/cgp-concurrency/blob/v0.6.0/crates/main/cgp-concurrency/examples/validate_graph.rs)
- **Compose and configure graphs.** Use `GraphHandlers<Definition>` in a pipe or
  as a nested node. Select the runner through `HandlerGraphRunnerComponent`.
  Each invocation has its own concurrency limit. A nested graph occupies one
  slot in its parent. A custom runner that returns success early produces an incomplete-run error. [Pipeline example](https://github.com/anrim/cgp-concurrency/blob/v0.6.0/crates/main/cgp-concurrency/examples/graph_stage.rs)
- **Declare graphs in Hypershell.** Use `#[graph]` with `hypershell! { Graph[...] }`.
  Set `limit = N` or use `limit_from = Provider` to read a positive limit from
  the application once per run. The macro supports renamed Cargo dependencies.
  [Hypershell example](https://github.com/anrim/cgp-concurrency/blob/v0.6.0/crates/main/cgp-concurrency/examples/hypershell.rs)
- **Handle failure and cancellation.** On the first error, the default runner
  starts no further nodes, waits for active handlers and returns that error.
  Use `run.cancel().await` to request cancellation and wait for cleanup. Graph
  scopes propagate cancellation to nested runs. Dropping the run releases
  graph-owned futures and values. [Cancellation example](https://github.com/anrim/cgp-concurrency/blob/v0.6.0/crates/main/cgp-concurrency/examples/cancel_graph.rs)

**For users of the development branch.** Replace `Dag<Definition>` with
`GraphHandlers<Definition>`, `#[dag]` with `#[graph]` and `Dag[...]` with
`Graph[...]`. The [migration guide](https://github.com/anrim/cgp-concurrency/blob/v0.6.0/crates/main/cgp-concurrency/README.md#migrating-graph-providers)
lists the corresponding CGP runner and component names.

## v0.5.0 — 2026-11-30

### Blocking work and runtime adapters

- Draining discarded blocking work reports `Panicked` if dropping the closure unwinds.
  Any reserved slot is released before the outcome is delivered. Ignoring the owner
  returned by `unblock` now warns that dropping it requests cancellation. [Blocking contract](docs/DESIGN.md#blocking-work)
- Drive borrowed, non-`Send` futures with `app.block_on(future)`. Offload owned closures with
  `app.unblock(work)`. On Tokio and Smol, `executor.with_blocking(slots)?` adds a positive
  limit to a worker or local executor. Its `blocking_pool()` handles share that limit on
  queued and running closures. Cancelling a queued operation can prevent it from starting. A completed file read preserves the original I/O error. [Blocking operations](crates/main/cgp-concurrency/README.md#offload-a-blocking-closure)
- Wire either blocking component to the adapter's `BlockingProvider`, or forward individual
  spawn and blocking operations to the selected runtime with `UseRuntime`. `SpawnOnTokio`
  accepts a `Runtime` or `Handle`, so one runtime field can serve worker spawn and both
  blocking operations. [Tokio wiring](crates/rtes/cgp-concurrency-tokio/README.md#wire-a-worker-provider)
- Spawn with `executor.spawn(future)` on either adapter's `Executor` or `LocalExecutor`, or
  use `cgp_concurrency::tokio::spawn` inside Tokio. Call `owner.cancel().await` to signal
  and drain. `TaskOutcome::into_result()` propagates task failure while preserving the
  application's result. [Spawn owned tasks](crates/main/cgp-concurrency/README.md#spawn-owned-tasks)
- Use `JoinHandlers::join`, `BoundedParallel::map`, and `SpawnLocalTasks::on` or
  `SpawnWorkerTasks::on` directly. Fork contexts now drive their executor with `parent.block_on`.
  Example targets are `spawn`, `join`, `fork`, `map`, and `unblock`. [Run the examples](README.md#run-the-examples)

## v0.4.0 — 2026-11-30

This release targets CGP v0.8.0 and requires Rust 1.89 or later.

### Handler operations

- Map one handler over a finite collection with `BoundedParallel<Branch, LIMIT>`. Items can
  borrow local data. The caller’s task drives up to `LIMIT` items at once. A success or error
  frees a slot for the next item. The caller can stop the batch by dropping it. The caller gets one typed result per input, in input
  order. [Map collections](crates/main/cgp-concurrency/README.md#map-collections)

The release also checks the size of an inline join as the number of branches grows.

### Provider changes and migration

- Custom task owners now implement cancellation and abort independently. Migrate a manual
  `TaskHandle<T>` implementation by wiring both components. Owners backed by `TaskControl`
  can implement `AsRef<TaskControl>` and select `UseTaskControl` for both. [Owner wiring](crates/rtes/cgp-concurrency-runtime/README.md#implement-a-native-handle)
- Choose local and worker spawners independently. Use `SpawnOnTokio` or `SpawnOnSmol` for
  native submission, or `SpawnOnRuntime` to forward to the application's runtime adapter.
  [Runtime wiring](crates/rtes/cgp-concurrency-runtime/README.md#forward-spawn-to-the-selected-runtime)

A replacement fork spawner can refuse admission through the same facade call.
The caller gets the refusal only after the accepted children finish cleanup.

## v0.3.0 — 2026-11-30

### Run handlers as separate tasks

This release targets CGP v0.8.0 and requires Rust 1.89 or later.

Run handlers as separate tasks on Tokio or Smol. The caller can do other work, then join the
group to collect one outcome per handler in the original order, even if a handler panics.
[Fork handlers example](crates/main/cgp-concurrency/README.md#fork-handlers)

- Cancel a group and wait for every task to finish. Dropping a pending group requests an
  abort for unfinished tasks. [Group cancellation](crates/main/cgp-concurrency/README.md#cancel-and-drain-a-group)
- If a handler cannot start, `try_spawn` aborts the tasks it already started and waits for
  them to finish before returning the error. [Fallible submission](crates/main/cgp-concurrency/README.md#fallible-submission)
- The 1,000- and 10,000-task benchmarks measured about five fewer allocations per task.
  [Benchmark results](crates/tests/cgp-concurrency-tests/benches/README.md#fork-handlers-baseline)

**For custom providers.** `HandlerTaskSpawner` implementations now declare `type Join`.
Use `impl_send_handler!` to enable a compatible handler on worker threads. Remove any custom
forwarding implementation for `ReturnInput`, which now supports workers directly.
[Worker handlers](crates/main/cgp-concurrency/README.md#worker-handlers)

## v0.2.0 — 2026-11-24

This release targets CGP v0.8.0 and requires Rust 1.89 or later.

### Join handlers inline

- `JoinHandlers` polls a fixed list of CGP handlers in the caller's future. Branches can borrow
  local data and hold non-`Send` values across suspension. The caller receives every result,
  including application errors, in declaration order. The join works with the facade's default
  feature set and can feed its typed results into another handler. [Facade example](crates/main/cgp-concurrency/README.md#join-typed-handlers)

## v0.1.0 — 2026-11-23

This first release targets CGP v0.8.0 and requires Rust 1.89 or later.
The facade has no default runtime. Enable the `tokio` or `smol` feature, or both.

### Spawn and cancel tasks

- A portable `CanSpawnLocalTask` contract in `cgp-concurrency-runtime`, exposed through the
  facade, with Tokio and Smol local spawners and shared ownership tests.
- Cross-thread spawning through `CanSpawnTask`, with `TokioSpawner` and `SmolSpawner`
  accepting owned `Send` futures and returning transferable task owners.
- Cooperative cancellation, abort, and drain for local and cross-thread tasks. Fallible spawn
  reports prior cancellation as `SpawnError::Cancelled`. Draining an accepted task distinguishes
  completion, cancellation, panic, and executor failure. Application errors retain their type
  inside `TaskOutcome::Completed`.
- The initial workspace includes the facade, both runtime providers and shared conformance tests. CI checks the supported builds, formatting, linting, tests and documentation.
