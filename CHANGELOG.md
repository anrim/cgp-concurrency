# Changelog

## Unreleased

- Bind `CollectMap<H>` as an async computer to collect a native stream in
  input order after it closes and all admitted jobs finish. It uses the same
  limit, executor and bounded dispatcher as `Map<H>`.
- The [HTTP report](crates/tests/cgp-concurrency-tests/examples/http_logs/main.rs)
  and [site preview](crates/tests/cgp-concurrency-tests/examples/publish_site/README.md)
  demonstrate bounded processing over a live feed and an ordered finite batch.
- `Map::<Job>::stream(&app, tag, source)` runs the tagged job on items from
  an open source using the same executor and positive limit bindings as a finite
  map. Construction reads the limit once. The stream delivers successes and
  errors as they become ready, refills on the next poll and drains admitted
  jobs after the source closes. A borrowed source stays on the caller when
  jobs run on workers. Spawned task failures arrive as item errors. Dropping
  a pending `next()` lets the caller resume the map. An owning `take(1)`
  retains admitted work through EOF until the adapter drops. Maps composed
  with `PipeHandlers` use independent limits and pass each tagged handler's
  full `Result` to the next stage.
  [Map implementation](crates/main/cgp-concurrency/src/stream.rs)
  [Bounded map benchmarks](crates/tests/cgp-concurrency-tests/benches/README.md#bounded-stream-maps)
- Pass a native stream, `stream::iter(requests)` or `stream::once(request)` to
  `StreamPipeline::stream`. Custom computers prepare their stages at construction.
  Implement `AttachStream<S>` on the prepared output to connect its source on
  first poll. Convert a named source once with `IntoStream::into_stream`.
- `Fold::fold_stream` accepts a native stream. Iterable and `StreamInput` handler
  calls share that loop, including cooperative yields and early errors.
- [`Fold<Step>`](crates/main/cgp-handler-extra/examples/accumulate.rs) now
  accepts `(seed, StreamInput(stream))`. The step sees each item, including
  errors in the stream, and finishes before the next read. Existing
  `(seed, items)` calls still iterate. Import `Fold` and `StreamInput` from
  `cgp_handler_extra`, `cgp_concurrency` or its prelude. No new provider
  binding is required. A non-`Send` tag can select a transferable fold.
  A step holding an `Rc` across an await can run on the calling thread.
  Long stream folds periodically yield before reading the next item, giving
  the executor a chance to run other tasks even when every read and step is ready.
  One tagged report can now fold, validate and save either input through the
  same application binding. [Wired report](crates/tests/cgp-concurrency-tests/examples/stream_fold/main.rs)
  [Fold benchmarks](crates/tests/cgp-concurrency-tests/benches/README.md#stream-folds)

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
Call `filter` or `filter_map` directly, or bind `AsyncComputerComponent`
for tagged calls. For worker execution with `Filter`, check `Keep<P>`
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
  with existing handlers.
- The [facade reorganization](DESIGN.md#inside-the-concurrency-facade)
  preserves existing imports and executor bindings. The crate root and
  prelude now also export `Filter`, `FilterMap` and `Keep`.
  Rust 1.89 and upstream CGP v0.8.0 remain supported.

## v0.8.0 — 2026-12-07

### Graphs on workers

Independent nodes of one graph can now run simultaneously on different Tokio
or Smol worker threads. Define the graph once and choose where its nodes run
through CGP wiring. The same choice applies to joins, default parallel groups
and bounded maps. Sequential stages in a CGP pipe still run in order in the
task that owns the pipe. [Execution contracts](DESIGN.md#design-goals)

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
  [Custom runners](crates/main/cgp-concurrency/README.md#write-a-custom-graph-runner)

### Sharing, nesting and cancellation

- Share a root and nest the same graph across all three providers. Use
  `WithGraphScope` for composition. A moved worker result needs `Send`.
  Sharing it through `Arc` also requires `Sync`.
  [Registration guide](crates/main/cgp-concurrency/README.md#one-graph-with-three-executors)
  · [Parallel graph](crates/main/cgp-concurrency/examples/parallel_graph.rs)
- Submit a graph coordinator or its enclosing pipe as one owned `Fork` job on Tokio or Smol.
  Wire the executor on the child context. For a worker job, check the entire
  graph or pipe with `impl_send_handler!`. The caller can drop the
  submitting context before joining.
  [Worker graph example](crates/main/cgp-concurrency/README.md#fork-a-graph-as-one-owned-job)
- Connect a cancellable group to its graphs with `GraphScope::from_token(token)`
  on the child context. Calling `tasks.cancel()` signals the group immediately.
  Await the join to drain admitted nodes after nested admission stops. Each
  graph preserves any failure it recorded before cancellation. Spare
  output handles can outlive the run without retaining unused values.
  [Cancel a worker graph](crates/main/cgp-concurrency/README.md#cancel-a-worker-graph)
- Keep the same Hypershell alias, command bindings and `limit_from` key across
  all three providers. Use `impl_send_handler!` to check one worker operation
  or group several `(Code, Input)` pairs under the same context and provider.
  Hypershell commands use `UseContext`.
  [Hypershell guide](crates/main/cgp-concurrency/README.md#declare-a-graph-with-hypershell)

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
  The default `Join` waits for every branch. The pipe receives the ordered outputs
  or stops on the first error in declaration order.
  [Container release example](crates/main/cgp-concurrency/examples/build/README.md)
- Let the application [select execution per stage](crates/main/cgp-concurrency/README.md#choose-how-parallel-branches-run)
  with `ParallelHandlers<Jobs, UseContext>`. For branches with different
  dependencies, the [two-root graph](crates/main/cgp-concurrency/examples/graph_checks.rs)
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
  [Run a graph](crates/main/cgp-concurrency/examples/run_graph.rs)
- **Validate before starting work.** Rust checks input types and ownership.
  Before any handler starts, the graph rejects cycles, unknown nodes, references
  to another graph and a zero limit.
  [Validation example](crates/main/cgp-concurrency/examples/validate_graph.rs)
- **Compose and configure graphs.** Use `GraphHandlers<Definition>` in a pipe or
  as a nested node. Select the runner through `HandlerGraphRunnerComponent`.
  Each invocation has its own concurrency limit. A nested graph occupies one
  slot in its parent. [Pipeline example](crates/main/cgp-concurrency/examples/graph_stage.rs)
- **Declare graphs in Hypershell.** Use `#[graph]` with `hypershell! { Graph[...] }`.
  Set `limit = N` or use `limit_from = Provider` to read a positive limit from
  the application once per run. The macro supports renamed Cargo dependencies.
  [Hypershell example](crates/main/cgp-concurrency/examples/hypershell.rs)
- **Handle failure and cancellation.** On the first error, the default runner
  starts no further nodes, waits for active handlers and returns that error.
  Use `run.cancel().await` to request cancellation and wait for cleanup. Graph
  scopes propagate cancellation to nested runs. Dropping the run releases
  graph-owned futures and values. [Cancellation example](crates/main/cgp-concurrency/examples/cancel_graph.rs)

**For users of the development branch.** Replace `Dag<Definition>` with
`GraphHandlers<Definition>`, `#[dag]` with `#[graph]` and `Dag[...]` with
`Graph[...]`. The [migration guide](https://github.com/anrim/cgp-concurrency/blob/v0.6.0/crates/main/cgp-concurrency/README.md#migrating-graph-providers)
lists the corresponding CGP runner and component names.

## v0.5.0 — 2026-11-30

- Draining discarded blocking work reports `Panicked` if dropping the closure unwinds.
  Any reserved slot is released before the outcome is delivered. Ignoring the owner
  returned by `unblock` now warns that dropping it requests cancellation. [Blocking contract](DESIGN.md#blocking-work)
- Drive borrowed, non-`Send` futures with `app.block_on(future)`. Offload owned closures with
  `app.unblock(work)`. On Tokio and Smol, `executor.with_blocking(slots)?` adds a positive
  limit to a worker or local executor. Its `blocking_pool()` handles share that limit on
  queued and running closures. [Blocking operations](crates/main/cgp-concurrency/README.md#offload-a-blocking-closure)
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
  frees a slot for the next item. The caller gets one typed result per input, in input
  order. [Map collections](crates/main/cgp-concurrency/README.md#map-collections)

### Provider changes and migration

- Custom task owners now implement cancellation and abort independently. Migrate a manual
  `TaskHandle<T>` implementation by wiring both components. Owners backed by `TaskControl`
  can implement `AsRef<TaskControl>` and select `UseTaskControl` for both. [Owner wiring](crates/rtes/cgp-concurrency-runtime/README.md#implement-a-native-handle)
- Choose local and worker spawners independently. Use `SpawnOnTokio` or `SpawnOnSmol` for
  native submission, or `SpawnOnRuntime` to forward to the application's runtime adapter.
  [Runtime wiring](crates/rtes/cgp-concurrency-runtime/README.md#forward-spawn-to-the-selected-runtime)

## v0.3.0 — 2026-11-30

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

### Added

- `JoinHandlers` polls a fixed list of CGP handlers in the caller's future. Branches can borrow
  local data and hold non-`Send` values across suspension. The caller receives every result,
  including application errors, in declaration order. The join works with the facade's default
  feature set and can feed its results into another handler. [Facade example](crates/main/cgp-concurrency/README.md#join-typed-handlers)

## v0.1.0 — 2026-11-23

This first release targets CGP v0.8.0 and requires Rust 1.89 or later.
The facade has no default runtime. Enable the `tokio` or `smol` feature, or both.

### Added

- A portable `CanSpawnLocalTask` contract in `cgp-concurrency-runtime`, exposed through the
  facade, with Tokio and Smol local spawners and shared ownership tests.
- Cross-thread spawning through `CanSpawnTask`, with `TokioSpawner` and `SmolSpawner`
  accepting owned `Send` futures and returning transferable task owners.
- Cooperative cancellation, abort, and drain for local and cross-thread tasks. Fallible spawn
  reports prior cancellation as `SpawnError::Cancelled`. Draining an accepted task distinguishes
  completion, cancellation, panic, and executor failure. Application errors retain their type
  inside `TaskOutcome::Completed`.
- Initial facade, Tokio provider, Smol provider, and conformance-test workspace.
- CI gates for formatting, linting, feature isolation, tests, and documentation.
