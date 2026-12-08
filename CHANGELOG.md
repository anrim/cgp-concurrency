# Changelog

## Unreleased

- Added a runnable [site publisher](crates/tests/cgp-concurrency-tests/examples/publish_site/README.md).
  It validates the newest approved revision, selects a renderer and records
  pages and errors in order. Nested limits allow up to six article calls
  with `InlineExecution` and no runtime features.
- Added [`Validate<P, MakeError>`](crates/main/cgp-handler-extra/examples/validate.rs)
  to `cgp-handler-extra`. A borrowed predicate accepts the original input or
  rejects it before the next handler runs. Supply a tagged `Computer` to
  consume rejected inputs and implement `CanRaiseError` for its source error.
  Predicate errors pass through unchanged. No executor binding is required.
  The [composition tests](crates/tests/cgp-concurrency-tests/tests/acceptance/composition/validation.rs)
  show how to validate before starting parallel jobs or registering a graph.
- Added [`BranchHandlers<P, Yes, No>`](crates/main/cgp-handler-extra/examples/branch.rs)
  to `cgp-handler-extra`. Supply a borrowed boolean predicate and two handlers
  with a common output. The selected handler takes the original input under
  the same code tag. A predicate error skips both handlers. No executor
  binding is required.
- Added runtime-free [Partition](crates/main/cgp-concurrency/examples/partition/main.rs)
  and [ForEach](crates/main/cgp-concurrency/examples/for_each/main.rs) examples.
  Use `Map` with `InlineExecution` and `map_limit` to group owned items after
  one check each or bound concurrent sends. Both report failures by input
  position after the batch finishes.
- Added runtime-free [Zip](crates/main/cgp-concurrency/examples/zip/main.rs)
  and [FlatMap](crates/main/cgp-concurrency/examples/flat_map/main.rs) examples.
  Both use `Map` with `InlineExecution` and `map_limit`. They show how to
  reject unequal inputs and retain errors when expanding successful batches.
- Added [`Find<P>`, `Any<P>` and `All<P>`](crates/main/cgp-handler-extra/examples/search.rs)
  to `cgp-handler-extra`. Reuse a tagged borrowing predicate in the calling
  task. Searches stop at the first decisive answer or error. Pass a mutable
  iterator reference to keep the unread tail. `Find` moves out the match.
- Added `Fold<H>` and `Reduce<H>` to `cgp-handler-extra`. Both await tagged
  steps in order and stop reading at the first step error. Import the package
  directly and provide a handler for the accumulator and item pair.
  No executor binding is required.
  The [publishing example](crates/tests/cgp-concurrency-tests/examples/publish_summary.rs)
  combines `Filter` and `Fold` to count matches and predicate errors.
- Added [`cgp-handler-extra`](crates/main/cgp-handler-extra/README.md) for
  reusable extensions to upstream CGP handlers. Its `Keep<P>` adapter selects
  one owned item without any executor binding. The concurrency facade now
  depends on this crate and re-exports `Keep` at the root and in its prelude.
- Added [`Filter<P, Limit>`](crates/main/cgp-concurrency/examples/filter.rs)
  to the facade and prelude. Borrow each input for a predicate,
  move matches into the result and retain errors in order. Use the same executor
  and limit options as `Map`, keyed by `Filter` for stage-specific limits.
  Adapt ordinary borrowed handlers with `PromoteRef`. For workers, check the
  owned `Keep<P>` handler with `impl_send_handler!`.
- Added [`FilterMap<H, Limit>`](crates/main/cgp-concurrency/examples/filter_map.rs)
  to the facade and prelude. Keep selected values and all item errors in input
  order. Only `Ok(None)` is skipped. Bind `AsyncExecutorComponent` as for `Map`
  and supply `map_limit` or a selector keyed by the full `FilterMap` stage.
  Call `filter_map` directly or bind `AsyncComputerComponent` for tagged calls.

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
