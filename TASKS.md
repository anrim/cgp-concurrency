# Release tasks

Describe each task by its caller-visible outcome. Link the implementation or a runnable
example when checking it off. Keep open questions with the task and settled contracts in
[DESIGN.md](DESIGN.md).

## Release roadmap

Releases v0.1–v0.5 established task ownership and concurrent execution. The next
two releases cover finite workloads. Bounded stages then provide the queues used
by stream routing and worker pools.

| Release | Caller outcome |
| --- | --- |
| [v0.1 Spawn owned tasks](#v010--spawn-owned-tasks) | Spawn, cancel and await tasks on Tokio or Smol. |
| [v0.2 Join handlers](#v020--join-handlers) | Run handlers concurrently in the caller’s task and collect each result. |
| [v0.3 Fork handlers](#v030--fork-handlers) | Spawn a group of owned tasks and join it later. |
| [v0.4 Map collections](#v040--map-collections) | Bound concurrent calls over a finite input and preserve result order. |
| [v0.5 Run blocking work](#v050--run-blocking-work) | Drive a future from synchronous code or offload a blocking operation. |
| **[v0.6 DAG handlers](#v060--dag-handlers) · current** | Run a typed dependency graph as a single CGP handler. |
| [v0.7 Composable concurrency](#v070--composable-concurrency) | Combine pipes, parallel branches, bounded maps and owned forks through a consistent facade. |
| [v0.8 Bounded stages](#v080--connect-handler-stages) | Connect long-running stages with backpressure and shutdown. |
| [v0.9 Stream mapping](#v090--map-streams) | Bound active handlers and buffered results together. |
| [v0.10 Stream merging and routing](#v0100--merge-and-route-streams) | Merge ready inputs fairly and route items to bounded outputs. |
| [v0.11 Worker pools](#v0110--distribute-jobs-across-workers) | Balance jobs by capacity or preserve order by key. |

The [independent backlog](#independent-work-by-package) tracks proposals for other
packages and optional extensions.

## v0.6.0 — DAG handlers

Build a typed dependency graph and use it as one CGP handler. The
[design](DESIGN.md#dependency-graphs) covers typed edges, runner selection and ownership.

- [x] **Validate before execution.** Register distinct nodes without starting work.
  Reject zero capacity, cycles, unknown nodes and foreign references, including requested
  outputs, before invoking the runner. [Validation example](crates/main/cgp-concurrency/examples/validate_graph.rs)
- [x] **Schedule the whole graph.** Run each node once on success, including unrequested
  roots. Refill free slots with ready nodes and return outputs in request order. Support
  local futures that hold `Rc` across an await. [Runner example](crates/main/cgp-concurrency/examples/run_graph.rs)
- [x] **Move outputs with `then`.** Accept one typed handle or a product in edge order.
  Rust rejects incompatible inputs and repeated moves. [Graph builder](crates/main/cgp-concurrency/src/graph.rs)
- [x] **Compose graphs.** `Dag<Definition>` builds a fresh graph per invocation, accepts
  borrowed inputs and forwards results or application errors. A nested DAG occupies one
  outer slot and applies its own inner limit. [Composite example](crates/main/cgp-concurrency/examples/graph_stage.rs)
- [x] **Share outputs.** Run a producer once and pass the same allocation to multiple
  consumers through `share()`. [Shared hostname example](crates/main/cgp-concurrency/examples/run_graph.rs)
- [x] **Drain on failure.** Stop admission, drain active siblings and preserve the first
  observed error. [Graph runner](crates/main/cgp-concurrency/src/graph/runner.rs)
- [x] **Release work on drop.** Drop active futures and retained outputs exactly once.
  Running blocking closures hold their slots until exit.
  [Graph run](crates/main/cgp-concurrency/src/graph.rs) · [Blocking work](DESIGN.md#blocking-work)
- [x] **Cancel and await cleanup.** Close admission and drain before reporting cancellation.
  Preserve an earlier handler error. Parent cancellation reaches nested DAGs through
  roots, edges and pipes. Children can cancel their own descendants independently.
  [Run owner](crates/main/cgp-concurrency/src/graph/runner.rs) · [Graph scope](crates/main/cgp-concurrency/src/graph/scope.rs)
- [x] **Define how graphs compose with CGP.** Trace a typed pipe through graph validation,
  scheduling and cancellation. Document the [package boundaries](DESIGN.md#package-boundaries)
  and distinguish reusable concurrency providers from application policy.
- [x] **Define graphs in Hypershell.** Compile `#[dag(limit = N)]` into the same composite
  handler. Support shared outputs, ordered inputs and repeated commands.
  [Runnable example](crates/main/cgp-concurrency/examples/hypershell.rs) ·
  [Facade tests](crates/tests/cgp-concurrency-tests/tests/acceptance/hypershell.rs) ·
  [Macro publication order](CONTRIBUTING.md#release)
- [x] **Prepare the release archives.** Updated the yanked `pin-project-lite` entry in
  [Cargo.lock](Cargo.lock) to 0.2.19. With v0.6 versions applied in a temporary copy,
  `cargo package --locked --workspace --exclude cgp-concurrency-tests` built and
  verified all five archives.
- [x] **Check generated graphs against reachability.** Check cycle rejection, prerequisite
  order, exactly-once execution and the concurrency limit on graphs of up to 32 nodes.
  [Graph property test](crates/tests/cgp-concurrency-tests/tests/acceptance/graph/properties.rs)
- [x] **Exercise slot refills and shared reads.** Vary completion order and check that
  eligible nodes fill free slots. Move an owned result through a chain and verify that
  each shared input retains its original allocation.
  [Scheduling and ownership tests](crates/tests/cgp-concurrency-tests/tests/acceptance/graph/properties.rs)
- [x] **Pass the DAG fuzzing suite.** Each property passed 10,000 cases with seed `42`
  and no runtime features. In a temporary checkout, Proptest detected and replayed
  failures when the runner exceeded the concurrency limit, forced serial execution
  or discarded a shared output too early. [Run and replay cases](TESTING.md#local-checks-and-ci)
- [x] **Show how to handle graph errors.** Detect a cycle before starting work in
  the [validation example](crates/main/cgp-concurrency/examples/validate_graph.rs).
  After a handler fails, signal a waiting sibling and recover the original error in the
  [cancellation example](crates/main/cgp-concurrency/examples/cancel_graph.rs).

## v0.7.0 — Composable concurrency

Give callers a consistent way to choose a pipe, parallel group, bounded map, owned
fork or graph. Keep existing imports, component bindings and explicit executor calls
usable. Include migration guidance with each API change.

- [ ] **Run parallel branches in a pipe.** Distribute one input, cloning only for extra
  branches. Wait for all branches. Return outputs or the first error in declaration
  order. Support nested pipes and runtime-free callers.
- [ ] **Compose a container release.** Build one minimal image. Overlap smoke and
  integration checks with staging. Sign and publish the agreed digest.
- [ ] **Name finite mapping `BoundedMap`.** Export it through the facade and prelude.
  Keep `BoundedParallel` as a re-export of the same provider, including `::map`.
  Show the positive limit, borrowed inputs and ordered results in the
  [map example](crates/main/cgp-concurrency/examples/map.rs).
- [ ] **Expose `ForkHandlers` through the application.** Rename the existing
  `SpawnHandlers` provider and support `ForkHandlers::<Jobs>::fork(&app, inputs)`. Let one application
  supply the spawner and child context for different job lists. Return the owned group
  immediately. Keep ordered outcomes, explicit code tags and child contexts, and
  `SpawnLocalTasks::on` and `SpawnWorkerTasks::on` on both runtimes. Show local `Rc`
  and worker `SendHandler` usage in the [fork guide](crates/main/cgp-concurrency/README.md#fork-handlers).
- [ ] **Forward fallible and cancellable forks.** Reuse group submission and task owners.
  Abort and drain accepted children on partial refusal. Support fresh and shared tokens,
  awaiting and abort on drop. Use the application entry point in the
  [fork example](crates/main/cgp-concurrency/examples/fork.rs).
- [ ] **Group provider imports under `wiring`.** Expose component markers, providers and
  forwarding helpers together. Preserve root and prelude paths across runtime features.
  Show ordinary composition and explicit wiring in a small runtime-free example. Explain
  which record fields Rust checks and which branches the caller polls.
- [ ] **Apply the [package boundaries](DESIGN.md#package-boundaries).** Keep concurrency
  contracts in the facade. Separate workflow composition, image handlers and tool providers
  in the runnable example. Put build policy and tool details in its guide.

## v0.8.0 — Connect handler stages

- [ ] **Connect two handlers with bounded capacity.** Forward typed values once, in order.
  Suspend the producer when full. Drain accepted items on normal input closure. Keep
  coordination in the facade and follow the [runtime ownership rules](DESIGN.md#dependency-direction-and-ownership)
  for portable channel operations.
- [ ] **Shut down a blocked pipeline.** Wake blocked sends and receives on cancellation,
  downstream closure or stage failure. Terminate every stage and return the originating
  error after cleanup.

## v0.9.0 — Map streams

- [ ] **Map a Rust `Stream` with bounded admission.** Reuse ordinary handlers. Yield
  results in completion order through `StreamExt::next` while input stays open. Count
  active calls and buffered results against one limit. Drain at end of input.
  Decide whether handler errors are items, as in finite maps, or terminate the stream.
- [ ] **Close a running map.** Stop intake and reclaim pending handlers on cancellation
  or drop. Allow callers to await explicit cleanup. Specify whether cancellation delivers
  or discards buffered results.

## v0.10.0 — Merge and route streams

- [ ] **Merge ready inputs fairly.** Poll a fixed set round-robin and preserve order within
  each stream. Wake when any input becomes ready and serve it within one rotation.
  Drain closing inputs and end when none remain, including an initially empty set.
- [ ] **Route items to bounded outputs.** Reuse v0.8 channels. Preserve order at each
  destination. While the selected output is full, hold one item and pause intake. Other
  outputs can drain. Deliver the item once when space opens or report destination closure.

## v0.11.0 — Distribute jobs across workers

Both policies share bounded queues, transfer ownership on enqueue and use the same
shutdown path. Implement capacity-based dispatch first, then add keyed selection.

- [ ] **Submit to an available worker.** Wait when every queue is full. Cancelling before
  enqueue prevents execution. Each accepted job produces exactly one terminal outcome.
- [ ] **Close admission and drain.** Wake waiting submitters. Resolve races at the enqueue
  boundary, reject unaccepted jobs and drain queued and running work.
- [ ] **Preserve order by key.** Assign each key to a stable partition for the pool's
  lifetime. Run its jobs serially in acceptance order. A full partition suspends its
  submitters until capacity returns. Accepted jobs elsewhere continue. Decide whether
  other callers can also enqueue on partitions with space during that wait.

## Independent work by package

These proposals can proceed independently of the release schedule.

**Task API.** Revisit single-task `spawn_cancellable` if callers still repeat token
setup after the fork refactor. Preserve explicit token sharing.

### General handler adapters

Prefer the [upstream CGP packages](DESIGN.md#proposed-upstream-cgp-adapters). Extract
`cgp-handler-extended` only if independent callers need shared adapters before adoption.

- [ ] **Conversions in `cgp-handler`.** Propose `ConvertTo` and `TryConvertTo` using Rust
  conversions. Show how `RaiseResult` lifts fallible computers through `CanRaiseError`.
- [ ] **Gates in `cgp-handler`.** Propose `BranchHandlers`, `RaiseError` and `Validate`.
  Borrow for the predicate and move once into a branch with a common output type.
- [ ] **Routing in `cgp-dispatch`.** Propose `MatchHandlers` over the existing value
  matcher. Dispatch by payload type and preserve the code tag and selected result.

### Build application

If the container example grows, implement these application features in dependency order.

- [ ] **Isolate runs.** Share clients and the blocking pool. Give each invocation its own
  workspace, candidate and temporary keys. Retain artifacts through the last tool call.
- [ ] **Configure services and errors.** Bind build, check, registry and signing capabilities
  to local or in-memory providers. Use CGP error raising and wrapping to preserve the
  operation, digest and cause.
- [ ] **Approve the original image.** Carry its digest through `ReturnInput`. Compare every
  receipt with it in `CheckImage`. Raise mismatches with both digests. Only approval
  produces the input required by signing.
- [ ] **Select Debug or Release.** Validate the source and dispatch `BuildRequest` directly.
  Smoke-test both packaged images through `HasImage`. Debug includes symbols and tools.
  Release uses a stripped binary and minimal runtime.
- [ ] **Support local signing.** Return usable local artifacts when the registry repository
  is omitted. For publication, overlap staging with checks, require the staged receipt,
  verify the published tag and signature, and explain what survives failure.
- [ ] **Negotiate formats for registry builds.** Select the first compatible builder
  preference before building once. Report both sets on mismatch. Local builds use their
  local format.
- [ ] **Map mixed requests.** Use `BoundedMap` and return one outcome per request in order.
  Explain the batch limit and parallelism within each release.

### Workflow orchestration

Consider a separate `cgp-workflow` package when applications
share requirements for run history, retries, progress reporting or checkpoint recovery.

## v0.1.0 — Spawn owned tasks

A caller can own, cancel, and await one task through the same facade on Tokio and Smol.
[Runnable single-task example](crates/main/cgp-concurrency/examples/spawn.rs)

- [x] [Spawn and await local tasks](crates/tests/cgp-concurrency-tests/tests/task_ownership/local_spawn.rs) that hold non-`Send` values across suspension.
- [x] Build [deterministic task ownership fixtures](crates/tests/cgp-concurrency-tests/tests/task_ownership) for Tokio and Smol.
- [x] [Spawn and await worker tasks](crates/main/cgp-concurrency/README.md#spawn-owned-tasks) with `Send` futures and outputs.
- [x] Implement [Tokio](crates/rtes/cgp-concurrency-tokio) and [Smol](crates/rtes/cgp-concurrency-smol) adapters for local and worker tasks.
- [x] Support [admission refusal, cancellation, abort, drain, and failure reporting](crates/main/cgp-concurrency/README.md#cancellation-and-failure).
- [x] [Test cancellation races, panic precedence during cleanup, and reclamation](crates/tests/cgp-concurrency-tests/tests/task_ownership/scenarios.rs) in all four execution modes.
- [x] [Check CGP v0.8.0 compatibility](scripts/check-facade-features.sh) with neither, either, and both runtime features.
- [x] [Verify CGP provider wiring and propagation of admission and application errors](crates/tests/cgp-concurrency-tests/tests/task_ownership/app.rs).

## v0.2.0 — Join handlers

A caller can drive several handlers that borrow local data and collect their typed results in declaration order.
[Runnable typed-join example](crates/main/cgp-concurrency/examples/join.rs)

- [x] [Join handlers in the caller’s task](crates/main/cgp-concurrency/src/join.rs) with borrowed inputs and non-`Send` futures.
- [x] [Test branch wakeups and typed result order](crates/tests/cgp-concurrency-tests/tests/typed_join.rs), including application errors.
- [x] [Bound join storage](crates/main/cgp-concurrency/src/join.rs) to one pending future or completed result per branch.
- [x] [Test three interleaved branches](crates/tests/cgp-concurrency-tests/tests/typed_join/interleaved.rs) with a borrowed result and distinct errors.
- [x] [Compose a join with a reporting handler](crates/main/cgp-concurrency/src/join.rs) using `PipeHandlers`.
- [x] [Check typed joins in CI](.github/workflows/tests.yml) with no runtime, each provider separately, and the full workspace.

## v0.3.0 — Fork handlers

A caller can submit handlers as owned child tasks and account for every child, including after partial admission.

- [x] [Fork handlers](crates/tests/cgp-concurrency-tests/tests/fork_handlers.rs) on local or worker executors and join their outcomes in declaration order.
- [x] [Preserve sibling outcomes when a child panics](crates/tests/cgp-concurrency-tests/tests/fork_handlers.rs).
- [x] [Cancel and drain a handler group](crates/tests/cgp-concurrency-tests/tests/fork_handlers/cancellation.rs).
- [x] [Reclaim children and retained results when a pending cancellation wait is dropped](crates/tests/cgp-concurrency-tests/tests/fork_handlers/cancellation.rs).
- [x] [Return an owned join](crates/tests/cgp-concurrency-tests/tests/fork_handlers/cancellation.rs) that can outlive its parent.
- [x] [Benchmark spawn and join](crates/tests/cgp-concurrency-tests/benches/spawn_join.rs) for one and eight handlers on both runtimes and executor types.
- [x] Document the public API in the [crate guides](README.md#workspace) and provide a [runnable fork/join example](crates/main/cgp-concurrency/examples/fork.rs).
- [x] [Submit handlers with `parent.try_spawn(...)`](crates/main/cgp-concurrency/README.md#fallible-submission) and abort and drain accepted children on refusal.
- [x] [Declare `SendHandler` forwarding](crates/main/cgp-concurrency/src/fork.rs) in one line for custom handlers and [use `ReturnInput` directly on workers](crates/main/cgp-concurrency/examples/fork.rs).
- [x] [Measure and reduce CPU and memory per task](crates/tests/cgp-concurrency-tests/benches/README.md#fork-handlers-baseline) for 1,000 and 10,000 children across spawn, join, cancel-and-drain, and abort-on-drop.

## v0.4.0 — Map collections

The runner sets its two-job limit at build time. [Design decision](DESIGN.md#map-finite-collections-in-the-callers-task)

- [x] **Own a bounded batch in the caller’s task.** Wire `BoundedParallel<RunJob, 2>` through
  the facade to drive a finite iterator with borrowed inputs and non-`Send` handlers. With both
  slots occupied, leave the third item unread. Empty input returns an empty vector without
  starting a handler. A pending singleton wakes and returns one result. Reject zero capacity at
  compile time and release batch resources on drop.
  The [refill loop](crates/main/cgp-concurrency/src/map.rs) adapts CGP `afa7224a` and keeps one result slot per admitted input. The
  zero-limit doctest produced `E0080`.
  The [facade tests](crates/tests/cgp-concurrency-tests/tests/map_collections.rs) and [iterator counters](crates/tests/cgp-concurrency-tests/tests/support/map_collections.rs) cover the hard cap and wakeup. Dropping an unpolled
  map releases its input with zero reads. Dropping a running map releases retained results,
  pending handlers, and unread inputs, even after the caller catches the original handler panic.

- [x] **Identify failed jobs and keep successful reports.** With job one pending, job two’s
  error admits job three and job three’s success admits job four. Return each result in its
  input slot and let a caller recover a borrowed output after an error at limit one.
  The `acceptance` target runs
  [map_collections::refills_after_error_and_success_while_first_item_is_pending](crates/tests/cgp-concurrency-tests/tests/acceptance/map_collections.rs). The
  [`map_collections` target](crates/tests/cgp-concurrency-tests/tests/map_collections.rs) checks all six completion orders against eight success/error
  combinations and edits a returned mutable borrow.
  The [three-log runner](crates/main/cgp-concurrency/examples/map.rs) returned `[Ok(2), Err(InvalidData), Ok(1)]` locally, identifying the
  log to retry while preserving both good counts.

- [x] **Spawn through the application’s selected runtime.** Wire local and worker submission
  independently with `SpawnOnRuntime`. Local callers can hold an `Rc` across suspension, and
  callers can transfer a worker handle to another thread to drain it.
  `cargo cgp check` verified the [portable components](crates/rtes/cgp-concurrency-runtime/src/spawn.rs) and their
  [independent facade delegations](crates/tests/cgp-concurrency-tests/tests/task_ownership/app.rs). Both adapters passed the [local suspension](crates/tests/cgp-concurrency-tests/tests/task_ownership/local_spawn.rs) and
  [worker transfer](crates/tests/cgp-concurrency-tests/tests/task_ownership/scenarios.rs) cases.

- [x] **Replace admission policy without losing accepted work.** Wire native local and worker
  submission through CGP on Tokio and Smol. A replacement provider can refuse a fork through the
  same facade call. Stop admitting children and report refusal only after all accepted children
  drain.
  The [Tokio](crates/rtes/cgp-concurrency-tokio/src/spawn.rs) and [Smol](crates/rtes/cgp-concurrency-smol/src/spawn.rs) providers separate submission from native ownership. The
  [fork admission suite](crates/tests/cgp-concurrency-tests/tests/fork_handlers/admission.rs) exercises refusal and interrupted rollback on both execution modes of
  both runtimes. [Runnable fork example](crates/main/cgp-concurrency/examples/fork.rs)

- [x] **Stop and drain tasks through native owner handles.** Wire cooperative cancellation and
  forced abort independently. A native owner without a `TaskControl` field can finish after a
  request or abort pending work without signalling its token. Drain observes destruction of the
  task.
  The [native owner contract in `task_ownership`](crates/tests/cgp-concurrency-tests/tests/task_ownership/native_control.rs) covers abort with and without a prior request.
  Portable unit tests check [wakeup of both token waiters](crates/rtes/cgp-concurrency-runtime/src/cancellation.rs) and [cleanup order](crates/rtes/cgp-concurrency-runtime/src/outcome.rs). Adapter tests
  cover [Tokio abort](crates/rtes/cgp-concurrency-tokio/src/task.rs) and [Smol shutdown](crates/rtes/cgp-concurrency-smol/src/task.rs) before first poll. [Runnable owner example](crates/main/cgp-concurrency/examples/spawn.rs)

- [x] **Compare lifecycle behavior across supported configurations.** Run portable regressions
  without either runtime and run the same ownership and executor-loss cases on Tokio and Smol.
  Reuse the executor fixtures for both benchmarks so conformance and measurement use the same
  setup.
  The [portable join layout check](crates/main/cgp-concurrency/src/join.rs) stayed within 2.5× the prior future size from four to eight
  and eight to sixteen 1 KiB outputs. The provider suites run the same [owner](crates/tests/cgp-concurrency-tests/tests/task_ownership/scenarios.rs) assertions. On
  [executor shutdown](crates/tests/cgp-concurrency-tests/tests/task_ownership/executor_loss.rs), a pending task reports `RuntimeFailure` and a panicking destructor
  reports its panic.
  With the [shared executor fixtures](crates/tests/cgp-concurrency-tests/src/executors.rs), `spawn_join` and `task_batches` both linked with Tokio
  and Smol, with and without `heap-profile`. The [local gate](TESTING.md#local-checks-and-ci) passed the Rust 1.89 workspace
  check and facade feature checks with neither, either, and both runtimes.

## v0.5.0 — Run blocking work

Synchronous callers use `app.block_on(future)` to drive a future to completion. Async callers
use `app.unblock(move || std::fs::read(path))` to offload blocking work.

- [x] **Expose independent blocking operations.** The facade prelude exports `CanBlockOn`
  for borrowed, possibly non-`Send` futures and `CanUnblock` for an owned `FnOnce() -> T`
  with closure and result both `Send + 'static` (CGP `95fb7af1`). With runtimes off,
  each [facade test](crates/tests/cgp-concurrency-tests/tests/blocking.rs) forwarded one
  component through `UseRuntime`. [Compile-fail doctests](crates/tests/cgp-concurrency-tests/README.md#check-the-unblock-bounds)
  checked all four closure and result bounds. `cargo cgp check` and the feature matrix passed.
  [Offload contract](DESIGN.md#blocking-work) · [Feature checks](scripts/check-facade-features.sh)
- [x] **Drive a future from a synchronous entry point.** Wire `BlockOnComponent` to the
  [selected Tokio runtime or Smol executor](crates/main/cgp-concurrency/README.md#drive-a-future-from-synchronous-code).
  The [facade tests](crates/tests/cgp-concurrency-tests/tests/blocking/native.rs) wired worker spawn,
  `block_on`, and `unblock` to one current-thread Tokio runtime. They returned a borrowed slice
  on Tokio and both Smol executor types, and drove a Tokio `LocalSet` child awaiting offload.
  The [Smol example](crates/main/cgp-concurrency/examples/spawn.rs) drove a worker from
  `main` and observed `Cancelled` on drain.
  Both adapters' [owned local executors](crates/tests/cgp-concurrency-tests/tests/task_ownership/local_spawn.rs)
  drove a task holding an `Rc` across suspension. [Tokio's facade spawn](crates/tests/cgp-concurrency-tests/tests/task_ownership/tokio_provider.rs)
  selected the entered runtime and aborted a queued task on owner drop.
- [x] **Configure bounded offload on Tokio and Smol.** `executor.with_blocking(2)?` gives
  worker and local executors a limit shared with their `blocking_pool()` handles.
  [Admission](crates/rtes/cgp-concurrency-runtime/src/offload.rs) reserves a slot before
  `Handle::spawn_blocking` or `smol::unblock`. In the [two-slot tests](crates/tests/cgp-concurrency-tests/tests/blocking/offload.rs),
  a third job waited while async work progressed, then ran when the first closure exited with its result unread.
  All four [configured executors](crates/tests/cgp-concurrency-tests/tests/acceptance/blocking.rs)
  rejected zero slots. At limit one, a spawned task awaited the second offload and returned 42.
  Both local tasks held an `Rc` across that await. With a [borrowed runtime](crates/tests/cgp-concurrency-tests/tests/blocking/native.rs),
  `block_on` stayed on the caller's thread and `unblock` ran on a worker.
  The [file reader](crates/main/cgp-concurrency/examples/unblock.rs) read 16 bytes and preserved
  `io::ErrorKind::NotFound` for a missing path.
- [x] **Account for cancellation, drop, and panic.** In the `blocking` target,
  [`lifecycle::tokio_blocking_lifecycle` and `lifecycle::smol_blocking_lifecycle`](crates/tests/cgp-concurrency-tests/tests/blocking/lifecycle.rs)
  observed `Cancelled` before admission and after admission with the native worker gated.
  After cancel or abort, a running closure held its slot and returned 42 on a retried drain.
  Dropping its owner also held the slot until exit. Panics in a running closure or a discarded
  capture yielded `Panicked` and freed capacity. An [unread result](crates/rtes/cgp-concurrency-runtime/src/offload.rs)
  was destroyed once whether its owner was dropped before or after publication, even when
  its destructor panicked. Tokio shutdown reported `RuntimeFailure` for clean disposal and `Panicked`
  for a panicking destructor. The [admission tests](crates/rtes/cgp-concurrency-runtime/src/offload.rs)
  cancelled a registered waiter with the slot held and with capacity restored before its next poll.
  All 12 blocking tests passed with both adapters enabled and `BLOCKING_MAX_THREADS=1` in the
  parent process. [Offload contract](DESIGN.md#blocking-work)
