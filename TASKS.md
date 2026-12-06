# Release tasks

Describe each task by its caller-visible outcome. Link the implementation or a runnable
example when checking it off. Keep open questions with the task and settled contracts in
[DESIGN.md](DESIGN.md).

## Release roadmap

Graph Handlers lets a dependency graph act as one stage in a pipe. Composable
concurrency adds parallel stages, per-stage batch limits and a choice of owned
jobs at the call site.

| Release | Caller outcome |
| --- | --- |
| [v0.1 Spawn owned tasks](#v010--spawn-owned-tasks) | Spawn, cancel and await tasks on Tokio or Smol. |
| [v0.2 Join handlers](#v020--join-handlers) | Run handlers concurrently in the caller’s task and collect each result. |
| [v0.3 Fork handlers](#v030--fork-handlers) | Spawn a group of owned tasks and join it later. |
| [v0.4 Map collections](#v040--map-collections) | Bound concurrent calls over a finite input and preserve result order. |
| [v0.5 Run blocking work](#v050--run-blocking-work) | Drive a future from synchronous code or offload a blocking operation. |
| [v0.6 Graph Handlers](#v060--graph-handlers) | Run a typed graph directly or compose it as `GraphHandlers`. |
| **[v0.7 Composable concurrency](#v070--composable-concurrency) · current** | Compose parallel branches, map a stage over a batch and fork owned jobs. |
| [v0.8 Input combinators](#v080--input-combinators) | Transform, select, combine and search finite inputs with ordinary handlers. |
| [v0.9 Bounded stages](#v090--connect-handler-stages) | Connect long-running stages with backpressure and shutdown. |
| [v0.10 Stream mapping](#v0100--map-streams) | Bound active handlers and buffered results together. |
| [v0.11 Stream merging and routing](#v0110--merge-and-route-streams) | Merge ready inputs fairly and route items to bounded outputs. |
| [v0.12 Worker pools](#v0120--distribute-jobs-across-workers) | Balance jobs by capacity or preserve order by key. |

The [independent backlog](#independent-work-by-package) tracks other package
proposals and optional extensions.

## v0.6.0 — Graph Handlers

Build a `HandlerGraph` for one run. Use `GraphHandlers<Definition>` to reuse the
graph as a handler in a pipe or another graph.

### Graph execution

- [x] **Connect typed handlers.** Register inputs with `root`. Pass one output
  or an ordered product to `then`. Use `order` for a prerequisite without
  moving a value. Use `share()` when several consumers need the same output.
  [Edges and ownership](DESIGN.md#edges-and-ownership)
  · [Graph builder](crates/main/cgp-concurrency/src/graph.rs)
- [x] **Validate before starting work.** Registration starts no handlers. Reject
  zero limits, cycles, unknown nodes and references to another graph before
  invoking the runner. [Validation example](crates/main/cgp-concurrency/examples/validate_graph.rs)
- [x] **Run ready nodes up to the limit.** The default runner refills free slots
  across the whole graph, including independent roots. On success every node
  runs once and requested outputs follow caller order.
  [Run a graph](crates/main/cgp-concurrency/examples/run_graph.rs)
- [x] **Drain on error or cancellation.** The default runner stops admitting nodes,
  drains active handlers and preserves the first error. Use `run.cancel().await`
  to request cancellation and wait for cleanup. A graph scope propagates the
  request to nested runs. Dropping the run releases graph-owned futures and values.
  [Cancellation example](crates/main/cgp-concurrency/examples/cancel_graph.rs)
  · [Run ownership](DESIGN.md#failure-cancellation-and-drop)

### Graph composition

The facade owns graph execution and CGP wiring. The macro crate translates
Hypershell declarations into the same builder calls.
[Changes and verification](https://github.com/anrim/cgp-concurrency/pull/13)

- [x] **Compose Rust and Hypershell graphs with `GraphHandlers`.** Implement
  `DefineGraph` in Rust or use `#[graph]` with `hypershell! { Graph[...] }`.
  Each call builds a fresh graph. Bind `HandlerGraphRunnerComponent` once to
  select the runner for direct and composed calls.
  [Pipe and nested graph](crates/main/cgp-concurrency/examples/graph_stage.rs)
  · [API migration](crates/main/cgp-concurrency/README.md#migrating-graph-providers)
- [x] **Use a Cargo alias with `#[graph]`.** The macro resolves the facade
  through the caller’s manifest, including names that need a raw identifier.
  [Macro implementation](crates/macros/cgp-concurrency-macros/src/lib.rs)
  · [Caller using `r#async`](scripts/check-facade-features.sh)
- [x] **Set concurrency per graph invocation.** Use `#[graph(limit = N)]` for a
  `usize` expression or `#[graph(limit_from = Provider)]` for a CGP `FieldGetter`
  keyed by the graph type. The provider supplies a `NonZeroUsize`. Both forms
  read the limit once per call. Nested graphs have their own limits.
  [Application field](crates/main/cgp-concurrency/examples/hypershell.rs)
  · [Limit selection](DESIGN.md#hypershell-graph-definitions)

## v0.7.0 — Composable concurrency

Compose a workflow once and let the application choose how to run it. Keep
borrowing, result order and task ownership visible. Use `Join` to poll jobs in
the caller or `Fork` to submit owned jobs. The `Map` input combinator applies
one handler to a finite batch under a limit supplied by the application.
[Provider contracts](DESIGN.md#provider-contracts)
· [Migration guide](crates/main/cgp-concurrency/README.md#migrating-providers)

### Compose pipes, parallel branches and graphs

- [x] **Run several checks on one input.** Rename `JoinHandlers` to `Join` and
  use it to drive `ParallelHandlers` in a pipe. Wait for every branch. Pass
  ordered successes to the next stage or stop on the first declared error.
  [Container release](crates/main/cgp-concurrency/examples/build/README.md)
- [x] **Select parallel execution by stage.** Run the same borrowed pipe on
  two applications. Keep the default join and forward the original code tag.
  Check the ordered jobs and result types for explicit and context bindings.
  A custom provider may run B first and still report A's error first.
  [Two contexts, one pipe](crates/main/cgp-concurrency/examples/parallel.rs)
  · [Job list checks](crates/main/cgp-concurrency/src/parallel.rs)
  · [Result type check](crates/main/cgp-concurrency/src/lib.rs)
  · [Ordering tests](crates/tests/cgp-concurrency-tests/tests/parallel.rs)
- [x] **Start graph checks as their inputs become ready.** Nest a parallel
  group in `GraphHandlers` and use the graph in a pipe. Smoke starts before
  the policy arrives, the scan uses the same build and approval waits for both.
  [Two-root graph](crates/main/cgp-concurrency/examples/graph_checks.rs)
  · [When to use a graph](DESIGN.md#when-a-graph-adds-something)

### Apply handlers to finite inputs

- [x] **Limit each map stage independently.** Replace `BoundedParallel<H, N>`
  with `Map<H, Limit>`. Read a positive limit once per invocation. Refill slots
  after success or error and retain every result in input order. Verify that
  nested calls each enforce their own limit.
  [Provider selection](crates/main/cgp-concurrency/examples/provider_selection.rs)
  · [Nested limits](crates/main/cgp-concurrency/examples/map_limits.rs)
  · [Admission tests](crates/tests/cgp-concurrency-tests/tests/acceptance/map_collections.rs)
- [ ] **Reuse a predicate pipe with borrowed and owned inputs.** Borrow each
  item across an await, move matches and retain errors. Run the same pipe with
  owned inputs on Tokio and Smol workers. Keep the prototype private until
  [v0.8 input combinators](#v080--input-combinators).

### Submit and manage owned jobs

- [ ] **Choose jobs at the fork call site.** Let the application select a
  spawner and child context per job list. Reuse `ExecutesHandlers<Jobs>` to
  reject mismatched built-in spawners.
  Await the group after the parent goes out of scope and collect each outcome
  in declaration order.
- [ ] **Clean up refused forks and cancel running groups.** On refusal, stop
  submitting, abort accepted children and drain them before returning the
  admission error. For running groups, support fresh or shared cancellation
  tokens and let each owner drain independently.

## v0.8.0 — Input combinators

- [ ] **Select transformed results.** Build `FilterMap` on finite mapping.
  Skip absent values and preserve errors and selected results in input order.
- [ ] **Keep matching inputs.** Use borrowed predicates in `Filter` and move
  matching values downstream without cloning.
- [ ] **Evaluate further finite operations.** Separate ordered decisions from
  independent work. Keep generic sequential adapters with CGP where possible.

## v0.9.0 — Connect handler stages

Choose capacity per connection independently of map admission limits. Test
backpressure with a full queue and a failed consumer. Decide which outcome wins
when cancellation races failure.

Keep stage coordination in the facade. Follow the [runtime ownership rules](DESIGN.md#dependency-direction-and-ownership)
for any portable channel operations. Exercise blocking and wakeups with controlled stages.

- [ ] **Connect two handlers with bounded capacity.** Forward typed values once, in order.
  With capacity one, hold the consumer, observe a pending send, then free the slot and
  verify progress. On normal input closure, drain accepted items and finish both stages.
- [ ] **Stop on downstream closure or stage failure.** Close the consumer while a send
  waits. Fail each stage in turn while its peer waits. Wake the peer, finish cleanup
  and preserve the originating error even if closing the channel also reports an error.
- [ ] **Cancel a blocked pipeline.** Exercise cancellation with a full channel and with
  an empty one. Wake blocked sends and receives and let the caller await termination
  of every stage. Specify the outcome when cancellation races a stage error.

## v0.10.0 — Map streams

Keep finite maps stable. Reuse private admission logic where it accounts for
buffered output as well as active work. Keep completion-order delivery explicit
when documenting the stream provider.

- [ ] **Map a Rust `Stream` with bounded admission.** Run ordinary handlers. Complete
  the second call first and yield it through `StreamExt::next` while input stays open.
  Pause the consumer and verify that active calls plus buffered results stay within
  one limit. Drain at end of input. Decide and test whether a handler error is an item,
  as in finite maps, or ends the stream.
- [ ] **Cancel or drop a running map.** With a pending call and a buffered result,
  verify that both paths stop intake and reclaim pending handlers. Let callers await
  explicit cleanup. Specify whether cancellation delivers or discards buffered results.

## v0.11.0 — Merge and route streams

- [ ] **Merge ready inputs fairly.** Poll a fixed set round-robin and preserve order
  within each stream. Wake on any ready input. Test a newly ready input alongside an
  always-ready one and serve it within one rotation. Drain closing inputs and end
  when none remain, including an initially empty set.
- [ ] **Route items to bounded outputs.** Reuse the [bounded channels](#v090--connect-handler-stages).
  Fill one destination and verify that the router holds one item and pauses intake while other outputs
  drain. Free a slot and verify ordered delivery exactly once. Repeat with destination
  closure and report the failure to the caller.

## v0.12.0 — Distribute jobs across workers

Both policies share bounded queues, transfer ownership on enqueue and use the same
shutdown path. Implement capacity-based dispatch first, then add keyed selection.

- [ ] **Submit to an available worker.** Fill one queue and submit to another. Wait when
  all queues are full and resume when a slot opens. Cancel a waiting submission and
  verify it never runs. Each accepted job produces exactly one terminal outcome.
- [ ] **Close admission and drain.** Close while one job runs, another waits in a queue
  and a submitter waits for capacity. Wake waiting submitters. Test both sides of the
  enqueue race. Reject unaccepted jobs and drain queued and running work.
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
`cgp-handler-extra` only if independent callers need shared adapters before adoption.

- [ ] **Convert a pipeline value in `cgp-handler`.** Propose `ConvertTo` and `TryConvertTo`
  using Rust conversions. Show a successful conversion and a failed one lifted by
  `RaiseResult` through `CanRaiseError`.
- [ ] **Choose a branch in `cgp-handler`.** Propose `BranchHandlers`. Borrow the input
  for the predicate and move it into exactly one branch. Exercise both outcomes with
  a non-cloneable input and a common output type.
- [ ] **Validate a pipeline input in `cgp-handler`.** Compose `Validate` from
  `BranchHandlers`, `ReturnInput` and a proposed `RaiseError`. Pass valid input through
  unchanged. Raise the application error and skip the next handler on rejection.
- [ ] **Dispatch a variant in `cgp-dispatch`.** Propose `MatchHandlers` over the existing
  value matcher. Exercise two payload types and preserve the code tag and selected result.

### Build application

These optional extensions follow the [proposed build workflow](crates/main/cgp-concurrency/examples/build/README.md#proposed-application-extensions).
Keep them in the application. Preserve the runnable local release path at each step.

- [ ] **Separate the release pipeline from its image handlers.** Keep the composition
  of named handlers visible in the [entry point](crates/main/cgp-concurrency/examples/build/main.rs).
  Move image records and handlers into application modules. Preserve the tool provider,
  command and release behavior. Link the modules from the [build guide](crates/main/cgp-concurrency/examples/build/README.md).
  Run the approval test and compile the Docker preview test.
- [ ] **Isolate concurrent runs.** Run two releases sharing clients and the blocking
  pool. Verify distinct workspaces, candidates and temporary keys. Keep each run's
  artifacts alive through its last tool call, even if the caller drops the run.
- [ ] **Replace image building and checks.** Bind the builder and check handlers to
  local or in-memory providers. Run both checks against one in-memory build without
  Docker. Keep the existing local preview working.
- [ ] **Replace registry and signing operations.** Supply local and in-memory providers
  for the remaining operations. Exercise the full release without external tools.
  Record which digest was staged, signed and published.
- [ ] **Preserve service failures.** Use CGP error raising and wrapping. Inject a failure
  before an image exists and another after staging. Report the operation, original
  cause and digest when available.
- [ ] **Approve the original image.** Carry its digest through `ReturnInput`. In
  `CheckImage`, reject even unanimous receipts for a different image. Identify the
  failed check and both digests. Only approval produces the input required by signing.
- [ ] **Package and smoke-test a Debug image.** Include symbols and tools. Reuse the
  `HasImage` smoke test for Debug and for the stripped, minimal Release image.
- [ ] **Dispatch a typed build request.** Reject a blank source before calling services.
  Route `BuildRequest` to Debug or Release and return a common outcome. Exercise both
  variants and verify that a failed build skips reporting.
- [ ] **Keep a signed release locally.** Omit the registry repository. Skip registry
  calls and verify the returned artifact and signature remain usable after run cleanup.
  With a repository, preserve concurrent staging and checks, require the staged receipt
  and verify the published tag and signature. Document what survives failure.
- [ ] **Negotiate registry formats.** Select the first compatible builder preference
  before building once. On mismatch, report both sets and skip the build. Local builds
  use their local format without registry discovery.
- [ ] **Map mixed requests.** Use `Map` for Debug, local Release and published
  Release requests. Include a failure and verify one outcome per request in input order.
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
