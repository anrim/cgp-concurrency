# Release tasks

Describe each task by its caller-visible outcome. Link the implementation or a runnable
example when checking it off. Keep open questions with the task and settled contracts in
[DESIGN.md](DESIGN.md).

## Upcoming releases

| Release | Focus |
| --- | --- |
| [v0.6 Typed dependency graphs](#v060--run-dependency-graphs) | Run CGP handlers as a DAG with typed inputs, shared outputs, and bounded concurrency. |
| [v0.7 Handler stages](#v070--connect-handler-stages) | Connect bounded stages and drain or stop them on closure. |
| [v0.8 Stream mapping](#v080--map-streams) | Bound active handlers and buffered results together. |
| [v0.9 Stream merging](#v090--merge-streams) | Poll ready streams fairly and preserve per-stream order. |
| [v0.10 Stream routing](#v0100--route-stream-items) | Pause intake while the selected destination is full. |
| [v0.11 Job balancing](#v0110--balance-jobs) | Transfer job ownership on enqueue. |
| [v0.12 Keyed partitions](#v0120--partition-jobs-by-key) | Preserve per-key order and progress on other partitions. |

## v0.6.0 — Run dependency graphs

Rust graph definitions use the caller-driven facade runner through the
[`Dag<Definition>` handler](DESIGN.md#composite-dag-handler).
Hypershell support will use the same handler.

- [x] **Validate before starting work.** Registration assigns a distinct ID to each node and
  starts no handlers. Before invoking the runner, the graph rejects a zero limit, cycles,
  unknown nodes, and references to another graph, including requested outputs.
  [Validation example](crates/main/cgp-concurrency/examples/validate_graph.rs)
- [x] **Schedule the whole graph.** Run each registered node once on success, including roots
  with unrequested outputs. Refill slots as handlers finish. Admit a dependent when all its
  prerequisites succeed and return results in the requested order. Handlers can hold `Rc`
  across an await. [Runner example](crates/main/cgp-concurrency/examples/run_graph.rs)

### Typed graph composition

These operations work through the facade with runtime features off.

- [x] **Move typed outputs into a handler with `then`.** `then::<H, T>` accepts one output
  handle or a product of handles. It moves owned values, including non-`Clone` values, into
  the handler in edge order. Rust rejects mismatched inputs and a second move of a handle.
  [Graph builder](crates/main/cgp-concurrency/src/graph.rs)
- [x] **Use the same DAG as a pipeline stage and a graph node.** `Dag<Definition>` uses
  `DefineGraph` and `HandlerGraph::run`. Each pipeline invocation builds a fresh graph
  from its input, which may be borrowed, and passes the requested values to the next stage.
  It preserves child errors and maps invalid graphs and incomplete runs into the application's
  error type. A nested DAG occupies one outer slot until it returns and uses its own limit
  for its children. [Composite handler example](crates/main/cgp-concurrency/examples/graph_stage.rs)
- [x] **Share one producer's output with two consumers.** `output.share()` gives both
  consumers an `Arc` to the same allocation through `then`. The producer runs once.
  [Shared hostname example](crates/main/cgp-concurrency/examples/run_graph.rs)

### Graph cleanup

- [x] **Drain active handlers after the first error.** Stop admitting nodes, drain active
  siblings, and return the first observed error even if a sibling also fails.
  [Graph runner](crates/main/cgp-concurrency/src/graph/runner.rs)
- [x] **Release graph-owned work when the caller drops a run.** Drop each active handler
  future and retained output exactly once. A running blocking closure holds its offload
  slot until it exits. [Graph run](crates/main/cgp-concurrency/src/graph.rs) ·
  [Blocking work contract](DESIGN.md#blocking-work)
- [x] **Cancel a graph run and await cleanup.** `run.cancel()` signals the graph's token
  and closes admission. Await the run for `GraphRunError::Cancelled` after admitted handlers
  finish. Preserve the first recorded handler error through runner cleanup. Nested DAGs
  automatically inherit parent cancellation through `root`, `then`, and pipeline stages. A child can cancel its own
  descendants independently of its parent, siblings, and other runs on the same application.
  [Graph run owner](crates/main/cgp-concurrency/src/graph/runner.rs) ·
  [Graph scope](crates/main/cgp-concurrency/src/graph/scope.rs)

### Hypershell

- [ ] **Run Hypershell through the composite handler.** Translate `Dag`, `Shared`, `Apply`, and
  `Inputs` into definitions for the same `Dag<Definition>` provider used by Rust callers.
  Preserve explicit sharing and bind each value edge to its producer's registration, including
  when one handler is registered twice with different inputs.
- [ ] **Ship the Hypershell build.** From a clean checkout, run
  `cargo run --locked -p cgp-concurrency --features smol --example build`. The caller defines
  four handlers and awaits `app.handle(PhantomData::<ReleaseBuild>, ())` with the facade provider.

  ```rust
  type ReleaseBuild = hypershell! {
      Dag[
          Shared<Compile>,
          PrepareAssets,
          Apply<Package, Inputs[Compile, PrepareAssets]>,
          Apply<Sign, Inputs[Compile]>,
      ]
  };
  ```

  Use two graph slots and `with_blocking(1)?`. Signing can start via `unblock` as soon as
  compilation succeeds, while packaging waits for assets. Return `(Archive, Signature)`
  and verify the detached signature against the archived executable.

### Independent fork API

- [ ] **Fork through the application context.** `ForkHandlers::<Jobs>::fork(&app, inputs)`
  returns an owned group immediately. One configured app supplies the spawner and child
  state for different job lists. Preserve ordered outcomes on Tokio and Smol for local `Rc`
  and worker `SendHandler` branches, along with `SpawnLocalTasks::on` and `SpawnWorkerTasks::on`.
  Use the context-based call in the [fork example](crates/main/cgp-concurrency/examples/fork.rs).

**Later API questions.** Revisit single-task `spawn_cancellable` and prelude versus `wiring`
imports after the build example. Preserve explicit shared tokens and existing import paths.

## v0.7.0 — Connect handler stages

- [ ] Connect handler stages through bounded channels. Keep stage coordination in the facade
  and follow the [ownership rules](DESIGN.md#dependency-direction-and-ownership) for any new
  portable channel operation. Pause the consumer, fill a channel, and verify the producer waits.
  Free one slot and verify the pending item is delivered once, in order.
- [ ] Drain accepted items on normal input closure. Close input with the last item still buffered
  and verify the pipeline returns only after that item reaches the consumer.
- [ ] Shut down a blocked pipeline on cancellation, downstream closure, or middle-stage failure.
  Exercise each exit with a send pending. Blocked operations wake, every stage terminates,
  and a middle-stage error reaches the caller after cleanup.

## v0.8.0 — Map streams

- [ ] Accept a standard Rust `Stream` and yield results in completion order through a `Stream`
  consumable with `StreamExt::next`. With input still open and the first handler pending, observe
  a later result. Drain outstanding results before ending the stream.
- [ ] Bound admission by active handlers plus buffered results. With two slots, hold one
  handler pending and one result buffered. Verify the third input stays unread until the
  consumer takes the buffered result.
- [ ] Cancel and drain a map with both a pending handler and a buffered result. Verify intake
  stops and the pending handler is reclaimed before drain returns. Track the buffered result
  through delivery or drop according to the cancellation contract.

**Open policy questions.** Does an item error end the stream? Yielding it as an item would match the finite map.
Should explicit cancellation deliver buffered results or discard them?

## v0.9.0 — Merge streams

- [ ] Merge a fixed set of streams, selecting ready inputs round-robin and preserving order
  within each input. Deliver buffered items from a closing input, retire it when exhausted,
  and end the output when all inputs are exhausted. An empty set ends immediately.
- [ ] Verify wakeups and fairness with controlled inputs. Start with all inputs pending and
  wake one. Keep it continuously ready, wake another, and verify the newly ready input supplies
  an item within one rotation.

## v0.10.0 — Route stream items

- [ ] Route each item to its caller-selected bounded output using the v0.7 channel semantics.
  Preserve order within each destination. Fill one destination and verify the router holds
  the pending item and pauses upstream intake. Consumers of other outputs can still drain
  their queues.
- [ ] Exercise both exits from a blocked send. Free a slot and verify the router enqueues the
  waiting item exactly once before reading more input. Close the selected destination in a
  separate run and verify the sender wakes and reports the error without rerouting the item.

## v0.11.0 — Balance jobs

- [ ] Dispatch to a worker with queue capacity. Saturate one worker and verify another accepts
  a job. Fill every queue, observe a pending submission, then free one slot and verify the job
  is enqueued once.
- [ ] Transfer ownership on enqueue. Cancel a submission waiting for capacity and verify its
  job never runs, even after capacity returns.
- [ ] Close admission while a submission is waiting. Gate a slot opening on either side of
  shutdown. Verify rejection before enqueue or exactly one terminal outcome after enqueue.
  Drain previously accepted jobs and check their outcomes as well.

## v0.12.0 — Partition jobs by key

- [ ] Route a key to the same partition for the pool's lifetime. Reuse v0.11's enqueue and
  shutdown contract. With concurrent submissions for one key, record acceptance order,
  hold the first job pending, and verify execution is serial in that order.
- [ ] Bound each partition's queue under skewed input. Fill one partition and leave a send
  waiting. Verify an accepted job on another partition progresses, then free capacity and
  check the waiting job is accepted once on its original partition.

**Open policy question.** Can another caller submit to a partition with capacity while the hot partition is full?
The progress test above covers jobs already accepted. Independent admission would also let a
second caller enqueue a new job before the hot partition frees a slot.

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
