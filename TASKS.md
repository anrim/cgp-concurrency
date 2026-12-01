# Release tasks

Each task has an observable outcome. Link its tests and usage evidence before checking it
off. Keep open questions with the task and settled contracts in [DESIGN.md](DESIGN.md).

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

Rust graphs and Hypershell declarations use the same caller-driven facade runner. The proposed
[`Dag<Definition>` handler](DESIGN.md#proposed-composite-dag-handler) makes either definition
usable as a pipeline stage or a graph node.

- [x] **Validate before starting work.** Register distinct nodes with ordering or typed value
  edges. Registration starts nothing. Reject unknown nodes, references to another graph, cycles,
  and a zero limit before any root starts. Reject mismatched inputs and double moves at compile time.
  With runtime features off, the `acceptance` target observed zero handler calls and passed
  [graph::registers_distinct_nodes_and_validates_without_starting_handlers][graph-tests],
  [graph::rejects_unknown_ordering_endpoints_before_root][graph-tests],
  [graph::rejects_foreign_ordering_and_value_edges_before_root][graph-tests],
  [graph::rejects_disconnected_cycle_before_root][graph-tests], and
  [graph::rejects_zero_limit_before_root][graph-tests].
  The [facade doctests](crates/main/cgp-concurrency/src/graph.rs) rejected a mismatched value
  edge (`E0308`), a second move (`E0382`), and a cloned output handle (`E0599`).
  The [borrowed port configuration example](crates/main/cgp-concurrency/examples/validate_graph.rs)
  validated at limit two with `cargo run --locked -p cgp-concurrency --no-default-features --example validate_graph`.
  The [facade feature matrix](scripts/check-facade-features.sh) passed in all configurations.
- [x] **Schedule the whole graph.** On success, run each registered node once, including a root
  whose result was unrequested. At limit two, release one of two gated roots and verify a third
  starts while the other is still pending. A diamond's dependent waits for both successes.
  Complete producers in reverse and verify inputs arrive in edge order and results in requested
  order. Exercise a local handler holding `Rc` across an await.
  The runtime-free `acceptance` target passed all ten graph tests.
  [graph::refills_at_two_and_waits_for_unrequested_root][graph-tests] observed each gated root
  start once, held an `Rc` across each wait, and collected results in the requested order.
  [graph::diamond_waits_for_both_branches_and_preserves_edge_order][graph-tests] completed the
  right branch first and received the left value first.
  [graph::an_empty_request_still_runs_every_node][graph-tests] covered empty result requests.
  The tracing provider received one call for a valid run and zero for invalid graphs, including
  [graph::validates_requested_outputs_before_calling_provider][graph-tests].
  [graph::early_provider_success_is_reported_before_reading_outputs][graph-tests] checked the
  completion contract. The [runner example](crates/main/cgp-concurrency/examples/run_graph.rs)
  assembled `https://localhost:443` with
  `cargo run --locked -p cgp-concurrency --no-default-features --example run_graph`.

### Typed graph composition

Exercise these tasks through the facade with runtime features off.

- [ ] **Move typed outputs into a handler with `then`.** Accept `impl GraphOutputs<Output = T>`
  in `then::<H, T>`. Move a non-`Clone` value through an explicitly typed single-input call.
  Migrate the facade, examples, and diamond test from `then_all`. Complete the right branch
  first and verify `then::<Pair, _>(product![left, right])` delivers left then right. Keep the
  compile-fail checks for a mismatched input and a second move.
- [ ] **Use the same DAG as a pipeline stage and a graph node.** Implement `DefineGraph` and
  `Dag<Definition>` once against `HandlerGraph::run`. Exercise the same `Dag<Endpoint>` in both
  positions.

  - **Pipeline.** Run `PipeHandlers<Product![TrimHost, Dag<Endpoint>, FormatEndpoint]>` twice
    with different borrowed hostnames. Assert one fresh graph per call and the expected host
    and port at the final stage. Preserve a child handler error and check the application's
    mappings for an invalid definition (zero runner calls) and early runner success.
  - **Nested graph.** At outer limit one, admit the DAG ahead of an independent root. At inner
    limit two, observe both gated children start. Release one and verify the outer root still
    waits. Release the other and verify the root runs and the caller receives the requested result.
- [ ] **Share one producer's output with two consumers.** Register explicit sharing once.
  Count one producer execution, deliver both values through `then`, and use `Arc::ptr_eq` to
  verify that both consumers received the same allocation.

### Graph cleanup

- [ ] **Drain active handlers after the first error.** Fail a node while its sibling is gated.
  Verify the run stays pending and both the failed node's dependent and an unrelated ready
  root stay unstarted. Fail the sibling and verify the caller receives the first observed error.
- [ ] **Release graph-owned work when the caller drops a run.** Drop a pending run with an
  active handler and a retained output. Count one drop for each active future and retained
  value. With a blocking closure already running, verify its offload slot becomes available
  only after the closure exits. [Blocking work contract](DESIGN.md#blocking-work)

### Hypershell

- [ ] **Run Hypershell through the composite handler.** Translate `Dag`, `Shared`, `Apply`, and
  `Inputs` into a graph definition for the same `Dag<Definition>` provider used by Rust callers.
  Compare results with Rust definitions for two shapes. In one, two consumers share an output.
  In the other, register the same handler twice with distinct values and verify each consumer
  receives its own predecessor's output.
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

  Use two graph slots and `with_blocking(1)?`. Hold assets pending after compilation and verify
  signing starts via `unblock` while async packaging waits. Return `(Archive, Signature)`
  and verify the detached signature against the archived executable.

### Independent fork API

- [ ] **Fork through the application context.** `ForkHandlers::<Jobs>::fork(&app, inputs)`
  returns an owned group immediately. The context supplies the spawner and owned child state.
  Fork two different job lists on one configured app. Use the same call in the
  [fork example](crates/main/cgp-concurrency/examples/fork.rs) and check ordered outcomes on
  Tokio and Smol with local `Rc` and worker `SendHandler` branches.
  Preserve `SpawnLocalTasks::on` and `SpawnWorkerTasks::on`.

**Later API questions.** Revisit single-task `spawn_cancellable` and prelude versus `wiring`
imports after the build example. Preserve explicit shared tokens and existing import paths.

[graph-tests]: crates/tests/cgp-concurrency-tests/tests/acceptance/graph.rs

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
