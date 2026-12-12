# Release tasks

Describe each task by its caller-visible outcome. Link the implementation or a runnable
example when checking it off. Keep open questions with the task and settled contracts in
[DESIGN.md](DESIGN.md).

## Release roadmap

The v0.9 combinators and [facade reorganization](#restructure-the-concurrency-facade)
have merged. The first v0.10 change lets callers [fold a native stream](#fold-streams).
Callers can drive an open stream by polling it. Add independent producers
and queues after mapping, folding and selection have their own contracts.

| Release | Caller outcome |
| --- | --- |
| [v0.1 Spawn owned tasks](#v010--spawn-owned-tasks) | Spawn, cancel and await tasks on Tokio or Smol. |
| [v0.2 Join handlers](#v020--join-handlers) | Run handlers concurrently in the caller’s task and collect each result. |
| [v0.3 Fork handlers](#v030--fork-handlers) | Spawn a group of owned tasks and join it later. |
| [v0.4 Map collections](#v040--map-collections) | Bound concurrent calls over a finite input and preserve result order. |
| [v0.5 Run blocking work](#v050--run-blocking-work) | Drive a future from synchronous code or offload a blocking operation. |
| [v0.6 Graph Handlers](#v060--graph-handlers) | Run a typed graph directly or compose it as `GraphHandlers`. |
| [v0.7 Composable concurrency](#v070--composable-concurrency) | Compose parallel branches, map a stage over a batch and fork owned jobs. |
| [v0.8 Graphs on workers](#v080--graphs-on-workers) | Run independent nodes of one graph simultaneously on different Tokio or Smol worker threads. |
| [v0.9 Combinators](#v090--combinators) | Filter, accumulate and search finite inputs. Choose a branch or validate a value before starting work. |
| **[v0.10 Composable streams](#v0100--composable-streams) · active plan** | Reuse handlers on an open stream and bound work through delivery. [Summarize HTTP logs and preview site articles as they finish](#validate-stream-workflows). |
| [v0.11 Stream combinators](#v0110--stream-combinators) | Select results, search until an answer is known and reduce a stream. |
| [v0.12 Bounded connections](#v0120--bounded-connections) | Run stages independently, limit queued items and await shutdown. |
| [v0.13 Merge and route](#v0130--merge-and-route-streams) | Merge ready inputs fairly and route items to bounded outputs. |
| [v0.14 or later · Worker distribution](#distribute-jobs-across-workers) | Balance jobs by capacity or preserve order by key. |

After the stream examples, the proposed [stream observability feature](#stream-observability)
lets an application wire its observer at compile time and configure metrics,
log filtering and trace sampling per instance at runtime.
The [independent backlog](#independent-work-by-package) also tracks additional
adapters, application examples and workflow orchestration. [Package plan](DESIGN.md#planned-packages)

## v0.6.0 — Graph Handlers

Build a `HandlerGraph` for one run. Use `GraphHandlers<Definition>` to reuse the
graph as a handler in a pipe or another graph.

### Graph execution

- [x] **Connect typed handlers.** Register inputs with `root`. Pass one output
  or an ordered product to `then`. Use `order` for a prerequisite without
  moving a value. Use `share()` when several consumers need the same output.
  [Edges and ownership](DESIGN.md#edges-and-ownership)
  · [Graph builder](crates/main/cgp-concurrency/src/graph/mod.rs)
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
  · [Custom runners](crates/main/cgp-concurrency/README.md#write-a-custom-graph-runner)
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
borrowing, result order and task ownership visible. Use `Join` to await a product of results
or `Fork` to return a group owner. The `Map` combinator applies
one handler to a finite batch under a limit supplied by the application.
[Provider contracts](DESIGN.md#provider-contracts)
· [Execution providers](crates/main/cgp-concurrency/README.md#choose-how-branches-run)

### Compose pipes, parallel branches and graphs

- [x] **Run several checks on one input.** Use the default `Join` in a parallel
  pipe stage. Wait for every branch. Pass
  ordered successes to the next stage or stop on the first declared error.
  [Container release](crates/main/cgp-concurrency/examples/build/README.md)
- [x] **Select parallel execution by stage.** Run the same borrowed pipe on
  two applications. Keep the default join and forward the original code tag.
  Check the ordered jobs and result types for explicit and context bindings.
  A custom provider may run B first and still report A's error first.
  [Two contexts, one pipe](crates/main/cgp-concurrency/examples/parallel.rs)
  · [Job list checks](crates/main/cgp-concurrency/src/parallel.rs)
  · [Result type check](crates/main/cgp-concurrency/src/group/handlers.rs)
  · [Ordering tests](crates/tests/cgp-concurrency-tests/tests/parallel.rs)
- [x] **Start graph checks as their inputs become ready.** Nest a parallel
  group in `GraphHandlers` and use the graph in a pipe. Smoke starts before
  the policy arrives, the scan uses the same build and approval waits for both.
  [Two-root graph](crates/main/cgp-concurrency/examples/graph_checks.rs)
  · [When to use a graph](DESIGN.md#when-a-graph-adds-something)

### Apply handlers to finite inputs

- [x] **Limit each map stage independently.** Use `Map<H, Limit>`. Read a
  positive limit once per invocation. Refill slots
  after success or error and retain every result in input order. Verify that
  nested calls each enforce their own limit.
  [Provider selection](crates/main/cgp-concurrency/examples/provider_selection.rs)
  · [Nested limits](crates/main/cgp-concurrency/examples/map_limits.rs)
  · [Admission tests](crates/tests/cgp-concurrency-tests/tests/acceptance/map_collections.rs)
- [x] **Check composition across packages and workers.** Document how an
  application can combine packages through CGP handlers. Exercise
  a private predicate pipe for v0.9. Borrow each item across an await, move
  matches and retain errors. Run the same pipe with owned inputs on Tokio
  and Smol workers.
  [Worker graph review](DESIGN.md#design-goals)
  · [Package plan](DESIGN.md#planned-packages)
  · [Predicate tests](crates/tests/cgp-concurrency-tests/tests/acceptance/input_combinators.rs)
  · [Combinators](#v090--combinators)

### Submit and manage owned jobs

- [x] **Choose jobs at the fork call site.** Let the application select a
  spawner and child context per job list. Reuse `ExecutesHandlers<Jobs>` to
  reject mismatched job lists. Check each spawner’s ordered outcome types
  against the handlers, child context, code tag and inputs.
  Await the group after the parent goes out of scope and collect each outcome
  in declaration order.
  [Ownership tests](crates/tests/cgp-concurrency-tests/tests/acceptance/composition.rs)
  · [Explicit spawner binding](crates/main/cgp-concurrency/README.md#bind-a-spawner-directly)
- [x] **Clean up refused forks and cancel running groups.** On refusal, stop
  submitting, abort accepted children and drain them before returning the
  admission error. For running groups, support fresh or shared cancellation
  tokens and let each owner drain independently.
  [Admission tests](crates/tests/cgp-concurrency-tests/tests/fork_handlers/admission.rs)
  · [Cancellation tests](crates/tests/cgp-concurrency-tests/tests/fork_handlers/cancellation.rs)
  · [Fork example](crates/main/cgp-concurrency/examples/fork.rs)

## v0.8.0 — Graphs on workers

Select execution through [CGP wiring](DESIGN.md#design-goals). Keep handler
types and call sites independent of the executor. Preserve borrowing inline and support owned
non-`Send` tasks on a local executor. With two free slots and two worker threads, independent nodes of
one graph must be able to execute simultaneously.

The `cgp-concurrency` facade owns execution and scheduling. The Hypershell
expansion belongs to `cgp-concurrency-macros`. The linked integration tests
run in the `cgp-concurrency-tests` target `acceptance` with both runtimes enabled.

- [x] **Run joins and parallel groups through the application executor.**
  [Wire the executor](DESIGN.md#design-goals) once on the application.
  The same handlers matched the inline results while two branches ran on
  distinct worker threads. A non-`Send` code tag worked for worker branches
  and for inline branches inside a transferable job.
  - [`executor::combinators::inline_branches_preserve_send_with_a_non_send_tag`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/combinators.rs)
  - [`executor::combinators::tokio_runs_wired_combinators`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/combinators.rs)
  - [`executor::combinators::smol_runs_wired_combinators`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/combinators.rs)
- [x] **Run bounded map items through the same executor.**
  [Map](crates/main/cgp-concurrency/src/batch/map.rs) admits items up to the configured
  limit and collects results in input order. The same two
  [combinator tests](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/combinators.rs)
  also verified maps inside joins, task errors and abort on drop for both
  active join branches and a map with queued input.
- [x] **Run independent graph nodes on separate workers.**
  The configured graph runner admits ready nodes with any executor.
  The [example](crates/main/cgp-concurrency/examples/parallel_graph.rs) exchanged
  thread IDs inside simultaneous sibling polls on Tokio and Smol.
  - [`executor::parallel::tokio_respects_limits_and_releases_dependents`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/parallel.rs)
  - [`executor::parallel::smol_respects_limits_and_releases_dependents`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/parallel.rs)
  - [`executor::parallel::tokio_releases_unread_results_before_join`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/parallel.rs)
  - [`executor::parallel::smol_releases_unread_results_before_join`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/parallel.rs)
- [x] **Share outputs and nest one graph definition across executors.**
  The [registration example](crates/main/cgp-concurrency/examples/graph_registration.rs)
  shares a root with a nested graph, borrows text inside an `Rc` inline and
  moves an owned `Cell<usize>` result on workers. [Registration](crates/main/cgp-concurrency/src/graph/registration.rs)
  checks each handler before erasure. Compile-fail examples reject a worker
  node holding an `Rc` across an await. Both runtimes matched the local
  report for `hello` and returned a count of five bytes.
  Both runtimes rejected a shared handle backed by another graph before scheduling.
  - [`executor::parallel::tokio_rejects_foreign_shared_output`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/parallel.rs)
  - [`executor::parallel::smol_rejects_foreign_shared_output`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/parallel.rs)
  - [`graph::extend_an_owned_inline_graph_with_a_shorter_borrow`](crates/tests/cgp-concurrency-tests/tests/acceptance/graph.rs)
  - [`graph_stage::nested_dag_holds_one_outer_slot_while_both_children_run`](crates/tests/cgp-concurrency-tests/tests/acceptance/graph_stage.rs)
- [x] **Fork a graph coordinator as one owned job.**
  The [pipe](crates/main/cgp-concurrency/examples/graph_registration.rs)
  checks its complete future with `impl_send_handler!` and drops the submitting
  context before joining. Both runtimes matched inline results, failure
  precedence and custom runner calls after validation. The
  [pipeline example](crates/main/cgp-concurrency/examples/fork_pipeline.rs)
  also runs the entire pipe as one local or worker task with inline branches.
  - [`executor::tokio_matches_inline_execution`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor.rs)
  - [`executor::smol_matches_inline_execution`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor.rs)
- [x] **Cancel nested worker graphs and reclaim their outputs.**
  Install the group token with [`GraphScope::from_token`](crates/main/cgp-concurrency/README.md#cancel-a-worker-graph).
  On both runtimes, nested admission stopped, admitted nodes drained and a
  previously recorded failure won. Payloads drop on success, cancellation, failure and abort even when
  callers retain spare handles.
  - [`executor::lifecycle::tokio_drains_and_aborts_spawned_nodes`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/lifecycle.rs)
  - [`executor::lifecycle::smol_drains_and_aborts_spawned_nodes`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/lifecycle.rs)
- [x] **Spawn owned non-`Send` branches on the local executor.**
  Wire `LocalExecution` and `LocalTaskSpawnerComponent` on Tokio and Smol.
  The [same graph](crates/main/cgp-concurrency/examples/graph_registration.rs)
  borrows inline, shares an owned `Rc` in local tasks and runs on workers.
  Both tests exercised joins, parallel groups, maps, the configured graph
  runner, nested cancellation and abort on drop.
  - [`executor::local::tokio_runs_owned_local_branches`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/local.rs)
  - [`executor::local::smol_runs_owned_local_branches`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/local.rs)
- [x] **Run the same Hypershell graph across executors.**
  The [same declaration](crates/main/cgp-concurrency/README.md#declare-a-graph-with-hypershell)
  preserved the command table, limit lookup and result order. Both runtimes
  matched hand-written edges, ran shared readers simultaneously and reported panics.
  - [`hypershell::spawned::tokio_runs_local_and_worker_commands`](crates/tests/cgp-concurrency-tests/tests/acceptance/hypershell.rs)
  - [`hypershell::spawned::smol_runs_local_and_worker_commands`](crates/tests/cgp-concurrency-tests/tests/acceptance/hypershell.rs)
  - [`executor::parallel::tokio_runs_siblings_on_distinct_workers`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/parallel.rs)
  - [`executor::parallel::smol_runs_siblings_on_distinct_workers`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/parallel.rs)
  - [`executor::parallel::tokio_raises_node_panics`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/parallel.rs)
  - [`executor::parallel::smol_raises_node_panics`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/parallel.rs)

[Run the checks](TESTING.md#local-checks-and-ci) · [Forward compatibility](DESIGN.md#compatibility-with-the-next-releases)

The [borrowed predicate](crates/tests/cgp-concurrency-tests/tests/acceptance/input_combinators.rs)
and [capacity-one handoff](DESIGN.md#compatibility-with-the-next-releases)
exercise two separate decisions. Per-item rejection policy belongs to
[combinators](#v090--combinators). Closure and cancellation during
a blocked send belong to [bounded stages](#connect-handler-stages).

## v0.9.0 — Combinators

Use a separate feature branch and PR for each row. Stack a follow-up on its
prerequisite while that PR is open, then rebase onto `main` after it merges.
Keep one commit per checklist task.

| Branch | Scope | Depends on |
| --- | --- | --- |
| `feat/combinators` | Finite collections, composition examples and the [filter ownership review](#forward-compatibility) | v0.8 |
| `feat/branch-handlers` | [Choose one branch](#branch-and-validate) using a borrowed predicate | Finite collections |
| `feat/validate` | [Validate inputs](#validate-before-starting-work) before a parallel group or graph | Branching |
| `feat/publishing-pipeline` | [Combine the operations and review stream compatibility](#review-a-site-for-publication) | Validation |
| `feat/facade-modules` | [Restructure the concurrency facade](#restructure-the-concurrency-facade) | Publishing pipeline |

Apply an existing operation to a finite input. The input is an iterable,
such as a vector of documents. The application supplies the work for one
item or step. The combinator decides which items to visit, when to stop
and how to return the results.

For example, write one predicate that borrows a document and checks whether
it is ready to publish. Use `Filter` to keep every match, `Find` to take the
first or `All` to check the batch. Show each [operation](DESIGN.md#finite-collection-combinators)
in a runnable, runtime-free example.

Change existing handlers in the task that needs the change. Revisit
[optional adapters](#general-handler-adapters) when a caller needs them.

### Select results from finite inputs

The facade and prelude expose both filters. Each uses the same optional
[limit selector](DESIGN.md#choosing-a-map-limit) as `Map`, defaults to
`map_limit` and reads the public stage's limit once on first poll.

The [executor tests](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/combinators.rs)
compare both filters under the same tag. They borrow inline, hold owned
[`Rc` inputs in local tasks](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/local.rs)
and transfer owned inputs to workers. With two slots, they observe overlap
on distinct threads. With one slot, they count reads, hold a call pending
and drop the batch. They check cancellation and release of retained and
unread values. Worker panics keep their place alongside handler errors.
A non-`Send` tag selects the operation for per-item workers and for inline
items inside a worker job.

- [x] **Select transformed results with `FilterMap<H>`.** The [facade](crates/main/cgp-concurrency/src/batch/filter_map.rs)
  shares one private loop with `Map`. On Rust 1.89 the runtime-free
  [port reader](crates/main/cgp-concurrency/examples/filter_map.rs) skipped
  comments and blank lines and kept the parse error between two valid ports.
  The [`map_collections::filter_map` tests](crates/tests/cgp-concurrency-tests/tests/acceptance/map_collections.rs)
  check tagged dispatch, one lookup per call and refill after a skip.
  Two errors finish in reverse order and appear in input order. Direct calls
  drain an all-skipped batch and preserve a selected `Some(None)` as `Ok(None)`.
  The [heap benchmark](crates/tests/cgp-concurrency-tests/benches/README.md#ordered-map-results)
  confirmed that `Map` matched its v0.8 peak heap use for 131,072 integer
  results on Rust 1.89.0 and 1.100.1. On both versions, compacting skipped
  slots kept the `FilterMap` peak near 2 MiB whether it kept all, half or
  just one of those inputs.
- [x] **Keep matching inputs with `Filter<P>`.** The [facade guide](crates/main/cgp-concurrency/README.md#choose-a-batch-operation)
  compares all three operations. The runtime-free [document example](crates/main/cgp-concurrency/examples/filter.rs)
  uses `PromoteRef` to borrow each document and moves matches through unchanged.
  On Rust 1.89 the example passed without a runtime and the focused
  `cgp-concurrency-tests` acceptance cases passed on Tokio and Smol. [Run the checks](TESTING.md#local-checks-and-ci).
  - [`input_combinators`](crates/tests/cgp-concurrency-tests/tests/acceptance/input_combinators.rs)
    filters non-cloneable documents and runs the tagged pipe as one worker job.
    With only the public filter bound, one and two slots
    each admit exactly one replacement after rejection and read the limit
    once. A separate test observes rejected and failed inputs drop while the
    first call waits. The original matches surround the retained error.
  - [`executor::combinators`](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/combinators.rs)
    checks public `Keep<P>` with `impl_send_handler!` and submits individual
    items on Tokio and Smol. A worker filters owned `Cell<u8>` inputs without
    requiring `Sync`. A predicate holding an `Rc` across an await
    passes inline and locally. The [`Filter` compile-fail test](crates/main/cgp-concurrency/src/batch/filter.rs)
    rejects that predicate at the worker boundary because its future lacks `Send`.
  - The [standalone adapter](crates/main/cgp-handler-extra/README.md#keep-one-item)
    selects one owned item using only CGP. The facade re-exports the same
    type for worker bindings. The [dependency check](scripts/check-facade-features.sh)
    and [archive checks](TESTING.md#handler-extension-checks) enforce the
    [crate boundary](DESIGN.md#where-each-operation-belongs).

### Accumulate and search in order

Run these steps in the calling task. Test borrowed data inline and an owned
`Rc` across an await in a local job. In downstream tests, use `impl_send_handler!`
to check the same sequence as a worker job on Tokio and Smol. Keep the
[handler extensions](DESIGN.md#planned-packages) usable without the facade.

- [x] **Accumulate with `Fold` and `Reduce`.** The
  [`cgp-handler-extra` package](crates/main/cgp-handler-extra/README.md)
  provides both as ordinary tagged handlers. The [ledger example](crates/main/cgp-handler-extra/examples/accumulate.rs)
  uses a supplied seed for `Fold` and pipes amounts into `Reduce`.
  - The [`accumulate` tests](crates/main/cgp-handler-extra/tests/accumulate.rs)
    passed on Rust 1.89. They check empty and singleton inputs and the exact
    accumulator and item at each step. Pending steps leave later inputs unread,
    including when the caller drops a reduction or a step returns an error.
  - The [downstream `acceptance::accumulate` cases](crates/tests/cgp-concurrency-tests/tests/acceptance/accumulate.rs)
    borrow inline, hold an owned `Rc` across an await locally and check both
    whole jobs with `impl_send_handler!` on Tokio and Smol. Dropping a pending
    fold releases the owned accumulator, current item and unread tail.
  - The [publishing pipe](crates/tests/cgp-concurrency-tests/examples/publish_summary.rs)
    forwarded `Publish` through `Filter` and `Fold` without a runtime. It
    paired the seed with ordered results and counted two matches and one error.
- [x] **Search with `Find`, `Any` and `All`.** The [three providers](crates/main/cgp-handler-extra/src/search.rs)
  share one ordered predicate loop. The [runtime-free example](crates/main/cgp-handler-extra/examples/search.rs)
  moves out the first ready document and resumes at the next unread item.
  - The [`search` tests](crates/main/cgp-handler-extra/tests/search.rs) passed
    on Rust 1.89. They cover empty and exhausted inputs, a non-cloneable match,
    each decisive answer and an earlier error. A trace checks that the shared
    loop runs the predicate once per visited item and waits for it to finish
    before reading the next. The tests also check unread tails and transferable
    futures with a non-`Send` dispatch tag.
  - The [`input_combinators::search` acceptance tests](crates/tests/cgp-concurrency-tests/tests/acceptance/input_combinators/search.rs)
    reuse the tagged `Filter` predicate on borrowed titles. Both Tokio and Smol
    passed local jobs holding `Rc` across an await and whole worker jobs checked
    with `impl_send_handler!`. [Run the checks](TESTING.md#handler-extension-checks).

### Compose existing operations

Use examples to show what callers can already express with iterators and
existing handlers.

- [x] **Pair and expand inputs.** Both examples ran without a runtime on
  Rust 1.89 and passed as [`Map` doctests](crates/main/cgp-concurrency/src/batch/map.rs).
  - [Zip](crates/main/cgp-concurrency/examples/zip/main.rs) feeds host and port
    pairs from `Iterator::zip` to `Map`. An empty side produces no pairs.
    The [tests](crates/main/cgp-concurrency/examples/zip/tests.rs) map inputs
    of equal remaining length and reject either mismatch before reading.
  - [FlatMap](crates/main/cgp-concurrency/examples/flat_map/main.rs) follows
    `Map` with a handler that expands successful logs into lines. An empty log
    adds nothing. The [ordering test](crates/main/cgp-concurrency/examples/flat_map/tests.rs)
    completes successful and failed reads in reverse order and checks the
    exact sequence of lines and errors.
- [x] **Group decisions and report effects.** Both examples ran without a
  runtime on Rust 1.89 and passed as [`Map` doctests](crates/main/cgp-concurrency/src/batch/map.rs).
  Both finish the batch and report errors by original zero-based position.
  - [Partition](crates/main/cgp-concurrency/examples/partition/main.rs) borrows
    non-cloneable inputs for the predicate and moves them into two groups.
    The [test](crates/main/cgp-concurrency/examples/partition/tests.rs) holds
    back an early match, rejection and error. It checks one call per item,
    both groups in input order and the original error positions.
  - [ForEach](crates/main/cgp-concurrency/examples/for_each/main.rs) maps a
    notification handler that returns unit on success. The
    [tests](crates/main/cgp-concurrency/examples/for_each/tests.rs) hold sends
    pending under limits of one and two, deliver past a failed recipient and
    check the report when the first send fails last.

### Forward compatibility

- [x] **Review publishing with the public filters.** The
  [ownership review](DESIGN.md#extending-beyond-finite-batches) found no
  required change to the finite APIs. Both [publishing checks](crates/tests/cgp-concurrency-tests/tests/acceptance/input_combinators/publishing.rs)
  passed on Rust 1.89 without a runtime.
  - After `Filter`, closing a full receiver woke the blocked send. The
    publisher recovered the unsent match and kept the batch tail. The queued
    match remained readable. [Bounded stages](#connect-handler-stages)
    still need shutdown and cancellation rules.
  - After `FilterMap`, dropping a paused batch stream released the waiting
    match. The consumer kept the delivered document. Existing
    [drop checks](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/combinators.rs)
    passed inline and on Tokio and Smol. To bound retained results during
    intake, [stream maps](#map-streams) need per-item admission through
    delivery. Error and cancellation policies remain open.

The [stream and router review](DESIGN.md#publish-into-a-stream-or-router)
extends this analysis to validated articles. The [publishing checks](#review-a-site-for-publication)
cover cancellation during rendering and a blocked send.

### Execution, performance and examples

- [x] [Explain execution](crates/main/cgp-concurrency/README.md#choose-how-branches-run)
  for inline composition, local tasks and workers, including where `Send` is required.
- [x] [Measure heap use](crates/tests/cgp-concurrency-tests/benches/README.md#results-across-combinators)
  and [throughput](crates/tests/cgp-concurrency-tests/benches/README.md#throughput)
  on the same inputs. The five sequential integer cases allocated nothing.
  Trimming dense `Map` results saved between 16 bytes and nearly 1 MiB in
  the two partially filled cases without lowering peak usage. Leave that
  choice to the caller.
- [x] Reduce temporary allocations in the composition examples. On Rust
  1.89.0 and 1.100.1, expanding borrowed logs directly removed a vector
  per log. Counting completed decisions reduced the partition peak from
  8 to 7 MiB at 131,072 inputs.
- [x] [Illustrate the combinators](README.md#collection-combinators-at-a-glance)
  with ordered inputs, skipped items, early exits and errors.

### Branch and validate

Keep both providers in `cgp-handler-extra` and preserve its independence from
executors. Reuse the borrowed predicate contract. Document each provider
with a runnable example and test it through the package's public API.

- [x] **Choose a branch without a runtime.** [`BranchHandlers<P, Yes, No>`](crates/main/cgp-handler-extra/src/branch.rs)
  awaits one [borrowed predicate](DESIGN.md#choosing-one-branch) and moves the
  input to the selected handler. Both branches share the tag and output type.
  - The [branch tests](crates/main/cgp-handler-extra/tests/branch.rs) passed
    on Rust 1.89. They check both choices, predicate errors and failures
    from either branch. Cancelling during the predicate or the selected
    branch releases the input. The fixture also checks that a local dispatch
    tag can produce a `Send` future.
  - The [example and doctest](crates/main/cgp-handler-extra/examples/branch.rs)
    routed non-cloneable documents to publication or review and rejected
    a missing title. See the [diagram](README.md#choose-one-branch) and
    [verification commands](TESTING.md#handler-extension-checks).
  - The [integer benchmark](crates/tests/cgp-concurrency-tests/benches/README.md#finite-combinators)
    exercised both routes with zero heap allocations at all four sizes on
    Rust 1.89.0 and 1.100.1.

#### Validate before starting work

- [x] **Validate an input before starting work.** [`Validate<P, MakeError>`](crates/main/cgp-handler-extra/src/validate.rs)
  composes `BranchHandlers`, upstream `ReturnInput` and a private rejecting
  handler. Only rejection calls the tagged `MakeError` computer and raises
  its source error through `CanRaiseError`.
  - In the `cgp-handler-extra` target `validate`,
    [`only_accepted_requests_reach_the_next_handler`](crates/main/cgp-handler-extra/tests/validate.rs)
    passed on Rust 1.89. The pipe preserved a non-cloneable request on
    success and its details on rejection. A predicate error passed through
    unchanged. Both errors skipped processing.
  - The [example and doctest](crates/main/cgp-handler-extra/examples/validate.rs)
    recovered an oversized article, retried successfully and reported a
    missing limit separately. See the [verification commands](TESTING.md#handler-extension-checks)
    and [ownership review](DESIGN.md#validating-before-a-pipe-continues).
    See [stream drop](DESIGN.md#admission-errors-and-drop) and [pipeline cancellation](#connect-handler-stages).
- [x] **Compose the two packages in a downstream application.** The
  [two pipes](DESIGN.md#validating-before-a-pipe-continues) adapt one pure
  boolean computer for `Validate` before `ParallelHandlers` or `GraphHandlers`.
  These downstream `acceptance` tests passed on Rust 1.89.
  - [`composition::validation::inline_borrows_the_configuration`](crates/tests/cgp-concurrency-tests/tests/acceptance/composition/validation.rs)
    used a borrowed string without a runtime. Both branches received the
    original allocation under the `Configure` tag.
  - [`composition::validation::owned::tokio_local_and_worker`](crates/tests/cgp-concurrency-tests/tests/acceptance/composition/validation.rs)
    and [`composition::validation::owned::smol_local_and_worker`](crates/tests/cgp-concurrency-tests/tests/acceptance/composition/validation.rs)
    repeated the checks with local `Rc` and transferable `Arc` inputs.
  - In every case, rejection skipped registration and started no jobs.
    The caller received distinct parse and graph limit errors.
    [Run the composition checks](TESTING.md#local-checks-and-ci).

### Review a site for publication

- [x] **Combine the public handlers in one runnable example.** The
  [site publisher](crates/tests/cgp-concurrency-tests/examples/publish_site/README.md)
  forwards `Publish` through `Map`, `FilterMap`, `Find`, `Validate`,
  `BranchHandlers` and `Fold`. Two active sections can each admit three
  articles. The [CI workflow](.github/workflows/tests.yml) runs it without
  runtime features alongside the smaller summary.
  - The [example tests](crates/tests/cgp-concurrency-tests/examples/publish_site/tests.rs)
    passed on Rust 1.89. They held six calls open, finished sections out of
    order and checked ordered reports with both formats, skips and source
    errors. The first body load failed last. Its issue kept the revision
    ID and appeared before later pages. Older revisions stayed unread
    after a match or review error. Invalid revisions never loaded a body.
    A section containing only drafts kept its name and returned an empty report.
  - Keep conversions and [fold initialization](#initialize-a-fold) local.
    See the [design](DESIGN.md#publishing-a-site) and
    [verification commands](TESTING.md#handler-extension-checks).

- [x] **Review the new handlers against the next two releases.** The
  [ownership review](DESIGN.md#publish-into-a-stream-or-router) traces
  rejection, delivery and cancellation. Both checks passed on Rust 1.89
  without runtime features.
  - The [site test](crates/tests/cgp-concurrency-tests/examples/publish_site/tests.rs)
    dropped an accepted article during rendering and observed the body
    receiver close. A [stream map](#map-streams) must count undelivered
    pages and errors and decide what to do with them on cancellation.
  - The [delivery tests](crates/tests/cgp-concurrency-tests/tests/acceptance/input_combinators/publishing.rs)
    drained the review queue while publication waited for space. Closing
    the full destination returned the unsent document. Dropping the call
    released it. The queued document survived both. Coordinating shutdown
    belongs to the [router](#v0130--merge-and-route-streams).

### Restructure the concurrency facade

Keep public imports, executor bindings and Rust 1.89 support stable.
Use `mod.rs` for directories with child modules. The
[module guide](DESIGN.md#inside-the-concurrency-facade) describes the split.

- [x] **Share executor binding and task construction.**
  The [context tests](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/combinators.rs)
  counted zero clones inline and one per join or batch on local and worker
  executors, including a batch refill. Both runtimes passed.
- [x] **Share typed handler lists and ordered polling.**
  [Joins](crates/tests/cgp-concurrency-tests/tests/typed_join.rs) preserved
  declaration order after reverse completion. The [type check](crates/main/cgp-concurrency/src/group/handlers.rs)
  rejected a provider with the wrong output.
- [x] **Separate fork submission from task ownership.**
  The [fork tests](crates/tests/cgp-concurrency-tests/tests/fork_handlers.rs)
  covered refusal, cancellation, panic and drop on both runtimes.
- [x] **Group finite maps and filters around one batch loop.**
  The [collection tests](crates/tests/cgp-concurrency-tests/tests/acceptance/map_collections.rs)
  and [executor tests](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/combinators.rs)
  covered lazy admission, skips, error order and cleanup on drop.
- [x] **Separate item dispatch from graph storage.**
  The [handoff test](crates/main/cgp-concurrency/src/executor/tests.rs)
  dispatched one item without graph storage. The [graph tests](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/lifecycle.rs)
  retained typed outputs through the public executor binding.
- [x] **Isolate the prelude and verify public imports.**
  All-features rustdoc matched `4f632e9` on 109 item paths and 56 prelude
  declarations. The [feature checks](scripts/check-facade-features.sh) compiled
  both graph and worker macros with a renamed dependency.

## v0.10.0 — Composable streams

Take an ordinary Rust stream, reuse a tagged handler and deliver each ready
result while input stays open. Let callers read results directly, hand the
stream to another handler or fold it into a report. Preserve Rust 1.89, CGP
v0.8, the `no_std` facade and all existing finite APIs and executor bindings.

Read the [design and example calls](DESIGN.md#composable-streams) and
[verification plan](TESTING.md#stream-verification). Use one PR per feature
and one commit per checkbox, including its tests and documentation. Follow
the [contribution guide](CONTRIBUTING.md) for branch order, changelog entries
and compatibility review. Link repository evidence before checking a task.

| Branch | Caller outcome | Depends on |
| --- | --- | --- |
| `feat/stream-fold` | [Use the existing fold on an adapted Rust stream](#fold-streams) | v0.9 |
| `feat/handler-streams` | [Return a native stream for Rust adapters and CGP handlers](#construct-and-consume-streams) | Stream fold for consumer validation |
| `feat/stream-input-contract` | [Use one native source contract](#use-one-native-source-contract) | Fold and handler streams |
| `feat/stream-map` | [Run a bounded number of item handlers](#map-streams) | Native source contract |
| `feat/stream-examples` | [Wire a complete report and preview live results](#validate-stream-workflows) | Stream fold and map |

Use the shipped fold to validate construction before adding concurrent mapping.
Keep named multi-map pipelines and use an ordinary application
handler to connect them to a report. The [Rust 1.89 experiments](DESIGN.md#what-the-rust-189-experiments-changed)
support deferring both the [report adapter](#compose-a-named-report) and
[value binding](#bind-values-to-a-context). Reproduce each result in the
workspace before checking its task.

### Fold streams

Extend the existing `Fold<Step>` in `cgp-handler-extra`. Re-export `StreamInput`
and `Fold` through the facade and its prelude. Accept `S: Stream` directly
inside the wrapper. Use the native stream trait through `futures-lite` with
default features disabled and poll with `core::future::poll_fn`. Keep this feature independent of stage construction,
concurrent scheduling and runtime providers. See the
[report example](DESIGN.md#one-pipeline-for-a-live-feed-and-a-report).

- [x] **Fold a native stream.** [`Fold<Step>`](crates/main/cgp-handler-extra/src/accumulate.rs)
  pins the wrapped stream locally and awaits one step per item. The
  [handler tests](crates/main/cgp-handler-extra/tests/accumulate.rs) preserve
  a non-cloneable seed on empty input, count item errors and resume a borrowed
  stream after a step fails. The [downstream tests](crates/tests/cgp-concurrency-tests/examples/stream_fold/tests.rs)
  show that a dual input still iterates unless wrapped.
  The [balance example](crates/main/cgp-handler-extra/examples/accumulate.rs)
  runs the same tagged step on both inputs.
- [x] **Preserve transfer with a non-`Send` tag.** The [downstream test](crates/tests/cgp-concurrency-tests/tests/acceptance/accumulate.rs)
  requires both iterable and stream fold futures to be `Send` with an `Rc`
  tag and borrowed input. A [local step](crates/tests/cgp-concurrency-tests/tests/acceptance/accumulate/local_step.rs)
  holds an `Rc` across an await and completes on the calling thread. The
  [compile-fail test](crates/tests/cgp-concurrency-tests/README.md#check-fold-transfer)
  checks that Rust rejects transfer of that same future.
- [x] **Give long folds a chance to yield.** After a bounded number of steps,
  the streaming fold wakes the caller and yields before its next read.
  The downstream tests observe repeated wakes on always-ready input, check
  the full sum after resumption and read the next item after dropping the fold.
  [Yield tests](crates/tests/cgp-concurrency-tests/tests/acceptance/accumulate/yielding.rs)
  The [fold benchmarks](crates/tests/cgp-concurrency-tests/benches/README.md#stream-folds) measure the same addition with and without cooperative yields.
- [x] **Reuse one wired report.** A vector and a stack-pinned stream capped at
  1,000 items use the same `Measure` binding. Both borrow readings from the
  application and return the same owned summary. Each success saves once.
  A fold or validation error skips saving, and the borrowed stream resumes
  at the first unread item. [Runnable report](crates/tests/cgp-concurrency-tests/examples/stream_fold/main.rs) · [Report tests](crates/tests/cgp-concurrency-tests/examples/stream_fold/tests.rs)

### Construct and consume streams

Put construction in `cgp-handler-extra`. Use two local test stages to exercise
the named pipeline that [stream maps](#map-streams) will use. For the
[report workflow](#validate-stream-workflows), reuse the
[wired fold over latency readings](crates/tests/cgp-concurrency-tests/examples/stream_fold/main.rs).

- [x] **Build a lazy stream from borrowed data.** [`IntoStream`](crates/main/cgp-handler-extra/src/stream.rs)
  converts named sources and passes native streams through unchanged.
  The [handler tests](crates/main/cgp-handler-extra/tests/stream.rs) compose
  two `Computer<&App, Read, _>` providers over a stack-pinned source holding
  an `Rc`. Each stage builds once and attaches once on first poll before any item call. After the temporary constructor borrow ends, the first item yielded
  is a label borrowed from the application. The streams and item futures stay
  unboxed. The [allocation test](crates/tests/cgp-concurrency-tests/README.md#check-native-stream-conversion)
  measures zero heap allocations when converting an owned native stream.
- [x] **Consume the pipeline through native Rust and CGP APIs.** [`StreamPipeline`](crates/main/cgp-handler-extra/src/stream.rs)
  exposes `Pipeline::stream(&app, tag, source)`. A [native consumer](crates/main/cgp-handler-extra/tests/stream.rs)
  pins the inferred stream locally and reads a borrowed label with `next()`.
  The [log preview example](crates/main/cgp-handler-extra/examples/log_preview.rs)
  leaves the source queue intact at construction, consumes one warning with
  `take(1)`, and resumes the same stream for a warning sent after the preview.
  The allocation test also covers the native stream returned by `ReturnInput::stream`.
  The [wired report test](crates/tests/cgp-concurrency-tests/examples/stream_fold/tests.rs)
  applies `take(1)` after the header stage and passes the result to `Fold`
  through `StreamInput` under `Measure`. It saves one 40 ms reading and
  leaves the 160 ms reading in the source.
- [x] **Check the public imports and application wiring downstream.** The
  [standalone caller](crates/main/cgp-handler-extra/tests/stream.rs) bounds
  `Computer::Output` by `AttachStream<S, Item = T>`. Its wired `app.compute` skips
  the first reading once and the two stages return the second label under
  the same `Read` tag. The [runnable report](crates/tests/cgp-concurrency-tests/examples/stream_fold/main.rs)
  imports `StreamPipeline` from the facade root. The [prelude tests](crates/tests/cgp-concurrency-tests/tests/acceptance/handler_streams.rs)
  use an `Rc` tag with a transferable native stream, call `TryStreamExt`'s
  `.into_stream()` directly and qualify both conversions
  on a pipeline fed by a named source implementing `cgp_concurrency::stream::IntoStream`.
  A pending reader wakes on send to receive the item and wakes again on close to receive EOF.
  These checks run without runtime features.

### Use one native source contract

- [x] **Preview requests from one or many inputs.** Run the same tagged pipeline
  on a singleton, a borrowed iterator or a live receiver. Preserve one request
  per item, including arrays. Attach once on first poll and release both the
  stage and source when the caller drops an unpolled preview.
  [Log preview](crates/main/cgp-handler-extra/examples/log_preview.rs)
  · [Source forms](crates/tests/cgp-concurrency-tests/tests/acceptance/stream_inputs.rs)
  · [Stage lifecycle](crates/tests/cgp-concurrency-tests/tests/acceptance/handler_streams.rs)
- [x] **Save a report when its input ends.** Use one fold loop for native and
  finite inputs. Save once on success, skip the save on error, and leave the
  borrowed tail available after early exit or cancellation.
  [Report criteria](crates/tests/cgp-concurrency-tests/examples/stream_fold/tests.rs)
  · [Fold regressions](crates/main/cgp-handler-extra/tests/accumulate.rs)
  · [Cancellation at a yield](crates/tests/cgp-concurrency-tests/tests/acceptance/accumulate/yielding.rs)

### Map streams

Keep first-poll attachment in `cgp-handler-extra` and bounded scheduling in
the facade. The finite map keeps its [ordered batch behavior](crates/tests/cgp-concurrency-tests/tests/acceptance/map_collections.rs).
Use the [admission and drop contract](DESIGN.md#admission-errors-and-drop) and
[deterministic stream checks](TESTING.md#admission-and-cleanup). The HTTP report
and live site preview belong to the [workflow feature](#validate-stream-workflows).

- [x] **Attach stream sources on the first poll.** Run setup at construction,
  starting with `()`. Attach the source exactly once, even if the first poll returns
  pending. Dropping an unpolled stream releases its source without attaching it.
  The [log preview](crates/main/cgp-handler-extra/examples/log_preview.rs) composes two stages over borrowed lines.
  The [facade test](crates/tests/cgp-concurrency-tests/tests/acceptance/handler_streams.rs) covers wake and drop.
  The [construction benchmarks](crates/tests/cgp-concurrency-tests/benches/README.md#stream-construction) time setup and first delivery separately.
- [x] **Run bounded stream maps on the selected executor.**
  - **Admission and delivery.** Construct `Map::<Job>::stream(&app, tag, source)`
    with a non-unit tag. Read the `NonZeroUsize` limit once, keyed by the full
    `Map<Job, Limit>`. Missing wiring fails to compile. With unwinding enabled,
    a getter panic reaches the constructor. At limit one, a tagged map reads
    no input and submits no jobs before its first poll. Keep the second input
    queued until the first result is delivered and the caller polls again.
    At limit two, keep A pending and deliver B's success or error. Even if B finishes early, C stays
    unread through delivery and enters on the next poll. A ready job can wake
    the caller while the source is pending. Drain admitted jobs after close.
    An empty closed source starts none.
  - **Execution.** Bind the executor on the first poll. Borrow input and return
    a borrow inline. On Tokio and Smol, keep an owned `Rc` across a local await
    and send owned items to workers from a borrowed, non-`Send` source. Check
    thread placement, overlapping worker jobs, and zero application clones
    inline or one per spawned map across refills. A spawned panic raises
    `TaskFailure` as an item error and later results still arrive. A compatible map with
    a non-`Send` tag can cross threads.
  - **Ownership.** Cancel a pending `next()` and resume the same job once.
    After a borrowed `take(1)`, resume or drop the original map. An owning
    `take(1)` keeps admitted work alive through EOF until the adapter drops.
    Dropping the map releases unread inputs, undelivered results and inline
    futures. Drive each spawned executor until cleanup finishes. A result
    already delivered stays usable.
  - **Cost.** Compare throughput, CPU time, allocations and peak heap at two limits.

  [Map implementation](crates/main/cgp-concurrency/src/stream.rs) · [Admission tests](crates/tests/cgp-concurrency-tests/tests/acceptance/stream_map.rs) · [Executor tests](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/stream_map.rs) · [Ownership tests](crates/tests/cgp-concurrency-tests/tests/acceptance/stream_map/ownership.rs) · [Map benchmarks](crates/tests/cgp-concurrency-tests/benches/README.md#bounded-stream-maps)
- [x] **Compose stream maps with independent limits.** In a named `PipeHandlers`
  pipeline, give the upstream map two slots and the downstream map one using
  a named limit field. Count reads, handoffs and deliveries to show that each
  stage reaches its own limit and stays within it. Pass matches, rejections
  (`Ok(None)`) and errors under the original tag. A borrowed `take(1)` between
  maps passes one result downstream and leaves the upstream map resumable.
  [Composition tests](crates/tests/cgp-concurrency-tests/tests/acceptance/stream_map/composition.rs)

- [x] **Keep finite map results in input order.** Adapt the iterator at entry and
  share admission with the live map. With the first item blocked, later successes
  and errors free slots. Return every result in its original position.
  [Ordered refill](crates/tests/cgp-concurrency-tests/tests/acceptance/map_collections.rs)
  · [Ordering, borrowing and drop](crates/tests/cgp-concurrency-tests/tests/map_collections.rs)

### Validate stream workflows

Develop the HTTP report, live site preview and benchmark comparison on
`feat/stream-examples`. After `feat/stream-map` merges, rebase the examples
onto `origin/main` and submit them for review.

- [ ] **Extract a time series from HTTP logs.** Add a runnable facade example.
  Emit a sample before EOF. Group by event minute, method and route across
  out-of-order completions. Count malformed lines and stop on a delivered
  read error. Compare the finite summary, a single map and a named two-map
  pipe over identical source records. Drain each run. Separately demonstrate
  how an output cutoff can hide an earlier failure. Document report completion
  and the policy for retaining buckets.
- [ ] **Wire an ordinary log command.** Use an application handler to turn
  raw lines into a native stream and pass it with the seed to the report.
  Apply a wired source computer once. Show explicit selection of the inner
  tag when the outer command differs. Compare with direct report dispatch.
  Exercise a concrete application and a runtime-generic provider with
  borrowed inputs. Keep the seed out of item handlers.
- [ ] **Run the report across executors.** Run inline and on Tokio and Smol
  local and worker executors. Show the one worker declaration for the
  composed job. Keep a borrowed, non-`Send` source on the caller and verify
  actual job placement. Check transfer of a compatible complete report.
  Panic one spawned read while a sibling waits. Check the original task failure
  reaches the fold and the pending sibling is released on both runtimes.
- [ ] **Preview articles as they become ready.** Extend the downstream
  [site example](crates/tests/cgp-concurrency-tests/examples/publish_site/README.md).
  Reuse `PublishArticle` and the `Publish` tag. Pause one body, display a later
  page and an issue, ignore drafts and retain the existing ordered report.
- [ ] **Measure and document the trade-offs.** Record the
  [stream comparison](TESTING.md#stream-verification), including first-result
  latency, throughput and retained memory. Explain per-item pipes versus
  separate map stages in the public guide. Use a paused-delivery
  benchmark to report admissions and retained results. Link runnable examples and results.
  This baseline can ship before the opt-in [observability feature](#stream-observability).

**Release criteria.** Complete the four features, link downstream evidence
and run the [workspace checks](TESTING.md#local-checks-and-ci). Compare public
imports, provider inference, custom limit keys and finite behavior against v0.9.
Review selection and bounded connections with concrete callers before fixing
the public surface. Keep both the borrowed preview and an owned worker path
viable. Record remaining compatibility risks in the relevant PR.

## v0.11.0 — Stream combinators

Reuse the v0.10 entry points. Support selection and sequential consumers on
open inputs before introducing queues. Preserve finite results and code tags.
Before adding an error adapter, compare one composed item handler with two
maps and existing CGP result combinators. Try the same `StreamInput` wrapper
for sequential consumers before adding providers or shared machinery.

### Select stream results

- [ ] **Filter and transform incoming items** on `feat/stream-filter-map`.
  Add `FilterMap` in the facade. Deliver matches and errors, release a skip
  when observed and refill without waiting for an earlier call. Number inputs
  before selection when the caller needs source positions. Check cooperative
  progress on long runs of skips using the fold's wake and cancellation cases.
- [ ] **Keep items by a borrowed predicate** on `feat/stream-filter`.
  Reuse `Keep<P>` with `Filter`. Move non-cloneable matches once, release
  rejections and preserve predicate errors across the supported executors.

Ready results remain the default. Revisit input order only with a caller that
needs it. Count waiting positions, including unresolved skips, within the
stage budget. See the [publication example](DESIGN.md#publish-into-a-stream-or-router).

### Search and reduce streams

Keep sequential consumers in `cgp-handler-extra`. Test with an open source
and a borrowed tail. Account separately for work an upstream map already admitted.

- [ ] **Find the first match** on `feat/stream-search`. Stop at the first
  decisive item or predicate error. Return `None` on exhaustion.
- [ ] **Answer a predicate early.** Reuse the search loop for `Any` and `All`.
  Verify empty inputs, the first decisive answer and no speculative reads.
- [ ] **Reduce without a seed** on `feat/stream-reduce`. Reuse sequential
  accumulation. Check empty input, a singleton, a failing step and drop.

## v0.12.0 — Bounded connections

Run stages independently on `feat/bounded-stages`. A connection can absorb
a burst while its consumer is busy. Keep its capacity independent of every
map limit. Compare ordinary Rust `Stream`, `Sink` and existing bounded channels
before adding operations. Put portable task lifecycle changes in the runtime
and native mechanics in its adapters. See the [ownership example](DESIGN.md#admit-individual-stream-items).

### Connect handler stages

- [ ] **Connect two handlers with bounded capacity.** Read a positive capacity
  per connection. Forward typed values once, in order. With capacity one,
  hold the consumer and count queued items, pending sends and upstream reads.
  Prove intake pauses without accumulating waiting producers. Free one slot
  and verify progress. Drain accepted items on normal input closure.
- [ ] **Stop on downstream closure or stage failure.** Close the consumer while a send
  waits. Fail each stage in turn while its peer waits. Wake the peer, finish cleanup
  and preserve the originating error even if closing the channel also reports an error.
  Account separately for the queued value, the blocked sender's value and
  unread inputs. Compare awaiting the failed send with dropping it.
- [ ] **Cancel a blocked pipeline.** Exercise cancellation with a full channel and with
  an empty one. Wake blocked sends and receives and let the caller await termination
  of every stage. Specify the outcome when cancellation races a stage error.
- [ ] **Propagate backpressure through a map.** Hold one call pending and
  one result undelivered. Fill the upstream queue and block its producer.
  Deliver one result, poll again and admit exactly one queued item. Verify
  the producer wakes and account for each limit independently.
- [ ] **Shut down with both limits full.** Stop intake, wake peers and release
  reservations. Define which accepted values drain or are discarded. Compare
  dropping the owner with explicitly cancelling and awaiting every stage.

## v0.13.0 — Merge and route streams

Carry forward the [buffer limits](DESIGN.md#extending-beyond-finite-batches).
Count items held by the merger or router as well as items in each queue.
Pause a downstream consumer and verify upstream reads stay bounded.

- [ ] **Merge ready inputs fairly.** Poll a fixed set round-robin and preserve order
  within each stream. Wake on any ready input. Test a newly ready input alongside an
  always-ready one and serve it within one rotation. Drain closing inputs and end
  when none remain, including an initially empty set.
- [ ] **Route items to bounded outputs.** Reuse the [bounded channels](#connect-handler-stages).
  Adapt the [Partition example](crates/main/cgp-concurrency/examples/partition/main.rs)
  to move each non-cloneable item to its chosen destination after one check.
  Fill one destination and verify that the router holds one item and pauses intake while other outputs
  drain. Free a slot and verify ordered delivery exactly once. Repeat with destination
  closure and report the failure to the caller.

## Distribute jobs across workers

Tentatively v0.14 or later. A pool chooses which worker accepts a job.
Applications can already select worker execution for individual operations.

Both policies share bounded queues, transfer ownership on enqueue and use the same
shutdown path. Implement capacity-based dispatch first, then add keyed selection.
Document how pool capacity interacts with callers that run nested maps, where
each invocation has its own admission limit.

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

### Stream observability

Proposed branch `feat/stream-observability`, after the v0.10 stream examples.
An application should be able to tell why intake paused and where a report
failed. Use the [planned HTTP log report](#validate-stream-workflows)
to exercise the same handlers with different instrumentation.

**Compile-time wiring.** Follow the [executor wiring](DESIGN.md#graphs-on-workers).
In a proposed `App<R, O>`, select the executor through `R`.
`HasObserverType` selects `O` via `UseType<O>`, and the `HasObserver`
getter borrows the `observer` field via `UseFields`.
Only instrumented operations require the getter and a `CanRecord<Event>`
bound on the observer for each event they emit.

**Runtime configuration.** Each application instance supplies the observer's
state, metric settings, log filter and trace sampling policy. The application
chooses the subscriber and exporter. A stage records a typed transition
synchronously with `app.observer().record(&event)`, preserving backpressure
and ownership.

- [ ] **Account for a paused map.** Wire an in-memory observer into the
  downstream test application. Give a single map two slots on a local
  executor. Gate A, let B finish while delivery is paused, and leave C unread.
  Take a snapshot showing two admissions, one running handler, one completed
  result awaiting delivery and zero deliveries. Deliver B and poll again
  to admit C. Drain the map and reconcile three admissions with three
  deliveries and zero occupied slots. Check against independent gates and
  source-read counts. Repeat with a statically wired no-op observer and check
  the same reads and results. Add a compile-fail case for a recorder missing
  `CanRecord<Admitted>`. The ordinary map must still compile on an application
  with no observer wiring. Record completion in the job while the reader is
  idle. Record admission and delivery at the map boundary in `cgp-concurrency`.
- [ ] **Explain a failed report.** Let the application select structured
  logging and tracing providers individually or together. With both enabled,
  link the failure log to the trace of the run, stage and item that produced
  it. Feed the report a malformed line it counts and a later read that fails
  with `BrokenPipe`.
  Assert that the trace shows processing continued after the malformed line,
  identifies the failed read and shows the fold ending with the original
  `Issue::Read`. Repeat with a worker panic and check `Issue::Task` retains
  its `TaskFailure`. Capture structured fields in memory and show one rendered
  diagnosis. Use bounded labels such as stage, executor and outcome for metrics.
  Keep per-run and per-item IDs in diagnostics and omit raw log lines by default.
  Give two instances of the same observer type different log filters. Sample
  every trace on one and none on the other. Assert the expected logs and spans
  for each, identical metric counts with counters enabled, and the same report error.
- [ ] **Follow work across executors and drop.** Interleave two reports with
  the same tag. Capture the parent for each submission and verify each item
  keeps its report's trace across an await, inline and on Tokio and Smol local
  and worker executors. Check transfer bounds at worker submission and exercise
  a local observer holding an `Rc`. Drop a pending `next()` with one item
  admitted, resume and trace its delivery once.
  Then drop the map with work outstanding. For spawned jobs, distinguish the
  abort request from later cleanup confirmed by a drop guard. Close each report
  span once on success, failure or owner drop. Compare enabled and disabled
  runs for the same results, admissions and cleanup. Preserve Rust 1.89, CGP
  v0.8, the `no_std` facade, borrowed sources and local non-`Send` values.
- [ ] **Quantify the cost of observation.** Run three paths through the
  [planned construction, fold, map and HTTP benchmarks](TESTING.md#compare-stream-costs)
  on the same revision, with matching inputs, executor, limits and consumer.

  | Path | What is measured |
  | --- | --- |
  | Uninstrumented | Run the original v0.10 pipeline without observer hooks. This is the baseline. |
  | No-op | Run the instrumented pipeline with a statically selected observer whose `record` does nothing. The difference from baseline includes any eager timestamp reads or event construction. |
  | Enabled | Run the same instrumented pipeline with an in-memory metrics provider counting each event. The difference from no-op measures the added cost of recording. |

  Validate all three outputs outside the timing window. Cross-check enabled
  counters against independent fixture counts for fold steps, map admissions
  and deliveries. Verify zero source attachments on unpolled drop and one
  after a pending first poll. Keep collection inside the measured operation
  and format or export afterward.
  Report setup and first-result latency, drain throughput and process CPU.
  Profile allocations, peak and retained heap separately. Check that the
  static no-op preserves the baseline's zero-allocation cases.

When [bounded connections](#connect-handler-stages) land, extend the paused-map
case with a full queue and a blocked sender. Show which limit stopped intake
and which dequeue or delivery allowed it to resume. Keep durable run history,
retries and checkpoints with [workflow orchestration](#workflow-orchestration).

### General handler adapters

Schedule these proposals with the application or handler change that needs
them. Keep them usable without concurrency and check
[upstream alternatives](DESIGN.md#general-handler-adapters).

#### Compose a named report

- [ ] **Revisit `WithStreamInput`** on `feat/stream-reports` if several
  applications repeat the same forwarding handler. Compare with the
  [ordinary log command](DESIGN.md#one-pipeline-for-a-live-feed-and-a-report).
  The prototype passed a named stage to the consumer, which excluded handlers
  requiring native streams. Check whether an adapter can preserve native
  consumers, borrowing, tag selection and transfer without widening `Fold`
  or exposing construction details at the call site.

#### Bind values to a context

- [ ] **Evaluate general binding** on `feat/bound-values` when a separate
  caller needs repeated ad hoc dispatch under one tag. Compare the
  [binding prototype](DESIGN.md#bind-a-value-to-its-context) with direct
  calls and fixed CGP composition. Test borrowed outputs, tag selection,
  failure propagation, value changes and transfer of a compatible binding.
  Keep this independent of the stream return type. Consider upstream CGP
  before publishing the adapter.

#### Convert and dispatch

- [ ] **Convert a pipeline value.** Use Rust conversions in `ConvertTo<T>` and
  `TryConvertTo<T>`. Reuse [CGP promotion](DESIGN.md#adapting-a-computation-to-a-handler)
  when the error already matches. Exercise `RaiseResult` with a distinct source
  error. Verify that success reaches the next stage and conversion failure
  preserves the cause and stops the pipe.
- [ ] **Dispatch a variant.** Demonstrate the [upstream matcher aliases](DESIGN.md#dispatch-by-variant)
  in a downstream example. Route distinct payloads by type and two variants of
  the same type by field. Preserve the code tag, run only the selected handler
  and propagate its error. Add a public adapter only for a remaining caller need.

#### Initialize a fold

- [x] **Compare the two fold initializers.** The
  [summary](crates/tests/cgp-concurrency-tests/examples/publish_summary.rs)
  starts with empty counters. The [site report](DESIGN.md#publishing-a-site)
  needs a section name from outside the results. Keep both initializers
  local. Revisit a shared adapter if another caller repeats the setup.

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

Introduce `crates/main/cgp-workflow` when applications share a concrete need
across attempts or runs. Schedule its first release with a caller and tests.
Keep domain decisions and storage bindings in the application.

- [ ] **Observe a run.** Report start, progress and one terminal outcome per
  workflow run. Reuse [stream diagnostics](#stream-observability) when a step
  consumes a stream. Exercise overlapping runs and verify their histories stay separate.
- [ ] **Retry a failed operation.** Let the application classify failures and
  set an attempt limit. Verify success after a retry, immediate propagation
  of a permanent error and cancellation before the next attempt.
- [ ] **Resume from a checkpoint.** Use application-provided storage. Interrupt
  a run after one completed step, restore its result and continue. Specify
  when an interrupted effect may run again and how callers prevent duplicates.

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
- [x] [Bound join storage](crates/main/cgp-concurrency/src/group/branches.rs) to one pending future or completed result per branch.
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
- [x] [Declare `SendHandler` forwarding](crates/main/cgp-concurrency/src/send_handler.rs) in one line for custom handlers and [use `ReturnInput` directly on workers](crates/main/cgp-concurrency/examples/fork.rs).
- [x] [Measure and reduce CPU and memory per task](crates/tests/cgp-concurrency-tests/benches/README.md#fork-handlers-baseline) for 1,000 and 10,000 children across spawn, join, cancel-and-drain, and abort-on-drop.

## v0.4.0 — Map collections

The bounded batch example admits two jobs at a time. [Design decision](DESIGN.md#map-finite-collections)

- [x] **Own a bounded batch in the caller’s task.** Use the facade to drive a
  finite iterator with borrowed inputs and non-`Send` handlers. With both
  slots occupied, leave the third item unread. Empty input returns an empty vector without
  starting a handler. A pending singleton wakes and returns one result. Require a positive limit and release batch resources on drop.
  The [refill loop](crates/main/cgp-concurrency/src/batch/mod.rs) adapts CGP `afa7224a` and keeps one result slot per admitted input. The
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
