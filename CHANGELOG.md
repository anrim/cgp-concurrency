# Changelog

Each entry records the change in that version. Its requirement links describe the current contract under the relevant caller need. The original task checklists and test receipts for v0.1 through v0.10 are preserved at the v0.10 tag. [Tagged task records](https://github.com/anrim/cgp-concurrency/blob/v0.10.0/TASKS.md) · [Planning](docs/ROADMAP.md)

## Unreleased

### Put a queue between two stream stages

[Define a bounded pipeline once](docs/REQUIREMENTS.md#need-stream-queue "Addresses")
with [`stream::Queue<Map<Decode>, Map<Report>>`](docs/REQUIREMENTS.md#req-declare-queued-stages "Delivers").
The application selects the executor through `AsyncExecutorComponent`
and supplies a `queue_capacity: NonZeroUsize` field by default.
The [log reader](crates/main/cgp-concurrency/examples/queue.rs) can read
a valid status after a bad line while the feed stays open.
Set [queue capacity](docs/REQUIREMENTS.md#req-configure-a-stream-queue "Delivers")
independently of each map’s limit. A custom getter can select another field.
Use [`Logs::start`](docs/REQUIREMENTS.md#req-start-a-stream-queue "Delivers")
to keep the connection owner for reading, waiting and cancellation.
Place [`Logs` in a pipe](docs/REQUIREMENTS.md#req-compose-a-stream-queue "Delivers")
to take input from one stage and send the queue’s results to the next,
including another queue. Nest queues and call `start` on the outer one
to cancel all stages together or check for a failure in either queue.

### Read from two connected stages inline

[`stream::connect(capacity, source).start(&app, consumer)`](crates/main/cgp-concurrency/examples/connect_inline.rs)
lets a caller read results while the source stays open. Choose a positive
queue capacity. The connection holds at most one more item waiting to enter
the queue. Polling the reader drives both stages without a runtime binding.
Drop a pending read to pause, or drop the owner to release both inline stages
and their queued and pending items immediately.
Long ready feeds yield before exhaustion. A borrowed source can resume at
its first unread item.
[Caller need](docs/REQUIREMENTS.md#need-connected-stages "Addresses") · [Queue capacity](docs/REQUIREMENTS.md#req-bound-the-queue-between-stages "Delivers") · [Resumable read](docs/REQUIREMENTS.md#req-resume-a-connection-read "Delivers") · [Inline owner drop](docs/REQUIREMENTS.md#req-release-a-dropped-connection "Delivers") · [Forwarding responsiveness](docs/REQUIREMENTS.md#req-yield-during-continuous-forwarding "Delivers")

### Drain a closed feed while another stays live

Use [`futures_util::stream::select`](crates/main/cgp-concurrency/examples/drain_feeds.rs)
to read two inline connections. Closing one feed drains its queued records
and leaves the other live. Each owner's `wait()` borrows it until the
wait finishes or is dropped. Interrupt a pending wait to read the last
result, then resume to collect `Drained` once after both stages exit.
If the [consumer exits early](docs/REQUIREMENTS.md#req-report-early-consumer-exit "Delivers")
with input outstanding, the outcome is `ConsumerEndedEarly`.
[Caller need](docs/REQUIREMENTS.md#need-connected-stages "Addresses") · [Normal drain](docs/REQUIREMENTS.md#req-finish-a-bounded-connection "Delivers") · [Independent feeds](docs/REQUIREMENTS.md#req-drain-feeds-independently "Delivers") · [Read the last result](docs/REQUIREMENTS.md#req-stop-waiting-for-unread-output "Delivers") · [Resume a wait](docs/REQUIREMENTS.md#req-resume-a-connection-shutdown-wait "Delivers")

### Run connected stages using the application’s executor

Use the same `AsyncExecutorComponent` binding as `Map` and `Join`.
Start a source with `stream::connect(capacity, source).start(&app, consumer)`
or explicit stages with `stream::connect_with(capacity, producer).start(&app, consumer)`.
A [nested map](crates/main/cgp-concurrency/examples/connect_map.rs) can
use its own application context. Import `Connection` for the borrowed wait.

Wire [`LocalExecution`](crates/main/cgp-concurrency/examples/connect_owned.rs)
with a `CanSpawnLocalTask` binding or `WorkerExecution` with
`CanSpawnTask`. Both stages progress while the executor runs. The consumer
holds one unread output. Resume reading to let it continue, or drop the
owner to request abort. A borrowed wait observes both exits and returns
the outcome once.
[Caller need](docs/REQUIREMENTS.md#need-connected-stages "Addresses") · [Execution selection](docs/REQUIREMENTS.md#req-select-connection-execution "Delivers") · [Independent progress](docs/REQUIREMENTS.md#req-advance-owned-stages-while-reading-pauses "Delivers") · [Queue capacity](docs/REQUIREMENTS.md#req-bound-the-queue-between-stages "Delivers") · [Independent feeds](docs/REQUIREMENTS.md#req-drain-feeds-independently "Delivers") · [Resume a read](docs/REQUIREMENTS.md#req-resume-a-connection-read "Delivers") · [Resume a wait](docs/REQUIREMENTS.md#req-resume-a-connection-shutdown-wait "Delivers") · [Owner drop](docs/REQUIREMENTS.md#req-release-a-dropped-connection "Delivers")

### Bound a live map on either side of the queue

Use [`Map::<Job>::owned(app, tag)`](crates/main/cgp-concurrency/examples/connect_map.rs)
with `stream::AttachStream` to move a tagged map into either stage.
The application's `AsyncExecutorComponent` controls the calls. Set the map
limit independently of queue capacity. A later record can finish first,
and an item error leaves the connection open. A full queue holds back
the upstream map after one pending send.

Maps, folds, searches and connection forwarding now share
[`CooperativeReads`](crates/main/cgp-handler-extra/src/stream.rs).
Custom stages can use `stream::CooperativeReads.attach(source)` through
the facade prelude to yield during long runs of ready items. Existing
applications need no new bindings.
[Caller need](docs/REQUIREMENTS.md#need-connected-stages "Addresses") · [Normal drain](docs/REQUIREMENTS.md#req-finish-a-bounded-connection "Delivers") · [Independent limits](docs/REQUIREMENTS.md#req-bound-adjacent-stages-independently "Delivers") · [Upstream pause](docs/REQUIREMENTS.md#req-pause-a-producer-with-a-result-waiting "Delivers") · [Item errors](docs/REQUIREMENTS.md#req-continue-past-a-connected-item-error "Delivers")

### Recover a blocked send when the consumer exits

Use [`stream::connect_with`](crates/main/cgp-concurrency/examples/recover_send.rs)
to recover an unsent record or drop the blocked send to release it.
Run inline or use the same local or worker task bindings as an owned
connection. The wait returns `ConsumerFailed(error)` or `ConsumerEndedEarly`
once both stages exit. `stream::connect` treats every output as data.
Dropping the consumer’s input immediately releases queued records, even
when the consumer still has a final result to deliver.
Dropping a blocked `StageSender::forward` releases the pending item.
Reuse the sender to continue from the borrowed source while the consumer stays open.
[Caller need](docs/REQUIREMENTS.md#need-connected-stages "Addresses") · [Producer wake](docs/REQUIREMENTS.md#req-wake-the-peer-after-a-stage-fails "Delivers") · [Early exit](docs/REQUIREMENTS.md#req-report-early-consumer-exit "Delivers") · [Send recovery](docs/REQUIREMENTS.md#req-recover-from-an-abandoned-connection "Delivers") · [Resume a wait](docs/REQUIREMENTS.md#req-resume-a-connection-shutdown-wait "Delivers") · [Original cause](docs/REQUIREMENTS.md#req-report-the-first-terminal-cause "Delivers") · [Resume forwarding](docs/REQUIREMENTS.md#req-resume-interrupted-forwarding "Delivers")

### Keep delivered records when the producer fails

Call [`output.fail(error)`](crates/main/cgp-concurrency/examples/producer_failure.rs)
to stop the consumer and release queued and undelivered work. Readers and
external destinations keep the records they received. Resume a borrowed
wait for `ProducerFailed(error)` once both stages exit. The existing
inline, local and worker bindings apply.
[Caller need](docs/REQUIREMENTS.md#need-connected-stages "Addresses") · [Consumer wake](docs/REQUIREMENTS.md#req-wake-the-peer-after-a-stage-fails "Delivers") · [Release pending work](docs/REQUIREMENTS.md#req-release-pending-work-after-producer-failure "Delivers") · [Resume a wait](docs/REQUIREMENTS.md#req-resume-a-connection-shutdown-wait "Delivers") · [Original cause](docs/REQUIREMENTS.md#req-report-the-first-terminal-cause "Delivers")

### Cancel without draining unread output

Call [`owner.as_mut().request_cancel()`](crates/main/cgp-concurrency/examples/cancel_connection.rs)
to stop both stages and release unread work. Use `cancel().await` to also
wait for cleanup. If interrupted, resume with `wait()` to collect `Cancelled` or the earlier
outcome once both stages exit. Delivered records stay with the caller.
Cancellation and producer failure both stop a filter from taking another
queued record, even within the current poll.

[Caller need](docs/REQUIREMENTS.md#need-connected-stages "Addresses") · [Unread output](docs/REQUIREMENTS.md#req-stop-waiting-for-unread-output "Delivers") · [Resume a wait](docs/REQUIREMENTS.md#req-resume-a-connection-shutdown-wait "Delivers") · [Blocked stages](docs/REQUIREMENTS.md#req-stop-a-blocked-connection "Delivers") · [Release work](docs/REQUIREMENTS.md#req-account-for-items-after-cancellation "Delivers") · [First cause](docs/REQUIREMENTS.md#req-report-the-first-terminal-cause "Delivers")

## v0.11.0 — 2026-12-15

### Run more than one request at once

The [build approval example](crates/main/cgp-concurrency/examples/graph_checks.rs)
runs the same dependency graph for multiple requests on the inline executor.
A singleton yields the same approval as a direct call. With `map_limit` set to
two, the caller receives B’s approval while A waits for smoke, then A’s
approval on the same open feed. If A’s scan rejects its build, A finishes
its admitted smoke check and yields its policy error. B can still earn approval.
After dropping a pending read and closing the request sender, the caller can
resume the map and receive both admitted graphs’ outcomes before EOF.
Each graph applies its own node limit to its ready nodes.
[Caller need](docs/REQUIREMENTS.md#need-concurrent-graphs "Addresses") · [Independent outcomes][Isolate overlapping graph requests] · [Request and step limits][Bound graph requests and steps independently]

[Limit examples](docs/DESIGN.md#scope-of-concurrency-limits) · [Singleton latency and allocations](crates/tests/cgp-concurrency-tests/benches/README.md#singleton-approval) · [Overlapping graph throughput](crates/tests/cgp-concurrency-tests/benches/README.md#overlapping-approvals)

Dropping the owning map releases blocked inline nodes and the values held for
their dependents. For local and worker tasks on Tokio and Smol, drop requests
abort. Keep the executor running to finish cleanup. To cancel cooperatively,
supply a parent token with `GraphScope::from_token`, close the request feed,
and signal the token. Keep reading the map as each cancelled run drains its
admitted nodes. The default runner preserves a previously recorded handler
failure and otherwise reports cancellation.
[Draining][Drain accepted requests after input closes] · [Cancellation][Cancel overlapping graphs together] · [Owner drop][Drop a stream of active graphs]

The same seven request behaviors are verified inline and on Tokio and Smol
local and worker executors. [Mapped graph checks](docs/TESTING.md#mapped-graph-requests)

In the inline benchmark, sending one request through a stream used three more
allocations than calling the graph directly. With one response released each
time the reader stalled, raising the request limit from one to two increased
throughput from 537,780 to 554,870 approvals per second.
[Measurement need](docs/REQUIREMENTS.md#need-performance "Addresses") · [Single request][Measure the cost of a single graph request] · [Throughput][Compare graph concurrency limits] · [Workload and results](crates/tests/cgp-concurrency-tests/benches/README.md#mapped-request-graphs)

## v0.10.0 — 2026-12-12

### Stream-native combinators and pipelines

[Preparing and polling an identity pipeline][Avoid extra storage when adapting a source] takes zero heap allocations for the measured owned stream.

A tagged pipeline can now [process one request, a batch of requests, or an open
feed](docs/REQUIREMENTS.md#need-open-stream "Addresses") with the same handler. Pass `stream::once(request)`, `stream::iter(requests)`,
or a stream directly. [Each item is one request][Accept a native stream], even when the item is itself a
collection. Named sources convert once and prepared stages [attach on the first
poll][Attach the source on first poll]. [Source and stage example](crates/main/cgp-handler-extra/examples/log_preview.rs)

- [Fold and reduce inputs in order][Read one item per fold step]. `Find`, `Any`, and `All` can return while the
  feed is open. [An early decision or error][Stop at the decisive item] leaves the tail of a borrowed source
  available to its caller. Long runs of [immediately ready items yield][Yield during long folds] before
  the next read. [Wired fold](crates/tests/cgp-concurrency-tests/examples/stream_fold/main.rs) · [Search](crates/main/cgp-handler-extra/examples/search.rs)
- Use `Map`, `Filter`, or `FilterMap` [with a concurrency limit][Bound outstanding map items] on inline, local,
  or worker executors. Call `stream` to [receive ready values and errors][Deliver ready map results], or
  `compute_async` to collect results [in input order after the source closes][Collect results in input order] and
  admitted work drains. `CollectMap` names the ordered map use case. [Long runs
  of skipped items][Yield during long runs of skips] and immediately ready ordered collections yield so the
  caller can cancel. [HTTP report](crates/tests/cgp-concurrency-tests/examples/http_logs/main.rs) · [Live site preview](crates/tests/cgp-concurrency-tests/examples/publish_site/README.md)

On an open feed, a [ready match or predicate error][Deliver ready matches and errors] can arrive while an earlier check waits. A caller can [interrupt a read and resume the stream][Resume an interrupted stream read]. [Dropping the owner][Stop a mapped stream] stops intake and requests abort of spawned calls.

The facade prelude now selects stream-input providers. To [keep an existing
iterable pipeline][Preserve iterable imports], import its providers from the crate root. Ordinary
`Computer`, `AsyncComputer`, and `Handler` nodes still process one request per
invocation. [Stream input and migration](docs/DESIGN.md#stream-inputs)

The three stream changes also migrated the workspace examples. HTTP reports agree on event buckets and malformed rows when fed the same records. The migration caught regressions in ordered collection and optional header handling. [Stream output][Read and compose a live output stream] · [HTTP acceptance](crates/tests/cgp-concurrency-tests/tests/acceptance/http_logs.rs) · [Tagged migration inventory](https://github.com/anrim/cgp-concurrency/blob/v0.10.0/TESTING.md#migration-progress-on-the-integration-candidate)

## v0.9.0 — 2026-12-08

### Combinators

You can now filter a batch, search or summarize its items, and [decide which
handler runs next](docs/REQUIREMENTS.md#need-routing "Addresses"). The [site preview](crates/tests/cgp-concurrency-tests/examples/publish_site/README.md)
combines these operations to [select approved revisions](docs/REQUIREMENTS.md#need-search "Addresses"), validate titles and
render pages. It processes up to six articles at once and [reports pages and
errors in input order](docs/REQUIREMENTS.md#need-ordered-report "Addresses").

### Filter finite batches

- [`Filter<P>`](crates/main/cgp-concurrency/examples/filter.rs) borrows each
  item to check it and [returns matching items without cloning them][Route an item to one handler].
- [`FilterMap<H>`](crates/main/cgp-concurrency/examples/filter_map.rs) lets
  the handler transform an item or skip it. Only `Ok(None)` is omitted.

[Both keep errors in input order][Collect results in input order]. Use the same `AsyncExecutorComponent`
binding and `map_limit` as `Map`, or select a [limit per stage][Bound each nested map independently]. The limit
bounds active calls. The batch collects its results before returning.
Call `filter` or `filter_map` directly, or [dispatch by code tag][Dispatch a pipeline by its code tag] through `AsyncComputerComponent`. For worker execution with `Filter`, check `Keep<P>`
with `impl_send_handler!`.

### Compose handlers in the calling task

The new [`cgp-handler-extra` crate](crates/main/cgp-handler-extra/README.md)
extends upstream CGP. Its handlers forward the code tag and need no executor
binding. [Add the crate directly][Support the declared Rust and runtime combinations] to use these operations.

- `Keep<P>` [returns `Ok(Some(item))` for a match][Route an item to one handler] and `Ok(None)` otherwise.
  Predicate errors pass through unchanged.
  Use `PromoteRef` to adapt a handler that takes a reference.
- [`Fold` and `Reduce`](crates/main/cgp-handler-extra/examples/accumulate.rs)
  [combine items in order][Fold or reduce an empty stream]. `Fold` starts with a supplied value. `Reduce`
  starts with the first item and returns `Ok(None)` for empty input.
- [`Find`, `Any` and `All`](crates/main/cgp-handler-extra/examples/search.rs)
  [stop at the first decisive answer or error][Stop at the decisive item]. Pass a mutable iterator
  reference to keep the unread items. [Empty-input results][Search empty input]
- [`BranchHandlers`](crates/main/cgp-handler-extra/examples/branch.rs)
  checks one predicate and [moves the input to the selected handler][Route an item to one handler].
  Both branches return the same output type.
- [`Validate`](crates/main/cgp-handler-extra/examples/validate.rs) passes
  accepted inputs through unchanged. Supply a `Computer` and `CanRaiseError`
  to [turn rejected inputs into application errors][Return a validation error]. Predicate errors pass
  through unchanged.

### Examples and compatibility

- The [publishing summary](crates/tests/cgp-concurrency-tests/examples/publish_summary.rs)
  combines `Filter` and `Fold`. Four more examples show how to
  [pair](crates/main/cgp-concurrency/examples/zip/main.rs),
  [expand](crates/main/cgp-concurrency/examples/flat_map/main.rs),
  [partition](crates/main/cgp-concurrency/examples/partition/main.rs) and
  [process](crates/main/cgp-concurrency/examples/for_each/main.rs) items
  [with existing handlers](docs/REQUIREMENTS.md#need-grouping "Addresses"). The pairing example [rejects unequal lengths before reading either list][Pair equal-length inputs].
- In the bounded-inbox example, closing the receiver lets the sender [recover the unsent item][Recover an unsent item] and retain the unread tail. Dropping the pending send [releases the undelivered item][Release undelivered items].
- The [facade reorganization](docs/DESIGN.md#inside-the-concurrency-facade)
  [preserves existing imports and executor bindings][Preserve iterable imports]. The crate root and
  prelude now also export `Filter`, `FilterMap` and `Keep`.
  Rust 1.89 and upstream CGP v0.8.0 remain supported.

The log expansion example removed a temporary vector per log. The partition example reduced peak heap from 8 to 7 MiB at 131,072 inputs. [Log expansion][Expand log files into lines] · [Grouping][Preserve original positions when grouping items] · [Measurements](crates/tests/cgp-concurrency-tests/benches/README.md#results-across-combinators)

## v0.8.0 — 2026-12-07

### Graphs on workers

Spawned graph steps [report task failures through the application’s error conversion][Report a spawned handler failure].

Independent nodes of one graph can now [run simultaneously on different Tokio
or Smol worker threads][Run independent work on worker threads]. Define the graph once and [choose where its nodes run](docs/REQUIREMENTS.md#need-execution-placement "Addresses")
through CGP wiring. The same choice applies to joins, default parallel groups
and bounded maps. Sequential stages in a CGP pipe still run in order in the
task that owns the pipe. [Execution contracts](docs/DESIGN.md#design-goals)

### Breaking changes

- Bind `AsyncExecutorComponent` on application contexts that use `Join`, default
  `ParallelHandlers`, `Map` or graphs. Choose `InlineExecution` for [borrowed
  inputs and futures polled by the caller][Poll borrowed work inline], `LocalExecution` for [owned tasks that
  can hold `Rc`][Run owned work on a local executor], or `WorkerExecution` for tasks that can move between threads.
- For spawned branches, provide a cloneable context, raise task failures through
  `CanRaiseError<TaskFailure>` and wire `LocalTaskSpawnerComponent` or
  `TaskSpawnerComponent` to the corresponding spawner. [Rust checks `Send` on
  each worker operation][Run independent work on worker threads]. A command tag can be non-`Send` when the future and
  transferred values meet the worker bounds.
- Bind `HandlerGraphRunnerComponent` for graph scheduling with any executor.
  [The runner controls admission limits and dependency order][Replace a group or graph runner]. Custom runners
  that support all three executors take `ValidatedGraph<'_, Error, App::Executor>`.
  [Custom runners](crates/main/cgp-concurrency/README.md#write-a-custom-graph-runner)

### Sharing, nesting and cancellation

- [Share a root][Move or share graph outputs] and [nest the same graph][Reuse a graph as one operation] across all three providers. Use
  `WithGraphScope` for composition. A moved worker result needs `Send`.
  Sharing it through `Arc` also requires `Sync`.
  [Registration guide](crates/main/cgp-concurrency/README.md#one-graph-with-three-executors)
  · [Parallel graph](crates/main/cgp-concurrency/examples/parallel_graph.rs)
- Submit a graph coordinator or its enclosing pipe [as one owned `Fork` job][Collect each job outcome] on Tokio or Smol.
  Wire the executor on the child context. For a worker job, check the entire
  graph or pipe with `impl_send_handler!`. The caller can drop the
  submitting context before joining.
  [Worker graph example](crates/main/cgp-concurrency/README.md#fork-a-graph-as-one-owned-job)
- Connect a cancellable group to its graphs with `GraphScope::from_token(token)`
  on the child context. Calling `tasks.cancel()` [signals the group immediately][Stop a group of jobs].
  Await the join to drain admitted nodes after [nested admission stops][Cancel a graph scope]. Each
  graph [preserves any failure it recorded before cancellation][Drain active steps after failure]. Spare
  output handles can outlive the run without retaining unused values.
  [Cancel a worker graph](crates/main/cgp-concurrency/README.md#cancel-a-worker-graph)
- Keep the [same Hypershell alias][Select graph outputs in Rust and Hypershell], command bindings and `limit_from` key across
  all three providers. Use `impl_send_handler!` to check one worker operation
  or group several `(Code, Input)` pairs under the same context and provider.
  Hypershell commands use `UseContext`.
  [Hypershell guide](crates/main/cgp-concurrency/README.md#declare-a-graph-with-hypershell)

## v0.7.0 — 2026-12-06

### Composable concurrency

Compose a pipe once and let each application [choose how its parallel stages run](docs/REQUIREMENTS.md#need-execution-policy "Addresses").
Use `ParallelHandlers` for several checks on one input, `Map` for a finite batch
and `Fork` for owned jobs that the caller can await later.

### Breaking changes

- Rename `JoinHandlers<Jobs>` to `Join<Jobs>` in imports and CGP bindings.
  [`Join::join`](crates/main/cgp-concurrency/README.md#join-typed-handlers)
  still takes one input per handler and [returns every result in declaration order][Join results in branch order].
- Replace `BoundedParallel<H, N>` with [`Map<H>`](crates/main/cgp-concurrency/README.md#map-collections).
  Move `N` into the context as `map_limit: NonZeroUsize`. Each invocation
  [reads its limit once][Bound each nested map independently] and retains results in input order. Use
  [`Map<H, Limit>`](crates/main/cgp-concurrency/README.md#choose-a-limit-per-stage)
  to select a different limit per stage.

### Parallel stages and owned jobs

- Run several branches on one input with [`ParallelHandlers<Jobs>`](crates/main/cgp-concurrency/README.md#run-parallel-branches-in-a-pipe).
  The default `Join` waits for every branch. Each extra branch [needs one input clone][Limit copies when starting branches]. The pipe receives the ordered outputs
  or stops on the [first error in declaration order][Report the first listed branch error].
  [Container release example](crates/main/cgp-concurrency/examples/build/README.md)
- Let the application [select execution per stage](crates/main/cgp-concurrency/README.md#choose-how-parallel-branches-run)
  with `ParallelHandlers<Jobs, UseContext>`. For branches with different
  dependencies, the [two-root graph](crates/main/cgp-concurrency/examples/graph_checks.rs)
  [starts each check as soon as its own inputs are ready][Start steps with satisfied prerequisites].
- Choose jobs at the call site with [`Fork::<Jobs>::fork`](crates/main/cgp-concurrency/README.md#fork-handlers).
  The application [selects a spawner and child context][Choose where to submit a group] per job list. Existing
  parent methods and both built-in spawners' `::on(runtime)` constructors remain available.
- Use [`try_fork`](crates/main/cgp-concurrency/README.md#fallible-submission) for
  fallible admission. On refusal the built-in spawners [abort and drain accepted
  children][Clean up a partially accepted group]. Use `fork_cancellable` for a fresh token or `fork_cancellable_with`
  to [share cancellation across groups][Stop a group of jobs].
- Custom parallel providers and fork spawners [declare their ordered jobs][Replace a group or graph runner] with
  `ExecutesHandlers<Jobs>`. Rust checks the result type at each position.
  Generic callers can name the fork outcome product with
  [`ForkOutcomes`](crates/main/cgp-concurrency/README.md#handler-traits).

## v0.6.0 — 2026-12-06

### Graph Handlers

[Run a typed dependency graph](docs/REQUIREMENTS.md#need-graph-execution "Addresses") directly or use it as [one stage in `PipeHandlers`](docs/REQUIREMENTS.md#need-graph-reuse "Addresses").
Each node can start as soon as [its own prerequisites finish][Start steps with satisfied prerequisites] and a slot is free.
Graphs can borrow caller data and run without a Tokio or Smol adapter.

- **Connect handlers.** Build a `HandlerGraph` with `root` and `then`. Move one
  output or an ordered product into the next handler, use `share()` for [multiple
  readers][Move or share graph outputs], or use `order` to wait without passing a value.
  Request just the outputs you need and [receive them in the order you chose][Return requested outputs in caller order]. [Run a graph](crates/main/cgp-concurrency/examples/run_graph.rs)
- **Validate before starting work.** Rust checks [input types][Check graph input types] and [ownership][Prevent a second move].
  Before any handler starts, [the graph rejects cycles][Reject invalid graphs before execution], unknown nodes, references
  to another graph and a zero limit.
  [Validation example](crates/main/cgp-concurrency/examples/validate_graph.rs)
- **Compose and configure graphs.** Use `GraphHandlers<Definition>` in a pipe or
  [as a nested node][Reuse a graph as one operation]. Select the runner through `HandlerGraphRunnerComponent`.
  Each invocation has its own concurrency limit. A nested graph occupies [one
  slot in its parent][Hold a parent slot for a nested graph]. A custom runner that returns success early produces an [incomplete-run error][Reject incomplete graph runs]. [Pipeline example](crates/main/cgp-concurrency/examples/graph_stage.rs)
- **Declare graphs in Hypershell.** Use `#[graph]` with `hypershell! { Graph[...] }`.
  Set `limit = N` or use `limit_from = Provider` to [read a positive limit from
  the application once per run][Set one limit per graph run]. The macro supports [renamed Cargo dependencies][Allow a renamed dependency].
  [Hypershell example](crates/main/cgp-concurrency/examples/hypershell.rs)
- **Handle failure and cancellation.** On the first error, the default runner
  starts no further nodes, [waits for active handlers and returns that error][Drain active steps after failure].
  Use `run.cancel().await` to request cancellation and wait for cleanup. Graph
  scopes [propagate cancellation to nested runs][Cancel a graph scope]. Dropping the run [releases
  graph-owned futures and values][Release a dropped graph run]. [Cancellation example](crates/main/cgp-concurrency/examples/cancel_graph.rs)

**For users of the development branch.** Replace `Dag<Definition>` with
`GraphHandlers<Definition>`, `#[dag]` with `#[graph]` and `Dag[...]` with
`Graph[...]`. The [migration guide](https://github.com/anrim/cgp-concurrency/blob/v0.6.0/crates/main/cgp-concurrency/README.md#migrating-graph-providers)
lists the corresponding CGP runner and component names.

## v0.5.0 — 2026-11-30

- Draining [discarded blocking work reports `Panicked`][Distinguish task outcomes] if dropping the closure unwinds.
  Any reserved slot is released before the outcome is delivered. Ignoring the owner
  returned by `unblock` now warns that dropping it requests cancellation. [Blocking contract](docs/DESIGN.md#blocking-work)
- [Drive borrowed, non-`Send` futures][Wait for borrowed async work] with `app.block_on(future)`. [Offload owned closures][Offload a blocking call] with
  `app.unblock(work)`. On Tokio and Smol, `executor.with_blocking(slots)?` adds a positive
  limit to a worker or local executor. Its `blocking_pool()` handles [share that limit on
  queued and running closures][Bound blocking pool occupancy]. [Cancelling a queued operation][Cancel queued blocking work] can prevent it from starting. A completed file read preserves the [original I/O error][Return the original file error]. [Blocking operations](crates/main/cgp-concurrency/README.md#offload-a-blocking-closure)
- Wire either blocking component to the adapter's `BlockingProvider`, or [forward individual
  spawn and blocking operations](docs/REQUIREMENTS.md#need-execution-policy "Addresses") to the selected runtime with `UseRuntime`. `SpawnOnTokio`
  accepts a `Runtime` or `Handle`, so one runtime field can serve worker spawn and both
  blocking operations. [Tokio wiring](crates/rtes/cgp-concurrency-tokio/README.md#wire-a-worker-provider)
- Spawn with `executor.spawn(future)` on either adapter's `Executor` or `LocalExecutor`, or
  use `cgp_concurrency::tokio::spawn` inside Tokio. Call `owner.cancel().await` to [signal
  and drain][Cancel a task and resume a wait]. `TaskOutcome::into_result()` propagates task failure while [preserving the
  application's result][Distinguish task outcomes]. [Spawn owned tasks](crates/main/cgp-concurrency/README.md#spawn-owned-tasks)
- Use `JoinHandlers::join`, `BoundedParallel::map`, and `SpawnLocalTasks::on` or
  `SpawnWorkerTasks::on` directly. Fork contexts now [drive their executor with `parent.block_on`][Wait for borrowed async work].
  Example targets are `spawn`, `join`, `fork`, `map`, and `unblock`. [Run the examples](README.md#run-the-examples)

## v0.4.0 — 2026-11-30

This release targets CGP v0.8.0 and requires Rust 1.89 or later.

### Handler operations

- [Map one handler over a finite collection](docs/REQUIREMENTS.md#need-ordered-report "Addresses") with `BoundedParallel<Branch, LIMIT>`. [Items can
  borrow local data][Poll borrowed work inline]. The caller’s task drives up to `LIMIT` items at once. A success or error
  frees a slot for the next item. The caller can [stop the batch by dropping it][Stop an ordered batch]. The caller gets [one typed result per input][Collect results in input order], in input
  order. [Map collections](crates/main/cgp-concurrency/README.md#map-collections)

The release also checks the [size of an inline join][Bound the size of an inline join] as the number of branches grows.

### Provider changes and migration

- Custom task owners now implement [cancellation and abort independently][Choose how to stop a task]. Migrate a manual
  `TaskHandle<T>` implementation by wiring both components. Owners backed by `TaskControl`
  can implement `AsRef<TaskControl>` and select `UseTaskControl` for both. [Owner wiring](crates/rtes/cgp-concurrency-runtime/README.md#implement-a-native-handle)
- [Choose local and worker spawners independently][Choose where to submit a group]. Use `SpawnOnTokio` or `SpawnOnSmol` for
  native submission, or `SpawnOnRuntime` to forward to the application's runtime adapter.
  [Runtime wiring](crates/rtes/cgp-concurrency-runtime/README.md#forward-spawn-to-the-selected-runtime)

A replacement fork spawner can refuse admission through the same facade call. The caller gets the refusal only after the accepted children finish cleanup. [Partial group admission][Clean up a partially accepted group]

## v0.3.0 — 2026-11-30

This release targets CGP v0.8.0 and requires Rust 1.89 or later.

[Run handlers as separate tasks](docs/REQUIREMENTS.md#need-job-group "Addresses") on Tokio or Smol. The caller can do other work, then join the
group to collect [one outcome per handler in the original order][Collect each job outcome], even if a handler panics.
[Fork handlers example](crates/main/cgp-concurrency/README.md#fork-handlers)

- [Cancel a group and wait][Stop a group of jobs] for every task to finish. Dropping a pending group requests an
  abort for unfinished tasks. [Group cancellation](crates/main/cgp-concurrency/README.md#cancel-and-drain-a-group)
- If a handler cannot start, `try_spawn` aborts the tasks it already started and [waits for
  them to finish before returning the error][Clean up a partially accepted group]. [Fallible submission](crates/main/cgp-concurrency/README.md#fallible-submission)
- The 1,000- and 10,000-task benchmarks [measured about five fewer allocations per task][Compare throughput and memory use].
  [Benchmark results](crates/tests/cgp-concurrency-tests/benches/README.md#fork-handlers-baseline)

**For custom providers.** `HandlerTaskSpawner` implementations now declare `type Join`.
Use `impl_send_handler!` to enable [a compatible handler on worker threads][Run independent work on worker threads]. Remove any custom
forwarding implementation for `ReturnInput`, which now supports workers directly.
[Worker handlers](crates/main/cgp-concurrency/README.md#worker-handlers)

## v0.2.0 — 2026-11-24

This release targets CGP v0.8.0 and requires Rust 1.89 or later.

### Added

- `JoinHandlers` polls [a fixed list of CGP handlers](docs/REQUIREMENTS.md#need-parallel-checks "Addresses") in the caller's future. Branches can borrow
  local data and [hold non-`Send` values across suspension][Poll borrowed work inline]. The caller receives [every result,
  including application errors, in declaration order][Join results in branch order]. The join works with the facade's default
  feature set and can [feed its typed results into another handler][Feed typed results into the next handler]. [Facade example](crates/main/cgp-concurrency/README.md#join-typed-handlers)

## v0.1.0 — 2026-11-23

This first release targets CGP v0.8.0 and requires Rust 1.89 or later.
The facade has [no default runtime](docs/REQUIREMENTS.md#need-runtime-choice "Addresses"). [Enable the `tokio` or `smol` feature, or both][Support the declared Rust and runtime combinations].

### Added

- A portable `CanSpawnLocalTask` contract in `cgp-concurrency-runtime`, exposed through the
  facade, with Tokio and Smol [local spawners][Run owned work on a local executor] and shared ownership tests.
- [Cross-thread spawning][Run independent work on worker threads] through `CanSpawnTask`, with `TokioSpawner` and `SmolSpawner`
  accepting owned `Send` futures and returning transferable task owners.
- [Cooperative cancellation, abort, and drain][Cancel a task and resume a wait] for local and cross-thread tasks. Fallible spawn
  [reports prior cancellation][Start or refuse a task] as `SpawnError::Cancelled`. Draining an accepted task [distinguishes
  completion, cancellation, panic, and executor failure][Distinguish task outcomes]. Application errors retain their type
  inside `TaskOutcome::Completed`.
- The initial workspace includes the facade, both runtime providers and shared conformance tests. CI checks the [supported builds][Support the declared Rust and runtime combinations], formatting, linting, tests and documentation.

[Accept a native stream]: docs/REQUIREMENTS.md#req-accept-a-native-stream "Delivers"
[Allow a renamed dependency]: docs/REQUIREMENTS.md#req-allow-a-renamed-dependency "Delivers"
[Attach the source on first poll]: docs/REQUIREMENTS.md#req-attach-the-source-on-first-poll "Delivers"
[Avoid extra storage when adapting a source]: docs/REQUIREMENTS.md#req-avoid-extra-storage-when-adapting-a-source "Delivers"
[Bound blocking pool occupancy]: docs/REQUIREMENTS.md#req-bound-blocking-pool-occupancy "Delivers"
[Bound each nested map independently]: docs/REQUIREMENTS.md#req-bound-each-nested-map-independently "Delivers"
[Bound graph requests and steps independently]: docs/REQUIREMENTS.md#req-bound-graph-requests-and-steps-independently "Delivers"
[Bound outstanding map items]: docs/REQUIREMENTS.md#req-stream-limit "Delivers"
[Bound the size of an inline join]: docs/REQUIREMENTS.md#req-bound-the-size-of-an-inline-join "Delivers"
[Cancel a graph scope]: docs/REQUIREMENTS.md#req-cancel-a-graph-scope "Delivers"
[Cancel a task and resume a wait]: docs/REQUIREMENTS.md#req-cancel-a-task-and-resume-a-wait "Delivers"
[Cancel overlapping graphs together]: docs/REQUIREMENTS.md#req-cancel-overlapping-graphs-together "Delivers"
[Cancel queued blocking work]: docs/REQUIREMENTS.md#req-cancel-queued-blocking-work "Delivers"
[Check graph input types]: docs/REQUIREMENTS.md#req-check-graph-input-types "Delivers"
[Choose how to stop a task]: docs/REQUIREMENTS.md#req-choose-how-to-stop-a-task "Delivers"
[Choose where to submit a group]: docs/REQUIREMENTS.md#req-choose-where-to-submit-a-group "Delivers"
[Clean up a partially accepted group]: docs/REQUIREMENTS.md#req-clean-up-a-partially-accepted-group "Delivers"
[Collect each job outcome]: docs/REQUIREMENTS.md#req-collect-each-job-outcome "Delivers"
[Collect results in input order]: docs/REQUIREMENTS.md#req-collect-results-in-input-order "Delivers"
[Compare graph concurrency limits]: docs/REQUIREMENTS.md#req-compare-graph-concurrency-limits "Delivers"
[Compare throughput and memory use]: docs/REQUIREMENTS.md#req-compare-throughput-and-memory-use "Delivers"
[Deliver ready map results]: docs/REQUIREMENTS.md#req-deliver-ready-map-results "Delivers"
[Deliver ready matches and errors]: docs/REQUIREMENTS.md#req-deliver-ready-matches-and-errors "Delivers"
[Dispatch a pipeline by its code tag]: docs/REQUIREMENTS.md#req-dispatch-a-pipeline-by-its-code-tag "Delivers"
[Distinguish task outcomes]: docs/REQUIREMENTS.md#req-distinguish-task-outcomes "Delivers"
[Drain accepted requests after input closes]: docs/REQUIREMENTS.md#req-drain-accepted-requests-after-input-closes "Delivers"
[Drain active steps after failure]: docs/REQUIREMENTS.md#req-drain-active-steps-after-failure "Delivers"
[Drop a stream of active graphs]: docs/REQUIREMENTS.md#req-drop-a-stream-of-active-graphs "Delivers"
[Expand log files into lines]: docs/REQUIREMENTS.md#req-expand-log-files-into-lines "Delivers"
[Feed typed results into the next handler]: docs/REQUIREMENTS.md#req-feed-typed-results-into-the-next-handler "Delivers"
[Fold or reduce an empty stream]: docs/REQUIREMENTS.md#req-fold-or-reduce-an-empty-stream "Delivers"
[Hold a parent slot for a nested graph]: docs/REQUIREMENTS.md#req-hold-a-parent-slot-for-a-nested-graph "Delivers"
[Isolate overlapping graph requests]: docs/REQUIREMENTS.md#req-isolate-overlapping-graph-requests "Delivers"
[Join results in branch order]: docs/REQUIREMENTS.md#req-join-results-in-branch-order "Delivers"
[Limit copies when starting branches]: docs/REQUIREMENTS.md#req-limit-copies-when-starting-branches "Delivers"
[Measure the cost of a single graph request]: docs/REQUIREMENTS.md#req-measure-the-cost-of-a-single-graph-request "Delivers"
[Move or share graph outputs]: docs/REQUIREMENTS.md#req-move-or-share-graph-outputs "Delivers"
[Offload a blocking call]: docs/REQUIREMENTS.md#req-offload-a-blocking-call "Delivers"
[Pair equal-length inputs]: docs/REQUIREMENTS.md#req-pair-equal-length-inputs "Delivers"
[Poll borrowed work inline]: docs/REQUIREMENTS.md#req-poll-borrowed-work-inline "Delivers"
[Preserve iterable imports]: docs/REQUIREMENTS.md#req-preserve-iterable-imports "Delivers"
[Preserve original positions when grouping items]: docs/REQUIREMENTS.md#req-preserve-original-positions-when-grouping-items "Delivers"
[Prevent a second move]: docs/REQUIREMENTS.md#req-prevent-a-second-move "Delivers"
[Read and compose a live output stream]: docs/REQUIREMENTS.md#req-read-and-compose-a-live-output-stream "Delivers"
[Read one item per fold step]: docs/REQUIREMENTS.md#req-read-one-item-per-fold-step "Delivers"
[Recover an unsent item]: docs/REQUIREMENTS.md#req-recover-an-unsent-item "Delivers"
[Reject incomplete graph runs]: docs/REQUIREMENTS.md#req-reject-incomplete-graph-runs "Delivers"
[Reject invalid graphs before execution]: docs/REQUIREMENTS.md#req-reject-invalid-graphs-before-execution "Delivers"
[Release a dropped graph run]: docs/REQUIREMENTS.md#req-release-a-dropped-graph-run "Delivers"
[Release undelivered items]: docs/REQUIREMENTS.md#req-release-undelivered-items "Delivers"
[Replace a group or graph runner]: docs/REQUIREMENTS.md#req-replace-a-group-or-graph-runner "Delivers"
[Report a spawned handler failure]: docs/REQUIREMENTS.md#req-report-a-spawned-handler-failure "Delivers"
[Report the first listed branch error]: docs/REQUIREMENTS.md#req-report-the-first-listed-branch-error "Delivers"
[Resume an interrupted stream read]: docs/REQUIREMENTS.md#req-stream-resume "Delivers"
[Return a validation error]: docs/REQUIREMENTS.md#req-return-a-validation-error "Delivers"
[Return requested outputs in caller order]: docs/REQUIREMENTS.md#req-return-requested-outputs-in-caller-order "Delivers"
[Return the original file error]: docs/REQUIREMENTS.md#req-return-the-original-file-error "Delivers"
[Reuse a graph as one operation]: docs/REQUIREMENTS.md#req-reuse-a-graph-as-one-operation "Delivers"
[Route an item to one handler]: docs/REQUIREMENTS.md#req-route-an-item-to-one-handler "Delivers"
[Run independent work on worker threads]: docs/REQUIREMENTS.md#req-run-independent-work-on-worker-threads "Delivers"
[Run owned work on a local executor]: docs/REQUIREMENTS.md#req-run-owned-work-on-a-local-executor "Delivers"
[Search empty input]: docs/REQUIREMENTS.md#req-search-empty-input "Delivers"
[Select graph outputs in Rust and Hypershell]: docs/REQUIREMENTS.md#req-select-graph-outputs-in-rust-and-hypershell "Delivers"
[Set one limit per graph run]: docs/REQUIREMENTS.md#req-set-one-limit-per-graph-run "Delivers"
[Start or refuse a task]: docs/REQUIREMENTS.md#req-start-or-refuse-a-task "Delivers"
[Start steps with satisfied prerequisites]: docs/REQUIREMENTS.md#req-start-steps-with-satisfied-prerequisites "Delivers"
[Stop a group of jobs]: docs/REQUIREMENTS.md#req-stop-a-group-of-jobs "Delivers"
[Stop a mapped stream]: docs/REQUIREMENTS.md#req-stop-a-mapped-stream "Delivers"
[Stop an ordered batch]: docs/REQUIREMENTS.md#req-stop-an-ordered-batch "Delivers"
[Stop at the decisive item]: docs/REQUIREMENTS.md#req-stop-at-the-decisive-item "Delivers"
[Support the declared Rust and runtime combinations]: docs/REQUIREMENTS.md#req-support-the-declared-rust-and-runtime-combinations "Delivers"
[Wait for borrowed async work]: docs/REQUIREMENTS.md#req-wait-for-borrowed-async-work "Delivers"
[Yield during long folds]: docs/REQUIREMENTS.md#req-yield-during-long-folds "Delivers"
[Yield during long runs of skips]: docs/REQUIREMENTS.md#req-yield-during-long-runs-of-skips "Delivers"
