# Release tasks

For each release, feature, and task, state what changes for the caller and how
someone can verify it.

- **Release.** Name the complete workflow that makes upgrading worthwhile.
  Compare it with the last release and demonstrate the result end to end.
- **Feature.** Name one capability or improvement the caller can use as soon as
  the PR lands. Show the difference from today through the public API or a
  runnable example.
- **Task.** Name the smallest result its commit adds to the feature. Give a
  condition and an expected observation that a reviewer can check at that
  commit. Fold setup and fixtures into the task that uses them.

For example, hold request A at a step, submit B, and observe B’s result
before releasing A. That delivery order is measurable. For a performance
claim, specify the workload, baseline, and metric.

Link the implementation or a runnable example when checking off a task. Keep
open questions with the task and settled contracts in [DESIGN.md](docs/DESIGN.md).

## Release roadmap

The [stream-native combinators and pipelines in v0.10](#v0100--stream-native-combinators-and-pipelines)
are implemented. Before scheduling a feature PR, try the caller’s workflow with
the current API and its dependencies. Record what still fails, what the caller
must coordinate by hand, or which decision lacks measurements. Describe the
smallest change that closes that gap and how the caller can tell.

If existing code and documentation already deliver that outcome, link them and
close the item. When an example or measurement would answer an open caller
question, name that deliverable directly. Keep wiring, failure and shutdown
cases, and regression tests in the PR that delivers the outcome. A checklist
item can be a commit within that PR.

| Release | Feature | What the caller can do |
| --- | --- | --- |
| [v0.11 · Run more than one request at once](#v0110--run-more-than-one-request-at-once) | [Run more than one request at once](#run-more-than-one-request-at-once) | Use the example to read B’s result while A waits. Compare throughput with one and two requests in flight. |
| [v0.12 · Connect stream stages and merge their outputs](#v0120--connect-stream-stages-and-merge-their-outputs) | [Connect handler stages](#connect-handler-stages) | Own a bounded pipeline as a unit. Drain accepted values on closure, receive the originating failure, or stop both stages even when one is blocked. |
| [v0.13 · Route stream items by predicate, variant, or key](#v0130--route-stream-items-by-predicate-variant-or-key) | [Route an open feed to bounded outputs](#route-an-open-feed-to-bounded-outputs) | Choose a destination by predicate, variant, or key. Let the router pause intake when that output fills and coordinate shutdown across destinations. |
| [v0.14 · Balance jobs by worker capacity or route by key](#v0140--balance-jobs-by-worker-capacity-or-route-by-key) | [Submit jobs to a bounded pool and drain accepted work](#submit-jobs-to-a-bounded-pool-and-drain-accepted-work) | Share available workers across callers, withdraw a submission while it waits for space, and receive one outcome per accepted job after closing the pool. |
| v0.14 | [Run jobs for the same key in order](#run-jobs-for-the-same-key-in-order) | Finish one article revision before starting the next for that article. Other workers can process unrelated articles in the meantime. |
| [v0.15 · Stream observability for backpressure and failures](#v0150--stream-observability-for-backpressure-and-failures) | [Explain stream backpressure with metrics](#explain-stream-backpressure-with-metrics) | Enable metrics per application, count running jobs and undelivered results, and see which queue or map limit stopped intake. |
| v0.15 | [Trace failures and cancellation across tasks](#trace-failures-and-cancellation-across-tasks) | Follow a request across executors and see which stage failed or was cancelled. Choose filters and sampling per application instance. |

For other work, see the [package backlog](#independent-work-by-package) and
[released feature history](#released-feature-history).

## v0.10.0 — Stream-native combinators and pipelines

- [x] **Accept streams as pipeline inputs.** A singleton, a borrowed iterator
  and an open channel drive the same tagged handler. Each array arrives as
  one request. Named sources convert once and prepared stages attach on first poll.
  [Three-source caller](crates/tests/cgp-concurrency-tests/tests/acceptance/stream_inputs.rs) · [Attachment and drop](crates/tests/cgp-concurrency-tests/tests/facade/handler_streams.rs)

### Stream combinators

- [x] **Fold and search streams.** Fold and Reduce await each step in order.
  Find, Any and All stop on a decisive value or error while the feed is open.
  Tagged bindings in the `stream` module take the source directly. A caller
  can resume a borrowed tail. Finite handlers adapt their iterators on
  first poll. [Open-feed regressions](crates/tests/cgp-concurrency-tests/tests/facade/sequential.rs) · [Cooperative fold](crates/tests/cgp-concurrency-tests/tests/facade/accumulate/yielding.rs) · [Wired report](crates/tests/cgp-concurrency-tests/examples/stream_fold/main.rs)

### Map streams

- [x] **Map and filter streams concurrently.** Map, FilterMap and Filter deliver
  ready values and errors with bounded admission. Their tagged async computers
  accept raw streams and return ordered results after closure and drain. Long ready collections and
  runs of skipped values yield so the caller can cancel. The live site preview
  receives pages before earlier revisions finish. The [nested limit example](crates/main/cgp-concurrency/examples/map_limits.rs)
  keys its limit by the stage it wires. The [port reader](crates/main/cgp-concurrency/examples/filter_map.rs)
  preserves source line numbers through selection. [Bounded dispatch](crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map.rs) · [Selection and cancellation](crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/selection.rs) · [Article preview](crates/tests/cgp-concurrency-tests/examples/publish_site/live.rs)

### Workspace migration

The downstream tests cover ordinary graph, task, fork and branch requests,
as well as the collection-valued article histories. The HTTP reports share the
ingest command’s source conversion and agree on event buckets and malformed rows.
The ordered collector and optional HTTP header regressions both failed against the
earlier implementation. [Ordered collection](crates/tests/cgp-concurrency-tests/tests/map_collections.rs) · [HTTP acceptance](crates/tests/cgp-concurrency-tests/tests/acceptance/http_logs.rs) · [Migration inventory](docs/TESTING.md#stream-migration-coverage) · [Benchmark results](crates/tests/cgp-concurrency-tests/benches/README.md#release-series-measurements)

`cgp-handler-extra` owns stream sources, stage attachment, folds and searches.
`cgp-concurrency` owns bounded dispatch, filtering and ordered collection.
The three feature commits follow v0.9.0 (`699b0d5`) directly. They incorporate
the stream work from #26, #27, #29 and #28 and the migration candidate at
`6ce5360`, plus direct stream search, reduction, selection and two regression fixes.

## v0.11.0 — Run more than one request at once

v0.10 supplied the stream map. This release shows how to use it with a
dependency graph. In the example, submit A and B, close the input while both
are running, and finish B first. The caller receives B, then A, then EOF.

### Run more than one request at once

Each incoming request starts its own run of the same graph definition.
Within a run, the existing runner starts a step when its dependencies have
succeeded and a node slot is free. Across requests, `Map<GraphHandlers<Checks>>`
can keep two runs in flight. If A waits or fails, B can still deliver its own
result. Closing the input lets the caller finish reading the active runs.
To stop them together, signal a shared parent token and read each outcome
as its active nodes finish.

#### Request behavior

The seven cases below run inline and on Tokio and Smol local and worker executors.
Each configuration runs the same assertions through the public graph and stream APIs.
The [approval example](crates/main/cgp-concurrency/examples/graph_checks.rs) exercises
the caller workflow inline. [Execution configurations](crates/tests/cgp-concurrency-tests/tests/dispatch/mapped_graphs/configurations.rs) · [Focused command](docs/TESTING.md#mapped-graph-requests)

- [x] **Match a direct approval (small).** Submit the same input directly and
  through a singleton stream. Both paths build once and return the same request
  ID. Each pair of checks sees the same build. The stream then ends. The
  inline example also releases the smoke receiver while scan awaits policy.
  [`singleton_matches_direct`](crates/tests/cgp-concurrency-tests/tests/dispatch/mapped_graphs.rs) · [Approval workflow](crates/tests/cgp-concurrency-tests/tests/acceptance/graph_checks.rs)
- [x] **Deliver B’s approval while A waits (medium).** With a read pending
  and A’s smoke check waiting, submit B and read its approval. Release A
  and read its own outcome on the same open feed, whether its scan passed or failed.
  [`ready_peer_on_open_feed`](crates/tests/cgp-concurrency-tests/tests/dispatch/mapped_graphs.rs)
- [x] **Bound requests and nodes independently (medium).** With limits of
  (1 request, 2 nodes), both checks start in A alone. At (2, 2), both checks
  start in A and B. At (2, 1), one check starts per request and can return its
  error with the other gate still held. When A allows one node and B allows
  two, each enforces its own limit while C stays in the source.
  On a two-thread Tokio or Smol pool, one node from each request starts on a
  distinct worker before either finishes. The caller receives both results.
  [Worker overlap tests](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs) ·
  [`independent_request_and_node_limits`](crates/tests/cgp-concurrency-tests/tests/dispatch/mapped_graphs.rs) · [Limit scopes](docs/DESIGN.md#scope-of-concurrency-limits)
- [x] **Receive A’s scan error and B’s approval on the same feed (small).**
  Reject A’s scan while its smoke check is active. The caller receives A’s
  error after that check finishes, then B’s own approval when B is released.
  [`error_drains_before_peer_success`](crates/tests/cgp-concurrency-tests/tests/dispatch/mapped_graphs.rs)
- [x] **Resume the map and receive both approvals after the source closes (small).**
  Drop the pending read while both graphs are active and close the input.
  Resume reading and release B, then A. Each result arrives once before EOF
  and each request builds once.
  [`resume_after_source_closure`](crates/tests/cgp-concurrency-tests/tests/dispatch/mapped_graphs.rs)
- [x] **Drop the map and release nodes in both graphs (medium).** Dropping the
  stream releases both active nodes and their queued inputs. Observe release
  immediately inline and await it on spawned executors. Neither dependent
  starts and C remains unread.
  [`owner_drop_releases_both_graphs`](crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership/mapped_graphs.rs)
- [x] **Cancel both scoped graphs and await their cleanup (medium).** Close
  the input and signal the caller’s parent token. Queued inputs are released.
  Finishing A’s active node delivers its cancellation while B remains pending.
  Finishing B’s delivers its cancellation, then EOF. The approval workflow
  exercises the same shutdown and checks that neither build is approved.
  [Approval workflow](crates/tests/cgp-concurrency-tests/tests/acceptance/graph_checks.rs) · [`cancellation_drains_both_graphs`](crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership/mapped_graphs.rs)

#### Benchmarks

- [x] **Measure singleton latency and allocations (medium).** Through first
  approval, the direct inline call took 1.684 µs and allocated 43 times. The
  singleton map took 1.644 µs and allocated 46 times on the same ready request.
  Both paths included fresh graph registration. [Workload, intervals, and commands](crates/tests/cgp-concurrency-tests/benches/README.md#singleton-approval)
- [x] **Measure throughput under overlap (small).** With two node slots per
  graph and one smoke response per stall, the inline map delivered 537,780
  approvals/s with one request slot and 554,870 with two. Releasing both
  responses together delivered 577,090 approvals/s in half as many rounds.
  All three cases returned the 256 expected approvals. Both two-slot cases
  started two checks before either passed. [Workload and intervals](crates/tests/cgp-concurrency-tests/benches/README.md#overlapping-approvals) · [Graph performance follow-ups](#graph-performance-follow-ups)

## v0.12.0 — Connect stream stages and merge their outputs

Today a producer can already wait for space and recover an unsent value when
its receiver closes. The application still coordinates the producer and consumer
when either stops. With this release a caller can read two bounded stage
outputs as one stream. Pause the reader, close one producer, then resume.
Every accepted item from both producers must arrive once, in order within
each producer, before the merged stream ends. [Existing bounded send](docs/DESIGN.md#hand-a-completed-batch-to-a-bounded-receiver)

### Connect handler stages

The caller owns both stages through one connection. If the consumer fails
while the producer is blocked, awaiting the connection returns the consumer’s
error after the producer exits.

- [ ] **Pause the producer when the queue fills.** Set a positive capacity per
  connection. With capacity one, leave A queued and B waiting to send. The
  producer reads no C until the consumer takes A. Resume and receive A, B,
  and C once each in that order. Follow the
  [runtime ownership rules](docs/DESIGN.md#dependency-direction-and-ownership) for portable channel operations.
- [ ] **Propagate backpressure into a map.** Pause delivery with both the
  upstream queue and map full. Finishing a handler retains its result and
  its map slot. Deliver one result and verify that exactly one more input can
  enter the map. Count the producer’s pending value separately.
  [Buffer accounting example](docs/DESIGN.md#admit-individual-stream-items)
- [ ] **Drain on closure and report the stage that failed.** On normal input
  closure, receive every accepted value once, then EOF. Separately close a
  consumer while a send waits, and fail each stage while its peer waits.
  The peer wakes and exits. On failure the caller receives the originating
  error. Identify each queued, unsent, and unread value after awaiting or
  dropping the send.
- [ ] **Cancel a blocked pipeline.** Use controlled stages with a full queue
  and an empty queue. Wake blocked sends and receives and await termination.
  With a pending map call and an undelivered result, check both cancellation
  and drop release every reservation. The cancellation contract must settle
  which results survive and which outcome wins a race with failure. Gate the
  two events in each order and assert the exact results and terminal outcome.

In the connected-stage example, use `futures_util::stream::select` to read both
outputs. It polls two streams round-robin and drains the remaining one after its
peer closes. Pause the consumer and check held items and upstream reads against
the [buffer limits](docs/DESIGN.md#extending-beyond-finite-batches).

## v0.13.0 — Route stream items by predicate, variant, or key

The [publishing tests](crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs)
already select an inbox for one document and recover a failed send. The
caller should be able to hand the router an open feed and its destinations in
one call. Route interleaved article revisions to two capacity-one outputs by
ID. Read the first revision before closing the input. On normal closure, drain
each ID’s revisions in arrival order. If a destination closes during a send,
account for accepted and unsent items and shut down the other outputs.
All selectors use that same delivery path.

### Route an open feed to bounded outputs

- [ ] **Deliver files to the matching output before input closes.** Adapt the
  [Partition example](crates/main/cgp-concurrency/examples/partition/main.rs).
  Submit a Markdown file, a plain-text file, and a file whose predicate
  fails. Each successful item moves once to its selected output. The caller
  sees the predicate error, neither output receives that file, and there is
  one predicate call per item.
- [ ] **Choose a named output by variant.** Route build, test, and publish
  events to distinct destinations. Verify that only the chosen output receives
  the event. Reuse the existing [variant matching](docs/DESIGN.md#dispatch-by-variant) in the application selector.
- [ ] **Wait for the selected output.** Fill it and verify that the router holds
  at most one unsent item and pauses intake while other outputs drain. Free one
  slot and deliver that item once. Exercise both predicate and variant selectors.
- [ ] **Account for a pending send on shutdown.** Leave A queued, B waiting
  to send, and C unread. Close the destination while B waits, then repeat
  with caller cancellation. A stays readable once, B never appears on an
  output, and C stays unread. Report destination closure in the first case.
  Document and verify who receives or releases B on each path.
  [Delivery and cancellation example](docs/DESIGN.md#publish-into-a-stream-or-router)

#### Keep related items on one output

- [ ] **Partition by a stable key.** Interleave revisions from several articles.
  Keep each article ID on the same output for the router’s lifetime. Verify
  arrival order on each output, including when two keys share a partition.
  Repeat the [routing delivery checks](#route-an-open-feed-to-bounded-outputs)
  when the partition fills, when it closes, and when the caller cancels a pending send.

## v0.14.0 — Balance jobs by worker capacity or route by key

[Worker execution](docs/DESIGN.md#choosing-execution-policy) already runs transferable
tasks on runtime worker threads. A [map limit](docs/DESIGN.md#scope-of-concurrency-limits)
applies to one invocation. The pool lets independent callers submit against
the same capacity. Queue acceptance transfers ownership to the pool. To
demonstrate the release, have two callers submit revisions A1, A2, and B1.
Hold A1 running. On a different worker B1 can finish, while A2 starts only
after A1 finishes. Close the pool and collect one outcome per accepted job.

### Submit jobs to a bounded pool and drain accepted work

- [ ] **Share capacity across submitters.** Have two callers compete for one
  free slot. Accept one submission. Cancel the waiting submission and verify
  its job never starts. Account for each worker’s queue separately from the admission
  limit of a map running inside a job.
- [ ] **Close the pool with work outstanding.** Close with a running job, a
  queued job, and a waiting submitter. The waiting submitter wakes with a
  rejection and its job never starts. The running and queued jobs each return
  one terminal outcome. Repeat with closure just after the waiting submission
  is accepted. Its caller now receives a terminal job outcome too.
- [ ] **Take turns among eligible workers.** Rotate the first choice after each
  acceptance. Fill one of three queues, skip it, and include it again when
  space opens. Wait if all queues are full. Ship this default with the pool so
  callers can submit jobs without selecting a worker.

### Run jobs for the same key in order

The stream router preserves arrival order at a destination. The pool must
also wait for the previous job to finish before starting the next for that key.

- [ ] **Serialize related jobs.** Use the router’s [stable partition](#keep-related-items-on-one-output)
  to choose a queue at submission time. Hold one article revision and verify
  that its next revision starts only after the first finishes. Submit the same
  key concurrently from two callers and check execution against queue acceptance order.
- [ ] **Make progress on other keys.** Fill the chosen queue and submit another
  revision for that key. While it waits for its assigned worker, use a different
  worker to accept and finish a job for another article. Skew submissions toward
  one key and check that its queue stays within capacity.

## v0.15.0 — Stream observability for backpressure and failures

Today the [HTTP report](#workspace-migration) returns a summary or a typed
error. Run two reports with the same handler tag. Pause one and use its
metrics to identify the occupied slots. Resume it, inject a read failure, and
use its trace to name the run, stage, and item that failed. The other report
must keep its own counts and finish normally. Use an in-memory recorder so
the example can check the diagnosis against the inputs.

### Explain stream backpressure with metrics

- [ ] **See running jobs and results waiting for delivery.** In the
  [HTTP report](crates/tests/cgp-concurrency-tests/examples/http_logs/report.rs),
  gate A, let B finish, and pause delivery. Before the next read the caller
  sees two admissions, one running job, one waiting result, and zero
  deliveries. C is still unread. Deliver B and poll again to admit C. At
  the end, reconcile three deliveries with three independently counted reads
  on both Tokio and Smol local executors.

  Record `Started` and `Completed` inside the job and `Admitted` and
  `Delivered` at the map boundary. A panic or abort before return emits no
  `Completed`. A raised task failure counts as delivered when the caller
  receives it. In `App<R, O>`, bind the runtime and observer independently.
  Use `UseType<O>` and `UseFields` for the observer type and getter.
  `Observed<Map<Job, Limit>>` borrows the recorder and calls `CanRecord<Event>`
  synchronously. Executor-side clones share that instance's recorder.
  Two application instances retain separate settings and counts.

  The ordinary map with no observer, the observed map with `IgnoreEvents`,
  and the in-memory recorder must produce identical reads, admissions, and
  results. Exercise the bindings through the `no_std` facade on Rust 1.89
  and CGP v0.8. The observed call must fail to compile with a recorder
  missing `CanRecord<Admitted>`.
- [ ] **Identify which limit stopped intake.** With a capacity-one queue,
  two occupied map slots, and one producer blocked on a send, the caller
  sees those three counts separately. Deliver one map result. On the next
  poll, admitting the queued item frees the queue slot and wakes the sender.
  Use bounded labels such as stage, executor, and outcome.
  [Queue and map limits](#connect-handler-stages)

  To show what enabling these metrics costs, run the same construction, fold,
  map, and HTTP workloads on one revision with matching inputs, executor, limits, and
  consumer. Compare the ordinary pipeline, an instrumented pipeline using
  `IgnoreEvents`, and one recording in-memory metrics. Report setup and first-result
  latency, drain throughput, CPU time, allocations, and peak and retained heap. Verify
  the no-op path preserves the baseline’s zero-allocation cases.
  [Benchmark method](docs/TESTING.md#compare-stream-costs)

  Validate outputs outside the timing window. Check fold steps, admissions, and
  deliveries against independent fixture counts. Dropping an unpolled pipeline
  should record zero source attachments. A pending first poll should record one.
  Include recording in the timed operation and format or export the measurements
  afterward.

### Trace failures and cancellation across tasks

The report already returns a typed error. The new diagnostic must identify
which run, stage, and item produced it, even when two reports overlap.

- [ ] **Diagnose a failed HTTP report.** Let the application choose structured logging,
  tracing, or both, and supply its subscriber and exporter. Count a malformed line,
  continue processing, then fail a read with `BrokenPipe`. Capture the failure log and
  its matching run, stage, and item span in memory. Render one diagnosis and verify the
  caller receives `Issue::Read`. Repeat with a worker panic and verify `Issue::Task`
  retains its `TaskFailure`. Keep item IDs in diagnostics and omit raw log lines by
  default.
- [ ] **Configure two instances independently.** Give two instances of the same observer
  type different log filters and trace sampling settings. Sample every trace on one and
  none on the other. Inject the same error. Only the first exports its trace,
  each emits exactly the log records its filter admits, and both return the
  same error and count the same events with metrics enabled.
- [ ] **Preserve the parent trace across submission.** Interleave two reports with the
  same code tag. After an await, every item span still has its original
  parent in the submitting report’s trace. Check
  inline and on local and worker executors under Tokio and Smol. Exercise
  borrowed inputs inline and an `Rc` observer locally. Require transfer only for work
  crossing threads.
- [ ] **Trace delivery and cleanup once.** Drop a pending `next()`, resume the map, and
  record the item’s delivery once. Then drop the map with jobs outstanding. Record the
  abort request for spawned work and confirm eventual cleanup with a drop guard. Close
  each run span once on success, failure, or owner drop. Compare the instrumented and
  ordinary paths for the same admissions, outcomes, and cleanup.

Durable run history, retries, and checkpoints are tracked under
[workflow orchestration](#workflow-orchestration).

## Independent work by package

These proposals can proceed independently of the release schedule. Keep a
proposal here until a caller needs it. Promote it to a task when the existing
workflow and the expected improvement can both be demonstrated.

Revisit **fair merging of more than two streams** if a caller needs a bounded
wait across a fixed set. Try `futures_util::stream::select_all` with that
workload first. A separate merger would need to show where an always-ready
input can delay a newly ready one beyond one rotation, then satisfy that bound
while preserving order and draining closed and empty sets.

Revisit **least-loaded worker selection** if the bounded pool’s rotation makes
a caller wait behind a busy worker while another is idle. Compare both policies
on the same queued and running jobs. Show that the waiting job starts on the
idle worker, skip full queues, and rotate among ties.

Earlier designs also left several ideas unscheduled. Revisit library-managed work
stealing, adaptive balancing, dynamic worker membership, or partition resizing
when a workload needs scheduling beyond a fixed pool. Remote execution, detached
tasks, supervision trees, hedged or speculative execution, live typed values on
graph edges, and durable stream state each need a separate ownership and failure
contract.

**Task API.** Revisit single-task `spawn_cancellable` if callers still repeat token
setup after the fork refactor. Preserve explicit token sharing.

### Regression checks for existing requirements

- [x] **Collect branch failures in declaration order**. On Tokio and Smol local and
  worker executors, fail the right branch while the left is pending. Both groups wait.
  After the left fails, `Join` returns both errors in declaration order and
  `ParallelHandlers` returns the left error.
  [Branch failure tests](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/branch_errors.rs)
- [x] **Recover a file error from a completed blocking job**. Read a missing file in a
  fresh directory on the Tokio and Smol blocking pools. Both return `Completed(Err(e))`
  with `e.kind() == ErrorKind::NotFound`.
  [Blocking pool tests](crates/tests/cgp-concurrency-tests/tests/blocking/lifecycle.rs)
- [x] **Read a later match and error while the first item waits**. At a two-item limit, skip the second item. The
  caller receives the next match and predicate error on the open feed, then
  releases the first item and reads it before EOF. The same case passes inline
  and on Tokio and Smol local and worker executors.
  [Live filter tests](crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/selection.rs)
- [x] **Keep an ordered report within each map’s budget**. With outer and inner limits
  of two, two batches each admit two items while the third batch waits. An item that
  fails before its predecessor keeps its position, and batches return in input order
  after closure.
  [Ordered batch tests](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/ordered_batches.rs)

### Graph behavior across executors

Exercise these caller outcomes inline and on Tokio and Smol local and worker
executors. The [stream cases](#request-behavior) cover overlapping requests.
The [direct graph cases](crates/tests/cgp-concurrency-tests/tests/dispatch/graph_runs.rs)
use the same executor configurations.

- [x] Reject invalid graphs before starting the runner or any node, even
  when the caller already requested cancellation.
- [x] Return the requested owned and shared outputs and release values after
  their last registered read. Wait for unrequested nodes to finish.
- [x] Preserve the first recorded failure through cancellation and cleanup.
  Report an incomplete runner or a spawned node panic to the caller.
- [x] Start ready nodes while a parallel node waits for its last branch, even
  if another branch has failed. If an independent node fails in the meantime,
  wait for the group to finish and return the independent node’s error.
  [Parallel node failure tests](crates/tests/cgp-concurrency-tests/tests/dispatch/graph_runs/parallel.rs)
- [x] Drop a direct graph before polling, during execution or during an error
  drain. Release each retained value once and skip queued handlers.
- [x] Cancel one child while a sibling finishes. A nested graph entered during
  its parent’s cancellation must skip every node.
- [x] Select the same repeated commands and shared outputs in Hypershell and
  Rust, and observe the configured limit while roots are gated.
- [x] **Hold one parent slot until the nested graph finishes**. At parent limit one and
  child limit two, both children start. The outer sibling waits for both to finish, then
  starts and returns its output alongside the two child outputs.
  [Nested graph tests](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/nested_limit.rs)

### Graph performance follow-ups

Use the [mapped graph baseline](#run-more-than-one-request-at-once) to decide
whether either change warrants a feature. Compare **fixed-layout preparation**
against registering a graph on every call for singleton latency and allocations.
Evaluate **shared scheduling** separately for overlapping-run throughput and
cancellation isolation. Preserve input-dependent registration and per-request state
in both comparisons.

### General handler adapters

These proposals operate on one value in a pipeline. Schedule them with the
application or handler change that needs them. Keep them usable without
concurrency and check [upstream alternatives](docs/DESIGN.md#general-handler-adapters).
Propose reusable extensions to upstream `cgp-handler` once callers establish the need.

#### Compose a named report

Revisit `WithStreamInput` when a second application repeats the forwarding
handler in the [ordinary log command](docs/DESIGN.md#one-pipeline-for-a-live-feed-and-a-report).
The earlier prototype excluded consumers of native streams. A candidate
earns a task if both callers can remove their forwarding handler and still
pass the same borrowed inputs, select the same tag, and run under the same
executor. Keep the existing `Fold` signature and stage construction inside
the application.

#### Bind values to a context

Revisit [general binding](docs/DESIGN.md#bind-a-value-to-its-context) when a caller
has to repeat context and tag selection across ad hoc calls. Compare its
current calls with binding once and carrying the tag through a change of value.
The candidate must produce the same borrowed output, propagate the same
failure, and preserve transfer of a compatible binding. Check upstream CGP
and fixed composition with that caller before scheduling a new adapter.

#### Convert and dispatch

- [ ] **Pass a converted value to the next handler.** Use Rust conversions in
  `ConvertTo<T>` and `TryConvertTo<T>`. On success the next stage receives
  the converted value exactly once. On failure it runs zero times and the
  caller receives the original cause through `RaiseResult`. Use
  [CGP promotion](docs/DESIGN.md#adapting-a-computation-to-a-handler) when the error already matches.

Use the [upstream matcher aliases](docs/DESIGN.md#dispatch-by-variant) with the
typed build request below. Distinct payloads select by type and variants
sharing a payload type select by field. Preserve the tag, run only the
selected handler, and propagate its error. Revisit an adapter only if that
caller still has a gap.

#### Initialize a fold

- [x] **Compare the two fold initializers.** The
  [summary](crates/tests/cgp-concurrency-tests/examples/publish_summary.rs)
  starts with empty counters. The [site report](docs/DESIGN.md#publishing-a-site)
  needs a section name from outside the results. Keep both initializers
  local. Revisit a shared adapter if another caller repeats the setup.

### Build application

These optional extensions follow the [proposed build workflow](crates/main/cgp-concurrency/examples/build/README.md#proposed-application-extensions).
Keep them in the application. Preserve the runnable local release path at each step.

- [ ] **Isolate concurrent runs.** Run two releases sharing clients and the blocking
  pool. Verify distinct workspaces, candidates and temporary keys. Keep each run's
  artifacts alive through its last tool call, even if the caller drops the run.
  Drop A during that call and finish B. B must publish its own candidate and
  retain access to its own keys while A is being cleaned up.
- [ ] **Run the image checks without Docker.** Bind the builder and both checks
  to in-memory providers and verify they use the same build. Move image records
  and handlers into application modules as needed for that substitution. Keep
  the named pipeline visible in the [entry point](crates/main/cgp-concurrency/examples/build/main.rs)
  and the local command and tool provider working. Run the approval test, compile
  the Docker preview test, and link the modules from the [build guide](crates/main/cgp-concurrency/examples/build/README.md).
- [ ] **Stage, sign, and publish a release in memory.** Run the same pipeline
  with the local or in-memory providers. In the in-memory case observe zero
  external tool calls and the same approved digest at staging, signing, and
  publication.
- [ ] **Preserve service failures.** Use CGP error raising and wrapping. Inject a failure
  before an image exists and another after staging. Report the operation, original
  cause and digest when available.
- [ ] **Approve the original image.** Carry its digest through `ReturnInput`. In
  `CheckImage`, reject even unanimous receipts for a different image. Identify the
  failed check and both digests. Only approval produces the input required by signing.
- [ ] **Run the CLI from Debug and Release images.** Both images pass the same
  `HasImage` smoke test. Inspect their contents and find debug symbols and
  debugging tools in Debug and a stripped binary in the minimal Release image.
- [ ] **Choose Debug or Release with a typed request.** A blank source causes
  zero service calls. Each valid `BuildRequest` invokes only its chosen
  pipeline and returns the common outcome. A failing build returns its error
  and makes zero report calls.
- [ ] **Keep a signed release locally.** Omit the registry repository. Skip registry
  calls and verify the returned artifact and signature remain usable after run cleanup.
  With a repository, preserve concurrent staging and checks, require the staged receipt
  and verify the published tag and signature. Inject a failure after staging
  and check the surviving artifacts against the documented ownership policy.
- [ ] **Negotiate registry formats.** Select the first compatible builder preference
  before building once. On mismatch, report both sets and skip the build. Local builds
  use their local format without registry discovery.
- [ ] **Receive a batch result for every build request.** Submit Debug, local
  Release, and published Release in that order. Hold the Debug build, fail the
  local Release, and let the published Release succeed. The ordered map returns
  three outcomes in submission order, including the error in position two.
  Count admitted requests against the batch limit separately from the checks
  running within each release.

### Workflow orchestration

Introduce `crates/main/cgp-workflow` when applications share a concrete need
across attempts or runs. Schedule its first release with a caller and tests.
Keep domain decisions and storage bindings in the application.

- [ ] **Read one history per run.** Start two runs, interleave their progress,
  and fail one while the other succeeds. Each history contains its own start,
  progress, and exactly one terminal event with the matching outcome.
- [ ] **Retry a failed operation.** Let the application classify failures and
  set an attempt limit. With a limit of two, a transient failure followed by
  success makes two attempts. Two transient failures exhaust the limit.
  A permanent error or cancellation after the first failure starts no second
  attempt.
- [ ] **Resume from a checkpoint.** Use application-provided storage. Interrupt
  a run after saving step A, then resume it. B receives A’s saved result and
  A’s invocation count stays at one. Separately interrupt B after its external
  effect but before its checkpoint. Record whether B is replayed under the
  documented policy and demonstrate how the caller avoids a duplicate effect.

## Released feature history

The following sections record the v0.1 through v0.9 releases.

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

The bounded batch example admits two jobs at a time. [Design decision](docs/DESIGN.md#map-finite-collections)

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
  The `map_collections` target runs
  [admission::refills_after_error_and_success_while_first_item_is_pending](crates/tests/cgp-concurrency-tests/tests/map_collections/admission.rs). The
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
  and Smol, with and without `heap-profile`. The [local gate](docs/TESTING.md#local-checks-and-ci) passed the Rust 1.89 workspace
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
  [Offload contract](docs/DESIGN.md#blocking-work) · [Feature checks](scripts/check-facade-features.sh)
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
  All four [configured executors](crates/tests/cgp-concurrency-tests/tests/blocking/configuration.rs)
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
  parent process. [Offload contract](docs/DESIGN.md#blocking-work)

## v0.6.0 — Graph Handlers

Build a `HandlerGraph` for one run. Use `GraphHandlers<Definition>` to reuse the
graph as a handler in a pipe or another graph.

### Graph execution

- [x] **Connect typed handlers.** Register inputs with `root`. Pass one output
  or an ordered product to `then`. Use `order` for a prerequisite without
  moving a value. Use `share()` when several consumers need the same output.
  [Edges and ownership](docs/DESIGN.md#edges-and-ownership)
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
  · [Run ownership](docs/DESIGN.md#failure-cancellation-and-drop)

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
  · [Limit selection](docs/DESIGN.md#hypershell-graph-definitions)

## v0.7.0 — Composable concurrency

Compose a workflow once and let the application choose how to run it. Keep
borrowing, result order and task ownership visible. Use `Join` to await a product of results
or `Fork` to return a group owner. The `Map` combinator applies
one handler to a finite batch under a limit supplied by the application.
[Provider contracts](docs/DESIGN.md#provider-contracts)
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
  · [When to use a graph](docs/DESIGN.md#when-a-graph-adds-something)

### Apply handlers to finite inputs

- [x] **Limit each map stage independently.** Use `Map<H, Limit>`. Read a
  positive limit once per invocation. Refill slots
  after success or error and retain every result in input order. Verify that
  nested calls each enforce their own limit.
  [Provider selection](crates/main/cgp-concurrency/examples/provider_selection.rs)
  · [Nested limits](crates/main/cgp-concurrency/examples/map_limits.rs)
  · [Admission tests](crates/tests/cgp-concurrency-tests/tests/map_collections/admission.rs)
- [x] **Check composition across packages and workers.** Document how an
  application can combine packages through CGP handlers. Exercise
  a private predicate pipe for v0.9. Borrow each item across an await, move
  matches and retain errors. Run the same pipe with owned inputs on Tokio
  and Smol workers.
  [Worker graph review](docs/DESIGN.md#design-goals)
  · [Package plan](docs/DESIGN.md#planned-packages)
  · [Predicate tests](crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators.rs)
  · [Combinators](#v090--combinators)

### Submit and manage owned jobs

- [x] **Choose jobs at the fork call site.** Let the application select a
  spawner and child context per job list. Reuse `ExecutesHandlers<Jobs>` to
  reject mismatched job lists. Check each spawner’s ordered outcome types
  against the handlers, child context, code tag and inputs.
  Await the group after the parent goes out of scope and collect each outcome
  in declaration order.
  [Ownership tests](crates/tests/cgp-concurrency-tests/tests/facade/composition.rs)
  · [Explicit spawner binding](crates/main/cgp-concurrency/README.md#bind-a-spawner-directly)
- [x] **Clean up refused forks and cancel running groups.** On refusal, stop
  submitting, abort accepted children and drain them before returning the
  admission error. For running groups, support fresh or shared cancellation
  tokens and let each owner drain independently.
  [Admission tests](crates/tests/cgp-concurrency-tests/tests/fork_handlers/admission.rs)
  · [Cancellation tests](crates/tests/cgp-concurrency-tests/tests/fork_handlers/cancellation.rs)
  · [Fork example](crates/main/cgp-concurrency/examples/fork.rs)

## v0.8.0 — Graphs on workers

Select execution through [CGP wiring](docs/DESIGN.md#design-goals). Keep handler
types and call sites independent of the executor. Preserve borrowing inline and support owned
non-`Send` tasks on a local executor. With two free slots and two worker threads, independent nodes of
one graph must be able to execute simultaneously.

The `cgp-concurrency` facade owns execution and scheduling. The Hypershell
expansion belongs to `cgp-concurrency-macros`. The linked integration tests
run in the downstream `dispatch` and `graphs` targets with both runtimes enabled.

- [x] **Run joins and parallel groups through the application executor.**
  [Wire the executor](docs/DESIGN.md#design-goals) once on the application.
  The same handlers matched the inline results while two branches ran on
  distinct worker threads. A non-`Send` code tag worked for worker branches
  and for inline branches inside a transferable job.
  - [`executor::combinators::inline_branches_preserve_send_with_a_non_send_tag`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
  - [`executor::combinators::tokio_runs_wired_combinators`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
  - [`executor::combinators::smol_runs_wired_combinators`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
- [x] **Run bounded map items through the same executor.**
  [Map](crates/main/cgp-concurrency/src/batch/map.rs) admits items up to the configured
  limit and collects results in input order. The same two
  [combinator tests](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
  also verified maps inside joins, task errors and abort on drop for both
  active join branches and a map with queued input.
- [x] **Run independent graph nodes on separate workers.**
  The configured graph runner admits ready nodes with any executor.
  The [example](crates/main/cgp-concurrency/examples/parallel_graph.rs) exchanged
  thread IDs inside simultaneous sibling polls on Tokio and Smol.
  - [`executor::parallel::tokio_respects_limits_and_releases_dependents`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs)
  - [`executor::parallel::smol_respects_limits_and_releases_dependents`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs)
  - [`executor::parallel::tokio_releases_unread_results_before_join`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs)
  - [`executor::parallel::smol_releases_unread_results_before_join`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs)
- [x] **Share outputs and nest one graph definition across executors.**
  The [registration example](crates/main/cgp-concurrency/examples/graph_registration.rs)
  shares a root with a nested graph, borrows text inside an `Rc` inline and
  moves an owned `Cell<usize>` result on workers. [Registration](crates/main/cgp-concurrency/src/graph/registration.rs)
  checks each handler before erasure. Compile-fail examples reject a worker
  node holding an `Rc` across an await. Both runtimes matched the local
  report for `hello` and returned a count of five bytes.
  Both runtimes rejected a shared handle backed by another graph before scheduling.
  - [`executor::parallel::rejects_foreign_shared_output_before_dispatch`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs)
  - [`graph::extend_an_owned_inline_graph_with_a_shorter_borrow`](crates/tests/cgp-concurrency-tests/tests/graphs/graph.rs)
  - [`graph_stage::nested_dag_holds_one_outer_slot_while_both_children_run`](crates/tests/cgp-concurrency-tests/tests/graphs/graph_stage.rs)
- [x] **Fork a graph coordinator as one owned job.**
  The [pipe](crates/main/cgp-concurrency/examples/graph_registration.rs)
  checks its complete future with `impl_send_handler!` and drops the submitting
  context before joining. Both runtimes matched inline results, failure
  precedence and custom runner calls after validation. The
  [pipeline example](crates/main/cgp-concurrency/examples/fork_pipeline.rs)
  also runs the entire pipe as one local or worker task with inline branches.
  - [`executor::tokio_matches_inline_execution`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor.rs)
  - [`executor::smol_matches_inline_execution`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor.rs)
- [x] **Cancel nested worker graphs and reclaim their outputs.**
  Install the group token with [`GraphScope::from_token`](crates/main/cgp-concurrency/README.md#cancel-a-worker-graph).
  On both runtimes, nested admission stopped, admitted nodes drained and a
  previously recorded failure won. Payloads drop on success, cancellation, failure and abort even when
  callers retain spare handles.
  - [`executor::lifecycle::tokio_drains_and_aborts_spawned_nodes`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/lifecycle.rs)
  - [`executor::lifecycle::smol_drains_and_aborts_spawned_nodes`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/lifecycle.rs)
- [x] **Spawn owned non-`Send` branches on the local executor.**
  Wire `LocalExecution` and `LocalTaskSpawnerComponent` on Tokio and Smol.
  The [same graph](crates/main/cgp-concurrency/examples/graph_registration.rs)
  borrows inline, shares an owned `Rc` in local tasks and runs on workers.
  Both tests exercised joins, parallel groups, maps, the configured graph
  runner, nested cancellation and abort on drop.
  - [`executor::local::tokio_runs_owned_local_branches`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/local.rs)
  - [`executor::local::smol_runs_owned_local_branches`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/local.rs)
- [x] **Run the same Hypershell graph across executors.**
  The [same declaration](crates/main/cgp-concurrency/README.md#declare-a-graph-with-hypershell)
  preserved the command table, limit lookup and result order. Both runtimes
  matched hand-written edges, ran shared readers simultaneously and reported panics.
  - [`hypershell::spawned::tokio_runs_local_and_worker_commands`](crates/tests/cgp-concurrency-tests/tests/graphs/hypershell.rs)
  - [`hypershell::spawned::smol_runs_local_and_worker_commands`](crates/tests/cgp-concurrency-tests/tests/graphs/hypershell.rs)
  - [`executor::parallel::tokio_runs_siblings_on_distinct_workers`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs)
  - [`executor::parallel::smol_runs_siblings_on_distinct_workers`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs)
  - [`executor::parallel::tokio_raises_node_panics`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs)
  - [`executor::parallel::smol_raises_node_panics`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs)

[Run the checks](docs/TESTING.md#local-checks-and-ci) · [Forward compatibility](docs/DESIGN.md#compatibility-with-the-next-releases)

The [borrowed predicate](crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators.rs)
and [capacity-one handoff](docs/DESIGN.md#compatibility-with-the-next-releases)
show how callers can compose the next two features. Per-item rejection policy belongs to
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
first or `All` to check the batch. Show each [operation](docs/DESIGN.md#finite-collection-combinators)
in a runnable, runtime-free example.

Change existing handlers in the task that needs the change. Revisit
[optional adapters](#general-handler-adapters) when a caller needs them.

### Select results from finite inputs

The facade and prelude expose both filters. Each uses the same optional
[limit selector](docs/DESIGN.md#choosing-a-map-limit) as `Map`, defaults to
`map_limit` and reads the public stage's limit once on first poll.

The [executor tests](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
compare both filters under the same tag. They borrow inline, hold owned
[`Rc` inputs in local tasks](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/local.rs)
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
  The [`admission::filter_map` tests](crates/tests/cgp-concurrency-tests/tests/map_collections/admission.rs)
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
  `cgp-concurrency-tests` acceptance cases passed on Tokio and Smol. [Run the checks](docs/TESTING.md#local-checks-and-ci).
  - [`input_combinators`](crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators.rs)
    filters non-cloneable documents and runs the tagged pipe as one worker job.
    With only the public filter bound, one and two slots
    each admit exactly one replacement after rejection and read the limit
    once. A separate test observes rejected and failed inputs drop while the
    first call waits. The original matches surround the retained error.
  - [`executor::combinators`](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
    checks public `Keep<P>` with `impl_send_handler!` and submits individual
    items on Tokio and Smol. A worker filters owned `Cell<u8>` inputs without
    requiring `Sync`. A predicate holding an `Rc` across an await
    passes inline and locally. The [`Filter` compile-fail test](crates/main/cgp-concurrency/src/batch/filter.rs)
    rejects that predicate at the worker boundary because its future lacks `Send`.
  - The [standalone adapter](crates/main/cgp-handler-extra/README.md#keep-one-item)
    selects one owned item using only CGP. The facade re-exports the same
    type for worker bindings. The [dependency check](scripts/check-facade-features.sh)
    and [archive checks](docs/TESTING.md#handler-extension-checks) enforce the
    [crate boundary](docs/DESIGN.md#where-each-operation-belongs).

### Accumulate and search in order

Run these steps in the calling task. Test borrowed data inline and an owned
`Rc` across an await in a local job. In downstream tests, use `impl_send_handler!`
to check the same sequence as a worker job on Tokio and Smol. Keep the
[handler extensions](docs/DESIGN.md#planned-packages) usable without the facade.

- [x] **Accumulate with `Fold` and `Reduce`.** The
  [`cgp-handler-extra` package](crates/main/cgp-handler-extra/README.md)
  provides both as ordinary tagged handlers. The [ledger example](crates/main/cgp-handler-extra/examples/accumulate.rs)
  uses a supplied seed for `Fold` and pipes amounts into `Reduce`.
  - The [`accumulate` tests](crates/main/cgp-handler-extra/tests/accumulate.rs)
    passed on Rust 1.89. They check empty and singleton inputs and the exact
    accumulator and item at each step. Pending steps leave later inputs unread,
    including when the caller drops a reduction or a step returns an error.
  - The [downstream `facade` accumulation cases](crates/tests/cgp-concurrency-tests/tests/facade/accumulate.rs)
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
  - The [`input_combinators::search` regressions](crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/search.rs)
    reuse the tagged `Filter` predicate on borrowed titles. Both Tokio and Smol
    passed local jobs holding `Rc` across an await and whole worker jobs checked
    with `impl_send_handler!`. [Run the checks](docs/TESTING.md#handler-extension-checks).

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
  [ownership review](docs/DESIGN.md#extending-beyond-finite-batches) found no
  required change to the finite APIs. Both [publishing checks](crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs)
  passed on Rust 1.89 without a runtime.
  - After `Filter`, closing a full receiver woke the blocked send. The
    publisher recovered the unsent match and kept the batch tail. The queued
    match remained readable. [Bounded stages](#connect-handler-stages)
    still need shutdown and cancellation rules.
  - After `FilterMap`, dropping a paused batch stream released the waiting
    match. The consumer kept the delivered document. Existing
    [drop checks](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
    passed inline and on Tokio and Smol. To bound retained results during
    intake, [stream maps](#map-streams) need per-item admission through
    delivery. Error and cancellation policies remain open.

The [stream and router review](docs/DESIGN.md#publish-into-a-stream-or-router)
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
  awaits one [borrowed predicate](docs/DESIGN.md#choosing-one-branch) and moves the
  input to the selected handler. Both branches share the tag and output type.
  - The [branch tests](crates/main/cgp-handler-extra/tests/branch.rs) passed
    on Rust 1.89. They check both choices, predicate errors and failures
    from either branch. Cancelling during the predicate or the selected
    branch releases the input. The fixture also checks that a local dispatch
    tag can produce a `Send` future.
  - The [example and doctest](crates/main/cgp-handler-extra/examples/branch.rs)
    routed non-cloneable documents to publication or review and rejected
    a missing title. See the [diagram](README.md#choose-one-branch) and
    [verification commands](docs/TESTING.md#handler-extension-checks).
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
    missing limit separately. See the [verification commands](docs/TESTING.md#handler-extension-checks)
    and [ownership review](docs/DESIGN.md#validating-before-a-pipe-continues).
    Stream cancellation policy remains with [bounded streams](#connect-handler-stages).
- [x] **Compose the two packages in a downstream application.** The
  [two pipes](docs/DESIGN.md#validating-before-a-pipe-continues) adapt one pure
  boolean computer for `Validate` before `ParallelHandlers` or `GraphHandlers`.
  These downstream facade tests passed on Rust 1.89.
  - [`composition::validation::inline_borrows_the_configuration`](crates/tests/cgp-concurrency-tests/tests/facade/composition/validation.rs)
    used a borrowed string without a runtime. Both branches received the
    original allocation under the `Configure` tag.
  - [`composition::validation::owned::tokio_local_and_worker`](crates/tests/cgp-concurrency-tests/tests/facade/composition/validation.rs)
    and [`composition::validation::owned::smol_local_and_worker`](crates/tests/cgp-concurrency-tests/tests/facade/composition/validation.rs)
    repeated the checks with local `Rc` and transferable `Arc` inputs.
  - In every case, rejection skipped registration and started no jobs.
    The caller received distinct parse and graph limit errors.
    [Run the composition checks](docs/TESTING.md#local-checks-and-ci).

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
    See the [design](docs/DESIGN.md#publishing-a-site) and
    [verification commands](docs/TESTING.md#handler-extension-checks).

- [x] **Review the new handlers against the next two releases.** The
  [ownership review](docs/DESIGN.md#publish-into-a-stream-or-router) traces
  rejection, delivery and cancellation. Both checks passed on Rust 1.89
  without runtime features.
  - The [site test](crates/tests/cgp-concurrency-tests/examples/publish_site/tests.rs)
    dropped an accepted article during rendering and observed the body
    receiver close. A [stream map](#map-streams) must count undelivered
    pages and errors and decide what to do with them on cancellation.
  - The [delivery tests](crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs)
    drained the review queue while publication waited for space. Closing
    the full destination returned the unsent document. Dropping the call
    released it. The queued document survived both. Coordinating shutdown
    belongs to the [router](#v0130--route-stream-items-by-predicate-variant-or-key).

### Restructure the concurrency facade

Keep public imports, executor bindings and Rust 1.89 support stable.
Use `mod.rs` for directories with child modules. The
[module guide](docs/DESIGN.md#inside-the-concurrency-facade) describes the split.

- [x] **Share executor binding and task construction.**
  The [context tests](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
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
  The [collection tests](crates/tests/cgp-concurrency-tests/tests/map_collections/admission.rs)
  and [executor tests](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
  covered lazy admission, skips, error order and cleanup on drop.
- [x] **Separate item dispatch from graph storage.**
  The [handoff test](crates/main/cgp-concurrency/src/executor/tests.rs)
  dispatched one item without graph storage. The [graph tests](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/lifecycle.rs)
  retained typed outputs through the public executor binding.
- [x] **Isolate the prelude and verify public imports.**
  All-features rustdoc matched `4f632e9` on 109 item paths and 56 prelude
  declarations. The [feature checks](scripts/check-facade-features.sh) compiled
  both graph and worker macros with a renamed dependency.
