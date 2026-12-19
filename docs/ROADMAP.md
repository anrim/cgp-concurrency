# Roadmap

The next release, **v0.12**, lets callers [connect stream stages](#connect-handler-stages),
[declare a queue at the type level](#type-level-stream-queue) and
merge results from live feeds. See the
[changelog](../CHANGELOG.md#changelog) for released features.

## Release roadmap

Each checkbox represents one commit that delivers an observable improvement for
a caller and includes its checks. Before closing a feature or releasing it, apply the
[definition of done](TESTING.md#definition-of-done) to the caller workflow, each
[applicable requirement](TRACEABILITY.md#requirements-traceability) and its execution modes. Keep open checks with
the feature they cover. Unscheduled work stays in the [package backlog](#independent-work-by-package).

| Target | Feature and acceptance tasks | Requirements and checks |
| --- | --- | --- |
| v0.12 | [Connect handler stages](#connect-handler-stages) | [Finish or stop connected stages together](TRACEABILITY.md#connected-stages) |
| v0.12 | [Declare a queue at the type level](#type-level-stream-queue) | [Define a bounded stream pipeline once](TRACEABILITY.md#stream-queue) |
| v0.13 | [Route an open feed to bounded outputs](#route-an-open-feed-to-bounded-outputs) | [Route an open feed to bounded outputs](TRACEABILITY.md#stream-routing) |
| v0.14 | [Submit jobs to a bounded pool and drain accepted work](#submit-jobs-to-a-bounded-pool-and-drain-accepted-work) | [Share a bounded worker pool](TRACEABILITY.md#worker-pool) |
| v0.14 | [Run jobs for the same key in order](#run-jobs-for-the-same-key-in-order) | [Share a bounded worker pool](TRACEABILITY.md#worker-pool) |
| v0.15 | [Explain stream backpressure with metrics](#explain-stream-backpressure-with-metrics) | [Find out why a stream is stalled or failed](TRACEABILITY.md#diagnostics) |
| v0.15 | [Trace failures and cancellation across tasks](#trace-failures-and-cancellation-across-tasks) | [Find out why a stream is stalled or failed](TRACEABILITY.md#diagnostics) |

## v0.12.0 — Connect stream stages and merge their outputs

A log reader can pause two bounded feeds, drain one after it closes and
receive new records from the other. If either stage fails, the reader keeps
delivered records and can resume an interrupted wait for the original error.

### Connect handler stages

The connection owns the queue and both stages, whether the reader or an
executor drives them. Live maps on either side have independent limits.
Both stages keep the application's `Handler<App, Code, Item>` wiring.
[Workflow and checks](TESTING.md#case-connected-stages) ·
[Requirements and design](TRACEABILITY.md#connected-stages)

- [x] [**Read from two connected stages inline.**]{#inline-connection .task}
  Bind `InlineExecution` on the application. Polling the reader drives
  both borrowed stages. Interrupt a read with the queue full and resume
  without losing work. Even with room for every item, a long ready feed
  yields before exhaustion. Drop the owner to release both stages and
  resume a borrowed source at the first unread item.
  [Inline checks](TESTING.md#inline-connection)

- [x] [**Drain a closed feed while another stays live.**]{#drain-feeds .task}
  The [two-feed reader](../crates/main/cgp-concurrency/examples/drain_feeds.rs)
  drains left and receives a fresh right record. Drop a borrowed wait to
  read the last result, then resume for one success after both stages exit.
  Drain buffered output across polling yields without another input wake.
  [Drain checks](TESTING.md#two-live-feeds)

- [x] [**Run connected stages using the application’s executor.**]{#owned-stages .task}
  [Change `AsyncExecutorComponent` to run the same stages inline, locally
  or on workers.]{#connection-execution} Inline stages can borrow. Local
  and worker tasks own their stages. Only work crossing threads needs
  to be transferable. A nested map can use its own application.
  Local and worker stages advance up to their limits while reads and waits
  pause. Dropping the owner requests abort and the executor completes cleanup.
  [Local example](../crates/main/cgp-concurrency/examples/connect_owned.rs) ·
  [Wiring checks](TESTING.md#connection-execution) ·
  [Owned checks](TESTING.md#owned-stage-progress)

- [x] [**Bound a live map on either side of the queue.**]{#connected-map .task}
  Connect two maps with independent limits. A ready result or item
  error can pass an earlier call. Yielding it frees one map slot.
  Count the queued item, pending send and unread output separately.
  The forwarder waits for acceptance and the owned consumer waits for
  the reader before taking more work. [Capacity rules](DESIGN.md#bounded-processing) ·
  [Admission and delivery](DESIGN.md#connection-admission-and-delivery) ·
  [Log example](../crates/main/cgp-concurrency/examples/connect_map.rs) ·
  [Map checks](TESTING.md#map-limits-and-delivery)

  [**Shared bounded processing.**]{#bounded-processing-plan .plan}
  Maps and forwarding [start calls on demand](DESIGN.md#shared-bounded-processing).
  Ordered batches and owned consumers use the same fold for delivery.
  [Check refill and allocation costs](TESTING.md#bounded-processing-comparison)
  with independent map and queue limits.

- [x] [**Recover a blocked send when the consumer exits.**]{#consumer-exit .task}
  With A queued, await the failed send to recover B and leave C unread.
  Resume the wait for the original consumer error or early closure after
  both exits. Separately, drop a blocked forward while the consumer stays
  open. Release B and reuse the sender to deliver A and C in order.
  [Recovery example](../crates/main/cgp-concurrency/examples/recover_send.rs) ·
  [Consumer checks](TESTING.md#consumer-exit)

- [x] [**Keep delivered records when the producer fails.**]{#producer-failure .task}
  Fail the right producer and wake its blocked peer. Release queued and
  unfinished work while keeping records already read or accepted externally.
  Fail during a handler poll and withhold its result in every mode.
  Resume the wait for the original error after both exits.
  [Example](../crates/main/cgp-concurrency/examples/producer_failure.rs) ·
  [Producer checks](TESTING.md#producer-failure)

- [x] [**Cancel without draining unread output.**]{#cancel-connection .task}
  Cancel with either stage blocked. Keep delivered records and release
  unread work. Cancel with both maps blocked and check for zero further
  admissions or transfers. Resume an interrupted wait to collect the
  first recorded cause once both stages exit.
  [Example](../crates/main/cgp-concurrency/examples/cancel_connection.rs) ·
  [Cancellation checks](TESTING.md#connected-stages)

### Declare a queue at the type level {#type-level-stream-queue}

The [log reader](../crates/main/cgp-concurrency/examples/queue.rs) names
`stream::Queue<Map<Decode>, Map<Report>>` once. The application supplies
the capacity and executor. The [existing connection](#connect-handler-stages)
owns the work. [Requirements and checks](TRACEABILITY.md#stream-queue)

- [x] [**Declare queued stages at the type level.**]{#declare-queued-stages .task}
  Use `Logs::stream` under the same tag in all five execution modes.
  Read an item error and then a valid record before the feed closes.
  [Direct pipe or queue](DESIGN.md#stream-queue) · [Stream checks](TESTING.md#queue-executors)

- [x] [**Configure queue capacity through the application.**]{#configure-stream-queue .task}
  Set both map limits to one and block the first report. Selecting a
  two-slot field instead of the one-slot default permits one more source
  read. A getter keyed by the queue type runs once at setup.
  [Capacity lookup](DESIGN.md#configure-queue-capacity) · [Capacity checks](TESTING.md#queue-capacity-lookup)

- [x] [**Start and manage a queued pipeline.**]{#start-stream-queue .task}
  Use `Logs::start` to keep the owner. Interrupt a wait, finish reading
  and collect `Drained` once. Cancel with a full queue and verify that
  both stages exit without reading the next record.
  [Owner lifetime](DESIGN.md#keep-the-connection-owner) · [Owner checks](TESTING.md#queue-owner)

- [x] [**Compose a queue with other stream stages.**]{#compose-stream-queue .task}
  Place `Queue` between two stages in `PipeHandlers`. Leave the source
  unread until the first poll, then pass the first stage’s selected
  record through the queue to the final map. Dropping a two-queue pipe
  stops the original source. With nested queues, collect an inner task
  failure from the outer owner after all stages exit.
  [Composition](DESIGN.md#compose-a-queue-in-a-pipe) · [Pipe checks](TESTING.md#queue-composition)

**Forward compatibility.** A [router](#route-an-open-feed-to-bounded-outputs)
must let each destination drain accepted records when routing stops.
A [pool](#submit-jobs-to-a-bounded-pool-and-drain-accepted-work) must share
the last free slot across submitters. Both remain future work.

## v0.13.0 — Route stream items by predicate, variant, or key

The [publishing tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs)
already select an inbox for one document and recover a failed send. The
caller keeps the receivers and gives the router exclusive sending endpoints.
Route interleaved article revisions to two capacity-one outputs by
ID. Read the first revision before closing the input. A successful enqueue
gives the destination ownership of that revision, even if the caller cancels
immediately afterward. Predicate, variant and key routing share the same
[shutdown rules](DESIGN.md#publish-into-a-stream-or-router).

### Route an open feed to bounded outputs

An application can already route one item and recover a failed send.
Reuse [sequential forwarding](DESIGN.md#connection-admission-and-delivery)
for the selected output. Its reader keeps accepted items when routing stops.

- [ ] [**Deliver files to the matching output before input closes.**]{#route-files .task} Adapt the
  [Partition example](../crates/main/cgp-concurrency/examples/partition/main.rs).
  Route a Markdown file and a plain-text file once each, then fail the
  predicate for a third file. Recover that file with the error.
  Neither output receives it. Count three decisions and resume at a fourth,
  valid file. Drain both outputs to the end.

  **Recover a rejected entry.** Send an error to alerts and
  a routine entry to storage. Reject an oversized entry before routing, recover
  it and retry it once. Only the selected output receives the retry.
  [Existing handler workflow](TESTING.md#case-routing)
- [ ] [**Choose a named output by variant.**]{#route-variants .task} Route build, test, and publish
  events to distinct destinations. Verify that only the chosen output receives
  the event. Reuse the existing [variant matching](DESIGN.md#dispatch-by-variant) in the application selector.
- [ ] [**Wait for the selected output.**]{#wait-for-output .task} Fill it and verify that the router holds
  at most one unsent item and pauses intake while other outputs drain. Free one
  slot and deliver that item once. Exercise both predicate and variant selectors.
  In the [file workflow](TESTING.md#case-grouping), pause the warning
  output. After resuming, both groups must preserve line order and the caller
  must be able to identify a failed file by its original position.
- [ ] [**Recover an unsent item when its destination closes.**]{#recover-send .task} With A queued,
  B waiting and C unread, return B with the closure error
  and close the other outputs to further sends. Cancelling the router or
  dropping its owner instead releases B once.
  In each case A stays readable once, no output receives B and C stays unread.
  Close every output to new sends
  and let readers drain to the end, including after cancellation and owner drop.
  Verify that a separate queue still accepts and delivers new items.
  Settle a send once when closure and cancellation overlap.
  Exercise both orders. Closure first preserves B for return. Cancellation first
  releases B. Dropping the owner releases an uncollected return. If B was already
  accepted, its receiver keeps it in both orders.
  [Router shutdown checks](TESTING.md#router-shutdown)
- [ ] [**Finish routing when the input producer stops.**]{#drain-routing .task} Close the source
  with B waiting and C still buffered. Wait for space, send B, then route C.
  Drain both outputs to the end
  and check that each receives its items exactly once in arrival order.

#### Keep related items on one output

- [ ] [**Partition by a stable key.**]{#route-by-key .task} Interleave revisions from several articles.
  Keep each article ID on the same output for the router’s lifetime. Verify
  arrival order on each output, including when two keys share a partition.
  Repeat the [router shutdown checks](TESTING.md#router-shutdown) with a full
  partition.

## v0.14.0 — Balance jobs by worker capacity or route by key

[Worker execution](DESIGN.md#choosing-execution-policy) already runs transferable
tasks on runtime worker threads. A [map limit](DESIGN.md#scope-of-concurrency-limits)
applies to one invocation. The pool lets independent callers submit against
the same capacity. Have two collectors compete for the last slot. Call the
accepted job A1 and withdraw the other. When the worker takes A1, queue A2 for the same key.
Finish B1 on a different worker. Let A1's submitter leave, close admission
and fail A1. A2 must still run after A1 exits. Collect one outcome per
accepted job. [Pool ownership](DESIGN.md#worker-pool-ownership) · [Pool acceptance scenario](TESTING.md#worker-pool-shutdown)

### Submit jobs to a bounded pool and drain accepted work

An owned group already accounts for jobs submitted together. Apply the
[capacity rules](DESIGN.md#bounded-processing) across all submitters.
Count queued and running jobs separately.

- [ ] [**Share capacity across submitters.**]{#pool-capacity .task} Have two callers compete for one
  free slot. Accept one submission. Withdraw the other
  and verify one release, no return and zero starts. When the worker
  takes the accepted job,
  refill that slot while the job runs. Count queue space separately from
  running jobs and any nested map limit.
- [ ] [**Close the pool with work outstanding.**]{#pool-closure .task} Close with a running job, a
  queued job and a waiting submitter. Return the original waiting job with
  the refusal and observe zero starts for it.
  Close again just after acceptance in a separate run. Let the submitter
  leave and collect one outcome
  per accepted job through another caller, including the last job accepted.
  Fail one job, then repeat with a panic. Both
  times the pool must finish the remaining jobs.

  **Keep outcomes after losing the pool owner.** Drop the owner
  with a submission waiting, a job queued, one running and one finished.
  Return the waiting job, cancel the queued job with zero starts and ask
  the running job to stop. Collect each accepted job’s outcome once through
  retained waiters, including the result already produced.
- [ ] [**Take turns among eligible workers.**]{#rotate-workers .task} For unkeyed jobs, rotate the first
  choice after each acceptance. Fill one of three queues, skip it, and include it again when
  space opens. Wait if all queues are full. Ship this default with the pool so
  callers can submit jobs without selecting a worker.

### Run jobs for the same key in order

The stream router preserves arrival order at a destination. The pool must
also wait for the previous job to finish before starting the next for that key.

- [ ] [**Serialize related jobs.**]{#serialize-jobs .task} Use the router’s [stable partition](#keep-related-items-on-one-output)
  to choose a queue at submission time. Hold one article revision and verify
  that its next revision starts only after the first exits, including after
  an error or panic. Submit the same key concurrently from two callers and
  check execution against queue acceptance order.
- [ ] [**Make progress on other keys.**]{#other-keys .task} Fill the chosen queue and submit another
  revision for that key. Check that it waits even with another worker idle.
  Let that worker finish a job for a different article, then free space and
  verify the waiting revision runs on its assigned worker. Skew submissions
  toward one key and check that its queue stays within capacity.

## v0.15.0 — Stream observability for backpressure and failures

Today the [HTTP report](../crates/tests/cgp-concurrency-tests/examples/http_logs/main.rs) returns a summary or a typed
error. Run two reports with the same handler tag. Pause one and use its
metrics to identify the occupied slots. Resume it, inject a read failure, and
use its trace to name the run, stage, and item that failed. The other report
must keep its own counts and finish normally. Use an in-memory recorder so
the example can check the diagnosis against the inputs.

### Explain stream backpressure with metrics

Observe the [existing stage boundaries](DESIGN.md#bounded-composition).
Count each admission and release once. Verify that observation preserves
intake, delivery and cleanup.

- [ ] [**See running jobs and results waiting for delivery.**]{#count-jobs .task} In the
  [HTTP report](../crates/tests/cgp-concurrency-tests/examples/http_logs/report.rs),
  start A and hold B after admission but before it starts. Expect one
  running job and one waiting to start. Interrupt the pending read and
  resume it. Let B start and finish while delivery is paused. The caller still sees
  two admissions, one running job, one waiting result and zero deliveries.
  C stays unread until the caller receives B and asks again. At the end,
  reconcile three admissions and three deliveries with three independently
  counted reads on both Tokio and Smol local executors.

  Record `Started` and `Completed` inside the job and `Admitted`,
  `Delivered` and `Discarded` at the map boundary. A panic or abort before return emits no
  `Completed`. A raised task failure counts as delivered when the caller
  receives it. Check the live counts in both exit paths. Panic one started job and
  read its error. In a separate run, drop the map with a started job pending
  and wait for its cleanup guard. After each exit the running count is zero.
  Keep a peer in a second application instance gated throughout and check that
  its running count stays at one.

  **Account for work that never reaches the reader.** Stop the run with a
  job waiting, running or holding a ready result. After cleanup, match every
  map admission to one delivery or one discard.
  For a filter, count intentional skips separately.
  With one match, one skip, one error and one interrupted job expect two
  deliveries, one skip and one discard.
  Verify completion separately. [Progress counts](DESIGN.md#observing-stream-progress) · [Accounting checks](TESTING.md#stream-observation)

  In `App<R, O>`, bind the runtime and observer independently.
  Use `UseType<O>` and `UseFields` for the observer type and getter.
  `Observed<Map<Job, Limit>>` borrows the recorder and calls `CanRecord<Event>`
  synchronously. Executor-side clones share that instance's recorder.
  Two application instances retain separate settings and counts.

  The ordinary map with no observer, the observed map with `IgnoreEvents`,
  and the in-memory recorder must produce identical reads, admissions, and
  results. Exercise the bindings through the `no_std` facade on Rust 1.89
  and CGP v0.8. The observed call must fail to compile with a recorder
  missing `CanRecord<Admitted>`.
- [ ] [**Identify which limit stopped intake.**]{#identify-limits .task} With a capacity-one queue,
  two occupied map slots, and one producer blocked on a send, the caller
  sees those three counts separately. Deliver one map result. On the next
  poll, admitting the queued item frees the queue slot and wakes the sender.
  A receipt confirms the reader's delivery without counting it again.
  Use bounded labels such as stage, executor, and outcome.
  [Queue and map limits](#connect-handler-stages)

  To show what enabling these metrics costs, run the same construction, fold,
  map, and HTTP workloads on one revision with matching inputs, executor, limits, and
  consumer. Compare the ordinary pipeline, an instrumented pipeline using
  `IgnoreEvents`, and one recording in-memory metrics. Report setup and first-result
  latency, drain throughput, CPU time, allocations, and peak and retained heap. Verify
  the no-op path preserves the baseline’s zero-allocation cases.
  [Benchmark method](TESTING.md#compare-stream-costs)

  Validate outputs outside the timing window. Check fold steps, admissions, and
  deliveries against independent fixture counts. Dropping an unpolled pipeline
  should record zero source attachments. A pending first poll should record one.
  Include recording in the timed operation and format or export the measurements
  afterward.

### Trace failures and cancellation across tasks

The caller already receives a typed outcome when a task ends.

The report already returns a typed error. The new diagnostic must identify
which run, stage, and item produced it, even when two reports overlap.

- [ ] [**Diagnose a failed HTTP report.**]{#diagnose-report .task} Let the application choose structured logging,
  tracing, or both, and supply its subscriber and exporter. Count a malformed line,
  continue processing, then fail a read with `BrokenPipe`. Capture the failure log and
  its matching run, stage, and item span in memory. Render one diagnosis and verify the
  caller receives `Issue::Read`. Repeat with a worker panic and verify `Issue::Task`
  retains its `TaskFailure`. Keep item IDs in diagnostics and omit raw log lines by
  default.
- [ ] [**Configure two instances independently.**]{#independent-settings .task} Give two instances of the same observer
  type different log filters and trace sampling settings. Sample every trace on one and
  none on the other. Inject the same error. Only the first exports its trace,
  each emits exactly the log records its filter admits, and both return the
  same error and count the same events with metrics enabled.
- [ ] [**Preserve the parent trace across submission.**]{#parent-trace .task} Interleave two reports with the
  same code tag. After an await, every item span still has its original
  parent in the submitting report’s trace. Check
  inline and on local and worker executors under Tokio and Smol. Exercise
  borrowed inputs inline and an `Rc` observer locally. Require transfer only for work
  crossing threads.
- [ ] [**Trace delivery and cleanup once.**]{#trace-cleanup .task} Drop a pending `next()`, resume the map
  and record the item’s delivery once. Cancel a connected run explicitly,
  then drop its owner. Separately drop a live map with jobs outstanding.
  Record abort requests for spawned work and confirm eventual cleanup with
  a drop guard. End each trace once on success,
  failure, explicit cancellation or owner drop. Compare the instrumented and
  ordinary paths for the same admissions, outcomes and cleanup.

The live counts above describe stream stages. Showing which prerequisite a particular graph step is waiting for remains an unscheduled use case.

Durable run history, retries, and checkpoints are tracked under
[workflow orchestration](#workflow-orchestration).

## Independent work by package

These proposals can proceed independently of the release schedule. Keep a
proposal here until a caller needs it. Links in this backlog identify the existing behavior a proposal would extend. Promote it to a task when the existing
workflow and the expected improvement can both be demonstrated.

Revisit **fair merging of more than two streams** if a caller needs a bounded
wait across a fixed set. Try `futures_util::stream::select_all` with that
workload first. A separate merger would need to show where an always-ready
input can delay a newly ready one beyond one rotation, then satisfy that bound
while preserving order and draining closed and empty sets. [Read ready results](TRACEABILITY.md#live-results)

Revisit **least-loaded worker selection** if the bounded pool’s rotation makes
a caller wait behind a busy worker while another is idle. Compare both policies
on the same queued and running jobs. Show that the waiting job starts on the
idle worker, skip full queues, and rotate among ties. [Proposed worker pool](TRACEABILITY.md#worker-pool)

Earlier designs also left several ideas unscheduled. Revisit library-managed work
stealing, adaptive balancing, dynamic worker membership, or partition resizing
when a workload needs scheduling beyond a fixed pool. Remote execution, detached
tasks, supervision trees, hedged or speculative execution, live typed values on
graph edges, and durable stream state each need a separate ownership and failure
contract.

**Task API.** Revisit single-task `spawn_cancellable` if callers still repeat token
setup after the fork refactor. Preserve explicit token sharing. [Own a task](TRACEABILITY.md#owned-task)

### Work across service instances

These needs are unscheduled. Before selecting a release, try each proposed workflow
across separate processes with a downstream caller and its existing transport.
Record which guarantees the transport supplies and what the application still
has to coordinate. [Service boundaries](DESIGN.md#work-across-service-instances) · [Distributed acceptance scenarios](TESTING.md#work-across-service-instances)

Lose a reply before and after the caller receives a receipt. Preserve known
acceptance when only completion is uncertain. Compare both cases with a
refusal and a completed application error. After worker loss, repeat the
lookup through a second gateway. Check that no replacement starts and that
the next job for the same key waits until the earlier outcome is settled.

| Caller need and requirements | Decision before scheduling |
| --- | --- |
| [Queue recovery](TRACEABILITY.md#durable-queue) | Which provider can demonstrate [recovery across restarts](#durable-queues) and how long can it resolve a lost receipt? |
| [Remote routing and retry](TRACEABILITY.md#remote-retry){#remote-retry .task} | Which destinations recognize a repeated request ID, and for how long? |
| [Load balancing](TRACEABILITY.md#remote-workers){#remote-workers .task} | Who reports membership and free slots? When can capacity be reassigned after a disconnect, and who resolves the accepted job’s outcome? |
| [Partitioning by key](TRACEABILITY.md#partition-handoff){#partition-handoff .task} | Who authorizes a change of owner and settles an update left unfinished by its old owner? |

#### Durable queues

Keep this proposal unscheduled until a downstream caller can run the
[recovery scenario](TESTING.md#durable-queue-recovery) across processes.
Use the application's queue provider and a destination that recognizes
repeated IDs. [Ownership and recovery](DESIGN.md#durable-queue-recovery)

- [**Recover a submission after a lost reply.**]{#queue-receipt .task} Recover one receipt for the
  same ID, restart the queue and deliver the original batch. Distinguish
  refusals from unknown outcomes
  and reject conflicting ID reuse.
- [**Finish processing after a consumer crashes.**]{#queue-crash .task} Crash after recording
  the effect. Claim the batch again,
  reject the stale claim and confirm the new
  attempt. After restart require one destination write and a free slot.
- [**Keep a backlog bounded and recover failed items.**]{#queue-limits .task} Limit outstanding
  work through confirmation or durable failure, active deliveries
  and item size. Bound retries
  while other work proceeds.
  Inspect failed items and replay one deliberately.
- [**Stop a consumer without losing work.**]{#queue-shutdown .task} Drain or release its claims.
  Check backlog counts and age against the
  accepted IDs before and after restart.

### Graph performance follow-ups

Use the [mapped graph baseline](../crates/tests/cgp-concurrency-tests/benches/README.md#mapped-request-graphs) to decide
whether either change warrants a feature. Compare **fixed-layout preparation**
against registering a graph on every call for singleton latency and allocations.
Evaluate **shared scheduling** separately for overlapping-run throughput and
cancellation isolation. Preserve input-dependent registration and per-request state
in both comparisons. [Measure concurrency costs](TRACEABILITY.md#performance)

### General handler adapters

These proposals operate on one value in a pipeline. Schedule them with the
application or handler change that needs them. Keep them usable without
concurrency and check [upstream alternatives](DESIGN.md#general-handler-adapters).
Propose reusable extensions to upstream `cgp-handler` once callers establish the need.

#### Compose a named report

Revisit `WithStreamInput` when a second application repeats the forwarding
handler in the [ordinary log command](DESIGN.md#one-pipeline-for-a-live-feed-and-a-report).
The earlier prototype excluded consumers of native streams. A candidate
earns a task if both callers can remove their forwarding handler and still
pass the same borrowed inputs, select the same tag, and run under the same
executor. Keep the existing `Fold` signature and stage construction inside
the application. [Summarize a stream](TRACEABILITY.md#summary)

#### Bind values to a context

Revisit [general binding](DESIGN.md#bind-a-value-to-its-context) when a caller
has to repeat context and tag selection across ad hoc calls. Compare its
current calls with binding once and carrying the tag through a change of value.
The candidate must produce the same borrowed output, propagate the same
failure, and preserve transfer of a compatible binding. Check upstream CGP
and fixed composition with that caller before scheduling a new adapter. [Execution choices](TRACEABILITY.md#execution-placement)

#### Convert and dispatch

- [ ] [**Pass a converted value to the next handler.**]{#convert-value .task} Use Rust conversions in
  `ConvertTo<T>` and `TryConvertTo<T>`. On success the next stage receives
  the converted value exactly once. On failure it runs zero times and the
  caller receives the original cause through `RaiseResult`. Use
  [CGP promotion](DESIGN.md#adapting-a-computation-to-a-handler) when the error already matches.
  [Conversion requirements and checks](TRACEABILITY.md#conversion)

Use the [upstream matcher aliases](DESIGN.md#dispatch-by-variant) with the
typed build request below. Distinct payloads select by type and variants
sharing a payload type select by field. Preserve the tag, run only the
selected handler, and propagate its error. Revisit an adapter only if that
caller still has a gap. [Choose a handler](TRACEABILITY.md#routing)

#### Initialize a fold

The [summary](../crates/tests/cgp-concurrency-tests/examples/publish_summary.rs)
starts with empty counters. The [site report](DESIGN.md#publishing-a-site)
needs a section name from outside the results. Keep both initializers
local. Revisit a shared adapter if another caller repeats the setup.

### Build application

These optional extensions follow the [proposed build workflow](../crates/main/cgp-concurrency/examples/build/README.md#proposed-application-extensions).
Keep them in the application. Preserve the runnable local release path at each step.
[Image approval](TRACEABILITY.md#build-approval) · [Build requests](TRACEABILITY.md#build-requests)

- [ ] [**Isolate concurrent runs.**]{#isolate-build-runs .task} Run two releases sharing clients and the blocking
  pool. Verify distinct workspaces, candidates and temporary keys. Keep each run's
  artifacts alive through its last tool call, even if the caller drops the run.
  Drop A during that call and finish B. B must publish its own candidate and
  retain access to its own keys while A is being cleaned up.
- [ ] [**Run the image checks without Docker.**]{#check-image-without-docker .task} Bind the builder and both checks
  to in-memory providers and verify they use the same build. Move image records
  and handlers into application modules as needed for that substitution. Keep
  the named pipeline visible in the [entry point](../crates/main/cgp-concurrency/examples/build/main.rs)
  and the local command and tool provider working. Run the approval test, compile
  the Docker preview test, and link the modules from the [build guide](../crates/main/cgp-concurrency/examples/build/README.md).
- [ ] [**Stage, sign, and publish a release in memory.**]{#publish-in-memory .task} Run the same pipeline
  with the local or in-memory providers. In the in-memory case observe zero
  external tool calls and the same approved digest at staging, signing, and
  publication.
- [ ] [**Preserve service failures.**]{#preserve-service-failures .task} Use CGP error raising and wrapping. Inject a failure
  before an image exists and another after staging. Report the operation, original
  cause and digest when available.
- [ ] [**Approve the original image.**]{#approve-original-image .task} Carry its digest through `ReturnInput`. In
  `CheckImage`, reject even unanimous receipts for a different image. Identify the
  failed check and both digests. Only approval produces the input required by signing.
- [ ] [**Run the CLI from Debug and Release images.**]{#run-image-cli .task} Both images pass the same
  `HasImage` smoke test. Inspect their contents and find debug symbols and
  debugging tools in Debug and a stripped binary in the minimal Release image.
- [ ] [**Choose Debug or Release with a typed request.**]{#select-build-profile .task} A blank source causes
  zero service calls. Each valid `BuildRequest` invokes only its chosen
  pipeline and returns the common outcome. A failing build returns its error
  and makes zero report calls.
- [ ] [**Keep a signed release locally.**]{#keep-signed-release .task} Omit the registry repository. Skip registry
  calls and verify the returned artifact and signature remain usable after run cleanup.
  With a repository, preserve concurrent staging and checks, require the staged receipt
  and verify the published tag and signature. Inject a failure after staging
  and check the surviving artifacts against the documented ownership policy.
- [ ] [**Negotiate registry formats.**]{#negotiate-registry-formats .task} Select the first compatible builder preference
  before building once. On mismatch, report both sets and skip the build. Local builds
  use their local format without registry discovery.
- [ ] [**Receive a batch result for every build request.**]{#report-batch-builds .task} Submit Debug, local
  Release, and published Release in that order. Hold the Debug build, fail the
  local Release, and let the published Release succeed. The ordered map returns
  three outcomes in submission order, including the error in position two.
  Count admitted requests against the batch limit separately from the checks
  running within each release.

### Workflow orchestration

Introduce `crates/main/cgp-workflow` when applications share a concrete need
across attempts or runs. Schedule its first release with a caller and tests.
Keep domain decisions and storage bindings in the application.
[Run history and recovery](TRACEABILITY.md#workflow-recovery)

- [ ] [**Read one history per run.**]{#read-run-history .task} Start two runs, interleave their progress,
  and fail one while the other succeeds. Each history contains its own start,
  progress, and exactly one terminal event with the matching outcome.
- [ ] [**Retry a failed operation.**]{#retry-operation .task} Let the application classify failures and
  set an attempt limit. With a limit of two, a transient failure followed by
  success makes two attempts. Two transient failures exhaust the limit.
  A permanent error or cancellation after the first failure starts no second
  attempt.
- [ ] [**Resume from a checkpoint.**]{#resume-checkpoint .task} Use application-provided storage. Interrupt
  a run after saving step A, then resume it. B receives A’s saved result and
  A’s invocation count stays at one. Separately interrupt B after its external
  effect but before its checkpoint. Record whether B is replayed under the
  documented policy and demonstrate how the caller avoids a duplicate effect.
