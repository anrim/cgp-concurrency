# Roadmap

The next release, **v0.12**, lets callers [connect stream stages](#connect-handler-stages),
merge their outputs and wait for both stages to finish. See the
[changelog](../CHANGELOG.md) for released features.

## Release roadmap

Each checkbox represents one commit that delivers an observable improvement for
a caller and includes its checks. Before closing a feature or releasing it, apply the
[definition of done](TESTING.md#definition-of-done) to the caller workflow, each
applicable requirement and the execution modes it supports. Keep open checks with
the feature they cover. Unscheduled work stays in the [package backlog](#independent-work-by-package).

| Target | Feature and acceptance tasks | User need | Selected requirements |
| --- | --- | --- | --- |
| v0.12 | [Connect handler stages](#connect-handler-stages) | [Finish or stop connected stages together](REQUIREMENTS.md#need-connected-stages "Addresses") | [Finish a bounded connection] · [Queue capacity][Bound the queue between stages] · [Stop a blocked connection] · [Report the first terminal cause] |
| v0.13 | [Route an open feed to bounded outputs](#route-an-open-feed-to-bounded-outputs) | [Route an open feed to bounded outputs](REQUIREMENTS.md#need-stream-routing "Addresses") | [Deliver to the selected output][Deliver each item to its selected output] · [Pause at a full output][Pause intake at a full output] · [Recover on destination closure][Report destination closure] · [Release on cancellation][Account for a router item at shutdown] · [Drain on input closure][Drain routed outputs after input closes] |
| v0.14 | [Submit jobs to a bounded pool and drain accepted work](#submit-jobs-to-a-bounded-pool-and-drain-accepted-work) | [Share a bounded worker pool](REQUIREMENTS.md#need-worker-pool "Addresses") | [Account for accepted jobs][Account for every accepted pool job] · [Choose a worker with room] |
| v0.14 | [Run jobs for the same key in order](#run-jobs-for-the-same-key-in-order) | [Share a bounded worker pool](REQUIREMENTS.md#need-worker-pool "Addresses") | [Serialize jobs for the same key] |
| v0.15 | [Explain stream backpressure with metrics](#explain-stream-backpressure-with-metrics) | [Find out why a stream is stalled or failed](REQUIREMENTS.md#need-diagnostics "Addresses") | [Identify which limit stopped intake] · [Preserve results][Observe a run without changing its results] · [No-op observer cost][Preserve zero-allocation workloads with observation disabled] |
| v0.15 | [Trace failures and cancellation across tasks](#trace-failures-and-cancellation-across-tasks) | [Find out why a stream is stalled or failed](REQUIREMENTS.md#need-diagnostics "Addresses") | [Locate a failure across tasks] · [Preserve results][Observe a run without changing its results] |

## v0.12.0 — Connect stream stages and merge their outputs

The proposed release lets a log reader pause two bounded stage outputs, close
one producer and resume reading until both drain. Each stage receives records in
send order. A concurrent map can finish them in a different order. If a stage
fails, the caller can interrupt the shutdown wait, resume it and receive the
original error after both stages exit.
[Close a log pipeline with work in flight](REQUIREMENTS.md#need-connected-stages "Addresses")

### Connect handler stages

Today the publisher owns the channel. Awaiting a send after receiver closure
returns the unsent item. Dropping that send releases it. A live map bounds
calls through result delivery, and `futures_util::stream::select` reads two
streams until both end. The facade connection will own the interstage queue
and the lifetime of both stages. The caller can read its
output and await one terminal outcome per connection. [Publishing tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs) · [Live map](../crates/main/cgp-concurrency/src/stream.rs) · [Two-stream selection](https://docs.rs/futures-util/0.3.34/futures_util/stream/fn.select.html)

- [ ] **Run two stages through one bounded connection.** Medium, the first public
  owner and handoff. Build on the existing stream and task contracts. Give the
  caller a positive queue capacity. Hold the consumer, enqueue A in a
  capacity-one queue and observe B’s send pending. Exactly two inputs have been read.
  Taking A wakes B’s send. B must enqueue before the producer reads C. Resume,
  receive A, B, C once in order and await both stages through the owner. Count
  acceptance at successful enqueue. One serial producer can hold one additional
  pending item. Dropping the owner releases its work or requests abort of owned
  tasks. [Queue requirement][Bound the queue between stages] · [Runtime ownership](DESIGN.md#dependency-direction-and-ownership)
- [ ] **Finish two log feeds through one reader.** Small after the bounded
  connection. This adds graceful drain with buffered work and exercises the
  release workflow. In a runnable facade example, pass both connected outputs
  to `stream::select`. Read a tagged record before either feed closes. Pause with records
  queued in both capacity-one connections, close the left input, then resume.
  Drain the queued records and observe the left output reach EOF. Keep the right
  input open and empty. The merged read must be pending. Send a fresh right record, observe the
  wake and read it, then close the right input. At merged EOF, compare each
  producer’s delivered ID sequence with its successful sends, including the
  queued records. Both owners finish successfully. Leave cross-source order free.
  Register the scenario in the downstream acceptance suite and include the
  example in a facade doctest. [Acceptance suite](../crates/tests/cgp-concurrency-tests/tests/acceptance/main.rs) · [Drain][Finish a bounded connection] · [Independent feeds][Drain feeds independently] · [Workflow validation](TESTING.md#validation)
- [ ] **Feed a bounded live map without reading ahead.** Small after the bounded
  connection. Compose the existing tagged map and verify both limits together.
  Count [jobs waiting to start][Bound outstanding map items] against the map
  limit. Compare with an [ordered batch][Refill an ordered batch on completion]
  that reuses slots while retaining results for the report. [Admission checks](TESTING.md#admission-and-cleanup)
  Add [compiler checks](TESTING.md#tagged-calls-and-group-shutdown) that accept
  the valid call and reject a wrong input or result type with the same tag.
  [Check the types selected by a tag]
  With queue capacity one and map limit two, hold A running, B admitted,
  C queued, D pending send and E unread. On a spawned map let B finish while
  the reader pauses. Its retained result still occupies a map slot. Deliver B,
  poll again and observe exactly one new map admission (C) and one newly
  accepted send (D) before another result is delivered. Repeat with B an item
  error and continue the stream. Inline, poll to advance B. With the map
  upstream, fill the destination and check that the producer holds one yielded
  result outside the map limit and stops polling the map until the send resolves.
  Check that the map takes A before B even when the reader gets B first.
  [Independent limits][Bound adjacent stages independently] · [Blocked producer][Pause a producer with a result waiting] · [Item errors][Continue past a connected item error] · [Buffer accounting](DESIGN.md#admit-individual-stream-items) · [Live selection cases](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/selection.rs)
- [ ] **Stop the peer and return the original stage error.** Medium after graceful
  drain. This adds shutdown in both directions. Fail the consumer with A queued,
  B blocked on send and C unread. Fail the producer in a second run with the
  consumer blocked on receive. Observe each wake, gate the peer’s exit and
  require the owner to stay pending until cleanup finishes. Return the original
  stage error even if closing the channel produces a second error. Repeat the
  full-queue case with the consumer returning success early. Require a producer
  wake and a distinct downstream-closed outcome after the producer exits.
  In both consumer-exit cases, release A from the
  abandoned queue, let the producer recover B if it awaits the failed send,
  and leave C unread. Check disposal of B if the send is dropped. A borrowed
  source resumes at C. An owned source releases its unread tail on drop.

  **Keep delivered records when the producer fails.** Fail after handing
  off a record, with another queued and a job running. On spawned maps
  also hold a completed result while the reader is paused.
  Stop intake, [release the undelivered work once][Release pending work after producer failure]
  and preserve the reader's record. Return the producer error after both exits.

  **Extend the two-feed example.** After the left feed drains, read a new
  record from the right feed. Fail the right consumer while its producer waits
  to send. The caller must receive the original error in one wait after both
  stages exit, without signalling the producer. [Compare the two ways to connect the stages](TESTING.md#connected-stages).
  Record independent caller feedback when available. [Peer failure][Wake the peer after a stage fails] · [Early exit][Report early consumer exit] · [Recovery][Recover from an abandoned connection] · [Unsent-item ownership][Recover an unsent item]
- [ ] **Cancel and await a blocked connection.** Medium after map composition
  and peer shutdown. Cancellation must coordinate both exits and arbitrate a
  racing failure. Test a full queue with a blocked sender and an empty queue
  with a blocked receiver. Require a wake, stopped intake and both stage exits
  before the cancellation wait returns. Repeat cancellation and owner drop with
  A running, B retained and both limits full. Track each item and slot to delivery or disposal. A
  dropped borrowed read leaves the owner resumable. Dropping the owner releases
  inline work and requests abort of spawned work. Drive the executor and check
  exit guards for deferred cleanup. [Cancellation][Stop a blocked connection] · [Interrupted read][Resume a connection read] · [Owner drop][Release a dropped connection] · [Map ownership tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership.rs)

  **Check both shutdown orders.** Hand one tagged record to the reader and
  another to a caller-owned destination before filling both limits. Gate peer
  cleanup to keep the join pending. Once the owner has recorded a stage
  failure, request cancellation and require the original error. Reverse the
  gates so the owner records cancellation before the stage fails and require
  cancellation. In both runs the reader keeps its record and the destination
  can drain its record once. Check that the connection releases A through D
  once each, E stays unread and the wait returns only after both stage exits.
  Repeat with early consumer exit competing with failure or cancellation.
  Trigger the two events in either order and require the first recorded
  cause to survive the peer’s exit and a resumed wait.
  [First terminal cause][Report the first terminal cause] · [Item ownership][Account for items after cancellation] · [Connection shutdown design](DESIGN.md#shutdown-of-a-bounded-connection)

  **Resume an interrupted shutdown wait.** Hold one exit open and interrupt
  only the wait. [Resume on the same owner][Resume a connection shutdown wait]
  and receive one unchanged outcome. Exercise normal completion, stage
  failure and cancellation in the [connected-stage checks](TESTING.md#connected-stages).
  Leave a final result unread. [Finish by reading it or cancel without another read][Stop waiting for unread output].
  Check both paths for one release or delivery and both stage exits.

  **Cover a group submitted during shutdown.** With cancellation already
  requested, unconditional submission starts one job that observes the signal.
  Fallible submission refuses the same work with zero starts. Check both on
  all four spawned configurations. [Submit a group after cancellation] · [Group checks](TESTING.md#tagged-calls-and-group-shutdown)

**Execution and ownership.** The facade owns the connection and uses the existing
portable task and executor bindings. Keep the application’s existing
`Handler<App, Code, Item>` wiring. Exercise borrowed inline stages, owned local
stages on Tokio and Smol, and transferable worker stages on both runtimes. Include a
worker map whose coordinator keeps a borrowed source. Use gates, successful-read
counters and drop guards. Waiting for the connection covers both stage exits.
Drive the executor to observe cleanup of spawned calls aborted by a nested map.
[Task and transfer boundaries](DESIGN.md#tasks-and-ownership) · [Spawn contracts](../crates/rtes/cgp-concurrency-runtime/src/spawn.rs) · [Borrowed-source checks](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/stream_map.rs) · [Admission and cleanup checks](TESTING.md#admission-and-cleanup)

**Forward compatibility.** The router will send a record to a caller-owned
destination. A successful enqueue there must survive router cancellation.
The pool will close admission and owe an outcome for each accepted job.
Keep graceful close/drain and cancellation distinct so both callers can use
the same acceptance boundary. [Router shutdown][Account for a router item at shutdown] · [Pool outcomes][Account for every accepted pool job]

## v0.13.0 — Route stream items by predicate, variant, or key

The [publishing tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs)
already select an inbox for one document and recover a failed send. The
caller keeps the receivers and gives the router [exclusive sending endpoints][Give the router dedicated outputs].
Route interleaved article revisions to two capacity-one outputs by
ID. Read the first revision before closing the input. A successful enqueue
gives the destination ownership of that revision, even if the caller cancels
immediately afterward. Predicate, variant and key routing share the same
[shutdown rules](DESIGN.md#publish-into-a-stream-or-router).

### Route an open feed to bounded outputs

An application can already route one item and recover a failed send. [Route an item to one handler] · [Recover an unsent item]

- [ ] **Deliver files to the matching output before input closes.** Adapt the
  [Partition example](../crates/main/cgp-concurrency/examples/partition/main.rs).
  Route a Markdown file and a plain-text file once each, then fail the
  predicate for a third file. [Recover that file with the error][Report a routing check failure].
  Neither output receives it. Count three decisions and resume at a fourth,
  valid file. Drain both outputs to the end.

  **Recover a rejected entry.** Send an error to alerts and
  a routine entry to storage. Reject an oversized entry before routing, recover
  it and retry it once. Only the selected output receives the retry.
  [Return a validation error] · [Routing scenario](TESTING.md#routing-and-grouping)
- [ ] **Choose a named output by variant.** Route build, test, and publish
  events to distinct destinations. Verify that only the chosen output receives
  the event. Reuse the existing [variant matching](DESIGN.md#dispatch-by-variant) in the application selector.
- [ ] **Wait for the selected output.** Fill it and verify that the router holds
  at most one unsent item and pauses intake while other outputs drain. Free one
  slot and deliver that item once. Exercise both predicate and variant selectors.
  In the [file workflow](TESTING.md#routing-and-grouping), pause the warning
  output. After resuming, both groups must preserve line order and the caller
  must be able to identify a failed file by its original position.
  [Preserve original positions when grouping items]
- [ ] **Recover an unsent item when its destination closes.** With A queued,
  B waiting and C unread, [return B with the closure error][Report destination closure]
  and close the other outputs to further sends. Cancelling the router or
  dropping its owner instead [releases B once][Account for a router item at shutdown].
  In each case A stays readable once, no output receives B and C stays unread.
  [Close every output to new sends][Drain outputs after the router stops]
  and let readers drain to the end, including after cancellation and owner drop.
  Verify that a separate queue still accepts and delivers new items.
  [Settle a send once][Resolve a send during shutdown] when closure and cancellation overlap.
  Exercise both orders. Closure first preserves B for return. Cancellation first
  releases B. Dropping the owner releases an uncollected return. If B was already
  accepted, its receiver keeps it in both orders.
  [Router shutdown checks](TESTING.md#router-shutdown)
- [ ] **Finish routing when the input producer stops.** Close the source
  with B waiting and C still buffered. Wait for space, send B, then route C.
  [Drain both outputs to the end][Drain routed outputs after input closes]
  and check that each receives its items exactly once in arrival order.

#### Keep related items on one output

- [ ] **Partition by a stable key.** Interleave revisions from several articles.
  Keep each article ID on the same output for the router’s lifetime. Verify
  arrival order on each output, including when two keys share a partition.
  Repeat the [router shutdown checks](TESTING.md#router-shutdown) with a full
  partition. [Stable destination][Keep a key on one output] · [Output order][Keep each output in arrival order]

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

An owned group already accounts for jobs submitted together. [Collect each job outcome] · [Clean up a partially accepted group]

- [ ] **Share capacity across submitters.** Have two callers compete for one
  free slot. Accept one submission. [Withdraw the other][Withdraw a waiting job]
  and verify one release, no return and zero starts. When the worker
  [takes the accepted job][Free a queue slot when a worker takes a job],
  refill that slot while the job runs. Count queue space separately from
  running jobs and any nested map limit. [Capacity][Share admission capacity]
- [ ] **Close the pool with work outstanding.** Close with a running job, a
  queued job and a waiting submitter. [Return the original waiting job with
  the refusal][Refuse waiting jobs on closure] and observe zero starts for it.
  Close again just after acceptance in a separate run. [Let the submitter
  leave][Keep accepted jobs when a submitter leaves] and collect one outcome
  per accepted job through another caller, including the last job accepted.
  [Fail one job][Isolate a failed pool job], then repeat with a panic. Both
  times the pool must finish the remaining jobs.

  **Keep outcomes after losing the pool owner.** [Drop the owner][Stop work when the pool owner is dropped]
  with a submission waiting, a job queued, one running and one finished.
  Return the waiting job, cancel the queued job with zero starts and ask
  the running job to stop. Collect each accepted job’s outcome once through
  retained waiters, including the result already produced.
- [ ] **Take turns among eligible workers.** For unkeyed jobs, rotate the first
  choice after each acceptance. Fill one of three queues, skip it, and include it again when
  space opens. Wait if all queues are full. Ship this default with the pool so
  callers can submit jobs without selecting a worker.

### Run jobs for the same key in order

This builds on ordered collection and the proposed router. [Collect results in input order] · [Proposed stable routing][Keep a key on one output]

The stream router preserves arrival order at a destination. The pool must
also wait for the previous job to finish before starting the next for that key.

- [ ] **Serialize related jobs.** Use the router’s [stable partition](#keep-related-items-on-one-output)
  to choose a queue at submission time. Hold one article revision and verify
  that its next revision starts only after the first exits, including after
  an error or panic. Submit the same key concurrently from two callers and
  check execution against queue acceptance order.
- [ ] **Make progress on other keys.** Fill the chosen queue and submit another
  revision for that key. Check that it waits even with another worker idle.
  Let that worker finish a job for a different article, then free space and
  verify the waiting revision runs on its assigned worker. Skew submissions
  toward one key and check that its queue stays within capacity.
  [Worker assignment][Keep a key on its assigned worker] · [Independent progress][Keep unrelated jobs moving]

## v0.15.0 — Stream observability for backpressure and failures

Today the [HTTP report](../crates/tests/cgp-concurrency-tests/examples/http_logs/main.rs) returns a summary or a typed
error. Run two reports with the same handler tag. Pause one and use its
metrics to identify the occupied slots. Resume it, inject a read failure, and
use its trace to name the run, stage, and item that failed. The other report
must keep its own counts and finish normally. Use an in-memory recorder so
the example can check the diagnosis against the inputs.

### Explain stream backpressure with metrics

The map already charges undelivered results to its limit. [Bound outstanding map items] · [Measure throughput and memory][Compare throughput and memory use]

- [ ] **See running jobs and results waiting for delivery.** In the
  [HTTP report](../crates/tests/cgp-concurrency-tests/examples/http_logs/report.rs),
  start A and hold B after admission but before it starts. Expect one
  running job and one waiting to start. Interrupt the pending read and
  resume it. Let B start and finish while delivery is paused. The caller still sees
  two admissions, one running job, one waiting result and zero deliveries.
  C stays unread until the caller receives B and asks again. At the end,
  reconcile three admissions and three deliveries with three independently
  counted reads on both Tokio and Smol local executors. [Count each admission once]

  Record `Started` and `Completed` inside the job and `Admitted`,
  `Delivered` and `Discarded` at the map boundary. A panic or abort before return emits no
  `Completed`. A raised task failure counts as delivered when the caller
  receives it. Check the live counts in both exit paths. Panic one started job and
  read its error. In a separate run, drop the map with a started job pending
  and wait for its cleanup guard. After each exit the running count is zero.
  Keep a peer in a second application instance gated throughout and check that
  its running count stays at one. [Deliveries][Account for every delivery] · [Exits][Remove exited jobs from running counts] · [Isolation][Isolate application counts]

  **Account for work that never reaches the reader.** Stop the run with a
  job waiting, running or holding a ready result. After cleanup, match every
  map admission to one delivery or [one discard][Account for discarded work].
  For a filter, [count intentional skips separately][Count intentional skips separately].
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
  [Benchmark method](TESTING.md#compare-stream-costs)

  Validate outputs outside the timing window. Check fold steps, admissions, and
  deliveries against independent fixture counts. Dropping an unpolled pipeline
  should record zero source attachments. A pending first poll should record one.
  Include recording in the timed operation and format or export the measurements
  afterward.

### Trace failures and cancellation across tasks

The caller already receives a typed outcome when a task ends. [Distinguish task outcomes] · [Task cancellation][Cancel a task and resume a wait]

The report already returns a typed error. The new diagnostic must identify
which run, stage, and item produced it, even when two reports overlap.

- [ ] **Diagnose a failed HTTP report.** Let the application choose structured logging,
  tracing, or both, and supply its subscriber and exporter. Count a malformed line,
  continue processing, then fail a read with `BrokenPipe`. Capture the failure log and
  its matching run, stage, and item span in memory. Render one diagnosis and verify the
  caller receives `Issue::Read`. Repeat with a worker panic and verify `Issue::Task`
  retains its `TaskFailure`. Keep item IDs in diagnostics and omit raw log lines by
  default. [Log privacy][Exclude raw log entries by default]
- [ ] **Configure two instances independently.** Give two instances of the same observer
  type different log filters and trace sampling settings. Sample every trace on one and
  none on the other. Inject the same error. Only the first exports its trace,
  each emits exactly the log records its filter admits, and both return the
  same error and count the same events with metrics enabled. [Settings][Control diagnostics per application]
- [ ] **Preserve the parent trace across submission.** Interleave two reports with the
  same code tag. After an await, every item span still has its original
  parent in the submitting report’s trace. Check
  inline and on local and worker executors under Tokio and Smol. Exercise
  borrowed inputs inline and an `Rc` observer locally. Require transfer only for work
  crossing threads.
- [ ] **Trace delivery and cleanup once.** Drop a pending `next()`, resume the map
  and record the item’s delivery once. Cancel a connected run explicitly,
  then drop its owner. Separately drop a live map with jobs outstanding.
  Record abort requests for spawned work and confirm eventual cleanup with
  a drop guard. [End each trace once][Close each trace once] on success,
  failure, explicit cancellation or owner drop. Compare the instrumented and
  ordinary paths for the same admissions, outcomes and [cleanup][Preserve cleanup under observation].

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
while preserving order and draining closed and empty sets. [Read ready results](REQUIREMENTS.md#need-live-results "Addresses") · [Live stream output][Read and compose a live output stream]

Revisit **least-loaded worker selection** if the bounded pool’s rotation makes
a caller wait behind a busy worker while another is idle. Compare both policies
on the same queued and running jobs. Show that the waiting job starts on the
idle worker, skip full queues, and rotate among ties. [Proposed worker pool](REQUIREMENTS.md#need-worker-pool "Addresses") · [Pool admission][Account for every accepted pool job]

Earlier designs also left several ideas unscheduled. Revisit library-managed work
stealing, adaptive balancing, dynamic worker membership, or partition resizing
when a workload needs scheduling beyond a fixed pool. Remote execution, detached
tasks, supervision trees, hedged or speculative execution, live typed values on
graph edges, and durable stream state each need a separate ownership and failure
contract.

**Task API.** Revisit single-task `spawn_cancellable` if callers still repeat token
setup after the fork refactor. Preserve explicit token sharing. [Own a task](REQUIREMENTS.md#need-owned-task "Addresses") · [Cancel a task][Cancel a task and resume a wait]

**Blocking I/O.** With the next change to [blocking work](REQUIREMENTS.md#need-blocking-work "Addresses"),
extend the [file reader](../crates/main/cgp-concurrency/examples/unblock.rs) to show
an independent request completing while a read waits. Check the byte count and
the original missing-file error in the [same workflow](TESTING.md#blocking-file-reads).
[Offload a blocking call] · [Return the original file error]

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

| Caller need | Proposed requirements | Decision before scheduling |
| --- | --- | --- |
| [Queue recovery](REQUIREMENTS.md#need-durable-queue "Addresses") | [Recover a lost receipt][Resolve a lost queue receipt] · [Redelivery][Recognize a redelivered item] · [Confirmation][Retire confirmed work] · [Shared capacity][Share queue capacity across producers] | Which provider can demonstrate [recovery across restarts](#durable-queues) and how long can it resolve a lost receipt? |
| [Remote routing and retry](REQUIREMENTS.md#need-remote-retry "Addresses") | [Dispatch errors][Report where dispatch failed] · [Unsent requests][Identify an unsent request] · [Refusals][Recognize a remote refusal] · [Receipts and results][Distinguish acceptance from completion] · [Lost replies][Report an uncertain remote outcome] · [Safe retries][Retry a remote request safely] · [Retry limits][Avoid an unsafe retry] | Which destinations recognize a repeated request ID, and for how long? |
| [Load balancing](REQUIREMENTS.md#need-remote-workers "Addresses") | [Available workers][Choose an available remote worker] · [Departure][Skip a departed worker] · [Worker limit][Enforce a shared worker limit] · [Worker loss][Account for a job after worker loss] · [No automatic resubmission][Avoid duplicate work after worker loss] | Who reports membership and free slots? When can capacity be reassigned after a disconnect, and who resolves the accepted job’s outcome? |
| [Partitioning by key](REQUIREMENTS.md#need-partition-handoff "Addresses") | [Key assignment][Agree on a key’s owner] · [Ordered handoff][Preserve key order during handoff] · [Late replies][Protect the new owner’s result] · [Progress on other keys][Keep other keys moving] | Who authorizes a change of owner and settles an update left unfinished by its old owner? |

#### Durable queues

Keep this proposal unscheduled until a downstream caller can run the
[recovery scenario](TESTING.md#durable-queue-recovery) across processes.
Use the application's queue provider and a destination that recognizes
repeated IDs. [Ownership and recovery](DESIGN.md#durable-queue-recovery)

- **Recover a submission after a lost reply.** Recover one receipt for the
  same ID, restart the queue and [deliver the original batch][Recover an acknowledged item]. Distinguish
  [refusals from unknown outcomes][Distinguish refusal from uncertain acceptance]
  and [reject conflicting ID reuse][Reject conflicting queue submissions].
- **Finish processing after a consumer crashes.** Crash after recording
  the effect. [Claim the batch again][Claim an item for processing],
  [reject the stale claim][Reject an expired delivery claim] and confirm the new
  attempt. After restart require one destination write and a free slot.
- **Keep a backlog bounded and recover failed items.** Limit outstanding
  work through confirmation or durable failure, [active deliveries][Bound active deliveries]
  and [item size][Limit the size of a queued item]. [Bound retries][Bound delivery retries]
  while [other work proceeds][Allow independent deliveries to finish out of order].
  [Inspect failed items][Preserve failed queue items] and [replay one deliberately][Replay a failed queue item].
- **Stop a consumer without losing work.** [Drain or release its claims][Stop a queue consumer safely].
  Check [backlog counts and age][Inspect outstanding queue work] against the
  accepted IDs before and after restart.

### Concurrent graph requests

When changing [how the same graph runs for multiple requests](REQUIREMENTS.md#need-concurrent-graphs "Addresses"),
include the relevant [open graph checks](TESTING.md#concurrent-graph-requests)
in the feature that changes the behavior.

- Keep [request-specific steps][Choose steps for each request] separate and
  [leave the next input unread on cancellation][Stop graph intake on an open feed].
- [Share a parsed input][Move or share graph outputs] and
  [return distinct results in the requested order][Return requested outputs in caller order].
- [Reuse a graph in a pipeline][Reuse a graph as one operation] and
  [hold the parent slot until the child finishes][Hold a parent slot for a nested graph].
- [Propagate an inline panic] and [drain active siblings after a spawned step fails][Drain a graph after a task failure].

### Graph performance follow-ups

Use the [mapped graph baseline](../crates/tests/cgp-concurrency-tests/benches/README.md#mapped-request-graphs) to decide
whether either change warrants a feature. Compare **fixed-layout preparation**
against registering a graph on every call for singleton latency and allocations.
Evaluate **shared scheduling** separately for overlapping-run throughput and
cancellation isolation. Preserve input-dependent registration and per-request state
in both comparisons. [Measure concurrency costs](REQUIREMENTS.md#need-performance "Addresses") · [Request isolation][Isolate overlapping graph requests]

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
the application. [Summarize a stream](REQUIREMENTS.md#need-summary "Addresses") · [Attach a source once][Attach the source on first poll]

#### Bind values to a context

Revisit [general binding](DESIGN.md#bind-a-value-to-its-context) when a caller
has to repeat context and tag selection across ad hoc calls. Compare its
current calls with binding once and carrying the tag through a change of value.
The candidate must produce the same borrowed output, propagate the same
failure, and preserve transfer of a compatible binding. Check upstream CGP
and fixed composition with that caller before scheduling a new adapter. [Execution choices](REQUIREMENTS.md#need-execution-placement "Addresses") · [Borrowed inline inputs][Poll borrowed work inline] · [Worker transfer][Run independent work on worker threads]

#### Convert and dispatch

- [ ] **Pass a converted value to the next handler.** Use Rust conversions in
  `ConvertTo<T>` and `TryConvertTo<T>`. On success the next stage receives
  the converted value exactly once. On failure it runs zero times and the
  caller receives the original cause through `RaiseResult`. Use
  [CGP promotion](DESIGN.md#adapting-a-computation-to-a-handler) when the error already matches.

Use the [upstream matcher aliases](DESIGN.md#dispatch-by-variant) with the
typed build request below. Distinct payloads select by type and variants
sharing a payload type select by field. Preserve the tag, run only the
selected handler, and propagate its error. Revisit an adapter only if that
caller still has a gap. [Choose a handler](REQUIREMENTS.md#need-routing "Addresses") · [Route one item][Route an item to one handler] · [Return a validation error]

#### Initialize a fold

The [summary](../crates/tests/cgp-concurrency-tests/examples/publish_summary.rs)
starts with empty counters. The [site report](DESIGN.md#publishing-a-site)
needs a section name from outside the results. Keep both initializers
local. Revisit a shared adapter if another caller repeats the setup. [Fold initialization][Fold or reduce an empty stream]

### Build application

These optional extensions follow the [proposed build workflow](../crates/main/cgp-concurrency/examples/build/README.md#proposed-application-extensions).
Keep them in the application. Preserve the runnable local release path at each step. [Choose a handler](REQUIREMENTS.md#need-routing "Addresses") · [Reject invalid inputs][Return a validation error] · [Isolate requests][Isolate overlapping graph requests] · [Return results in input order][Collect results in input order]

- [ ] **Isolate concurrent runs.** Run two releases sharing clients and the blocking
  pool. Verify distinct workspaces, candidates and temporary keys. Keep each run's
  artifacts alive through its last tool call, even if the caller drops the run.
  Drop A during that call and finish B. B must publish its own candidate and
  retain access to its own keys while A is being cleaned up.
- [ ] **Run the image checks without Docker.** Bind the builder and both checks
  to in-memory providers and verify they use the same build. Move image records
  and handlers into application modules as needed for that substitution. Keep
  the named pipeline visible in the [entry point](../crates/main/cgp-concurrency/examples/build/main.rs)
  and the local command and tool provider working. Run the approval test, compile
  the Docker preview test, and link the modules from the [build guide](../crates/main/cgp-concurrency/examples/build/README.md).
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
Keep domain decisions and storage bindings in the application. [Own a task and await its outcome](REQUIREMENTS.md#need-owned-task "Addresses") · [Distinguish task outcomes] · [Run dependent steps][Start steps with satisfied prerequisites]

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

[Account for a job after worker loss]: REQUIREMENTS.md#req-account-for-a-job-after-worker-loss "Addresses"
[Account for a router item at shutdown]: REQUIREMENTS.md#req-account-for-a-router-item-at-shutdown "Addresses"
[Account for discarded work]: REQUIREMENTS.md#req-account-for-discarded-work "Addresses"
[Account for every accepted pool job]: REQUIREMENTS.md#req-account-for-every-accepted-pool-job "Addresses"
[Account for every delivery]: REQUIREMENTS.md#req-account-for-every-delivery "Addresses"
[Account for items after cancellation]: REQUIREMENTS.md#req-account-for-items-after-cancellation "Addresses"
[Agree on a key’s owner]: REQUIREMENTS.md#req-agree-on-a-keys-owner "Addresses"
[Allow independent deliveries to finish out of order]: REQUIREMENTS.md#req-allow-independent-deliveries-to-finish-out-of-order "Addresses"
[Attach the source on first poll]: REQUIREMENTS.md#req-attach-the-source-on-first-poll "Addresses"
[Avoid an unsafe retry]: REQUIREMENTS.md#req-avoid-an-unsafe-retry "Addresses"
[Avoid duplicate work after worker loss]: REQUIREMENTS.md#req-avoid-duplicate-work-after-worker-loss "Addresses"
[Bound active deliveries]: REQUIREMENTS.md#req-bound-active-deliveries "Addresses"
[Bound adjacent stages independently]: REQUIREMENTS.md#req-bound-adjacent-stages-independently "Addresses"
[Bound delivery retries]: REQUIREMENTS.md#req-bound-delivery-retries "Addresses"
[Bound outstanding map items]: REQUIREMENTS.md#req-stream-limit "Addresses"
[Bound the queue between stages]: REQUIREMENTS.md#req-bound-the-queue-between-stages "Addresses"
[Cancel a task and resume a wait]: REQUIREMENTS.md#req-cancel-a-task-and-resume-a-wait "Addresses"
[Check the types selected by a tag]: REQUIREMENTS.md#req-check-the-types-selected-by-a-tag "Addresses"
[Choose a worker with room]: REQUIREMENTS.md#req-choose-a-worker-with-room "Addresses"
[Choose an available remote worker]: REQUIREMENTS.md#req-choose-an-available-remote-worker "Addresses"
[Choose steps for each request]: REQUIREMENTS.md#req-choose-steps-for-each-request "Addresses"
[Claim an item for processing]: REQUIREMENTS.md#req-claim-an-item-for-processing "Addresses"
[Clean up a partially accepted group]: REQUIREMENTS.md#req-clean-up-a-partially-accepted-group "Addresses"
[Close each trace once]: REQUIREMENTS.md#req-close-each-trace-once "Addresses"
[Collect each job outcome]: REQUIREMENTS.md#req-collect-each-job-outcome "Addresses"
[Collect results in input order]: REQUIREMENTS.md#req-collect-results-in-input-order "Addresses"
[Compare throughput and memory use]: REQUIREMENTS.md#req-compare-throughput-and-memory-use "Addresses"
[Continue past a connected item error]: REQUIREMENTS.md#req-continue-past-a-connected-item-error "Addresses"
[Control diagnostics per application]: REQUIREMENTS.md#req-control-diagnostics-per-application "Addresses"
[Count each admission once]: REQUIREMENTS.md#req-count-each-admission-once "Addresses"
[Count intentional skips separately]: REQUIREMENTS.md#req-count-intentional-skips-separately "Addresses"
[Deliver each item to its selected output]: REQUIREMENTS.md#req-deliver-each-item-to-its-selected-output "Addresses"
[Distinguish acceptance from completion]: REQUIREMENTS.md#req-distinguish-acceptance-from-completion "Addresses"
[Distinguish refusal from uncertain acceptance]: REQUIREMENTS.md#req-distinguish-refusal-from-uncertain-acceptance "Addresses"
[Distinguish task outcomes]: REQUIREMENTS.md#req-distinguish-task-outcomes "Addresses"
[Drain a graph after a task failure]: REQUIREMENTS.md#req-drain-a-graph-after-a-task-failure "Addresses"
[Drain feeds independently]: REQUIREMENTS.md#req-drain-feeds-independently "Addresses"
[Drain outputs after the router stops]: REQUIREMENTS.md#req-drain-outputs-after-the-router-stops "Addresses"
[Drain routed outputs after input closes]: REQUIREMENTS.md#req-drain-routed-outputs-after-input-closes "Addresses"
[Enforce a shared worker limit]: REQUIREMENTS.md#req-enforce-a-shared-worker-limit "Addresses"
[Exclude raw log entries by default]: REQUIREMENTS.md#req-exclude-raw-log-entries-by-default "Addresses"
[Finish a bounded connection]: REQUIREMENTS.md#req-finish-a-bounded-connection "Addresses"
[Fold or reduce an empty stream]: REQUIREMENTS.md#req-fold-or-reduce-an-empty-stream "Addresses"
[Free a queue slot when a worker takes a job]: REQUIREMENTS.md#req-free-a-queue-slot-when-a-worker-takes-a-job "Addresses"
[Give the router dedicated outputs]: REQUIREMENTS.md#req-give-the-router-dedicated-outputs "Addresses"
[Hold a parent slot for a nested graph]: REQUIREMENTS.md#req-hold-a-parent-slot-for-a-nested-graph "Addresses"
[Identify an unsent request]: REQUIREMENTS.md#req-identify-an-unsent-request "Addresses"
[Identify which limit stopped intake]: REQUIREMENTS.md#req-identify-which-limit-stopped-intake "Addresses"
[Inspect outstanding queue work]: REQUIREMENTS.md#req-inspect-outstanding-queue-work "Addresses"
[Isolate a failed pool job]: REQUIREMENTS.md#req-isolate-a-failed-pool-job "Addresses"
[Isolate application counts]: REQUIREMENTS.md#req-isolate-application-counts "Addresses"
[Isolate overlapping graph requests]: REQUIREMENTS.md#req-isolate-overlapping-graph-requests "Addresses"
[Keep a key on its assigned worker]: REQUIREMENTS.md#req-keep-a-key-on-its-assigned-worker "Addresses"
[Keep a key on one output]: REQUIREMENTS.md#req-keep-a-key-on-one-output "Addresses"
[Keep accepted jobs when a submitter leaves]: REQUIREMENTS.md#req-keep-accepted-jobs-when-a-submitter-leaves "Addresses"
[Keep each output in arrival order]: REQUIREMENTS.md#req-keep-each-output-in-arrival-order "Addresses"
[Keep other keys moving]: REQUIREMENTS.md#req-keep-other-keys-moving "Addresses"
[Keep unrelated jobs moving]: REQUIREMENTS.md#req-keep-unrelated-jobs-moving "Addresses"
[Limit the size of a queued item]: REQUIREMENTS.md#req-limit-the-size-of-a-queued-item "Addresses"
[Locate a failure across tasks]: REQUIREMENTS.md#req-locate-a-failure-across-tasks "Addresses"
[Move or share graph outputs]: REQUIREMENTS.md#req-move-or-share-graph-outputs "Addresses"
[Observe a run without changing its results]: REQUIREMENTS.md#req-observe-a-run-without-changing-its-results "Addresses"
[Offload a blocking call]: REQUIREMENTS.md#req-offload-a-blocking-call "Addresses"
[Pause a producer with a result waiting]: REQUIREMENTS.md#req-pause-a-producer-with-a-result-waiting "Addresses"
[Pause intake at a full output]: REQUIREMENTS.md#req-pause-intake-at-a-full-output "Addresses"
[Poll borrowed work inline]: REQUIREMENTS.md#req-poll-borrowed-work-inline "Addresses"
[Preserve cleanup under observation]: REQUIREMENTS.md#req-preserve-cleanup-under-observation "Addresses"
[Preserve failed queue items]: REQUIREMENTS.md#req-preserve-failed-queue-items "Addresses"
[Preserve key order during handoff]: REQUIREMENTS.md#req-preserve-key-order-during-handoff "Addresses"
[Preserve original positions when grouping items]: REQUIREMENTS.md#req-preserve-original-positions-when-grouping-items "Addresses"
[Preserve zero-allocation workloads with observation disabled]: REQUIREMENTS.md#req-preserve-zero-allocation-workloads-with-observation-disabled "Addresses"
[Propagate an inline panic]: REQUIREMENTS.md#req-propagate-an-inline-panic "Addresses"
[Protect the new owner’s result]: REQUIREMENTS.md#req-protect-the-new-owners-result "Addresses"
[Read and compose a live output stream]: REQUIREMENTS.md#req-read-and-compose-a-live-output-stream "Addresses"
[Recognize a redelivered item]: REQUIREMENTS.md#req-recognize-a-redelivered-item "Addresses"
[Recognize a remote refusal]: REQUIREMENTS.md#req-recognize-a-remote-refusal "Addresses"
[Recover an acknowledged item]: REQUIREMENTS.md#req-recover-an-acknowledged-item "Addresses"
[Recover an unsent item]: REQUIREMENTS.md#req-recover-an-unsent-item "Addresses"
[Recover from an abandoned connection]: REQUIREMENTS.md#req-recover-from-an-abandoned-connection "Addresses"
[Refill an ordered batch on completion]: REQUIREMENTS.md#req-refill-an-ordered-batch-on-completion "Addresses"
[Refuse waiting jobs on closure]: REQUIREMENTS.md#req-refuse-waiting-jobs-on-closure "Addresses"
[Reject an expired delivery claim]: REQUIREMENTS.md#req-reject-an-expired-delivery-claim "Addresses"
[Reject conflicting queue submissions]: REQUIREMENTS.md#req-reject-conflicting-queue-submissions "Addresses"
[Release a dropped connection]: REQUIREMENTS.md#req-release-a-dropped-connection "Addresses"
[Release pending work after producer failure]: REQUIREMENTS.md#req-release-pending-work-after-producer-failure "Addresses"
[Remove exited jobs from running counts]: REQUIREMENTS.md#req-remove-exited-jobs-from-running-counts "Addresses"
[Replay a failed queue item]: REQUIREMENTS.md#req-replay-a-failed-queue-item "Addresses"
[Report a routing check failure]: REQUIREMENTS.md#req-report-a-routing-check-failure "Addresses"
[Report an uncertain remote outcome]: REQUIREMENTS.md#req-report-an-uncertain-remote-outcome "Addresses"
[Report destination closure]: REQUIREMENTS.md#req-report-destination-closure "Addresses"
[Report early consumer exit]: REQUIREMENTS.md#req-report-early-consumer-exit "Addresses"
[Report the first terminal cause]: REQUIREMENTS.md#req-report-the-first-terminal-cause "Addresses"
[Report where dispatch failed]: REQUIREMENTS.md#req-report-where-dispatch-failed "Addresses"
[Resolve a lost queue receipt]: REQUIREMENTS.md#req-resolve-a-lost-queue-receipt "Addresses"
[Resolve a send during shutdown]: REQUIREMENTS.md#req-resolve-a-send-during-shutdown "Addresses"
[Resume a connection read]: REQUIREMENTS.md#req-resume-a-connection-read "Addresses"
[Resume a connection shutdown wait]: REQUIREMENTS.md#req-resume-a-connection-shutdown-wait "Addresses"
[Retire confirmed work]: REQUIREMENTS.md#req-retire-confirmed-work "Addresses"
[Retry a remote request safely]: REQUIREMENTS.md#req-retry-a-remote-request-safely "Addresses"
[Return a validation error]: REQUIREMENTS.md#req-return-a-validation-error "Addresses"
[Return requested outputs in caller order]: REQUIREMENTS.md#req-return-requested-outputs-in-caller-order "Addresses"
[Return the original file error]: REQUIREMENTS.md#req-return-the-original-file-error "Addresses"
[Reuse a graph as one operation]: REQUIREMENTS.md#req-reuse-a-graph-as-one-operation "Addresses"
[Route an item to one handler]: REQUIREMENTS.md#req-route-an-item-to-one-handler "Addresses"
[Run independent work on worker threads]: REQUIREMENTS.md#req-run-independent-work-on-worker-threads "Addresses"
[Serialize jobs for the same key]: REQUIREMENTS.md#req-serialize-jobs-for-the-same-key "Addresses"
[Share admission capacity]: REQUIREMENTS.md#req-share-admission-capacity "Addresses"
[Share queue capacity across producers]: REQUIREMENTS.md#req-share-queue-capacity-across-producers "Addresses"
[Skip a departed worker]: REQUIREMENTS.md#req-skip-a-departed-worker "Addresses"
[Start steps with satisfied prerequisites]: REQUIREMENTS.md#req-start-steps-with-satisfied-prerequisites "Addresses"
[Stop a blocked connection]: REQUIREMENTS.md#req-stop-a-blocked-connection "Addresses"
[Stop a queue consumer safely]: REQUIREMENTS.md#req-stop-a-queue-consumer-safely "Addresses"
[Stop graph intake on an open feed]: REQUIREMENTS.md#req-stop-graph-intake-on-an-open-feed "Addresses"
[Stop waiting for unread output]: REQUIREMENTS.md#req-stop-waiting-for-unread-output "Addresses"
[Stop work when the pool owner is dropped]: REQUIREMENTS.md#req-stop-work-when-the-pool-owner-is-dropped "Addresses"
[Submit a group after cancellation]: REQUIREMENTS.md#req-submit-a-group-after-cancellation "Addresses"
[Wake the peer after a stage fails]: REQUIREMENTS.md#req-wake-the-peer-after-a-stage-fails "Addresses"
[Withdraw a waiting job]: REQUIREMENTS.md#req-withdraw-a-waiting-job "Addresses"
