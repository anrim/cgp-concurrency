# Roadmap

[Features]{#feature-outcomes} appear in [dependency order]{#release-dependencies}.
A checked task records implementation. See the [changelog](../CHANGELOG.md#changelog)
for shipped changes. *S* extends existing behavior. *M* adds logic or
integrates components. Both include tests and docs.

| Release | Caller outcome |
| --- | --- |
| [v0.14](#v0.14.0-run-dependency-graphs-on-streams){#release-roadmap} | Run graphs and parallel checks on a feed. |
| [v0.15](#v0.15.0-observe-admission-capacity-and-workload) | Find stalls and account for accepted items. |
| [v0.16](#v0.16.0-balance-jobs-across-a-shared-worker-pool) | Share workers across callers and preserve key order. |
| [v0.17](#v0.17.0-diagnose-failures-and-trace-work-across-tasks) | Trace failures and cleanup across tasks. |
| [Backlog](#independent-work-by-package) | Explore unscheduled proposals. |

## v0.14.0 — Run dependency graphs and parallel handlers on streams {#v0.14.0-run-dependency-graphs-on-streams}

[Declare a graph](#stream-graph-stage) for explicit dependencies or
[run a parallel group](#parallel-streams) for checks on the same input.
Follow-up work covers [shared results](#typed-graph) and
[one limit across nested graphs](#scoped-graph).

### Declare, check and run DAGs of handlers {#stream-graph-stage}

[`feat/dag-handlers`]{#how-to-deliver-v0.14} · [Explicit dependencies](TRACEABILITY.md#graph-topology){#explicit-dag} · [Node index](TRACEABILITY.md#graph-generics){#generic-dag} · [Stream behavior](TRACEABILITY.md#graph-stage) · [Owned inputs](TRACEABILITY.md#graph-signatures) · [Package](TRACEABILITY.md#graph-boundary)

- [x] [**0. Retire dynamic graphs and their scheduler.**]{#extract-graph-package .task} *M*
  [Recorded the v0.13 controls and verified the standalone facade](TESTING.md#graph-retirement-checks){#graph-package}.
- [x] [**1.1 Resolve inputs at compile time.**]{#plan-graph-package .task} *M*
  [`cgp-graph`](TESTING.md#graph-package-checks){#check-and-run-owned-inputs} checks handler inputs and the final result without an executor.
- [x] [**1.2 Attach a single handler to a stream.**]{#attach-graph .task} *M*
  [Direct calls and feeds](TESTING.md#graph-stage-checks) share one stage. Reads resume and item errors leave the feed open.
- [x] [**1.3 Join owned results with one job slot.**]{#infer-graph-inputs .task} *M*
  [Joins](TESTING.md#graph-owned-checks) take values in consumer order. A failed input skips the join only for that request.
- [x] [**1.4 Configure job concurrency per request.**]{#bound-dag-jobs .task} *M*
  [Ready jobs](TESTING.md#dag-admission-checks) share each request’s limit and drain on failure or cancellation. `Map` bounds overlapping requests.
- [x] [**1.5 Declare nodes and edges.**]{#declare-graph-edges .task} *M*
  [`Graph![Nodes, Edges]`](TESTING.md#graph-declaration-checks) checks node types and pairs. Raise the default limits of 16 nodes and 16 edges independently.
- [x] [**1.6 Index a node product.**]{#index-graph-nodes .task} *M*
  [`#[cgp_index]`](TESTING.md#graph-index-checks) lets `IndexOf<Nodes, Key>` find a node’s position. `Nodes<Items>` recovers the original product.
- [x] [**1.7 Resolve indexed edges.**]{#resolve-indexed-graph .task} *M*
  [`Graph![Nodes, Edges]`](TESTING.md#graph-indexed-edge-checks) detects the index and resolves every edge without search limits. The graph type stays the same.
- [x] [**1.8 Check explicit dependencies.**]{#check-explicit-dag .task} *M*
  [`DagHandlers::check`](TESTING.md#graph-edge-checks) verifies both forms without an executor. Edges set the input order even when results share a type.
- [x] [**1.9 Delegate and compose a graph.**]{#compose-dag-handlers .task} *M*
  Delegate requests directly to [`DagHandlers`](TESTING.md#explicit-provider-checks), attach a feed or compose graphs in pipes and parallel groups.
- [x] [**1.10 Select handlers by role.**]{#bind-dag-roles .task} *S*
  [Context bindings](TESTING.md#graph-role-checks) let two roles share a handler or swap providers without changing the graph.
- [x] [**1.11 Export a generic graph.**]{#index-generic-graph .task} *M*
  [Open aliases](TESTING.md#graph-generic-checks) let each caller choose providers and edges, then delegate and compose the graph.

### Run parallel handlers on each stream item {#parallel-streams}

`feat/parallel-streams` · [Parallel checks](TRACEABILITY.md#parallel-checks)

- [x] [**P1 Run one group per request.**]{#stream-parallel-handlers .task} *S*
  [`ParallelHandlers::stream`](TESTING.md#parallel-stream-checks) finishes one group before pulling again. Use `Map` to overlap requests.
- [x] [**P2 Pipe graphs through a parallel group.**]{#pipe-parallel-graphs .task} *M*
  [Pipe a group before or after a graph](TESTING.md#parallel-stream-checks). Cancellation skips queued calls, drains active work and keeps the first cause.

### Share DAG results between handlers {#typed-graph}

`feat/shared-dag-inputs` · [Borrowed inputs](TRACEABILITY.md#graph-signatures)

- [ ] [**2.1 Borrow a plain result across an await.**]{#borrow-graph-input .task} *M*
  A producer returns `T`. One inline or local reader accepts `&T` without a clone or wrapper.
- [ ] [**2.2 Share a result across ready readers.**]{#share-graph-inputs .task} *M*
  Add a second reader without changing the first. Each can start as soon as its inputs and a slot are ready.
- [ ] [**2.3 Run borrowed handlers on workers.**]{#transfer-graph-inputs .task} *M*
  Run single readers and borrowed joins on Tokio and Smol workers. Reject unsafe transfers at compile time.

### Share one job limit across nested graphs {#scoped-graph}

`feat/nested-dag` · [Branch scope](TRACEABILITY.md#graph-branches)

- [ ] [**3.1 Bound all nested jobs per request.**]{#scope-graph-inputs .task} *M*
  Count jobs across sibling graphs against one `max_parallelism` limit. Make progress even with one slot.
- [ ] [**3.2 Use a branch result before cleanup finishes.**]{#consume-dag-export .task} *M*
  Start a ready reader while an unrelated job in the same branch runs. Wait for all jobs to succeed before publishing.

## v0.15.0 — Observe admission capacity and workload

Find where a pipeline stalls and account for every accepted item after cleanup.
[Measure overhead](TESTING.md#compare-stream-costs){#observation-cost} on each observed path.

### Inspect bounded queue capacity {#observe-admission-capacity}

[`feat/queue-observation`]{#how-to-deliver-v0.15} · [Queue capacity](TRACEABILITY.md#destination-capacity)

- [ ] [**Read a queue snapshot.**]{#read-capacity .task} *M*
  Inspect depth, free slots and closure without consuming an item or keeping the queue alive.
- [ ] [**Track pending sends.**]{#queue-wait .task} *M*
  Report a blocked send separately from free space until it succeeds, fails or is withdrawn.
- [ ] [**Reconcile a closed queue.**]{#observe-closure .task} *M*
  After cleanup, count each accepted item once as taken or discarded. Earlier totals are provisional.
- [ ] [**Capture a nested queue view at setup.**]{#record-queue .task} *M*
  A typed recorder retains the view even if the caller drops the run before polling.

### Inspect each route destination {#observe-routed-outputs}

`feat/route-observation` · [Per-output capacity](TRACEABILITY.md#destination-capacity)

- [ ] [**Locate a blocked named output.**]{#measure-route .task} *M*
  Identify a waiting send before taking the corresponding reader.
- [ ] [**Inspect partitions by ID.**]{#measure-partitions .task} *S*
  Keep each view tied to its group and layout regardless of reader order.
- [ ] [**Reconcile each output.**]{#count-route-reads .task} *M*
  Count reads and discards independently as readers drain or close.

### Compare unfinished work across consumers {#compare-load-across-destinations}

`feat/consumer-load` · [Load estimates](TRACEABILITY.md#destination-load)

- [ ] [**Estimate unfinished work.**]{#measure-load .task} *M*
  Count queued, claimed and running jobs. Exclude pending sends and unread results.
- [ ] [**Compare maps, filters and filter-maps.**]{#compare-consumers .task} *S*
  Report [loads of 1, 0 and 5]{#publisher-load} for one running job, an idle peer and a peer running one job with four queued.

### Track stage progress and outcomes {#account-for-processing}

`feat/stage-progress` · [Stage counts](TRACEABILITY.md#stream-observation)

- [ ] [**Track items through a stage.**]{#count-jobs .task} *M*
  Report waiting, running, ready and delivered counts per run.
- [ ] [**Classify early exits.**]{#count-exits .task} *M*
  Separate handler errors from task failures and reconcile all admissions after cleanup.
- [ ] [**Count filter skips.**]{#count-skips .task} *S*
  Distinguish intentional omissions from items discarded during interruption.

### Track delivery to connection readers {#explain-stream-backpressure-with-metrics}

`feat/connection-delivery` · [Delivery counts](TRACEABILITY.md#stream-observation)

- [ ] [**Account for each stage result.**]{#read-delivery .task} *M*
  After a stage yields, count one reader delivery or discard even if a read is interrupted.
- [ ] [**Identify what stopped intake.**]{#identify-limits .task} *S*
  Distinguish a paused reader from a full queue or a busy stage. Resuming delivers the pending result.

## v0.16.0 — Balance jobs across a shared worker pool

Share workers across direct calls and live feeds. Stop one feed while the others continue.

### Manage a bounded worker pool {#submit-jobs-to-a-bounded-pool-and-drain-accepted-work}

[Pool ownership](TRACEABILITY.md#worker-pool) · [Shutdown checks](TESTING.md#worker-pool-shutdown)

- [ ] [**Share slots across submitters.**]{#pool-capacity .task} *M*
  Accept one contender for the last slot. Free it when a worker takes the job.
- [ ] [**Submit from a running handler.**]{#submit-from-handler .task} *S*
  Use one API for local and worker handlers. Check transfers only when crossing threads.
- [ ] [**Close and drain the pool.**]{#pool-closure .task} *M*
  Return unaccepted jobs and finish accepted work. Outcomes remain readable after workers exit.
- [ ] [**Drop the pool owner.**]{#drop-pool .task} *M*
  Cancel queued jobs. Waiters retain completed results and receive running jobs’ outcomes on exit.
- [ ] [**Recover from worker failure.**]{#pool-failure .task} *M*
  Roll back failed startup. During a run, identify the lost worker, report stranded jobs once and drain survivors.

### Balance live feeds across workers {#balance-an-open-feed-across-workers}

[Feed limits](TRACEABILITY.md#stream-balance) · [Feed checks](TESTING.md#balance-checks)

- [ ] [**Rotate eligible workers across callers.**]{#rotate-workers .task} *M*
  Skip full workers and advance the round-robin turn only on acceptance.
- [ ] [**Limit outstanding jobs per feed.**]{#balance-feed .task} *M*
  Return indexed results as they become ready. At the limit, leave the next item unread.
- [ ] [**Recover a refused item.**]{#refuse-feed .task} *M*
  Return the item and its position, drain accepted results and preserve unread input.
- [ ] [**Cancel one feed.**]{#stop-feed .task} *M*
  Drain its accepted jobs while other feeds and direct callers continue.
- [ ] [**Resume a routed source after pool closure.**]{#recover-routed-feed .task} *M*
  Recover the refused item and queued items before resuming at the first unread input.

### Select workers by estimated load {#balance-by-outstanding-work}

[Worker selection](TRACEABILITY.md#stream-balance) · [Policy checks](TESTING.md#policy-checks)

- [ ] [**Choose the least loaded eligible worker.**]{#least-loaded .task} *M*
  Direct calls and feeds use [the same estimate](#measure-load) and rotate ties.
- [ ] [**Retry after losing a slot.**]{#recheck-slot .task} *M*
  Recheck eligibility for the same job without consuming another turn or source item.

### Exclude unhealthy workers {#choose-workers-by-health-and-load}

[Eligibility](TRACEABILITY.md#stream-balance) · [Recovery checks](TESTING.md#health-checks)

- [ ] [**Apply health checks to new admissions.**]{#worker-health .task} *M*
  Both policies skip unhealthy workers and leave accepted jobs in place.
- [ ] [**Wake waiting submissions.**]{#health-recovery .task} *M*
  Resume when health and capacity permit. Return the job if the pool closes first.

### Preserve job order per key {#run-jobs-for-the-same-key-in-order}

[Key affinity](TRACEABILITY.md#worker-pool) · [Assignment checks](TESTING.md#shared-assignment)

- [ ] [**Assign related jobs to one worker.**]{#serialize-jobs .task} *M*
  Reuse the [partition assignment](DESIGN.md#typed-partitions) to preserve acceptance order across callers.
- [ ] [**Keep independent keys moving.**]{#other-keys .task} *M*
  Let callers use other workers while one key waits for space.
- [ ] [**Keep assignments during health changes.**]{#key-health .task} *S*
  Wait for the assigned worker to recover or return the job on closure.

## v0.17.0 — Diagnose failures and trace work across tasks

Follow a failed job from submission through cleanup and choose which records to export.

### Identify where a stream failed {#diagnose-a-failed-stream}

[Failure reports](TRACEABILITY.md#diagnostics) · [Report checks](TESTING.md#diagnostic-checks)

- [ ] [**Locate a failed stream item.**]{#diagnose-report .task} *M*
  Record the run, stage, item and cause. Preserve the error and omit raw log lines by default.
- [ ] [**Distinguish worker panics from item errors.**]{#diagnose-worker .task} *S*
  Identify the affected submission even when both failures produce the same caller error.

### Trace jobs across task boundaries {#trace-failures-and-cancellation-across-tasks}

[Task tracing](TRACEABILITY.md#diagnostics) · [Trace checks](TESTING.md#trace-checks)

- [ ] [**Propagate the caller’s trace.**]{#parent-trace .task} *M*
  Preserve it across retries without leaking it to the next job on a reused worker.
- [ ] [**Trace delivery and cleanup.**]{#trace-cleanup .task} *M*
  Record a resumed delivery once. Distinguish a cancellation request from completed cleanup.

### Configure diagnostics per application

[Diagnostics](TRACEABILITY.md#diagnostics) · [Export checks](TESTING.md#export-checks)

- [ ] [**Isolate filtering and sampling.**]{#independent-settings .task} *M*
  Applications sharing workers can choose different log filters and trace sampling rates.
- [ ] [**Select optional exporters.**]{#export-diagnostics .task} *M*
  Export logs, traces, both or neither. Count lost records without changing scheduling or outcomes.

## Backlog {#independent-work-by-package}

<details>
<summary>Unscheduled proposals and tasks</summary>

### Forward and reverse proxies {#proxy-work}

[Request handling](DESIGN.md#proxy-composition) · [Proxy checks](TESTING.md#proxy-checks)

- [ ] [**Authorize a forward target.**]{#proxy-forward .task}
  Check the destination before lookup and connect only to an approved endpoint.
- [ ] [**Serve an independent request.**]{#proxy-reverse .task}
  Keep replies with their callers when a peer service stalls or fails.
- [ ] [**Stop a request before dispatch.**]{#proxy-cancel-dispatch .task}
  Interrupt pending checks and waits without replaying a dispatched request.
- [ ] [**Finish or interrupt a body transfer.**]{#proxy-body .task}
  Bound both directions and retain capacity through cleanup.
- [ ] [**Serve a response during upload.**]{#proxy-duplex .task}
  Allow a final response to stop the upload while the reply continues.
- [ ] [**Drain responses while closing the pool.**]{#proxy-shutdown .task}
  Settle accepted requests and wait for body cleanup before releasing capacity.

### Route work across service instances {#work-across-service-instances}

[Service boundaries](DESIGN.md#work-across-service-instances) · [Recovery checks](TESTING.md#work-across-service-instances)

- [Remote routing and retry](TRACEABILITY.md#remote-retry){#remote-retry .task} needs a retention period for detecting duplicate requests.
- [Remote workers](TRACEABILITY.md#remote-workers){#remote-workers .task} need ownership rules for capacity and accepted jobs after disconnects.
- [Partition handoff](TRACEABILITY.md#partition-handoff){#partition-handoff .task} must settle unfinished updates before a new owner proceeds.

#### Durable queues

[Queue recovery](TRACEABILITY.md#durable-queue) · [Storage and ownership](DESIGN.md#durable-queue-recovery)

- [**Recover a submission after a lost reply.**]{#queue-receipt .task} Find the original receipt and reject conflicting reuse of the ID.
- [**Finish processing after a consumer crashes.**]{#queue-crash .task} Reject stale claims and prevent duplicate writes.
- [**Keep a backlog bounded and recover failed items.**]{#queue-limits .task} Limit retries and support deliberate replay.
- [**Stop a consumer without losing work.**]{#queue-shutdown .task} Drain or release claims and reconcile counts after restart.

### Graph performance follow-ups

Compare [latency and allocations](TRACEABILITY.md#performance) for an attached graph and repeated singleton calls.
Measure overlapping requests through bounded `Map` and verify cancellation stays isolated.

### General handler adapters

Check [upstream alternatives](DESIGN.md#general-handler-adapters) before adding reusable providers.

- [Adapt native streams]{#compose-a-named-report} with `WithStreamInput` if another caller needs the [log command’s setup](DESIGN.md#one-pipeline-for-a-live-feed-and-a-report).
- [Bind context and tag once](DESIGN.md#bind-a-value-to-its-context){#bind-values-to-a-context} when callers repeat the same selection across values.
- [Reuse upstream matchers](DESIGN.md#dispatch-by-variant){#convert-and-dispatch} where possible for type or field dispatch.
- [Share fold initialization]{#initialize-a-fold} if another caller repeats the [site report setup](DESIGN.md#publishing-a-site).

- [ ] [**Adapt results to named fields.**]{#name-graph-results .task}
  Revisit a [general adapter](TRACEABILITY.md#named-results) only if another caller needs more than `Field` and `Struct!`.

- [ ] [**Pass a converted value to the next handler.**]{#convert-value .task}
  On [conversion failure](TRACEABILITY.md#conversion), preserve the cause and skip the next stage.

### Build, verify and publish container images {#build-application}

[Proposed workflow](../crates/main/cgp-concurrency/examples/build/README.md#proposed-application-extensions) · [Image approval](TRACEABILITY.md#build-approval) · [Build requests](TRACEABILITY.md#build-requests)

- [ ] [**Isolate concurrent runs.**]{#isolate-build-runs .task}
  Keep workspaces, candidates and keys separate through cleanup.
- [ ] [**Run the image checks without Docker.**]{#check-image-without-docker .task}
  Use the same in-memory build for both checks.
- [ ] [**Stage, sign, and publish a release in memory.**]{#publish-in-memory .task}
  Use one approved digest throughout, with no external tool calls.
- [ ] [**Preserve service failures.**]{#preserve-service-failures .task}
  Report the operation, original cause and digest when available.
- [ ] [**Approve the original image.**]{#approve-original-image .task}
  Reject receipts for another digest before signing.
- [ ] [**Run the CLI from Debug and Release images.**]{#run-image-cli .task}
  Smoke-test both images and check their debugging tools and symbols.
- [ ] [**Choose Debug or Release with a typed request.**]{#select-build-profile .task}
  Reject blank sources and invoke only the selected pipeline.
- [ ] [**Keep a signed release locally.**]{#keep-signed-release .task}
  Without a registry, retain a usable artifact and signature after cleanup.
- [ ] [**Negotiate registry formats.**]{#negotiate-registry-formats .task}
  Choose a compatible format before building, or report a mismatch.
- [ ] [**Receive a batch result for every build request.**]{#report-batch-builds .task}
  Preserve submission order and individual errors.

### Workflow history and recovery {#workflow-orchestration}

[Workflow requirements](TRACEABILITY.md#workflow-recovery) · Applications choose storage and retry policy.

- [ ] [**Read one history per run.**]{#read-run-history .task}
  Record one terminal outcome per run even when progress interleaves.
- [ ] [**Retry a failed operation.**]{#retry-operation .task}
  Bound attempts and stop on permanent errors or cancellation.
- [ ] [**Resume from a checkpoint.**]{#resume-checkpoint .task}
  Reuse saved outputs and guard against duplicate effects.

### Other proposals

[Fair stream merging](TRACEABILITY.md#live-results), [single-task cancellation](TRACEABILITY.md#owned-task),
work stealing, adaptive pools, dynamic membership, partition resizing, remote execution, detached tasks,
supervision, speculative execution, graph diagnostics and incremental dataflow.

</details>
