# Roadmap

Follow a publisher’s live feed of article revisions through four planned releases.
The [changelog](../CHANGELOG.md#changelog) covers released features.

- **v0.13 · Route a live feed.** Route by rule, variant or article ID.
  Each bounded output preserves arrival order. Recover a refused revision
  and resume the borrowed feed at the next unread item.
- **v0.14 · Observe capacity and workload.** Estimate live load,
  explain stalls and account for every admitted item after cleanup.
- **v0.15 · Balance work across workers.** Rank workers by estimated
  load. Enforce capacity, health and turns at admission. Use affinity
  for ordered updates to one article across callers on the same pool.
- **v0.16 · Diagnose failures and trace cleanup.** Follow a failed
  revision across tasks and choose what each application exports.

## Release roadmap

Each checkbox represents one commit that delivers an observable improvement for
a caller and includes its checks. Before closing a feature or releasing it, apply the
[definition of done](TESTING.md#definition-of-done) to the caller workflow, each
[applicable requirement](TRACEABILITY.md#requirements-traceability) and its execution modes. Keep open checks with
the feature they cover. Unscheduled work stays in the [package backlog](#independent-work-by-package).

Each scheduled feature is scoped to one PR. Estimates include tests
and documentation. *S* reuses an existing contract through delegation
or a focused extension. *M* adds control flow, an ownership transition
or an integration that needs several cases.

### How the releases build on each other {#release-dependencies}

| Release | Builds on | Establish in this order |
| --- | --- | --- |
| v0.13 | [v0.12 streams and connections](#v0.12.0-connect-stream-stages-and-merge-their-outputs) | [Borrowed selection](#match-handlers), [bounded handoff](#wait-for-output), [fixed key assignment](#route-by-key), then [one product for all arms](#match-wildcard) |
| v0.14 | Existing queues and v0.13 receivers | [Queue views and recorder binding](#read-capacity), [route views](#measure-route), [load estimates](#measure-load), [completion counts](#count-exits), then [reader delivery](#identify-limits) |
| v0.15 | v0.13 assignment, v0.14 estimates and outcome distinctions | [Direct admission](#pool-capacity), [job outcomes](#pool-closure) and [group lifecycle](#pool-failure) before [rotation](#rotate-workers), [feeds](#balance-feed) and further policies |
| v0.16 | v0.14 [observation](#read-capacity) and [failure classification](#count-exits), v0.15 workers | [Local failure reports](#diagnose-report), [per-job tracing](#parent-trace), then [optional export](#export-diagnostics) |

[Proxy workflows](#proxy-work) remain unscheduled. Routing, observation
and pool admission all work with tracing and export disabled.

### Feature outcomes

| Target | Feature | Tasks | What the caller can do after this feature | Requirements and checks |
| --- | --- | ---: | --- | --- |
| v0.13 | [Choose the first matching handler](#choose-the-first-matching-handler) | 2 | Combine sync and async checks in one ordered policy. Keep the revision for the next step. | [Promotions](TRACEABILITY.md#borrowed-promotions) · [Matching](TRACEABILITY.md#ordered-match) |
| v0.13 | [Route an open feed to bounded outputs](#route-an-open-feed-to-bounded-outputs) | 5 | Send drafts to review and partition approved revisions by article. Recover a refused revision or cancel the feed. | [Delivery and recovery](TRACEABILITY.md#stream-routing) · [Partitioning](TRACEABILITY.md#stream-partition) · [Publishing](TESTING.md#routed-pipes) |
| v0.13 | [Write a match as one product](#write-a-match-as-one-product) | 1 | Declare all arms, including the default, in one list in Rust or HyperShell. | [Matching](TRACEABILITY.md#ordered-match) · [Policy types](TESTING.md#match-types) |
| v0.14 | [Observe admission capacity](#observe-admission-capacity) | 3 | Tell a full output from a closed one and see where a send is waiting. | [Capacity](TRACEABILITY.md#destination-capacity) |
| v0.14 | [Compare load across destinations](#compare-load-across-destinations) | 2 | Distinguish an idle consumer from a busy one even when both queues have room. | [Workload](TRACEABILITY.md#destination-load) |
| v0.14 | [Explain stream backpressure with metrics](#explain-stream-backpressure-with-metrics) | 5 | Identify which limit stalled intake and account for every admitted item. | [Stage metrics](TRACEABILITY.md#stream-observation) |
| v0.15 | [Submit jobs to a bounded pool and drain accepted work](#submit-jobs-to-a-bounded-pool-and-drain-accepted-work) | 5 | Share capacity from direct calls and handlers. Collect job outcomes and identify a failed worker on close. | [Pool ownership](TRACEABILITY.md#worker-pool) |
| v0.15 | [Balance an open feed across workers](#balance-an-open-feed-across-workers) | 5 | Collect live results, stop one feed independently and recover queued revisions when a pool closes. | [Feed limits](TRACEABILITY.md#stream-balance) |
| v0.15 | [Balance by estimated load](#balance-by-outstanding-work) | 2 | Pick the lowest load estimate and recover a lost slot without losing the job. | [Selection](TRACEABILITY.md#stream-balance) |
| v0.15 | [Choose workers by health check](#choose-workers-by-health-and-load) | 2 | Skip unhealthy workers and resume waiting jobs when a worker recovers. | [Eligibility](TRACEABILITY.md#stream-balance) |
| v0.15 | [Run jobs for the same key in order](#run-jobs-for-the-same-key-in-order) | 3 | Serialize affinity jobs for one article while peers process other articles. | [Key affinity](TRACEABILITY.md#worker-pool) |
| v0.16 | [Diagnose a failed stream](#diagnose-a-failed-stream) | 2 | Locate a failed read or worker panic and keep the original application error. | [Failure reports](TRACEABILITY.md#diagnostics) |
| v0.16 | [Trace failures and cancellation across tasks](#trace-failures-and-cancellation-across-tasks) | 2 | Connect a failure or cancellation to its submission and see when cleanup finishes. | [Tracing](TRACEABILITY.md#diagnostics) |
| v0.16 | [Configure diagnostics per application](#configure-diagnostics-per-application) | 2 | Choose which logs and traces leave each application without changing scheduling. | [Export](TRACEABILITY.md#diagnostics) |

## v0.13.0 — Route stream items by predicate, variant, or key

The [publisher](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs)
already chooses an inbox for one document. Reuse that decision on a
live feed, then partition approved revisions by article ID. When a
partition fills, intake pauses. Free a slot and verify the waiting
revision arrives once, in order. If the receiver closes instead, recover
the unsent revision. After acceptance the reader keeps the revision even
if the caller cancels. Both stages share the
[handoff and shutdown rules](DESIGN.md#route-outcome).

**Release preparation.** The planning commit includes the test-build
settings from `f085fd1`. Only `profile.test.package.cgp-concurrency-tests`
uses `debug = 0` and `incremental = false`. The existing test binary
stays intact. All 409 dispatch tests passed on `chore/test-build-footprint`.

### Choose the first matching handler

With `cgp-handler-extra` alone, a gateway can give rollback priority
over preview and skip the preview check when rollback applies. The same
policy can later select a [stream route](#route-an-open-feed-to-bounded-outputs).
Both commits include [caller-side checks](TESTING.md#borrowed-execution-checks).

- [x] [**Reuse borrowed checks and defaults in one policy.**]{#promote-borrowed-computers .task} *S*
  [Compose borrowed computations]{#compose-borrowed-computations} through
  [nine delegated conversions](DESIGN.md#borrowed-promotions).
  Await a check in either promotion order, [propagate or inspect its result]{#convert-borrowed-results}
  and [supply a producer default]{#promote-borrowed-producer}. Verify the
  [gateway workflow](TESTING.md#promotion-workflow) and [CGP compatibility](TESTING.md#promotion-compatibility).
- [x] [**Compose ordered conditional handlers.**]{#match-handlers .task} *M*
  Combine promoted and direct providers in [`MatchHandlers`](DESIGN.md#ordered-match).
  Match Rust's guard order, chosen arm and default on the same input.
  Check [calls and errors](TESTING.md#match-checks) and [when each future
  is created and dropped](TESTING.md#match-lifecycle). Reuse one boolean
  policy in [`Keep` and `BranchHandlers`](TESTING.md#match-consumers).
  Check [public types](TESTING.md#match-types) and [transfer with a
  non-`Send` tag](TESTING.md#match-transfer).

### Route an open feed to bounded outputs

The five stream routing tasks build one [publishing workflow](#route-pipe).
Lend the named publishing receiver to a partitioner that keeps each
article’s revisions together. Both stages stop when their last reader
leaves or the caller cancels the run.

Reuse the [ordered policy](#match-handlers) or a native match in
`stream::Route`. Start with a caller-driven source and dedicated receivers.
The same owner drives delivery, reports the outcome and closes its
senders. Keep selection separate from bounded handoff, refusal and
receiver disposal. [Partition](#route-by-key) uses those same paths
and [output views](#measure-route) observe them.
[Pipeline coverage](TESTING.md#route-baseline)

- [x] [**Route a live feed to bounded named outputs.**]{#route-files .task} *M*
  Read Markdown and plain text from separate receivers before EOF.
  [Read capacity once](TESTING.md#typed-route-checks), take each receiver
  once and borrow each item for one decision. [Route by event variant]{#route-variants}
  with [borrowed dispatch](TESTING.md#variant-checks) even when the payload
  types coincide. Reject invalid destination sets and missing arms at compile time.

  [Wait for space]{#wait-for-output} with A queued, B held and C unread.
  A peer can drain. Free a slot to deliver B to its original destination
  or close the reader to recover B. Repeat with both selectors and check
  independent runs at capacities one and two. [End input with B blocked]{#drain-routing}
  and C buffered. Free space for B and C in order. Collect `Exhausted`
  before [draining the last items](TESTING.md#route-handoff) to EOF.
  A second wait returns `None`.

  [Resume after failed selection]{#recover-selection} on the same pinned
  feed. Recover the third file and its guard or arm error after three
  decisions. Start at the fourth file. [Retry explicitly](TESTING.md#extend-the-file-workflow)
  after validation fails. A panic unwinds through owner drop and releases
  the held item once.

#### Stop a route and recover unread input

For every [early stop](TESTING.md#cancel-route-checks), count reads, deliveries
and releases by ID. Retained readers drain accepted items once to EOF.
Restart the borrowed source at its next unread item. An independent
queue stays usable.

- [x] [**Stop intake when the last output closes.**]{#recover-send .task} *M*
  [Close the final output while idle]{#close-idle-route}. Wake the owner
  and report `OutputsClosed` without another read. If all outputs closed
  before the first poll, skip attachment and upstream starts. Check
  standalone and piped inputs, including a long filter scan. Mix close
  and drop in [every order](TESTING.md#route-closure-probe). [Close inside the source
  poll](TESTING.md#intake-boundary). Settle a yielded item once,
  count one selector invocation for it, preserve exhaustion on EOF
  and never poll again after closure.
  [Close during selection](TESTING.md#suspended-selection) and
  recover the held item with the selection error or refused destination.
  Preserve [refusal and disposal](TESTING.md#named-closure).
  An open peer still works. If the destination closes before the send
  or while B waits, return B and its original destination once. Dropping the collection
  closes only untaken receivers. [Dropping a reader](TESTING.md#route-disposal)
  releases A before the sender runs again. Closing it permits draining A.
- [x] [**Cancel a route and collect its outcome once.**]{#cancel-route .task} *M*
  [Request cancellation](TESTING.md#cancel-route-checks) with
  `request_cancel` on the owner and return `Cancelled` once if it wins.
  Preserve wait resumption. Separately cancel or drop before first
  poll, while idle, during selection and during a blocked send. Repeat
  with selection suspended after all receivers close. Require immediate
  local cleanup without another poll. Race cancellation with
  both a recorded refusal and an unobserved close. The first recorded
  cause wins. Drop releases an uncollected return. After acceptance
  the receiver keeps B in either order. [Outcome rules](DESIGN.md#route-outcome)

#### Keep related items on one output

Reuse [bounded handoff](#wait-for-output) and [router shutdown](#stop-a-route-and-recover-unread-input)
for indexed outputs. Run the [partition workflow](TESTING.md#partition-checks)
with the same [execution modes](TESTING.md#routed-pipes).
A named route takes a fixed enum of destinations. A partitioner
creates readers from a configured count and assigns each key to one of them.

- [x] [**Partition by a stable key.**]{#route-by-key .task} *M*
  Declare `Partition<Articles, ByKey<ArticleId, StableHash>>`. Read
  [one layout](TESTING.md#layout-setup) and a separate capacity.
  Resolve one checked index before constructing the
  [partition ID](TESTING.md#group-id-checks). Check [text and byte
  keys](TESTING.md#shared-assignment) against the same expected
  indices. Reuse those fixtures for [affinity](#serialize-jobs).
  Enumerate `partitions.ids()` and take each reader once in reverse
  order. Reject a foreign group at compile
  time and an out-of-range ID from an earlier run at lookup.
  Interleave three articles on two partitions. Block one with room
  on its peer and resume in arrival order across colliding keys.
  Repeat shutdown on a full partition. [Close all readers during
  extraction](TESTING.md#suspended-selection) and recover the extraction error.

  [Borrow a key from the original item]{#borrow-partition-key}.
  [Map a borrowed slice](TESTING.md#shared-assignment) before moving
  its item. Check one storage address and zero key allocations for
  synchronous and suspended extractors. Let the [assignment future](TESTING.md#assignment-transfer)
  retain just the borrowed field.

  [Recover an invalid custom assignment]{#custom-partition}.
  Supply a custom mapping that returns the configured count as an index.
  Return the revision with the attempted index and count, distinguish
  it from extraction failure and leave the next item unread.

#### Compose a route with stream stages

Use both [named outputs](#route-an-open-feed-to-bounded-outputs) and
[keyed partitions](#keep-related-items-on-one-output) in the
[publishing workflow](TESTING.md#routed-pipes). Exercise pipeline
composition inline and with upstream Tokio and Smol local and worker
stages. Selection stays on the caller. The [publisher](../crates/main/cgp-concurrency/examples/publish_revisions.rs)
reuses the [terminal route](TESTING.md#route-baseline) at both stages.

- [x] [**Route a publishing feed through named and keyed outputs.**]{#route-pipe .task} *M*
  Show the end-to-end workflow in a runnable example. Lend the publishing
  receiver to a partition and verify each revision reaches one final
  reader. Reuse `StartRoute` after `Map`, `Filter` and `FilterMap` in
  `PipeHandlers`. Verify lazy attachment, skips and an item error followed
  by success. Repeat the [closure checks](#recover-send) across bindings,
  including [closure during a long filter scan](TESTING.md#intake-boundary). Feed a receiver
  into a downstream map. [Search a lent output](TESTING.md#route-search)
  and resume or close and drain after a match or predicate error.
  In the [file workflow](TESTING.md#case-grouping), pause warnings,
  resume in router arrival order and retain each failed file's index
  across reversed, identical errors. Fail selection on an upstream
  error and recover both errors separately.

  [Keep upstream failure visible after routing stops]{#route-upstream}.
  Compare an embedded `stream::Queue` with a separately owned queue
  lent to the router. Vary map, queue and route limits independently.
  Observe an upstream task failure even when routing reports EOF.
  Resume a lent map at C after B fails. Account separately for items
  the embedded map prefetched before the pipe was dropped.

### Write a match as one product

- [x] [**End a policy with one wildcard.**]{#match-wildcard .task} *S*
  Put zero or more `Case<P, H>` arms and one final `Wildcard<H>` in
  [one product](DESIGN.md#ordered-match). Use the same policy in Rust
  and HyperShell. Check [invalid arm lists](TESTING.md#match-types) at
  compile time and [dispatch without guards](TESTING.md#match-lifecycle).

## v0.14.0 — Observe admission capacity and workload

**A publisher can see where work is piling up and verify what happened to it.**
Pause one [publishing output](#route-an-open-feed-to-bounded-outputs)
and locate the blocked send. Hold [three consumers]{#publisher-load}
in steady states with one job per revision and four queue slots each.

| Consumer | Queued | Free slots | Running | Estimated outstanding |
| --- | ---: | ---: | ---: | ---: |
| A | 0 | 4 | 1 | 1 |
| B | 0 | 4 | 0 | 0 |
| C | 4 | 0 | 1 | 5 |

A and B have room. B has less work. A live read can span a handoff.
After cleanup [reconcile each stage](DESIGN.md#terminal-accounting)
without exporting telemetry. Worker selection and admission belong
to [v0.15](#balance-an-open-feed-across-workers).

### Observe admission capacity

Inspect a live queue or routed output without taking its receiver.
Use the [existing handoff points](DESIGN.md#capacity-observation)
and run [capacity checks](TESTING.md#capacity-checks).

- [ ] [**Read the space left in a bounded queue.**]{#read-capacity .task} *M*
  Start an [observed queue](DESIGN.md#observation-wiring) with its
  usual connection and a typed view per run. [Bind a recorder](TESTING.md#observer-bindings)
  or use `IgnoreEvents`. Keep tags and executor selection through
  borrowed and owned attachment. Observe a queue inside another
  using [only the original capacity bindings](DESIGN.md#observation-wiring).
  Drop the spawned setup application before drain. Match plain queue
  clone counts and release the recorder even with views retained.
  Fill and empty one of two queues sharing a tag. Its peer stays idle.
  See one, zero and one free slots. During [early take and refill](TESTING.md#concurrent-accounting)
  keep depth within capacity. The next settled read matches the channel
  without another send. Reject a view for another stage.
- [ ] [**Locate a blocked routed output.**]{#measure-route .task} *M*
  Apply the [same binding](#read-capacity) to the v0.13 receivers.
  Pause a named output and then an indexed partition. Locate one
  pending send. Free the slot before repolling it. Refill, refuse
  or withdraw and see the wait clear. Count one delivery via polling,
  `next`, an adapter or a map.
- [ ] [**Distinguish closed from temporarily full.**]{#observe-closure .task} *M*
  Close with an item queued. See its depth through drain. Repeat with
  cancellation and owner drop. A retained view keeps neither end open.
  [Drop a routed receiver](TESTING.md#route-disposal) with the sender
  and view live. [Check `final_counts()`](TESTING.md#final-counts)
  before and after a delayed send confirmation. A parked refusal
  and an open peer leave final totals available. Check one take
  or discard per accepted item. Drop a lazy queue pipe before
  attachment and require final zeros without reads.

### Compare load across destinations

Tell an idle consumer from a busy one even when both queues are empty.
Use [observed processing boundaries](DESIGN.md#load-measurement)
and [controlled consumers](TESTING.md#load-checks).

- [ ] [**Follow a job from acceptance to exit.**]{#measure-load .task} *M*
  Expose workload for a [single processing stage](TESTING.md#load-checks).
  At map limit one, hold A running and B queued. Estimate two.
  Finish A. While its result waits for a read, see one queued and
  zero running. Read A, then follow B through take, first poll and
  exit. Finish or cancel and see zero. Preserve the existing dispatch
  timing. A take abandoned before dispatch adds zero map admissions.
  Check early exit and discard before sender confirmation.
- [ ] [**Compare like workloads across consumers.**]{#compare-consumers .task} *S*
  Reproduce A, B and C above from typed views. Sample across a transfer
  and verify the next settled estimate against job IDs. Repeat with
  two runs sharing a tag and no exporter.

### Explain stream backpressure with metrics

Use the [map and queue limits](DESIGN.md#observing-stream-progress)
to explain a stalled [HTTP report](../crates/tests/cgp-concurrency-tests/examples/http_logs/report.rs).
Check [stage accounting](TESTING.md#stream-observation) on all five bindings.

- [ ] [**See running jobs and results waiting for delivery.**]{#count-jobs .task} *M*
  Read [`progress()`](DESIGN.md#observation-wiring) on a standalone
  map and retain a view of a map inside two queues through its
  recorder at setup. Reuse both original capacity keys. Preserve
  [workload access](TESTING.md#load-checks) when wrapping a consumer.
  Distinguish repeated stages in two runs sharing a tag. At limit two hold
  A running and B waiting to start. Resume an interrupted read.
  Finish B with delivery paused. Expect one running,
  one ready and zero deliveries. Deliver B before admitting C.
  [Observer bindings](TESTING.md#observer-bindings)
- [ ] [**Account for early exits.**]{#count-exits .task} *M*
  [Return the same caller error](TESTING.md#completion-origin) from
  an item failure and a panic before return. Count two deliveries
  and only one handler completion. Fail cleanup after returning a
  value or error. Keep one completion and one final disposition.
  Drop a lazy map before attachment and verify stable final zeros.
  Repeat after dispatch, during execution and after completion. After cleanup
  match each admission to one delivery or discard. Keep a peer active.
  [Expect provisional counts](TESTING.md#final-counts) during task
  cleanup and disposal of an unclaimed result, even at zero load.
- [ ] [**Distinguish a filter skip from a discard.**]{#count-skips .task} *S*
  Feed a match, a skip, an error and an interrupted job through a
  filter and a filter-map. Verify two deliveries, one skip and one
  discard in each final count record.
- [ ] [**Identify which limit stopped intake.**]{#identify-limits .task} *M*
  Hold two map slots, one queued item and one blocked send. Deliver
  a result and follow the next admission, dequeue and sender wake.
  Read [`delivery()`](TESTING.md#delivery-boundaries) after input
  counts settle with one result unread. Interrupt the wait and read
  once. Repeat with cancellation and owner drop for one discard each.
  Preserve the map yield and any nested read in all three cases.
  Keep destination labels bounded.
- [ ] [**Measure observation cost and preserve allocation-free paths.**]{#observation-cost .task} *M*
  Compare ordinary, `IgnoreEvents` and recorded runs on one revision.
  Match reads, starts, outcomes and cleanup. Preserve native waits.
  [Isolate final accounting](TESTING.md#final-count-cost) on a stalled
  queue, a busy queue and a concurrent map. Report bytes per output
  and [compare read frequencies](TESTING.md#compare-stream-costs) on
  each end. Retain zero allocations on previously allocation-free
  paths when disabled.

## v0.15.0 — Balance jobs across a shared worker pool

**Two feeds can share workers and stop independently.** Replay
[the steady v0.14 comparison](#publisher-load). With A next in rotation,
round robin picks A. Least loaded picks B. A stale estimate can favor
A. Admission must still enforce space, health, closure and the current
turn. A revision pinned to B waits for B.

### Submit jobs to a bounded pool and drain accepted work

Share capacity across callers beyond the lifetime of one map. Start
with one worker and direct submission. Introduce [admission coordination](DESIGN.md#pool-admission)
inside this pool. Keep ordinary queues and routed outputs on native
sends. Check [pool ownership](DESIGN.md#worker-pool-ownership)
on [Tokio and Smol local and worker executors](TESTING.md#worker-pool-shutdown).
Inline execution cannot host owned pool workers.

- [ ] [**Share capacity across submitters.**]{#pool-capacity .task} *M*
  [Bind one job type](TESTING.md#pool-job-type) even for an idle pool.
  [Drop an unpolled submission](TESTING.md#submission-start). Require
  one release and zero policy calls, claims or turns.
  Apply the [partition ID checks](TESTING.md#group-id-checks) to a
  distinct `WorkerId<Group>`. Call `submitter.submit::<RoundRobin>(job)`
  on one worker using the pool's application binding. With a job running,
  let two callers see and compete for the last queue slot. Accept one job.
  Withdraw the other with one release, no return and zero starts.
  [Force repeated losses](TESTING.md#retry-progress) on that slot
  and withdraw at a yield before another attempt.
  Let the first job exit. As soon as the worker takes the queued
  job, refill the slot while that job runs. Transfer its waiter and
  collect its outcome once after the submitter leaves.
  Verify the bound against accepted IDs and exits independently of
  load estimates and nested map limits. [Wake a parked worker](TESTING.md#pool-admission-races)
  after releasing the worker lock. Allow an active worker to take
  the job earlier. Check one outcome in either order. [Yield before
  taking another ready job](TESTING.md#worker-yield) and resume in order.
  Repeat the [contention comparison](TESTING.md#concurrent-accounting)
  with one and two submitters sharing a worker. Include a capacity
  read before every submission.
- [ ] [**Submit from a running handler.**]{#submit-from-handler .task} *S*
  Use the [same submission call](TESTING.md#nested-submission) inside
  a local or worker map. Keep local `Rc` data, move a worker job that
  cannot be shared and keep a non-transferable tag out of the future.
  Reject a captured tag or local job on workers.
- [ ] [**Drain accepted work on close.**]{#pool-closure .task} *M*
  Consume the owner with [`owner.close().await`](DESIGN.md#close-worker-pool).
  Close before the first submission poll and recover the original job
  without invoking the policy. Signal the end of intake independently
  of owner stop. [Drain a ready backlog](TESTING.md#worker-yield).
  Race close with the final open check. Return the waiting job or
  drain the accepted job once. Hold a running job and a queued job.
  Return `Ok(())` after worker exit with live submitters and unread
  plain results. Collect them afterwards. Reject owner reuse at compile time.
  Use the [same runtime completion contract](DESIGN.md#job-boundary)
  with runtime `std` off and on. Check custom local and worker
  providers with neither bundled adapter. [Fail a job](TESTING.md#job-isolation)
  by application error and, where supported, unwinding panic.
  Preserve [both outcome layers](TESTING.md#job-outcomes) through
  cleanup using the [v0.14 distinction](#count-exits). A panic during
  cleanup replaces a returned value or error with one task failure.
  The same worker accepts another job before close and finishes
  queued work during close.
  [Abandon a reply](TESTING.md#unclaimed-reply) while queued and
  after publication. Check one job exit, one discard and worker reuse.
  [Drain a parent calling another pool](TESTING.md#pool-dependencies).
  Collect success with the target open and recover the child job
  with the target closed first.
- [ ] [**Keep outcomes after losing the pool owner.**]{#drop-pool .task} *M*
  [Drop at a worker yield](TESTING.md#worker-yield) and check no further
  starts. Drop the owner with a waiting submission and queued, running and
  finished jobs. Refuse the waiting submission. Through retained waiters
  observe queued cancellation with zero starts, the running outcome
  only after exit and the completed result unchanged. [Drop before
  first worker poll and during a poll](TESTING.md#pool-exit-checks).
  Check settlement even if the worker never runs again.
  [Race owner drop with enqueue](TESTING.md#pool-admission-races).
  Drop must return while a claim and a running job remain paused.
  [Interrupt a waiting claim](TESTING.md#interrupt-admission) and
  recover its job before releasing the held worker lock.
  Recover the refused job or settle the accepted one once, including
  a job taken before stop but still awaiting start. Repeat by
  [dropping the close future](TESTING.md#pool-close-races) before its
  first poll, during a claim and during drain. Admission stays closed.
- [ ] [**Recover from a worker failure.**]{#pool-failure .task} *M*
  Exercise group startup and drain with two controlled workers
  before introducing selection across workers.
  [Check startup](TESTING.md#pool-startup) with invalid settings, a
  refused spawn and early worker loss. Preserve the original cause
  through cleanup. Drop startup before polling and during rollback.
  After startup, lose a worker with the owner idle. Refuse waiting jobs, report
  [runtime failure](TESTING.md#job-outcomes) once per stranded job
  and drain surviving workers. Lose an idle worker and require
  close to report its ID and failure only after peer exit. With two failures,
  use pool order. Race loss with owner drop in
  [both orders](TESTING.md#pool-failure-checks). [Race loss with a
  claim](TESTING.md#loss-during-admission) on each inbox. Never retry
  accepted work.

### Balance an open feed across workers

Use one [submission path](DESIGN.md#load-balancing) for direct calls and
live feeds. Share the pool's rotation and queue limits while bounding
each feed separately. [Feed workflow](TESTING.md#balance-checks)

- [ ] [**Take turns among eligible workers.**]{#rotate-workers .task} *M*
  Exercise the [group lifecycle](#pool-failure) through public submission
  to three workers. Share one round-robin turn
  across callers. Advance only after acceptance, skip a full queue,
  wait when all are full and include a queue again when space opens.
  Stop scanning at the first eligible worker. [Check the winner](TESTING.md#ranking-samples)
  against a full rotation.
  Use [policy-first admission](DESIGN.md#pool-admission). Force an early
  take and race two destinations on the same turn. Only one can win.
  [Close admission](TESTING.md#pool-close-races) with worker locks
  available in turn. Repeat owner drop and [worker loss](TESTING.md#loss-during-admission)
  between two inbox closures. Confirm one turn per accepted job.
  Free space during wait registration and require progress without
  another change. Skip selection on empty samples. Interrupt waits
  on the policy lock and on the worker lock after a lost claim.
  [Withdraw one of two waiters](TESTING.md#losing-wait) and require
  the remaining caller to proceed after one unlock. [Lose turns
  repeatedly](TESTING.md#retry-progress) and yield with both locks free.
- [ ] [**Submit a bounded stream to a shared pool.**]{#balance-feed .task} *M*
  Start `stream::Balance<Rendering, RoundRobin>` with a native stream
  and a [prepared feed](TESTING.md#typed-balance). Pass through item
  errors or handle them upstream. Reject a different group or job type.
  At limit two, reverse two identical jobs. Return positions 1 then 0
  before EOF. [Buffer accepted waiters](TESTING.md#balance-composition).
  Leave the third input unread until delivery permits one refill.
  [Yield during ready delivery](TESTING.md#feed-yield) and resume
  without losing accepted results.
  [Deliver position 0](TESTING.md#retry-progress) while position 1
  keeps losing claims. Leave position 2 unread.
  [Compare direct and feed outcomes](TESTING.md#job-outcomes). Continue
  after an application error or isolated panic. Measure at the immediate
  input. Count upstream prefetch separately. Let a peer use spare
  capacity at the feed limit. Share turns with direct submissions and
  drain on normal closure. Collect exhaustion once after EOF. An
  early `take_outcome` leaves every result and the source untouched.
  Start at the last representable position and drain before reuse
  could occur. Leave the next input unread.
- [ ] [**Recover a refused stream item.**]{#refuse-feed .task} *M*
  Block the second submission and leave the third item unread.
  Deliver the first outcome while waiting. Repeat with that outcome
  delayed until after refusal. In both cases drain accepted outcomes
  without reading the third item, even on repeated polls. Return the
  second item with position 1 and the same refusal as a direct call.
  [Start closing](TESTING.md#closing-intake) before a lazy pipe attaches
  and while waiting on an idle source. Keep a worker lock held.
  Leave the next item unread, drain prior results and report pool closure.
  [Close during a read](TESTING.md#intake-boundary) and recover a
  yielded item with its position and zero policy calls.
  [Release an owned input](TESTING.md#feed-release) while the first
  result is pending. Resume a lent stream at the next item and check
  its own outcome.
- [ ] [**Stop one feed without stopping the pool.**]{#stop-feed .task} *M*
  [Cancel at a delivery yield](TESTING.md#feed-yield) and collect
  every accepted result once.
  Call `run.as_mut().request_cancel()` twice. Verify one immediate
  release before repolling and drain accepted outcomes. Drop another run and
  abandon unread results. A peer feed and a transferred direct waiter
  still progress. [Wake a competing submitter](TESTING.md#losing-wait)
  before the cancelled feed drains. Race cancellation and refusal
  in both orders with collection delayed. Only the first recorded cause wins. After
  acceptance the job stays with the pool.
- [ ] [**Recover a routed feed when the pool closes.**]{#recover-routed-feed .task} *M*
  [Lend a routed reader](TESTING.md#route-balance-checks). Drain job A,
  recover refusal B, read queued C and collect blocked D from the
  router. Resume at E. Repeat with cancellation, drop and idle closure.

### Balance by estimated load {#balance-by-outstanding-work}

Reuse [v0.14 estimates](#measure-load) for direct and stream
submissions. Change the [policy](DESIGN.md#worker-selection) while
keeping the job handler and executor. [Policy checks](TESTING.md#policy-checks)

- [ ] [**Choose the lowest estimated load.**]{#least-loaded .task} *M*
  Swap `RoundRobin` for `LeastLoaded` on the same
  pool through [direct and feed submission](TESTING.md#unified-submission).
  Give A and B space and hold A busy. Choose B even with export off.
  Give A a stale estimate tying B. With A next and still eligible,
  choose A. Commit one turn per acceptance and rotate ties independently
  of round robin. Pause one policy during admission. Let the other
  accept on a peer and [close with both claims in progress](TESTING.md#pool-close-races).
  [Check rotation across wraparound](TESTING.md#ranking-samples) and
  measure sample reads separately from admission.
- [ ] [**Recover when another caller takes the last slot.**]{#recheck-slot .task} *M*
  Pause between sampling and claiming. Lose B’s slot to a direct
  submission. Keep the same job and compare eligible peers again. Count one
  acceptance, no extra turn and no extra source read. Separately reject
  an ID outside the sampled candidates without starting the job.
  Repeat the [retry checks](TESTING.md#retry-progress) with `LeastLoaded`.

### Choose workers by health check {#choose-workers-by-health-and-load}

Exclude unhealthy workers from both [policies](#balance-by-outstanding-work)
using application updates. Check [recovery and closure](TESTING.md#health-checks).

- [ ] [**Skip an unhealthy worker.**]{#worker-health .task} *M*
  Read the initial check set from pool settings before spawning.
  Reject invalid positions. Return the owner even with every worker
  awaiting a first pass. Check that no job slips through at startup.
  Publish through `owner.health()` using a typed worker ID. Reject a
  foreign group, invalid index and an update through a closed publisher.
  Compare default health with a configured check awaiting its first
  result. Fail a check after sampling and while waiting on a full worker.
  Freeing space alone cannot admit the job there. A failed check after
  acceptance leaves the job in place. Update B while a claim on A
  is paused. Only claims on B must coordinate with that update.
  Interrupt a blocked health writer on shutdown. No late update.
- [ ] [**Resume when a worker recovers.**]{#health-recovery .task} *M*
  With no eligible worker, wait for health and capacity in either order.
  Change state before, during and after wait registration. Close to
  recover the job or cancel without a timer or another update.

### Run jobs for the same key in order

Use [stable partitioning](#keep-related-items-on-one-output) to assign
a worker. Extend v0.13 delivery order to [execution order](TESTING.md#worker-pool-shutdown)
across affinity submitters on one pool. A key keeps its worker through health changes.

- [ ] [**Serialize related jobs.**]{#serialize-jobs .task} *M*
  Bind the [v0.13 assignment](#route-by-key) to the pool. Replay
  [the same cases](TESTING.md#shared-assignment) for direct and feed submissions.
  Use the [same layout count](TESTING.md#layout-setup) to start workers and map keys.
  Compare direct and feed choices with a matching partition. Reject
  affinity without a mapping. Return extraction and index failures.
  [Skip extraction on closure](TESTING.md#submission-start) even
  with an invalid key. Close before direct submission and during a feed read.
  Submit two revisions for one article through `submit::<Affinity>`
  and `stream::Balance<Rendering, Affinity>` on the same pool.
  Match starts to acceptance order. Hold the first revision
  and require the second to wait for its exit on success, error or
  panic. [Retry a claim](TESTING.md#retry-progress) without extracting
  the key again. Keyed acceptance leaves both rotating turns unchanged.
  [Submit from a handler](TESTING.md#nested-submission) with immediate
  and suspended extraction. Carry a [borrowed string field](TESTING.md#assignment-transfer)
  across a wait on a worker. Compare preparation limits one and two
  to distinguish source order from acceptance order.
  [Mix policies](TESTING.md#unified-submission) and show why a rotating
  submission of that article can still run on a peer.
- [ ] [**Make progress on other keys.**]{#other-keys .task} *M*
  [Block A ahead of B](TESTING.md#affinity-progress) on one feed.
  Finish independent work on B's worker from a second feed and
  a direct caller. Free A's slot and compare feed limits one and
  two. Withdraw A separately and recover unread B. Skew submissions
  toward one key and check that its queue stays within capacity.
  Wake the eligible submitter when a different key is also waiting.
  Race a keyed job and both policies for one slot. Count one winner
  and only its applicable turn. [Compare independent queues](TESTING.md#pool-admission-cost)
  and [vary inbox capacity and feed limit](TESTING.md#pool-limit-cost)
  under mixed traffic and a single hot key.
- [ ] [**Keep a key assigned through a health change.**]{#key-health .task} *S*
  Interrupt a suspended key extraction and recover the original job.
  With a keyed job waiting for B, recover A first. Count one key
  extraction through all waits and retries.
  Require the job to wait for B's health and capacity. Close while
  it waits and return it without a start.

## v0.16.0 — Diagnose failures and trace work across tasks

**An operator can explain a failed run and verify cleanup.** Run two
[HTTP reports](../crates/tests/cgp-concurrency-tests/examples/http_logs/main.rs)
with the same tag. Follow a read failure to the right report and item.
Cancel its peer and distinguish the stop request from actual exit.
Compare [v0.14 counts](#explain-stream-backpressure-with-metrics) and
[v0.15 worker choices](#balance-by-outstanding-work) with diagnostics off.

### Diagnose a failed stream

Use the [v0.14 observer binding](#read-capacity) and [outcome checks](#count-exits)
to [explain a failure](DESIGN.md#stream-diagnostics) locally.
[Report checks](TESTING.md#diagnostic-checks)

- [ ] [**Locate a failed HTTP read.**]{#diagnose-report .task} *M*
  Continue after a malformed line, then inject `BrokenPipe`. Classify
  the borrowed error with `ComputerRef`. Record the run, stage, item
  and category through the existing recorder. Return `Issue::Read` unchanged.
  Omit the original log line by default.
- [ ] [**Distinguish a worker failure from an item error.**]{#diagnose-worker .task} *S*
  Panic in a spawned job. Retain `TaskFailure` in `Issue::Task` and
  attribute the failure to its submission. A peer report still finishes.
  Distinguish identical caller errors. Attribute a [cleanup panic
  after return](TESTING.md#completion-origin) to the failed task.
  The v0.14 completion and delivery counts stay unchanged.

### Trace failures and cancellation across tasks

Follow a [diagnosis](#diagnose-a-failed-stream) from submission to exit
even when tasks resume elsewhere. [Trace checks](TESTING.md#trace-checks)

- [ ] [**Preserve the parent trace across submission.**]{#parent-trace .task} *M*
  Link the failure log to the submitting run's stage and item span.
  Interleave two reports across an await and verify the parent in
  all five modes. Route revisions from two runs through one
  [v0.15 worker](#pool-capacity). Drop an unpolled submission without
  a job record. Capture each parent on first poll and retain it across
  retries. Fail the first job and verify the second uses its own
  parent even when the pool uses a different application.
  Allow inline borrows and a local `Rc` observer.
  Require transfer only for work crossing threads.
- [ ] [**Trace delivery and cleanup once.**]{#trace-cleanup .task} *M*
  Resume an interrupted read and trace one delivery. Cancel a connected
  run, then drop its owner. Separately drop a map with work outstanding.
  Distinguish spawned abort requests from observed cleanup. End each
  trace once on success, failure, cancellation or drop. Check final
  stage counts after a late exit.

### Configure diagnostics per application

Send selected [logs and traces](#trace-failures-and-cancellation-across-tasks)
to application-owned consumers. [Export checks](TESTING.md#export-checks)

- [ ] [**Filter and sample two instances independently.**]{#independent-settings .task} *M*
  Give two instances of the same type different log filters and
  opposite trace sampling settings. Inject the same failure and
  inspect each subscriber's output. Share a worker and verify
  [which application records each event](TESTING.md#export-checks).
- [ ] [**Run with or without an exporter.**]{#export-diagnostics .task} *M*
  Choose logs, tracing, both or neither. Compare a local recorder and
  application exporter. Fill and close a bounded sink. Fail a separate
  export. Count each lost record once in its application. Keep work
  counts, worker choices on fixed samples, outcomes and cleanup unchanged.

Graph prerequisite diagnostics remain unscheduled. Durable run history,
retries and checkpoints belong to [workflow orchestration](#workflow-orchestration).

## Independent work by package

These proposals can proceed independently of the release schedule. Keep a
proposal here until a caller needs it. Links in this backlog identify the existing behavior a proposal would extend. Promote it to a task when the existing
workflow and the expected improvement can both be demonstrated.

Revisit **fair merging of more than two streams** if a caller needs a bounded
wait across a fixed set. Try `futures_util::stream::select_all` with that
workload first. A separate merger would need to show where an always-ready
input can delay a newly ready one beyond one rotation, then satisfy that bound
while preserving order and draining closed and empty sets. [Read ready results](TRACEABILITY.md#live-results)

Earlier designs also left several ideas unscheduled. Revisit library-managed work
stealing, adaptive balancing, dynamic worker membership, or partition resizing
when a workload needs scheduling beyond a fixed pool. Remote execution, detached
tasks, supervision trees, hedged or speculative execution, live typed values on
graph edges, and durable stream state each need a separate ownership and failure
contract.

**Task API.** Revisit single-task `spawn_cancellable` if callers still repeat token
setup after the fork refactor. Preserve explicit token sharing. [Own a task](TRACEABILITY.md#owned-task)

### Forward and reverse proxies {#proxy-work}

Unscheduled. Validate [request handlers](DESIGN.md#proxy-composition)
with an application transport before proposing a reusable provider.
[Workflow and probe results](TESTING.md#proxy-checks)

- [ ] [**Authorize a forward target.**]{#proxy-forward .task}
  Put `Validate` before resolution. [Check both decisions](TESTING.md#forward-checks).
  Deny before lookup or reject a resolved endpoint before dispatch.
  [Return identical denials to their own callers](TESTING.md#reply-correlation).
  Change the answer during a wait and connect to the approved endpoint.
- [ ] [**Serve an independent request.**]{#proxy-reverse .task}
  Compare direct submission with a shared routed feed. [Choose Blue
  once](TESTING.md#service-choice) and test both a full and a closed pool.
  Finish Green through its own waiter. [Reverse identical errors and
  fail a task before and after reply](TESTING.md#reply-correlation).
  Check one terminal result per caller and zero replay. With one permit,
  [drain the later reply first](TESTING.md#response-order) and collect
  ordered reports only after body handling.
- [ ] [**Stop a request before dispatch.**]{#proxy-cancel-dispatch .task}
  [Interrupt policy, lookup, admission and permit waits](TESTING.md#proxy-dispatch).
  Signal stop inside an otherwise successful check. Require zero
  resolver or submission calls even if both stages fit in one poll.
  Cancel a queued request. Require zero attempts if the final check
  sees cancellation. Stop after dispatch and require no replay.
  Pause cancellation reporting and let a peer take the next permit.
  A completed reply survives a later stop.
  Drop the waiter alone and confirm accepted work continues.
- [ ] [**Finish or interrupt a body transfer.**]{#proxy-body .task}
  [Read a body larger than its buffer](TESTING.md#response-ownership)
  before relay completion. At one chunk per direction, block the
  second handoff on each side until that side's first read.
  [Finish a peer while one body stalls](TESTING.md#independent-bodies).
  Test completion, late failure, deadline and disconnect. Abandon a
  reply before its first read. Hold capacity through cleanup.
- [ ] [**Serve a response during upload.**]{#proxy-duplex .task}
  [Pause a full upload](TESTING.md#duplex-checks). Read the response
  under the same permit. Stop only the upload for a final response.
  On deadline or disconnect stop both. Gate each relay's cleanup and
  the last reader before admitting the next exchange.
- [ ] [**Drain responses while closing the pool.**]{#proxy-shutdown .task}
  Stop the map input with two active calls and a third unread.
  Settle a read racing stop. Return any pool refusal to its caller.
  Hold the only permit in an unread reply while a second accepted
  request waits. [Drive both drains](TESTING.md#proxy-drain). Read
  the first reply or cancel and dispose of it. Finish the second
  request and wait for relay cleanup even after pool exit.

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

## Released in v0.12.0 {#v0.12.0-connect-stream-stages-and-merge-their-outputs}

### Connect handler stages

[Release notes](../CHANGELOG.md#connect-two-stages-with-a-bounded-queue) ·
[Requirements and checks](TRACEABILITY.md#connected-stages) ·
[Original checklist](https://github.com/anrim/cgp-concurrency/blob/fc795935978b339f68575bc436b0d8de9a1484b4/docs/ROADMAP.md#L24-L109)

[Inline connection](../crates/main/cgp-concurrency/examples/connect_inline.rs){#inline-connection} ·
[Two feeds](../crates/main/cgp-concurrency/examples/drain_feeds.rs){#drain-feeds} ·
[Executor binding](TESTING.md#connection-execution){#connection-execution} ·
[Owned stages](../crates/main/cgp-concurrency/examples/connect_owned.rs){#owned-stages} ·
[Live maps](../crates/main/cgp-concurrency/examples/connect_map.rs){#connected-map} ·
[Shared bounded processing](TESTING.md#bounded-processing-comparison){#bounded-processing-plan} ·
[Consumer exit](../crates/main/cgp-concurrency/examples/recover_send.rs){#consumer-exit} ·
[Producer failure](../crates/main/cgp-concurrency/examples/producer_failure.rs){#producer-failure} ·
[Cancellation](../crates/main/cgp-concurrency/examples/cancel_connection.rs){#cancel-connection}

### Declare a queue at the type level {#type-level-stream-queue}

[Release notes](../CHANGELOG.md#declare-a-reusable-pipeline) ·
[Requirements and checks](TRACEABILITY.md#stream-queue) ·
[Original checklist](https://github.com/anrim/cgp-concurrency/blob/7b1f8628b694f1c5574b13467800750937ec09c2/docs/ROADMAP.md#L106-L141)

[Declare stages](../crates/main/cgp-concurrency/examples/queue.rs){#declare-queued-stages} ·
[Capacity](TESTING.md#queue-capacity-lookup){#configure-stream-queue} ·
[Ownership](TESTING.md#queue-owner){#start-stream-queue} ·
[Composition](TESTING.md#queue-composition){#compose-stream-queue}
