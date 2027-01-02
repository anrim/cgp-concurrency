# Requirements traceability

Choose a topic or start from [a check](TESTING.md#tracing-results-to-requirements).
Each section links a [need](REQUIREMENTS.md#user-needs) to its
[acceptance workflow](TESTING.md#validation). Each row links a requirement
to a design decision, code or task, and [checks](TESTING.md#verification).
Version links open the relevant [release notes](../CHANGELOG.md#changelog).

| Status | Meaning |
| --- | --- |
| Documented | A check or measurement exists. Follow the link for its scope and execution modes. |
| Partial | The row identifies an open verification gap. |
| Planned | The [checks](TESTING.md#checks-for-planned-features) are proposed. Some work is [unscheduled](ROADMAP.md#independent-work-by-package). |

A documented check alone cannot establish that the workflow passes.
Apply the [definition of done](TESTING.md#definition-of-done) to the reviewed commit.

| Topic | Needs |
| --- | --- |
| [Handlers and results](#handlers-and-results) | [Pipeline](#pipeline) · [Routing](#routing) · [Open stream](#open-stream) · [Parallel checks](#parallel-checks) · [Live results](#live-results) · [Ordered report](#ordered-report) · [Search](#search) · [Grouping](#grouping) · [Summary](#summary) |
| [Queues and routing](#queues-and-routing) | [Send recovery](#send-recovery) · [Connected stages](#connected-stages) · [Type-level queue](#stream-queue) · [Borrowed promotions](#borrowed-promotions) · [Ordered matching](#ordered-match) · [Stream routing](#stream-routing) · [Partitions](#stream-partition) |
| [Execution and ownership](#execution-and-ownership) | [Runtime choice](#runtime-choice) · [Placement](#execution-placement) · [Policy](#execution-policy) · [Blocking work](#blocking-work) · [Task ownership](#owned-task) · [Job group](#job-group) |
| [Capacity and worker pools](#capacity-and-worker-pools) | [Capacity](#destination-capacity) · [Load](#destination-load) · [Stage counts](#stream-observation) · [Worker pool](#worker-pool) · [Stream load balancing](#stream-balance) |
| [Dependency graphs](#dependency-graphs) | [Stream stage](#graph-stage) · [Topology](#graph-topology) · [Indexed nodes](#graph-generics) · [Typed inputs](#graph-signatures) · [Branches](#graph-branches) · [Package](#graph-boundary) |
| [Service coordination](#service-coordination) | [Durable queue](#durable-queue) · [Proxy requests](#proxy-requests) · [Remote retry](#remote-retry) · [Remote workers](#remote-workers) · [Partition handoff](#partition-handoff) |
| [Diagnostics and performance](#diagnostics-and-performance) | [Diagnostics](#diagnostics) · [Performance](#performance) |
| [Other proposals](#other-proposals) | [Named results](#named-results) · [Conversion](#conversion) · [Image approval](#build-approval) · [Build requests](#build-requests) · [Run history and recovery](#workflow-recovery) |

## Handlers and results

### Pipeline {.traceability}

[Pass one handler’s result to the next](REQUIREMENTS.md#need-pipeline) · [Caller workflow](TESTING.md#case-pipeline "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Feed typed results into the next handler](REQUIREMENTS.md#req-feed-typed-results-into-the-next-handler) | [Pipe handoff] | [Join] · [v0.2.0] | [Report doctest] | Documented |
| [Keep individual results available](REQUIREMENTS.md#req-keep-individual-results-available) | [Pipe handoff] | [Join] | [Report doctest] | Documented |
| [Stop a pipeline on a stage error](REQUIREMENTS.md#req-stop-a-pipeline-on-a-stage-error) | [Pipe handoff] | [Validate] | [Rejected input] | Documented |

### Routing {.traceability}

[Choose a handler or reject an item](REQUIREMENTS.md#need-routing) · [Caller workflow](TESTING.md#case-routing "Validates") · [Log collector](../crates/tests/cgp-concurrency-tests/examples/log_collector.rs "Validates") · [Workflow runs] · [v0.9.0](../CHANGELOG.md#combinators "Addresses")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Route an item to one handler](REQUIREMENTS.md#req-route-an-item-to-one-handler) | [Branch selection] | [Branch] · [v0.9.0] | [Branch tests] | Documented |
| [Keep the original match](REQUIREMENTS.md#req-keep-the-original-match) | [Branch selection] | [Keep] | [Predicate tests] | Documented |
| [Propagate a routing error](REQUIREMENTS.md#req-propagate-a-routing-error) | [Branch selection] | [Branch] | [Branch tests] | Documented |
| [Abandon a pending decision](REQUIREMENTS.md#req-abandon-a-pending-decision) | [Branch selection] | [Branch] | [Branch tests] | Documented |
| [Pass an accepted item unchanged](REQUIREMENTS.md#req-pass-an-accepted-item-unchanged) | [Validation] | [Validate] | [Validation tests] | Documented |
| [Return a validation error](REQUIREMENTS.md#req-return-a-validation-error) | [Validation] | [Validate] · [v0.9.0] | [Validation tests], [Rejected input] | Documented |
| [Distinguish a failed check from rejection](REQUIREMENTS.md#req-distinguish-a-failed-check-from-rejection) | [Validation] | [Validate] | [Validation tests] | Documented |

### Open stream {.traceability}

[Process records as they arrive on an open stream](REQUIREMENTS.md#need-open-stream) · [Caller workflow](TESTING.md#case-open-stream "Validates") · [v0.10.0](../CHANGELOG.md#stream-native-combinators-and-pipelines "Addresses")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Accept a native stream](REQUIREMENTS.md#req-accept-a-native-stream) | [Stage setup] | [Stream adapters] · [v0.10.0] | [Source forms], [Stream acceptance](TESTING.md#stream-verification "Verifies") | Documented |
| [Choose how to read a dual source](REQUIREMENTS.md#req-choose-how-to-read-a-dual-source) | [Stream inputs] | [Stream adapters], [Dual input] | [Dual source] | Documented |
| [Connect a custom stage](REQUIREMENTS.md#req-connect-a-custom-stage) | [Stream inputs] | [Stream adapters] | [First poll] | Documented |
| [Attach the source on first poll](REQUIREMENTS.md#req-attach-the-source-on-first-poll) | [Stage setup] | [Stream adapters] · [v0.10.0] | [First poll], [Composition and borrowing](TESTING.md#composition-and-borrowing "Verifies") | Documented |
| [Release an unread pipeline](REQUIREMENTS.md#req-release-an-unread-pipeline) | [Stream inputs] | [Stream adapters] | [First poll] | Documented |
| [Keep a borrowed source with the caller](REQUIREMENTS.md#req-keep-a-borrowed-source-with-the-caller) | [Map admission] | [Live dispatcher] | [Worker source] | Documented |
| [Read and compose a live output stream](REQUIREMENTS.md#req-read-and-compose-a-live-output-stream) | [Stream composition] | [Stream adapters] · [v0.10.0] | [Compose streams] | Documented |
| [Wake a waiting stream reader](REQUIREMENTS.md#req-wake-a-waiting-stream-reader) | [Stream inputs] | [Stream adapters] | [First poll] | Documented |
| [Avoid extra storage when adapting a source](REQUIREMENTS.md#req-avoid-extra-storage-when-adapting-a-source) | [Stage setup] | [Stream adapters] · [v0.10.0] | [Storage checks], [Construction] | Documented |
| [Avoid duplicate array storage](REQUIREMENTS.md#req-avoid-duplicate-array-storage) | [Stream inputs] | [Stream adapters] | [Storage checks] | Documented |

### Parallel checks {.traceability}

[Run independent checks together](REQUIREMENTS.md#need-parallel-checks) · [Parallel streams](ROADMAP.md#parallel-streams) · [Open feed](TESTING.md#parallel-stream-checks "Validates") · [Caller workflow](TESTING.md#case-parallel-checks "Validates") · [v0.2.0](../CHANGELOG.md#join-handlers-inline "Addresses")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Overlap independent branches](REQUIREMENTS.md#req-overlap-independent-branches) | [Branch execution] | [Join] | [Join ordering], [Worker branches] | Documented |
| [Join results in branch order](REQUIREMENTS.md#req-join-results-in-branch-order) | [Branch execution] | [Join], [Handler group] · [v0.7.0], [v0.2.0] | [Join ordering], [Worker branches] | Documented |
| [Check branch inputs](REQUIREMENTS.md#req-check-branch-inputs) | [Branch execution] | [Join] | [Join checks] | Documented |
| [Complete an empty join](REQUIREMENTS.md#req-complete-an-empty-join) | [Branch execution] | [Join] | [Join checks] | Documented |
| [Release a dropped join](REQUIREMENTS.md#req-release-a-dropped-join) | [Branch execution] | [Join] | [Join ordering] | Documented |
| [Report the first listed branch error](REQUIREMENTS.md#req-report-the-first-listed-branch-error) | [Pipe handoff] | [Parallel group] · [v0.7.0] | [Branch errors], [Parallel cases] | Documented |
| [Run parallel checks on a feed](REQUIREMENTS.md#req-parallel-feed) | [Parallel streams] | [Parallel stream stage], [Parallel group] | [Parallel stream checks] | Documented |
| [Read one request per group](REQUIREMENTS.md#req-parallel-demand) | [Parallel streams] | [Parallel stream stage] | [Parallel stream checks] | Documented |
| [Compose parallel stream stages](REQUIREMENTS.md#req-parallel-pipe) | [Parallel streams], [Lifecycle contract] | [Parallel stream stage], [Graph intake] | [Parallel stream checks], [Parallel cases] | Documented |
| [Drain a parallel stage in a graph pipe](REQUIREMENTS.md#req-parallel-drain) | [Parallel streams], [Lifecycle contract] | [Parallel stream stage], [Stream lifecycle], [Map dispatch], [Stream cancellation], [Stream admission], [Forwarding stage], [Live dispatcher], [Graph intake] | [Parallel stream checks] | Documented |
| [Limit copies when starting branches](REQUIREMENTS.md#req-limit-copies-when-starting-branches) | [Pipe handoff] | [Parallel group] · [v0.7.0] | [Parallel cases] | Documented |
| [Bound application copies](REQUIREMENTS.md#req-bound-application-copies) | [Map admission] | [Context binding], [Owned map][Live dispatcher], [Queue provider] | [Borrowed and moved applications][Application clones], [Queue owner checks], [Worker source], [Non-cloneable application][Map checks] | Documented |
| [Bound the size of an inline join](REQUIREMENTS.md#req-bound-the-size-of-an-inline-join) | [Branch execution] | [Join] · [v0.4.0] | [Join checks] | Documented |

[Parallel streams]: DESIGN.md#parallel-stream-design "Realizes"
[Lifecycle contract]: DESIGN.md#stream-lifecycle-contract "Realizes"
[Parallel stream checks]: TESTING.md#parallel-stream-checks "Verifies"
[Parallel stream stage]: ../crates/main/cgp-concurrency/src/stream/parallel.rs "Implements"

### Live results {.traceability}

[Read results as they become ready](REQUIREMENTS.md#need-live-results) · [Caller workflow](TESTING.md#case-live-results "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Handle each accepted item once](REQUIREMENTS.md#req-handle-each-accepted-item-once) | [Map admission] | [Live dispatcher] | [Live map cases] | Documented |
| [Deliver ready map results](REQUIREMENTS.md#req-deliver-ready-map-results) | [Map admission] | [Live dispatcher] · [v0.10.0] | [Live map cases], [Worker source] | Documented |
| [Continue after an item error](REQUIREMENTS.md#req-continue-after-an-item-error) | [Map admission] | [Live dispatcher] | [Live map cases], [Worker source], [Queue handler failure] | Documented |
| [Wait for demand](REQUIREMENTS.md#req-wait-for-demand) | [Stream inputs], [Capacity rules] | [Live dispatcher] | [Live map cases], [Stage demand][Map checks] | Documented |
| [Fix the stream limit at setup](REQUIREMENTS.md#req-fix-the-stream-limit-at-setup) | [Stream inputs] | [Live dispatcher] | [Live map cases], [Owned map setup][Compose streams] | Documented |
| [Bound outstanding map items](REQUIREMENTS.md#req-stream-limit) | [Capacity rules], [Map admission], [Shared processing] | [Live dispatcher] · [v0.10.0] | [Live map cases], [Admission checks], [Capacity checks] | Documented |
| [Deliver ready matches and errors](REQUIREMENTS.md#req-deliver-ready-matches-and-errors) | [Map admission] | [Live dispatcher] · [v0.10.0] | [Selection cases] | Documented |
| [Select or transform matches](REQUIREMENTS.md#req-select-or-transform-matches) | [Publishing], [Typed queue] | [Live dispatcher] | [Selection cases], [Queue selection] | Documented |
| [Free capacity on a skip](REQUIREMENTS.md#req-free-capacity-on-a-skip) | [Map admission] | [Live dispatcher] | [Selection cases] | Documented |
| [Resume an interrupted stream read](REQUIREMENTS.md#req-stream-resume) | [Map admission] | [Live dispatcher] · [v0.10.0] | [Map ownership] | Documented |
| [Drain a mapped stream](REQUIREMENTS.md#req-stream-drain) | [Map admission] | [Live dispatcher] | [Live map cases] | Documented |
| [Keep pending work after a preview](REQUIREMENTS.md#req-keep-pending-work-after-a-preview) | [Map admission] | [Live dispatcher] | [Map ownership] | Documented |
| [Stop a mapped stream](REQUIREMENTS.md#req-stop-a-mapped-stream) | [Map admission] | [Live dispatcher] · [v0.10.0] | [Map ownership] | Documented |
| [Yield during long runs of skips](REQUIREMENTS.md#req-yield-during-long-runs-of-skips) | [Map admission] | [Live dispatcher], [Polling budget][Stream adapters] · [v0.10.0] | [Selection cases] | Documented |

### Ordered report {.traceability}

[Get a report in input order](REQUIREMENTS.md#need-ordered-report) · [Caller workflow](TESTING.md#case-ordered-report "Validates") · [v0.9.0](../CHANGELOG.md#combinators "Addresses"), [v0.4.0](../CHANGELOG.md#handler-operations "Addresses")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Collect results in input order](REQUIREMENTS.md#req-collect-results-in-input-order) | [Batch execution] | [Batch collector], [Fold][Accumulator] · [v0.10.0], [v0.9.0], [v0.4.0] | [Collection cases], [Spawned batches], [Report comparison](TESTING.md#choose-the-records-before-comparing-reports "Verifies") | Documented |
| [Refill an ordered batch on completion](REQUIREMENTS.md#req-refill-an-ordered-batch-on-completion) | [Batch execution], [Shared processing] | [Batch collector], [Fold][Accumulator], [Live dispatcher] | [Admission checks], [Capacity checks], [Collection cases], [Spawned batches] | Documented |
| [Preserve ordered selections](REQUIREMENTS.md#req-preserve-ordered-selections) | [Batch execution] | [Batch selection] | [Spawned batches], [Filter cases] | Documented |
| [Stop reading at end of input](REQUIREMENTS.md#req-stop-reading-at-end-of-input) | [Batch execution] | [Batch collector] | [Batch unit tests] | Documented |
| [Complete an empty report](REQUIREMENTS.md#req-complete-an-empty-report) | [Batch execution] | [Batch collector] | [Batch unit tests] | Documented |
| [Bound each nested map independently](REQUIREMENTS.md#req-bound-each-nested-map-independently) | [Limit scope] | [Batch collector] · [v0.9.0], [v0.7.0] | [Admission checks], [Nested limits], [Spawned batches] | Documented |
| [Stop an ordered batch](REQUIREMENTS.md#req-stop-an-ordered-batch) | [Batch execution] | [Batch collector] · [v0.4.0] | [Collection cases], [Spawned batches] | Documented |
| [Interrupt an ordered report](REQUIREMENTS.md#req-interrupt-an-ordered-report) | [Map admission] | [Batch collector] | [Admission checks], [Collection cases] | Documented |

### Search {.traceability}

[Stop reading once the answer is known](REQUIREMENTS.md#need-search) · [Caller workflow](TESTING.md#case-search "Validates") · [v0.9.0](../CHANGELOG.md#combinators "Addresses")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Stop at the decisive item](REQUIREMENTS.md#req-stop-at-the-decisive-item) | [Sequential operations] | [Search] · [v0.10.0], [v0.9.0] | [Search cases], [Composed search] | Documented |
| [Stop a search on error](REQUIREMENTS.md#req-stop-a-search-on-error) | [Sequential operations] | [Search] | [Search cases], [Composed search] | Documented |
| [Interrupt a pending search](REQUIREMENTS.md#req-interrupt-a-pending-search) | [Sequential operations] | [Search] | [Search cases], [Composed search] | Documented |
| [Interrupt a ready search](REQUIREMENTS.md#req-interrupt-a-ready-search) | [Map admission] | [Search] | [Admission checks], [Search cases] | Documented |
| [Search empty input](REQUIREMENTS.md#req-search-empty-input) | [Sequential operations] | [Search] · [v0.9.0] | [Search cases] | Documented |
| [Finish a search with no early decision](REQUIREMENTS.md#req-finish-a-search-with-no-early-decision) | [Sequential operations] | [Search] | [Search cases], [Composed search] | Documented |

### Grouping {.traceability}

[Pair, expand or group items and trace failures](REQUIREMENTS.md#need-grouping) · [Caller workflow](TESTING.md#case-grouping "Validates") · [File grouping](../crates/tests/cgp-concurrency-tests/examples/log_collector.rs "Validates") · [Workflow runs] · [v0.9.0](../CHANGELOG.md#combinators "Addresses")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Pair equal-length inputs](REQUIREMENTS.md#req-pair-equal-length-inputs) | [Sequential operations] | [Zip] · [v0.9.0] | [Zip checks] | Documented |
| [Reject unequal input lengths](REQUIREMENTS.md#req-reject-unequal-input-lengths) | [Sequential operations] | [Zip] | [Zip checks] | Documented |
| [Expand log files into lines](REQUIREMENTS.md#req-expand-log-files-into-lines) | [Sequential operations] | [Flat map] · [v0.9.0] | [File expansion] | Documented |
| [Keep expanded results in file order](REQUIREMENTS.md#req-keep-expanded-results-in-file-order) | [Sequential operations] | [Flat map] | [File expansion] | Documented |
| [Preserve original positions when grouping items](REQUIREMENTS.md#req-preserve-original-positions-when-grouping-items) | [Sequential operations] | [Partition] · [v0.9.0] | [Group positions] | Documented |
| [Trace notification failures](REQUIREMENTS.md#req-trace-notification-failures) | [Sequential operations] | [For each] | [Failure positions] | Documented |

### Summary {.traceability}

[Summarize a stream](REQUIREMENTS.md#need-summary) · [Caller workflow](TESTING.md#case-summary "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Fold or reduce an empty stream](REQUIREMENTS.md#req-fold-or-reduce-an-empty-stream) | [Sequential operations] | [Accumulator] · [v0.9.0] | [Fold cases] | Documented |
| [Start a summary from the first item](REQUIREMENTS.md#req-start-a-summary-from-the-first-item) | [Sequential operations] | [Accumulator] | [Fold cases] | Documented |
| [Read one item per fold step](REQUIREMENTS.md#req-read-one-item-per-fold-step) | [Sequential operations] | [Accumulator] · [v0.10.0] | [Fold cases], [Facade folds] | Documented |
| [Handle errors supplied as data](REQUIREMENTS.md#req-handle-errors-supplied-as-data) | [Sequential operations] | [Accumulator] | [Fold cases], [Facade folds] | Documented |
| [Stop on a summary step error](REQUIREMENTS.md#req-stop-on-a-summary-step-error) | [Sequential operations] | [Accumulator] | [Fold cases], [Facade folds] | Documented |
| [Release a pending summary](REQUIREMENTS.md#req-release-a-pending-summary) | [Sequential operations] | [Accumulator] | [Fold cases], [Facade folds] | Documented |
| [Yield during long folds](REQUIREMENTS.md#req-yield-during-long-folds) | [Map admission] | [Accumulator], [Polling budget][Stream adapters] · [v0.10.0] | [Admission checks], [Yielding] | Documented |
| [Bound array storage for a fold](REQUIREMENTS.md#req-bound-array-storage-for-a-fold) | [Stream inputs] | [Accumulator] | [Array comparison][Fold cases], [Storage checks] | Documented |

## Queues and routing

### Send recovery {.traceability}

[Recover an item when its receiver closes](REQUIREMENTS.md#need-send-recovery) · [Caller workflow](TESTING.md#case-send-recovery "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Recover an unsent item](REQUIREMENTS.md#req-recover-an-unsent-item) | [Batch handoff] | [Publishing fixture] · [v0.9.0] | [Send ownership] | Documented |
| [Release undelivered items](REQUIREMENTS.md#req-release-undelivered-items) | [Batch handoff] | [Publishing fixture] · [v0.9.0] | [Send ownership] | Documented |
| [Release an unfinished batch](REQUIREMENTS.md#req-release-an-unfinished-batch) | [Batch drop] | [Publishing fixture] | [Send ownership] | Documented |

### Connected stages {.traceability}

[Finish or stop connected stages together](REQUIREMENTS.md#need-connected-stages) · [Caller workflow](TESTING.md#case-connected-stages "Validates") · [Inline example](../crates/main/cgp-concurrency/examples/connect_inline.rs "Validates") · [v0.12.0](../CHANGELOG.md#connect-two-stages-with-a-bounded-queue "Addresses")

The [two-feed workflow](TESTING.md#two-live-feeds "Validates") runs inline.
[Owned feeds](TESTING.md#owned-stage-progress "Validates") also progress while
the reader pauses on [local and worker executors](TESTING.md#owned-connections "Validates"). All five modes
cover [consumer exit](TESTING.md#consumer-exit "Validates"), [producer failure](TESTING.md#failure-on-a-live-feed "Validates")
and [cancellation with unread output](TESTING.md#connected-stages "Validates").

[Shared bounded processing][Shared processing]
connects [live maps](#live-results), [ordered reports](#ordered-report)
and forwarding. [Capacity checks] cover refill, caller types and allocation costs.

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Finish a bounded connection](REQUIREMENTS.md#req-finish-a-bounded-connection) | [Drain] | [Inline], [Owned stages], [Live dispatcher] · [v0.12.0] | [Two feeds], [Both stages released at EOF][Inline checks], [Delivery after input closure][Owned checks], [Delivery order][Map checks], [Nested queue shutdown] | Documented |
| [Stop waiting for unread output](REQUIREMENTS.md#req-stop-waiting-for-unread-output) | [Wait ownership][Drain], [Connection delivery], [Cancellation] | [Inline], [Owned stages], [Output delivery], [Fold][Accumulator] · [v0.12.0] | [Repeated waits][Inline checks], [Producer progress while unread][Producer checks], [Output receipt][Owned handoff], [Unread map result][Map checks], [Cancel without reading][Waits] | Documented |
| [Drain feeds independently](REQUIREMENTS.md#req-drain-feeds-independently) | [Feed order][Drain] | [Inline], [Owned stages] · [v0.12.0] | [Two feeds], [Owned feeds][Owned checks] | Documented |
| [Select connection execution](REQUIREMENTS.md#req-select-connection-execution) | [Execution policy], [Generic callers](DESIGN.md#shutdown-of-a-bounded-connection "Realizes"), [Connection progress] | [Connection binding], [Owned stages], [Queue provider] · [v0.12.0] | [Queue executors], [Context and transfer checks](TESTING.md#connection-execution "Verifies"), [Borrowed factories][Consumer checks] | Documented |
| [Advance owned stages while reading pauses](REQUIREMENTS.md#req-advance-owned-stages-while-reading-pauses) | [Connection progress] | [Owned stages] · [v0.12.0] | [Idle reader], [Owned checks] | Documented |
| [Wake the peer after a stage fails](REQUIREMENTS.md#req-wake-the-peer-after-a-stage-fails) | [Peer shutdown] | [Inline], [Owned stages] · [v0.12.0] | [Blocked send and idle source][Consumer checks], [Blocked receive and handler][Producer checks], [Nested queue shutdown] | Documented |
| [Release pending work after producer failure](REQUIREMENTS.md#req-release-pending-work-after-producer-failure) | [Peer shutdown], [Connection delivery] | [Inline], [Owned stages], [Output delivery] · [v0.12.0] | [Skipped input, handler results and archived records][Producer checks], [Unread output][Owned handoff], [Discard without acknowledgement](../crates/main/cgp-concurrency/src/stream/connection/owned/delivery.rs "Verifies") | Documented |
| [Report early consumer exit](REQUIREMENTS.md#req-report-early-consumer-exit) | [Drain], [Peer shutdown] | [Inline], [Owned stages] · [v0.12.0] | [Inline checks], [Open source][Owned checks], [Closed queue][Owned handoff], [Queue closure before final output][Consumer checks] | Documented |
| [Recover from an abandoned connection](REQUIREMENTS.md#req-recover-from-an-abandoned-connection) | [Input drop][Drain], [Peer shutdown], [Connection delivery] | [Inline], [Owned stages], [Call preparation][Live dispatcher] · [v0.12.0] | [Immediate release and rejected sends][Consumer checks], [Infallible recovery](../crates/main/cgp-concurrency/src/stream/connection.rs "Verifies") | Documented |
| [Resume interrupted forwarding](REQUIREMENTS.md#req-resume-interrupted-forwarding) | [Connection delivery], [Peer shutdown] | [Forwarding][Inline], [Call preparation][Live dispatcher] · [v0.12.0] | [Reuse the sender][Consumer checks] | Documented |
| [Bound the queue between stages](REQUIREMENTS.md#req-bound-the-queue-between-stages) | [Admission], [Capacity rules], [Shared processing] | [Inline], [Owned stages], [Call preparation][Live dispatcher] · [v0.12.0] | [Queue occupancy], [Queue capacity checks], [Capacity checks], [Inline checks], [Owned checks] | Documented |
| [Yield during continuous forwarding](REQUIREMENTS.md#req-yield-during-continuous-forwarding) | [Cooperative polling][Shared processing] | [Forwarding][Inline], [Call preparation][Live dispatcher], [Polling budget][Stream adapters] · [v0.12.0] | [Wake and borrowed tail][Inline checks], [Custom stage](TESTING.md#inline-connection "Verifies") | Documented |
| [Bound adjacent stages independently](REQUIREMENTS.md#req-bound-adjacent-stages-independently) | [Capacity rules], [Bounded composition], [Admission] | [Live dispatcher], [Output delivery] · [v0.12.0] | [One refill and two connected maps][Map checks], [Receipt before refill][Owned handoff], [Different map limits][Compose streams], [Typed map limits], [Skipped items][Selection cases] | Documented |
| [Pause a producer with a result waiting](REQUIREMENTS.md#req-pause-a-producer-with-a-result-waiting) | [Admission], [Delivery][Connection delivery] | [Live dispatcher], [Forwarding][Inline] · [v0.12.0] | [Upstream map][Map checks] | Documented |
| [Resume a connection read](REQUIREMENTS.md#req-resume-a-connection-read) | [Read ownership][Drain] | [Inline], [Owned stages] · [v0.12.0] | [Inline checks], [Owned checks], [Interrupted reads](TESTING.md#queue-capacity-and-reads "Verifies") | Documented |
| [Resume a connection shutdown wait](REQUIREMENTS.md#req-resume-a-connection-shutdown-wait) | [Wait ownership][Drain], [Cancellation] | [Inline], [Owned stages] · [v0.12.0] | [One success](TESTING.md#inline-shutdown "Verifies"), [Owned checks], [Consumer exit][Consumer checks], [Producer failure][Producer checks], [Cancellation][Waits], [Nested queue shutdown] | Documented |
| [Stop a blocked connection](REQUIREMENTS.md#req-stop-a-blocked-connection) | [Cancellation] | [Inline], [Owned stages] · [v0.12.0] | [Full and empty queues][Cleanup], [Waits], [Queue intake cancellation], [Direct map cancellation], [Nested queue shutdown] | Documented |
| [Account for items after cancellation](REQUIREMENTS.md#req-account-for-items-after-cancellation) | [Cancellation], [Shared intake stop][Peer shutdown], [Capacity rules] | [Inline], [Owned stages], [Output delivery] · [v0.12.0] | [Items, slots and filter reads][Cleanup], [Delivered and archived records][Waits], [Queue intake cancellation], [Direct map cancellation], [Nested queue shutdown] | Documented |
| [Release a dropped connection](REQUIREMENTS.md#req-release-a-dropped-connection) | [Owner drop][Cancellation], [Queue ownership][Peer shutdown] | [Inline], [Owned stages] · [v0.12.0] | [Queue capacity checks], [Queue intake cancellation], [Direct map cancellation], [Inline checks], [Both tasks released][Owned checks], [Nested map cleanup][Map checks], [Builder and closure listener][Consumer checks], [Uncollected error][Cleanup], [Nested queue shutdown] | Documented |
| [Report the first terminal cause](REQUIREMENTS.md#req-report-the-first-terminal-cause) | [First cause][Peer shutdown], [Cancellation] | [Inline], [Owned stages] · [v0.12.0] | [Consumer exit before cleanup failure][Consumer checks], [Producer error][Producer checks], [Competing causes and collection before close][Races], [Waits], [Nested queue shutdown] | Documented |
| [Continue past a connected item error](REQUIREMENTS.md#req-continue-past-a-connected-item-error) | [Admission], [Capacity rules] | [Live dispatcher], [Output delivery] · [v0.12.0] | [Error then success][Map checks], [Log reader][Queue example], [Queue composition], [Queue handler failure] | Documented |

### Type-level stream queue {#stream-queue .traceability}

[Define a bounded stream pipeline once](REQUIREMENTS.md#need-stream-queue) · [Caller workflow](TESTING.md#case-stream-queue "Validates") · [Log reader](TESTING.md#stream-queue "Validates") · [v0.12.0](../CHANGELOG.md#declare-a-reusable-pipeline "Addresses")

The provider uses the [connected stages](#connected-stages) rules for
capacity, delivery, item errors and shutdown.

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Declare queued stages at the type level](REQUIREMENTS.md#req-declare-queued-stages) | [Typed queue], [Execution policy] | [Queue provider], [Live dispatcher] · [v0.12.0][Queue release] | [Queue example], [Queue executors], [Queue selection], [Queue source failure], [Queue handler failure] | Documented |
| [Configure a stream queue](REQUIREMENTS.md#req-configure-a-stream-queue) | [Capacity lookup](DESIGN.md#configure-queue-capacity "Realizes"), [Capacity rules] | [Queue provider] · [v0.12.0][Queue release] | [Queue capacity checks], [Typed map limits] | Documented |
| [Start a queue with a connection owner](REQUIREMENTS.md#req-start-a-stream-queue) | [Owner lifetime](DESIGN.md#keep-the-connection-owner "Realizes"), [Drain], [Cancellation] | [Queue provider], [Connection binding] · [v0.12.0][Queue release] | [Queue example], [Queue owner checks], [Queue intake cancellation], [Queue source failure], [Nested queue shutdown], [Queue handler failure] | Documented |
| [Compose a queue in a stream pipeline](REQUIREMENTS.md#req-compose-a-stream-queue) | [Queue in a pipe](DESIGN.md#compose-a-queue-in-a-pipe "Realizes"), [Stream composition], [Lifecycle contract] | [Queue provider], [Stream adapters] · [v0.12.0][Queue release] | [Queue composition], [Two queues], [Compose streams], [Nested queue shutdown], [Parallel stream checks] | Documented |

### Borrowed promotions {.traceability}

[Reuse a check without giving up the input](REQUIREMENTS.md#need-borrowed-promotions) · [Gateway workflow](TESTING.md#promotion-workflow "Validates") · [v0.13.0](../CHANGELOG.md#reuse-borrowed-checks-and-defaults "Addresses")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Make a borrowed check fallible](REQUIREMENTS.md#req-promote-computer-ref) | [Borrowed promotions] | [Borrowed adapters] · [v0.13.0][Promotion release] | [Promotion checks] | Documented |
| [Await a synchronous check](REQUIREMENTS.md#req-await-computer-ref) | [Borrowed promotions] | [Borrowed adapters] · [v0.13.0][Promotion release] | [Promotion checks] | Documented |
| [Await a fallible check](REQUIREMENTS.md#req-await-try-computer-ref) | [Borrowed promotions] | [Borrowed adapters] · [v0.13.0][Promotion release] | [Promotion checks] | Documented |
| [Make an async check fallible](REQUIREMENTS.md#req-promote-async-computer-ref) | [Borrowed promotions] | [Borrowed adapters] · [v0.13.0][Promotion release] | [Promotion checks] | Documented |
| [Propagate a synchronous result](REQUIREMENTS.md#req-propagate-sync-result) | [Borrowed promotions] | [Borrowed adapters] · [v0.13.0][Promotion release] | [Borrowed result checks] | Documented |
| [Inspect a synchronous error](REQUIREMENTS.md#req-capture-sync-result) | [Borrowed promotions] | [Borrowed adapters] · [v0.13.0][Promotion release] | [Borrowed result checks] | Documented |
| [Propagate an asynchronous result](REQUIREMENTS.md#req-propagate-async-result) | [Borrowed promotions] | [Borrowed adapters] · [v0.13.0][Promotion release] | [Borrowed result checks] | Documented |
| [Inspect an asynchronous error](REQUIREMENTS.md#req-capture-async-result) | [Borrowed promotions] | [Borrowed adapters] · [v0.13.0][Promotion release] | [Borrowed result checks] | Documented |
| [Supply a default independent of the item](REQUIREMENTS.md#req-promote-producer-ref) | [Borrowed promotions] | [Borrowed adapters] · [v0.13.0][Promotion release] | [Borrowed producer checks] | Documented |
| [Preserve the borrowed call](REQUIREMENTS.md#req-promotion-call) | [Borrowed promotions] | [Borrowed adapters] · [v0.13.0][Promotion release] | [Promotion checks] | Documented |
| [Release a suspended borrow](REQUIREMENTS.md#req-promotion-drop) | [Borrowed promotions] | [Borrowed adapters] · [v0.13.0][Promotion release] | [Promotion checks], [Borrowed result checks] | Documented |
| [Use promotions on the caller](REQUIREMENTS.md#req-promotion-local) | [Borrowed execution] | [Borrowed adapters] · [v0.13.0][Promotion release] | [Borrowed execution checks] | Documented |
| [Promote without allocating](REQUIREMENTS.md#req-promotion-allocation) | [Borrowed execution] | [Borrowed adapters] · [v0.13.0][Promotion release] | [Borrowed execution checks] | Documented |
| [Promote local inputs](REQUIREMENTS.md#req-promotion-bounds) | [Borrowed execution] | [Borrowed adapters] · [v0.13.0][Promotion release] | [Borrowed execution checks] | Documented |
| [Use an infallible context](REQUIREMENTS.md#req-promotion-infallible) | [Borrowed promotions] | [Borrowed adapters] · [v0.13.0][Promotion release] | [Promotion compatibility] | Documented |
| [Keep existing provider choices](REQUIREMENTS.md#req-promotion-interop) | [Borrowed promotions] | [Borrowed adapters] · [v0.13.0][Promotion release] | [Promotion compatibility] | Documented |

### Ordered matching {#ordered-match .traceability}

[Choose the first matching handler](REQUIREMENTS.md#need-ordered-match) · [Gateway decisions](TESTING.md#match-checks "Validates") · [Reuse a boolean policy](TESTING.md#match-consumers "Validates") · [v0.13.0](../CHANGELOG.md#choose-the-first-matching-handler "Addresses")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [End the policy with one wildcard](REQUIREMENTS.md#req-match-wildcard) | [Ordered match] | [Match cases] · [v0.13.0][Ordered match release] | [Match types], [Match lifecycle] | Documented |
| [Declare a match in HyperShell](REQUIREMENTS.md#req-match-hypershell) | [Ordered match] | [Match cases] · [v0.13.0][Ordered match release] | [Match types] | Documented |
| [Compose different predicate forms](REQUIREMENTS.md#req-match-predicates) | [Ordered match], [Borrowed promotions] | [Borrowed adapters], [Match cases] · [v0.13.0][Ordered match release] | [Match types] | Documented |
| [Choose the result type](REQUIREMENTS.md#req-match-output) | [Ordered match] | [Match cases] · [v0.13.0][Ordered match release] | [Match types] | Documented |
| [Reuse a match as a predicate](REQUIREMENTS.md#req-match-consumers) | [Ordered match], [Branch selection] | [Match cases] · [v0.13.0][Ordered match release] | [Match consumers] | Documented |
| [Borrow throughout a match](REQUIREMENTS.md#req-match-borrow) | [Ordered match] | [Match cases] · [v0.13.0][Ordered match release] | [Match checks] | Documented |
| [Start on first poll](REQUIREMENTS.md#req-match-lazy) | [Ordered match] | [Match cases] · [v0.13.0][Ordered match release] | [Match lifecycle] | Documented |
| [Match rules in order](REQUIREMENTS.md#req-ordered-route-guards) | [Ordered match] | [Match cases] · [v0.13.0][Ordered match release] | [Match checks] | Documented |
| [Wait for the current guard](REQUIREMENTS.md#req-match-sequential) | [Ordered match] | [Match cases] · [v0.13.0][Ordered match release] | [Match lifecycle] | Documented |
| [Run the default once](REQUIREMENTS.md#req-match-default) | [Ordered match] | [Match cases] · [v0.13.0][Ordered match release] | [Match checks], [Match lifecycle] | Documented |
| [Stop on a matching error](REQUIREMENTS.md#req-match-error) | [Ordered match] | [Match cases] · [v0.13.0][Ordered match release] | [Match checks] | Documented |
| [Stop a pending match](REQUIREMENTS.md#req-match-drop) | [Ordered match] | [Match cases] · [v0.13.0][Ordered match release] | [Match lifecycle] | Documented |
| [Reuse a policy independently](REQUIREMENTS.md#req-match-reuse) | [Ordered match] | [Match cases] · [v0.13.0][Ordered match release] | [Match lifecycle] | Documented |
| [Match on the caller](REQUIREMENTS.md#req-match-local) | [Borrowed execution] | [Match cases] · [v0.13.0][Ordered match release] | [Borrowed execution checks] | Documented |
| [Avoid heap allocation during matching](REQUIREMENTS.md#req-match-allocation) | [Borrowed execution] | [Match cases] · [v0.13.0][Ordered match release] | [Borrowed execution checks] | Documented |
| [Match local inputs](REQUIREMENTS.md#req-match-bounds) | [Borrowed execution] | [Match cases] · [v0.13.0][Ordered match release] | [Borrowed execution checks] | Documented |
| [Preserve a transferable match](REQUIREMENTS.md#req-match-transfer) | [Borrowed execution] | [Match cases] · [v0.13.0][Ordered match release] | [Match transfer] | Documented |

### Stream routing {.traceability}

[Route an open feed to bounded outputs](REQUIREMENTS.md#need-stream-routing) · [File workflow](TESTING.md#typed-route-checks "Validates") · [Borrowed variants](TESTING.md#variant-checks "Validates") · [Bounded handoff](TESTING.md#route-handoff "Validates") · [Selection recovery](TESTING.md#extend-the-file-workflow "Validates") · [Final output closure](TESTING.md#named-closure "Validates") · [Cancel a route](TESTING.md#cancel-route-checks "Validates") · [Indexed shutdown](TESTING.md#router-shutdown "Validates") · [Pipeline workflow](TESTING.md#routed-pipes "Validates") · [Search an output](TESTING.md#route-search "Validates") · [v0.13.0](../CHANGELOG.md#route-a-live-feed-to-bounded-named-outputs "Addresses")

The file workflow resumes the open feed after a selection failure and drains
accepted files after closure. The log collector retries a rejected entry explicitly.
The event workflow routes by variant and finishes on final reader closure
with input still open. A blocked send can resume or return the refused item.
Cancelling a blocked send releases that item immediately. The file
workflow drains accepted files before collecting the outcome and
resumes at the next unread file. The [pipeline checks](TESTING.md#route-baseline "Verifies")
count each limit independently. Publishing and file recovery run inline
and with Tokio and Smol local and worker stages. A separately retained
queue reports its own outcome even after routing sees EOF.

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Declare a typed stream route](REQUIREMENTS.md#req-declare-stream-route) | [Typed route] | [Named route], [Revision publisher] · [v0.13.0][Named route release] | [Route checks], [Named handoff], [Routed pipes] | Documented |
| [Select a destination for one item](REQUIREMENTS.md#req-select-borrowed-route) | [Typed route], [Borrowed promotions] | [Named route] · [v0.13.0][Named route release] | [Route checks] | Documented |
| [Require a complete routing decision](REQUIREMENTS.md#req-exhaustive-route) | [Typed route] | [Named route] · [v0.13.0][Named route release] | [Route checks] | Documented |
| [Distinguish named destinations](REQUIREMENTS.md#req-route-identity) | [Typed route] | [Named route] · [v0.13.0][Named route release] | [Route checks] | Documented |
| [Route by variant name](REQUIREMENTS.md#req-route-by-variant-name) | [Typed route], [Variant routing] | [Route variants] · [v0.13.0][Named route release] | [Variant checks] | Documented |
| [Compose a terminal route](REQUIREMENTS.md#req-compose-stream-route) | [Stream reuse], [Route composition], [Typed queue] | [Named route], [Queue provider], [Revision publisher] · [v0.13.0][Publishing release] | [Route baseline], [Routed pipes] | Documented |
| [Configure bounded outputs](REQUIREMENTS.md#req-configure-route-capacity) | [Typed route], [Capacity rules] | [Named route], [Queue provider] · [v0.13.0][Named route release] | [Route baseline], [Route checks], [Named handoff], [Routed pipes] | Documented |
| [Deliver while the feed stays open](REQUIREMENTS.md#req-live-route) | [Route composition] | [Named route], [Route variants] · [v0.13.0][Named route release] | [Route checks], [Variant checks] | Documented |
| [Start routing on demand](REQUIREMENTS.md#req-route-lazy-start) | [Route composition], [Route outcome] | [Named route], [Queue provider] · [v0.13.0][Named route release] | [Route cancellation], [Named closure], [Route checks], [Routed pipes], [Intake boundary] | Documented |
| [Take a named receiver once](REQUIREMENTS.md#req-take-route-output) | [Typed route] | [Named route] · [v0.13.0][Named route release] | [Route checks] | Documented |
| [Resume after an output search](REQUIREMENTS.md#req-route-search) | [Route composition], [Typed route] | [Named route], [Keyed partition], [Search] · [v0.13.0][Publishing release] | [Route baseline], [Output search] | Documented |
| [Hold an untaken receiver](REQUIREMENTS.md#req-untaken-output) | [Typed route] | [Named route] · [v0.13.0][Named route release] | [Named handoff] | Documented |
| [Release abandoned receivers](REQUIREMENTS.md#req-abandon-output) | [Typed route], [Stream reuse], [Publishing] | [Named route] · [v0.13.0][Named route release] | [Named closure], [Route checks], [Receiver disposal] | Documented |
| [Give the router dedicated outputs](REQUIREMENTS.md#req-give-the-router-dedicated-outputs) | [Publishing], [Typed route] | [Named route] · [v0.13.0][Named route release] | [Route cancellation], [Named closure], [Route checks], [Named handoff], [Selection recovery] | Documented |
| [Deliver each item to its selected output](REQUIREMENTS.md#req-deliver-each-item-to-its-selected-output) | [Typed route], [Publishing] | [Named route], [Route variants], [Keyed partition], [Revision publisher] · [v0.13.0][Named route release] | [Route cancellation], [Named closure], [Route checks], [Variant checks], [Named handoff], [Selection recovery], [Routed pipes], [Partition checks] | Documented |
| [Report a routing check failure](REQUIREMENTS.md#req-report-a-routing-check-failure) | [Publishing], [Typed route], [Route composition] | [Named route], [Route variants] · [v0.13.0][Named route release] | [Named closure], [Route baseline], [Route checks], [Variant checks], [Selection recovery], [Router shutdown], [Routed pipes], [Suspended selection] | Documented |
| [Keep each output in arrival order](REQUIREMENTS.md#req-keep-each-output-in-arrival-order) | [Publishing], [Route composition] | [Named route], [Revision publisher], [Keyed partition] · [v0.13.0][Named route release] | [Named handoff], [Routed pipes], [Partition checks], [Router shutdown] | Documented |
| [Drain routed outputs after input closes](REQUIREMENTS.md#req-drain-routed-outputs-after-input-closes) | [Publishing] | [Named route] · [v0.13.0][Named route release] | [Named handoff] | Documented |
| [Pause intake at a full output](REQUIREMENTS.md#req-pause-intake-at-a-full-output) | [Capacity rules], [Route composition] | [Named route], [Keyed partition] · [v0.13.0][Named route release] | [Named handoff], [Routed pipes], [Router shutdown] | Documented |
| [Account for a router item at shutdown](REQUIREMENTS.md#req-account-for-a-router-item-at-shutdown) | [Publishing], [Route outcome] | [Named route] · [v0.13.0][Route cancellation release] | [Route cancellation], [Suspended selection] | Documented |
| [Report destination closure](REQUIREMENTS.md#req-report-destination-closure) | [Publishing], [Route outcome] | [Named route] · [v0.13.0][Named route release] | [Named closure], [Named handoff], [Suspended selection] | Documented |
| [Finish when all outputs close](REQUIREMENTS.md#req-idle-outputs-closed) | [Route outcome], [Stream reuse] | [Named route], [Keyed partition] · [v0.13.0][Final closure release] | [Route cancellation], [Named closure], [Output closure checks], [Intake boundary], [Suspended selection] | Documented |
| [Settle a read racing the last output closure](REQUIREMENTS.md#req-route-poll-close) | [Route outcome] | [Named route], [Keyed partition] · [v0.13.0][Final closure release] | [Named closure], [Intake boundary] | Documented |
| [Stop during a long filter scan](REQUIREMENTS.md#req-route-skip-yield) | [Route composition], [Shared processing] | [Named route] · [v0.13.0][Final closure release] | [Named closure], [Intake boundary], [Routed pipes] | Documented |
| [Release a panicking selection](REQUIREMENTS.md#req-route-unwind) | [Route outcome] | [Named route] · [v0.13.0][Named route release] | [Selection recovery] | Documented |
| [Resolve a send during shutdown](REQUIREMENTS.md#req-resolve-a-send-during-shutdown) | [Route outcome] | [Named route] · [v0.13.0][Route cancellation release] | [Route cancellation], [Named closure], [Output closure checks] | Documented |
| [Drain outputs after the router stops](REQUIREMENTS.md#req-drain-outputs-after-the-router-stops) | [Publishing] | [Named route] · [v0.13.0][Route cancellation release] | [Route cancellation], [Named closure], [Named handoff], [Selection recovery] | Documented |
| [Interrupt a routing wait](REQUIREMENTS.md#req-interrupt-route-wait) | [Route outcome] | [Named route] · [v0.13.0][Route cancellation release] | [Route cancellation], [Named closure], [Output closure checks], [Suspended selection] | Documented |
| [Collect the routing outcome](REQUIREMENTS.md#req-route-outcome) | [Route outcome], [Route composition] | [Named route], [Queue provider] · [v0.13.0][Route cancellation release] | [Route cancellation], [Named closure], [Named handoff], [Selection recovery], [Output closure checks], [Routed pipes] | Documented |
| [Resume a borrowed feed](REQUIREMENTS.md#req-resume-route) | [Route composition], [Stream reuse] | [Named route], [Queue provider] · [v0.13.0][Named route release] | [Route cancellation], [Named closure], [Route baseline], [Route checks], [Selection recovery], [Routed pipes] | Documented |

### Stream partitioning {#stream-partition .traceability}

[Keep related items on one partition](REQUIREMENTS.md#need-stream-partition) · [Article workflow](TESTING.md#partition-checks "Validates") · [Partition shutdown](TESTING.md#router-shutdown "Validates") · [Publishing workflow](TESTING.md#routed-pipes "Validates") · [v0.13.0](../CHANGELOG.md#partition-by-a-stable-key "Addresses")

The article workflow covers inline assignment, backpressure and shutdown.
The publisher lends a named receiver to a partition with all five upstream bindings.

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Declare a keyed partition](REQUIREMENTS.md#req-declare-partition) | [Typed partitions] | [Keyed partition], [Revision publisher] · [v0.13.0][Partition release] | [Partition checks], [Routed pipes] | Documented |
| [Reuse a partition ID](REQUIREMENTS.md#req-partition-id-marker) | [Typed partitions] | [Keyed partition] · [v0.13.0][Partition release] | [Group ID checks], [Partition checks] | Documented |
| [Partition without copying a key](REQUIREMENTS.md#req-partition-borrowed-key) | [Typed partitions] | [Keyed partition] · [v0.13.0][Partition release] | [Partition checks], [Shared assignment], [Assignment transfer] | Documented |
| [Configure a fixed partition set](REQUIREMENTS.md#req-partition-count) | [Typed partitions] | [Keyed partition] · [v0.13.0][Partition release] | [Partition checks], [Layout setup], [Shared assignment] | Documented |
| [Take partition readers by ID](REQUIREMENTS.md#req-partition-readers) | [Typed partitions], [Typed route] | [Keyed partition] · [v0.13.0][Partition release] | [Partition checks] | Documented |
| [Keep a key on one output](REQUIREMENTS.md#req-keep-a-key-on-one-output) | [Typed partitions] | [Keyed partition] · [v0.13.0][Partition release] | [Layout setup], [Partition checks], [Shared assignment] | Documented |
| [Map equivalent byte keys consistently](REQUIREMENTS.md#req-partition-bytes) | [Typed partitions] | [Keyed partition] · [v0.13.0][Partition release] | [Shared assignment], [Partition checks] | Documented |
| [Wait for the assigned partition](REQUIREMENTS.md#req-partition-full) | [Typed partitions], [Capacity rules] | [Keyed partition], [Revision publisher] · [v0.13.0][Partition release] | [Partition checks], [Router shutdown], [Routed pipes] | Documented |
| [Settle a stopped partitioned feed](REQUIREMENTS.md#req-partition-stop) | [Typed partitions], [Stream reuse], [Route outcome], [Typed route] | [Keyed partition], [Revision publisher] · [v0.13.0][Partition release] | [Partition checks], [Router shutdown], [Output closure checks], [Receiver disposal], [Routed pipes], [Suspended selection] | Documented |

## Execution and ownership

### Runtime choice {.traceability}

[Build with the runtimes the application uses](REQUIREMENTS.md#need-runtime-choice) · [Caller workflow](TESTING.md#case-runtime-choice "Validates") · [v0.1.0](../CHANGELOG.md#spawn-and-cancel-tasks "Addresses")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Support the declared Rust and runtime combinations](REQUIREMENTS.md#req-support-the-declared-rust-and-runtime-combinations) | [Package boundaries] | [Facade features] · [v0.9.0], [v0.1.0] | [Consumer builds], [Compiler matrix], [Local checks](TESTING.md#local-checks-and-ci "Verifies") | Documented |
| [Use handlers independently](REQUIREMENTS.md#req-use-handlers-independently) | [Workspace] | [Handler crate] | [Independent build] | Documented |
| [Preserve iterable imports](REQUIREMENTS.md#req-preserve-iterable-imports) | [Source compatibility] | [Prelude] · [v0.10.0], [v0.9.0] | [Migration cases] | Documented |
| [Allow a renamed dependency](REQUIREMENTS.md#req-allow-a-renamed-dependency) | [Workspace] | [Macro exports] · [v0.6.0] | [Consumer builds] | Documented |

### Execution placement {.traceability}

[Choose where work runs](REQUIREMENTS.md#need-execution-placement) · [Caller workflow](TESTING.md#case-execution-placement "Validates") · [v0.8.0](../CHANGELOG.md#graphs-on-workers "Addresses")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Poll borrowed work inline](REQUIREMENTS.md#req-poll-borrowed-work-inline) | [Execution policy] | [Executors] · [v0.8.0], [v0.4.0], [v0.2.0] | [Executor type checks], [Join ordering] | Documented |
| [Run owned work on a local executor](REQUIREMENTS.md#req-run-owned-work-on-a-local-executor) | [Execution policy] | [Executors] · [v0.8.0], [v0.1.0] | [Executor type checks], [Local tasks] | Documented |
| [Run independent work on worker threads](REQUIREMENTS.md#req-run-independent-work-on-worker-threads) | [Task ownership] | [Executors] · [v0.8.0], [v0.3.0], [v0.1.0] | [Executor type checks], [Worker overlap] | Documented |
| [Require transferable worker inputs](REQUIREMENTS.md#req-require-transferable-worker-inputs) | [Map admission] | [Worker handlers] | [Executor type checks] | Documented |
| [Allow exclusive access on workers](REQUIREMENTS.md#req-allow-exclusive-access-on-workers) | [Worker transfers] | [Owned predicate] | [Worker branches] | Documented |

### Execution policy {.traceability}

[Change how an application runs the same pipeline](REQUIREMENTS.md#need-execution-policy) · [Caller workflow](TESTING.md#case-execution-policy "Validates") · [v0.7.0](../CHANGELOG.md#composable-concurrency "Addresses"), [v0.5.0](../CHANGELOG.md#blocking-work-and-runtime-adapters "Addresses")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Replace a group provider](REQUIREMENTS.md#req-replace-a-group-or-graph-runner) | [Provider contracts] | [Parallel policy] · [v0.8.0], [v0.7.0] | [Policy selection] | Documented |
| [Reject an incompatible execution choice](REQUIREMENTS.md#req-reject-an-incompatible-execution-choice) | [Group selection] | [Parallel policy] | [Policy type checks], [Result type] | Documented |
| [Choose where to submit a group](REQUIREMENTS.md#req-choose-where-to-submit-a-group) | [Forking] | [Group admission] · [v0.7.0], [v0.4.0] | [Admission cases] | Documented |
| [Use an ordered group result in generic code](REQUIREMENTS.md#req-use-an-ordered-group-result-in-generic-code) | [Group selection] | [Fork] | [Generic outcomes] | Documented |
| [Choose how to stop a task](REQUIREMENTS.md#req-choose-how-to-stop-a-task) | [Task outcomes] | [Task control] · [v0.4.0] | [Native control] | Documented |
| [Dispatch a pipeline by its code tag](REQUIREMENTS.md#req-dispatch-a-pipeline-by-its-code-tag) | [Tag dispatch] | [Log command] · [v0.9.0] | [Command calls] | Documented |
| [Check the types selected by a tag](REQUIREMENTS.md#req-check-the-types-selected-by-a-tag) | [Tag dispatch] | [Log command] | [Command doctests], [Tagged calls](TESTING.md#tagged-calls-and-group-shutdown "Verifies") | Documented |
| [Keep a selection tag local](REQUIREMENTS.md#req-keep-a-selection-tag-local) | [Batch execution] | [Batch dispatcher] | [Worker branches] | Documented |

### Blocking work {.traceability}

[Run blocking work without tying up the executor](REQUIREMENTS.md#need-blocking-work) · [Caller workflow](TESTING.md#case-blocking-work "Validates") · [File service](../crates/tests/cgp-concurrency-tests/examples/file_service.rs "Validates") · [Workflow runs]

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Wait for borrowed async work](REQUIREMENTS.md#req-wait-for-borrowed-async-work) | [Blocking work] | [Blocking API] · [v0.5.0] | [Borrowed result] | Documented |
| [Offload a blocking call](REQUIREMENTS.md#req-offload-a-blocking-call) | [Blocking work] | [Blocking API] · [v0.5.0] | [Shared slots] | Documented |
| [Check blocking work for transfer](REQUIREMENTS.md#req-check-blocking-work-for-transfer) | [Blocking work] | [Blocking API] | [Closure bounds] | Documented |
| [Cancel queued blocking work](REQUIREMENTS.md#req-cancel-queued-blocking-work) | [Blocking work] | [Offload] · [v0.5.0] | [Blocking admission], [Pool lifecycle] | Documented |
| [Await a running blocking call](REQUIREMENTS.md#req-await-a-running-blocking-call) | [Blocking work] | [Offload] | [Pool lifecycle] | Documented |
| [Bound blocking pool occupancy](REQUIREMENTS.md#req-bound-blocking-pool-occupancy) | [Blocking work] | [Offload] · [v0.5.0] | [Blocking admission], [Shared slots], [Pool lifecycle] | Documented |
| [Reject a zero blocking limit](REQUIREMENTS.md#req-reject-a-zero-blocking-limit) | [Blocking work] | [Blocking pool] | [Pool settings] | Documented |
| [Return the original file error](REQUIREMENTS.md#req-return-the-original-file-error) | [Blocking work] | [File read] · [v0.5.0] | [Pool lifecycle] | Documented |

### Owned task {.traceability}

[Own a task and await its outcome](REQUIREMENTS.md#need-owned-task) · [Caller workflow](TESTING.md#case-owned-task "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Start or refuse a task](REQUIREMENTS.md#req-start-or-refuse-a-task) | [Task outcomes] | [Task spawners] · [v0.1.0] | [Owner scenarios] | Documented |
| [Observe a cancellation request](REQUIREMENTS.md#req-observe-a-cancellation-request) | [Task outcomes] | [Token] | [Owner scenarios] | Documented |
| [Cancel a task and resume a wait](REQUIREMENTS.md#req-cancel-a-task-and-resume-a-wait) | [Task outcomes] | [Task control] · [v0.5.0], [v0.1.0] | [Owner scenarios] | Documented |
| [Abort one task in isolation](REQUIREMENTS.md#req-abort-one-task-in-isolation) | [Task outcomes] | [Task control] | [Owner scenarios] | Documented |
| [Preserve an outcome after completion](REQUIREMENTS.md#req-preserve-an-outcome-after-completion) | [Task outcomes] | [Task control] | [Owner scenarios] | Documented |
| [Distinguish task outcomes](REQUIREMENTS.md#req-distinguish-task-outcomes) | [Task outcomes] | [Task outcome] · [v0.5.0], [v0.1.0] | [Owner scenarios], [Executor loss] | Documented |
| [Preserve the original panic](REQUIREMENTS.md#req-preserve-the-original-panic) | [Task outcomes] | [Task completion] | [Owner scenarios] | Documented |
| [Report a spawned handler failure](REQUIREMENTS.md#req-report-a-spawned-handler-failure) | [Task ownership] | [Task dispatch] · [v0.8.0] | [Branch errors] | Documented |
| [Propagate an inline panic](REQUIREMENTS.md#req-propagate-an-inline-panic) | [Task outcomes] | [Inline dispatch] | [Inline panic], [Queue handler failure] | Documented |

### Job group {.traceability}

[Account for every job in a group at shutdown](REQUIREMENTS.md#need-job-group) · [Caller workflow](TESTING.md#case-job-group "Validates") · [v0.3.0](../CHANGELOG.md#run-handlers-as-separate-tasks "Addresses")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Collect each job outcome](REQUIREMENTS.md#req-collect-each-job-outcome) | [Forking] | [Fork] · [v0.8.0], [v0.3.0] | [Fork cases] | Documented |
| [Wait after the submitter exits](REQUIREMENTS.md#req-wait-after-the-submitter-exits) | [Branch execution] | [Fork] | [Fork cases] | Documented |
| [Accept an empty group](REQUIREMENTS.md#req-accept-an-empty-group) | [Forking] | [Fork admission] | [Fork unit tests] | Documented |
| [Defer group submission](REQUIREMENTS.md#req-defer-group-submission) | [Forking] | [Fork admission] | [Fork unit tests], [Admission cases] | Documented |
| [Clean up a partially accepted group](REQUIREMENTS.md#req-clean-up-a-partially-accepted-group) | [Forking] | [Fork admission] · [v0.7.0], [v0.4.0], [v0.3.0] | [Admission cases] | Documented |
| [Stop a group of jobs](REQUIREMENTS.md#req-stop-a-group-of-jobs) | [Forking] | [Fork] · [v0.8.0], [v0.7.0], [v0.3.0] | [Group cancellation] | Documented |
| [Submit a group after cancellation](REQUIREMENTS.md#req-submit-a-group-after-cancellation) | [Forking] | [Fork] | [Admission cases], [Pre-cancelled submission](TESTING.md#tagged-calls-and-group-shutdown "Verifies") | Documented |
| [Drop a group independently](REQUIREMENTS.md#req-drop-a-group-independently) | [Forking] | [Fork] | [Group cancellation] | Documented |

## Capacity and worker pools

### Destination capacity {.traceability}

[See which destinations have room](REQUIREMENTS.md#need-destination-capacity) · [Inspect a queue and a route](TESTING.md#capacity-checks "Validates") · [Output lookup](TESTING.md#observed-output-identity "Validates") · [Final counts](TESTING.md#final-counts "Validates") · [Queue ownership](TESTING.md#observer-bindings "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Read available queue capacity](REQUIREMENTS.md#req-read-queue-space) | [Observation wiring], [Capacity observation] | [Read capacity], [Measure route], [Measure partitions] | [Observation baseline], [Observer bindings], [Queue space checks], [Output checks] | Planned |
| [Read bounded queue estimates](REQUIREMENTS.md#req-capacity-snapshot) | [Capacity observation] | [Read capacity], [Measure route], [Measure partitions] | [Queue space checks], [Concurrent accounting] | Planned |
| [Locate a pending send](REQUIREMENTS.md#req-observe-destination) | [Capacity observation] | [Queue wait], [Measure route], [Measure partitions] | [Queue space checks], [Output checks] | Planned |
| [Clear a waiting send](REQUIREMENTS.md#req-clear-pending-send) | [Capacity observation] | [Queue wait], [Measure route], [Measure partitions] | [Queue space checks], [Concurrent accounting], [Output checks] | Planned |
| [Distinguish closed and full](REQUIREMENTS.md#req-observe-closed) | [Capacity observation] | [Read capacity], [Measure route], [Measure partitions] | [Queue space checks], [Concurrent accounting], [Output checks] | Planned |
| [Inspect without taking ownership](REQUIREMENTS.md#req-observe-passively) | [Capacity observation] | [Read capacity], [Measure route], [Measure partitions], [Record queue] | [Queue space checks], [Observer bindings], [Output checks] | Planned |
| [Read settled values without further activity](REQUIREMENTS.md#req-observation-progress) | [Capacity observation], [Load measurement] | [Read capacity], [Queue wait], [Measure route], [Measure partitions], [Measure load], [Compare consumers] | [Queue space checks], [Load checks] | Planned |
| [Keep views specific to a run](REQUIREMENTS.md#req-type-observation) | [Observation wiring] | [Read capacity], [Record queue], [Measure route], [Measure partitions], [Count jobs] | [Queue space checks], [Observer bindings], [Output checks] | Planned |
| [Keep output readings tied to their destination](REQUIREMENTS.md#req-stable-output-view) | [Output identity] | [Measure route], [Measure partitions] | [Observation baseline], [Output checks] | Planned |
| [Check a partition against this run](REQUIREMENTS.md#req-observed-partition-range) | [Output identity] | [Measure partitions] | [Output checks] | Planned |
| [Preserve observed queue ownership](REQUIREMENTS.md#req-observed-owner) | [Observation wiring] | [Read capacity], [Record queue] | [Observer bindings] | Planned |
| [Count routed reads once](REQUIREMENTS.md#req-route-delivery-count) | [Stream reuse], [Capacity observation], [Terminal accounting] | [Count route reads] | [Queue space checks], [Output checks] | Planned |
| [Account for every accepted queue item](REQUIREMENTS.md#req-queue-terminal) | [Capacity observation], [Terminal accounting], [Typed route] | [Observe closure], [Count route reads] | [Queue space checks], [Receiver disposal], [Final counts] | Planned |
| [Recognize final queue counts](REQUIREMENTS.md#req-final-queue-counts) | [Capacity observation], [Terminal accounting] | [Observe closure], [Count route reads], [Record queue] | [Final count probe], [Final counts], [Queue space checks] | Planned |

### Destination load {.traceability}

[Compare unfinished work across consumers](REQUIREMENTS.md#need-destination-load) · [Compare three consumers](TESTING.md#load-checks "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Estimate outstanding work](REQUIREMENTS.md#req-compare-outstanding) | [Observation wiring], [Load measurement], [Connection delivery] | [Measure load], [Compare consumers] | [Load checks] | Planned |
| [Account for an early exit](REQUIREMENTS.md#req-finish-before-confirmation) | [Load measurement], [Terminal accounting] | [Measure load], [Compare consumers] | [Load checks], [Queue space checks] | Planned |
| [Distinguish running from outstanding](REQUIREMENTS.md#req-observe-running) | [Load measurement] | [Measure load], [Compare consumers] | [Load checks] | Planned |
| [Read load across a handoff](REQUIREMENTS.md#req-load-snapshot) | [Load measurement] | [Measure load], [Compare consumers] | [Load checks], [Concurrent accounting] | Planned |
| [Compare load locally](REQUIREMENTS.md#req-local-load) | [Observation wiring], [Load measurement] | [Measure load], [Compare consumers] | [Load checks], [Observer bindings] | Planned |
| [Measure one job per input](REQUIREMENTS.md#req-measured-consumer) | [Observation wiring], [Load measurement], [Connection delivery] | [Measure load], [Compare consumers], [Count jobs], [Count skips] | [Load checks], [Observer bindings] | Planned |

### Stream observation {.traceability}

[Explain why a stream stopped reading](REQUIREMENTS.md#need-stream-observation) · [Stage accounting](TESTING.md#stream-observation "Validates") · [Resume a report](TESTING.md#observed-report "Validates") · [Stage and reader deliveries](TESTING.md#delivery-boundaries "Validates") · [Handler completions](TESTING.md#completion-origin "Validates") · [Final counts](TESTING.md#final-counts "Validates") · [Nested progress](TESTING.md#observer-bindings "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Reuse a stage with an observer](REQUIREMENTS.md#req-compose-observed-stage) | [Observation wiring] | [Read capacity], [Record queue], [Count jobs], [Count skips] | [Observer bindings] | Planned |
| [Retain the observed result](REQUIREMENTS.md#req-observe-result) | [Observation wiring] | [Read capacity], [Measure route], [Measure partitions], [Count jobs], [Count skips] | [Observer bindings], [Queue space checks] | Planned |
| [Capture a view during setup](REQUIREMENTS.md#req-observer-setup) | [Observation wiring] | [Record queue], [Measure route], [Measure partitions], [Count jobs], [Count skips] | [Observer bindings] | Planned |
| [Settle an unattached observation](REQUIREMENTS.md#req-unattached-view) | [Observation wiring], [Terminal accounting] | [Record queue], [Count exits], [Count skips] | [Observer bindings], [Final counts] | Planned |
| [Read processing progress](REQUIREMENTS.md#req-read-stage-progress) | [Observation wiring], [Map slots], [Terminal accounting] | [Count jobs], [Count exits], [Count skips] | [Observer bindings], [Observation checks], [Final counts] | Planned |
| [Observe borrowed and local work](REQUIREMENTS.md#req-observe-local-work) | [Observation wiring] | [Read capacity], [Record queue], [Count jobs], [Count skips] | [Observer bindings] | Planned |
| [Identify which limit stopped intake](REQUIREMENTS.md#req-identify-which-limit-stopped-intake) | [Observation] | [Read capacity], [Queue wait], [Count jobs], [Read delivery], [Identify limits] | [Queue space checks], [Observation checks], [Delivery boundaries], [Report checks] | Planned |
| [Count each admission once](REQUIREMENTS.md#req-count-each-admission-once) | [Observation], [Terminal accounting] | [Count jobs], [Count skips] | [Observer bindings], [Load checks], [Observation checks] | Planned |
| [Account for every delivery](REQUIREMENTS.md#req-account-for-every-delivery) | [Observation wiring], [Map slots], [Connection delivery], [Terminal accounting] | [Count jobs], [Count exits], [Count skips], [Read delivery] | [Observer bindings], [Observation checks], [Delivery boundaries] | Planned |
| [Account for connection output](REQUIREMENTS.md#req-connection-output) | [Observation wiring], [Map slots], [Terminal accounting] | [Read delivery], [Identify limits] | [Delivery boundaries], [Final counts], [Report checks] | Planned |
| [Remove exited jobs from running counts](REQUIREMENTS.md#req-remove-exited-jobs-from-running-counts) | [Observation], [Load measurement] | [Measure load], [Compare consumers], [Count jobs], [Count exits], [Count skips] | [Load checks], [Observation checks] | Planned |
| [Count handler returns independently of delivery](REQUIREMENTS.md#req-handler-completions) | [Outcome origin], [Map slots] | [Count exits], [Count skips] | [Completion origin], [Observation checks] | Planned |
| [Account for discarded work](REQUIREMENTS.md#req-account-for-discarded-work) | [Outcome origin], [Map slots], [Terminal accounting] | [Count exits], [Count skips] | [Completion origin], [Observation checks], [Delivery boundaries], [Final counts] | Planned |
| [Recognize final processing counts](REQUIREMENTS.md#req-final-stage-counts) | [Terminal accounting], [Map slots] | [Count exits], [Count skips] | [Final count probe], [Final counts], [Observation checks] | Planned |
| [Count intentional skips separately](REQUIREMENTS.md#req-count-intentional-skips-separately) | [Observation], [Terminal accounting] | [Count skips] | [Observation checks], [Final counts] | Planned |
| [Isolate application counts](REQUIREMENTS.md#req-isolate-application-counts) | [Observation wiring], [Observation] | [Read capacity], [Record queue], [Measure route], [Compare consumers], [Count jobs], [Count exits] | [Observer bindings], [Observation checks] | Planned |
| [Observe a run without changing its results](REQUIREMENTS.md#req-observe-a-run-without-changing-its-results) | [Observation wiring], [Observation] | [Read capacity], [Record queue], [Measure route], [Measure load], [Count jobs], [Identify limits] | [Observer bindings], [Observation checks], [Report checks] | Planned |
| [Preserve cleanup under observation](REQUIREMENTS.md#req-preserve-cleanup-under-observation) | [Observation], [Terminal accounting] | [Observe closure], [Count route reads], [Count exits], [Read delivery] | [Observation checks], [Final counts], [Delivery boundaries] | Planned |
| [Preserve zero-allocation workloads with observation disabled](REQUIREMENTS.md#req-preserve-zero-allocation-workloads-with-observation-disabled) | [Observation] | [Read capacity], [Measure route], [Measure load], [Count jobs], [Read delivery] | [Observation checks], [Observation costs] | Planned |
| [Compare queue observation costs](REQUIREMENTS.md#req-queue-observation-cost) | [Capacity observation], [Load measurement], [Terminal accounting] | [Read capacity], [Queue wait], [Observe closure], [Record queue], [Measure route], [Count route reads], [Measure load], [Count jobs], [Count exits], [Read delivery] | [Concurrent accounting], [Final count cost], [Observation costs] | Planned |
| [Bound destination labels](REQUIREMENTS.md#req-bound-observation-labels) | [Capacity observation], [Output identity] | [Measure route], [Measure partitions] | [Output checks], [Observation checks] | Planned |

### Worker pool {.traceability}

[Share a bounded worker pool](REQUIREMENTS.md#need-worker-pool) · [Planned workflow](TESTING.md#worker-pool-shutdown "Validates") · [Complete or abandon close](TESTING.md#pool-close-races "Validates") · [Dependent work](TESTING.md#pool-dependencies "Validates") · [Owner drop and wake-up](TESTING.md#pool-admission-races "Validates") · [Group startup](TESTING.md#pool-startup "Validates") · [Claim during loss](TESTING.md#loss-during-admission "Validates") · [Worker loss](TESTING.md#pool-failure-checks "Validates") · [Retry a claim](TESTING.md#retry-progress "Validates") · [Ready jobs](TESTING.md#worker-yield "Validates") · [Custom executors](TESTING.md#job-isolation "Validates") · [Independent keys](TESTING.md#affinity-progress "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Keep worker groups separate](REQUIREMENTS.md#req-pool-scope) | [Pool ownership], [Worker selection] | [Share capacity], [Rotate workers] | [Pool shutdown], [Policy checks] | Planned |
| [Bind the pool job type](REQUIREMENTS.md#req-pool-job-type) | [Pool ownership], [Load balancing] | [Share capacity], [Balance feed] | [Pool job type], [Typed balance] | Planned |
| [Reuse a worker ID](REQUIREMENTS.md#req-worker-id-marker) | [Typed partitions], [Worker selection] | [Share capacity], [Worker health] | [Group ID checks], [Health checks] | Planned |
| [Bound unfinished work per worker](REQUIREMENTS.md#req-pool-worker-limit) | [Pool ownership] | [Share capacity], [Other keys] | [Pool shutdown] | Planned |
| [Yield between ready jobs](REQUIREMENTS.md#req-worker-yield) | [Pool ownership], [Shared processing], [Pool close] | [Share capacity], [Close the pool], [Drop pool] | [Worker yield] | Planned |
| [Recover from partial startup](REQUIREMENTS.md#req-pool-start-failure) | [Pool ownership] | [Pool failure], [Worker health] | [Pool startup], [Health checks] | Planned |
| [Identify a startup failure](REQUIREMENTS.md#req-startup-cause) | [Pool ownership] | [Pool failure], [Worker health] | [Pool startup], [Health checks] | Planned |
| [Abandon pool startup](REQUIREMENTS.md#req-startup-drop) | [Pool ownership], [Pool close] | [Pool failure] | [Pool startup] | Planned |
| [Start submission on demand](REQUIREMENTS.md#req-submit-start) | [Pool ownership], [Worker selection], [Pool close] | [Share capacity], [Close the pool], [Drop pool], [Serialize jobs] | [Submission start], [Pool shutdown] | Planned |
| [Claim a slot once](REQUIREMENTS.md#req-pool-claim) | [Worker selection], [Pool ownership], [Pool admission] | [Share capacity], [Rotate workers], [Balance feed], [Recheck slot], [Worker health] | [Pool shutdown], [Unified submission], [Policy checks], [Health checks], [Admission races] | Planned |
| [Yield during repeated lost claims](REQUIREMENTS.md#req-yield-claim-retries) | [Pool admission], [Worker selection], [Load balancing] | [Share capacity], [Rotate workers], [Balance feed], [Recheck slot], [Serialize jobs] | [Retry progress], [Health checks] | Planned |
| [Wake a parked worker](REQUIREMENTS.md#req-pool-worker-wake) | [Pool admission] | [Share capacity], [Rotate workers] | [Admission races] | Planned |
| [Share admission capacity](REQUIREMENTS.md#req-share-admission-capacity) | [Pool ownership], [Pool admission] | [Share capacity], [Other keys] | [Pool shutdown], [Policy checks], [Concurrent accounting], [Admission costs] | Planned |
| [Free a queue slot when a worker takes a job](REQUIREMENTS.md#req-free-a-queue-slot-when-a-worker-takes-a-job) | [Capacity rules], [Pool ownership] | [Share capacity] | [Pool shutdown] | Planned |
| [Withdraw a waiting job](REQUIREMENTS.md#req-withdraw-a-waiting-job) | [Pool ownership], [Pool admission] | [Share capacity], [Rotate workers] | [Pool shutdown], [Policy checks], [Close races], [Wait cleanup] | Planned |
| [Refuse waiting jobs on closure](REQUIREMENTS.md#req-refuse-waiting-jobs-on-closure) | [Pool ownership], [Pool close] | [Close the pool], [Drop pool] | [Pool shutdown], [Close races], [Admission races], [Admission interruption] | Planned |
| [Interrupt a blocked claim](REQUIREMENTS.md#req-interrupt-claim) | [Pool admission], [Pool close] | [Drop pool], [Rotate workers], [Health recovery], [Key health] | [Admission interruption], [Admission races], [Wait cleanup] | Planned |
| [Finish admission during graceful close](REQUIREMENTS.md#req-pool-close-progress) | [Pool admission], [Pool close] | [Close the pool], [Rotate workers], [Least loaded] | [Close races] | Planned |
| [Account for every accepted pool job](REQUIREMENTS.md#req-account-for-every-accepted-pool-job) | [Pool ownership], [Outcome origin], [Job boundary], [Pool close], [Terminal accounting] | [Share capacity], [Close the pool], [Drop pool], [Pool failure] | [Pool shutdown], [Close races], [Job outcomes] | Planned |
| [Await pool shutdown](REQUIREMENTS.md#req-pool-close) | [Pool close] | [Close the pool] | [Pool shutdown], [Close races] | Planned |
| [Abandon graceful close](REQUIREMENTS.md#req-pool-close-drop) | [Pool close] | [Drop pool] | [Close races], [Admission races], [Worker exit] | Planned |
| [Resolve a claim racing owner drop](REQUIREMENTS.md#req-pool-drop-claim) | [Pool close], [Pool admission] | [Drop pool], [Rotate workers] | [Admission races], [Pool shutdown] | Planned |
| [Drop the owner without waiting for a claim](REQUIREMENTS.md#req-pool-drop-progress) | [Pool close] | [Drop pool] | [Admission races], [Close races], [Worker exit], [Admission interruption] | Planned |
| [Stop work when the pool owner is dropped](REQUIREMENTS.md#req-stop-work-when-the-pool-owner-is-dropped) | [Pool ownership], [Terminal accounting], [Pool close], [Job boundary] | [Drop pool] | [Pool shutdown], [Admission races], [Close races], [Worker exit], [Worker yield] | Planned |
| [Keep accepted jobs when a submitter leaves](REQUIREMENTS.md#req-keep-accepted-jobs-when-a-submitter-leaves) | [Pool ownership] | [Share capacity], [Close the pool] | [Pool shutdown] | Planned |
| [Isolate a failed pool job](REQUIREMENTS.md#req-isolate-a-failed-pool-job) | [Pool ownership], [Job boundary] | [Close the pool], [Serialize jobs] | [Pool shutdown], [Job isolation] | Planned |
| [Contain a panicking job](REQUIREMENTS.md#req-pool-job-panic) | [Outcome origin], [Job boundary] | [Close the pool], [Serialize jobs], [Drop pool] | [Completion origin], [Job outcomes], [Job isolation], [Pool shutdown], [Pool failure checks] | Planned |
| [Run jobs on a custom executor](REQUIREMENTS.md#req-portable-job) | [Pool ownership], [Job boundary], [Pool close] | [Close the pool], [Drop pool], [Pool failure] | [Job isolation], [Job outcomes], [Pool failure checks] | Planned |
| [Release an abandoned reply](REQUIREMENTS.md#req-pool-unclaimed) | [Pool ownership], [Job boundary], [Pool close] | [Close the pool] | [Unclaimed reply], [Job isolation] | Planned |
| [Settle work after worker loss](REQUIREMENTS.md#req-worker-lost) | [Pool ownership], [Pool close], [Job boundary] | [Pool failure], [Rotate workers] | [Pool failure checks], [Worker exit], [Claim during loss], [Job outcomes] | Planned |
| [Resolve a claim racing worker loss](REQUIREMENTS.md#req-loss-claim) | [Pool admission], [Pool close] | [Pool failure], [Rotate workers] | [Claim during loss], [Admission races] | Planned |
| [Report worker failure on close](REQUIREMENTS.md#req-pool-close-failure) | [Pool close], [Job boundary] | [Close the pool], [Pool failure] | [Pool failure checks], [Pool shutdown] | Planned |
| [Resolve worker loss racing stop](REQUIREMENTS.md#req-loss-stop-order) | [Pool close], [Job boundary] | [Pool failure], [Drop pool] | [Pool failure checks], [Worker exit] | Planned |
| [Choose a worker with room](REQUIREMENTS.md#req-choose-a-worker-with-room) | [Pool ownership], [Worker selection] | [Rotate workers], [Balance feed], [Worker health] | [Pool shutdown], [Policy checks], [Ranking samples], [Health checks] | Planned |
| [Keep a key on its assigned worker](REQUIREMENTS.md#req-keep-a-key-on-its-assigned-worker) | [Pool ownership], [Typed partitions], [Worker selection] | [Serialize jobs], [Other keys], [Key health] | [Pool shutdown], [Health checks], [Shared assignment], [Affinity progress] | Planned |
| [Reuse a partition assignment for affinity](REQUIREMENTS.md#req-share-assignment) | [Typed partitions], [Worker selection], [Pool admission] | [Serialize jobs], [Key health] | [Layout setup], [Shared assignment], [Assignment transfer], [Submission start], [Unified submission], [Pool shutdown], [Health checks] | Planned |
| [Serialize jobs for the same key](REQUIREMENTS.md#req-serialize-jobs-for-the-same-key) | [Pool ownership], [Worker selection] | [Serialize jobs] | [Pool shutdown], [Unified submission], [Nested submission] | Planned |
| [Submit from a handler](REQUIREMENTS.md#req-handler-submit) | [Pool ownership], [Worker selection], [Typed partitions] | [Submit from handler], [Serialize jobs] | [Nested submission], [Assignment transfer], [Submission start] | Planned |
| [Drain a handler that calls another pool](REQUIREMENTS.md#req-pool-dependency) | [Pool ownership], [Pool close] | [Close the pool], [Submit from handler] | [Pool dependencies] | Planned |
| [Keep unrelated jobs moving](REQUIREMENTS.md#req-keep-unrelated-jobs-moving) | [Pool ownership], [Pool admission], [Worker selection] | [Least loaded], [Worker health], [Other keys] | [Affinity progress], [Admission races], [Pool shutdown], [Policy checks], [Health checks] | Planned |
| [Compare admission across independent workers](REQUIREMENTS.md#req-pool-admission-cost) | [Pool admission], [Worker selection], [Load balancing] | [Share capacity], [Least loaded], [Other keys] | [Admission costs], [Policy checks], [Limit costs] | Planned |

### Stream load balancing {#stream-balance .traceability}

[Balance an open feed across workers](REQUIREMENTS.md#need-stream-balance) · [Planned workflow](TESTING.md#balance-checks "Validates") · [Recover a routed feed](TESTING.md#route-balance-checks "Validates") · [Compare policies](TESTING.md#policy-checks "Validates") · [Check health](TESTING.md#health-checks "Validates") · [Deliver during retries](TESTING.md#retry-progress "Validates") · [Closing intake](TESTING.md#closing-intake "Validates") · [Independent feeds](TESTING.md#affinity-progress "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Share selection across submission paths](REQUIREMENTS.md#req-shared-balancing) | [Worker selection], [Pool admission] | [Rotate workers], [Balance feed], [Least loaded], [Serialize jobs] | [Unified submission], [Policy checks], [Balance checks], [Admission races] | Planned |
| [Reuse local observations for selection](REQUIREMENTS.md#req-reuse-load-samples) | [Worker selection], [Pool admission], [Capacity observation], [Load measurement] | [Rotate workers], [Least loaded] | [Ranking samples], [Load checks], [Concurrent accounting], [Admission races] | Planned |
| [Rank only eligible candidates](REQUIREMENTS.md#req-nonempty-candidates) | [Worker selection] | [Rotate workers], [Least loaded], [Worker health] | [Policy checks], [Feed API checks], [Health checks] | Planned |
| [Reject an invalid worker choice](REQUIREMENTS.md#req-reject-worker-choice) | [Worker selection] | [Recheck slot] | [Policy checks], [Feed API checks] | Planned |
| [Resume a blocked submission](REQUIREMENTS.md#req-wake-eligible) | [Worker selection], [Pool admission] | [Rotate workers], [Health recovery], [Drop pool] | [Health checks], [Admission races], [Admission interruption] | Planned |
| [Balance an existing pipeline](REQUIREMENTS.md#req-balance-pipeline) | [Load balancing] | [Balance feed] | [Balance checks], [Feed API checks], [Typed balance] | Planned |
| [Check the prepared job type](REQUIREMENTS.md#req-prepared-job) | [Load balancing], [Worker selection] | [Balance feed], [Serialize jobs] | [Typed balance], [Unified submission] | Planned |
| [Select a balancing policy](REQUIREMENTS.md#req-declare-stream-balance) | [Load balancing], [Worker selection] | [Share capacity], [Rotate workers], [Balance feed], [Least loaded], [Serialize jobs] | [Unified submission], [Balance checks], [Feed API checks] | Planned |
| [Make progress across affinity feeds](REQUIREMENTS.md#req-affinity-progress) | [Load balancing], [Worker selection], [Pool admission] | [Balance feed], [Other keys] | [Affinity progress], [Waiter buffering] | Planned |
| [Collect identified job outcomes](REQUIREMENTS.md#req-live-worker-outcome) | [Pool admission], [Load balancing], [Pool ownership], [Job boundary] | [Recheck slot], [Balance feed], [Refuse feed], [Stop feed] | [Retry progress], [Balance checks], [Waiter buffering], [Feed API checks], [Job outcomes] | Planned |
| [Correlate results with feed positions](REQUIREMENTS.md#req-feed-position) | [Load balancing] | [Balance feed], [Refuse feed], [Stop feed] | [Typed balance], [Balance checks], [Job outcomes] | Planned |
| [Stop before reusing a position](REQUIREMENTS.md#req-position-limit) | [Load balancing] | [Balance feed] | [Routed feed checks], [Feed API checks] | Planned |
| [End an idle feed on pool closure](REQUIREMENTS.md#req-idle-pool-close) | [Load balancing], [Pool close] | [Refuse feed] | [Closing intake], [Balance checks], [Feed API checks], [Intake boundary] | Planned |
| [Settle a read racing pool closure](REQUIREMENTS.md#req-feed-poll-close) | [Load balancing], [Pool close], [Route outcome], [Worker selection] | [Refuse feed], [Stop feed], [Serialize jobs] | [Closing intake], [Intake boundary], [Submission start], [Feed API checks] | Planned |
| [Collect the feed outcome once](REQUIREMENTS.md#req-feed-outcome) | [Load balancing] | [Balance feed], [Refuse feed], [Stop feed] | [Balance checks], [Feed API checks] | Planned |
| [Bound outstanding feed items](REQUIREMENTS.md#req-balance-feed-limit) | [Load balancing], [Capacity rules] | [Balance feed], [Share capacity], [Other keys] | [Balance checks], [Waiter buffering], [Affinity progress], [Pool shutdown], [Limit costs] | Planned |
| [Yield while delivering ready results](REQUIREMENTS.md#req-feed-yield) | [Load balancing], [Shared processing] | [Balance feed], [Stop feed] | [Delivery yield], [Waiter buffering] | Planned |
| [Recover a refused stream item](REQUIREMENTS.md#req-balance-refusal) | [Load balancing] | [Refuse feed], [Close the pool] | [Balance checks], [Waiter buffering], [Feed API checks] | Planned |
| [Release a stopped feed input](REQUIREMENTS.md#req-feed-release) | [Load balancing] | [Balance feed], [Refuse feed], [Stop feed] | [Feed release], [Routed feed checks] | Planned |
| [Resume the immediate input](REQUIREMENTS.md#req-resume-balanced-input) | [Load balancing] | [Balance feed], [Refuse feed], [Recover routed feed] | [Balance checks], [Waiter buffering], [Routed feed checks] | Planned |
| [Recover a routed feed on pool closure](REQUIREMENTS.md#req-route-balance) | [Load balancing], [Route outcome], [Typed route] | [Recover routed feed] | [Routed feed checks] | Planned |
| [Resolve refusal and cancellation](REQUIREMENTS.md#req-balance-refusal-race) | [Load balancing], [Pool ownership] | [Refuse feed], [Stop feed], [Recover routed feed] | [Balance checks], [Closing intake], [Waiter buffering], [Routed feed checks] | Planned |
| [Stop one feed independently](REQUIREMENTS.md#req-withdraw-feed) | [Load balancing], [Pool ownership], [Pool admission] | [Stop feed], [Recover routed feed] | [Balance checks], [Waiter buffering], [Pool shutdown], [Routed feed checks], [Wait cleanup] | Planned |
| [Configure initial worker health](REQUIREMENTS.md#req-configure-health) | [Pool ownership], [Worker selection] | [Worker health] | [Health checks] | Planned |
| [Publish health for a typed worker](REQUIREMENTS.md#req-publish-health) | [Worker selection], [Pool admission] | [Worker health] | [Health checks] | Planned |
| [Respect worker health checks](REQUIREMENTS.md#req-health-eligibility) | [Worker selection], [Pool admission] | [Worker health], [Health recovery] | [Health checks], [Concurrent accounting] | Planned |
| [Stop pending health updates](REQUIREMENTS.md#req-stop-health-update) | [Pool admission], [Pool close] | [Worker health] | [Admission interruption], [Health checks] | Planned |
| [Preserve affinity through a health change](REQUIREMENTS.md#req-health-affinity) | [Worker selection], [Typed partitions], [Pool admission] | [Key health], [Serialize jobs] | [Health checks], [Pool shutdown], [Shared assignment] | Planned |
| [Choose by estimated load](REQUIREMENTS.md#req-least-outstanding) | [Worker selection], [Load measurement] | [Least loaded], [Recheck slot] | [Ranking samples], [Policy checks], [Load checks] | Planned |

## Dependency graphs

### Graph stage {#graph-stage .traceability}

[Attach one graph to one request or a feed](REQUIREMENTS.md#need-graph-stage) · [Single revision and open feed](TESTING.md#graph-stage-checks "Validates") · [Owned joins](TESTING.md#graph-owned-checks "Validates") · [Overlapping requests](TESTING.md#dag-admission-checks "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Attach without consuming](REQUIREMENTS.md#req-attach-graph-lazily) | [One stream driver] | [Graph intake] | [Graph stage checks], [Owned DAG checks] | Documented |
| [Compose a prepared graph stage](REQUIREMENTS.md#req-graph-stage-pipe) | [One stream driver], [DAG lifecycle], [Lifecycle contract] | [Stream adapters], [Forwarding stage], [Pipe setup], [Graph intake] | [Stage contracts], [Graph stage checks], [Forwarded graph results], [Owned DAG checks] | Documented |
| [Reuse the attached topology](REQUIREMENTS.md#req-dag-stage-reuse) | [DAG wiring] | [Graph intake], [Job binding], [Graph jobs], [Graph values] | [Graph stage checks], [Owned DAG checks] | Documented |
| [Limit direct graph intake](REQUIREMENTS.md#req-graph-stage-demand) | [DAG lifecycle] | [Graph intake] | [Graph stage checks], [Owned DAG checks] | Documented |
| [Settle one graph per item](REQUIREMENTS.md#req-settle-graph-item) | [DAG lifecycle] | [Graph intake], [Graph request] | [Graph stage checks], [Owned DAG checks], [DAG admission checks] | Documented |
| [Use the same stage for a direct call](REQUIREMENTS.md#req-graph-one-path) | [One stream driver] | [Graph handler], [Graph intake] | [Graph stage checks], [Owned DAG checks] | Documented |
| [Keep the singleton adapter lightweight](REQUIREMENTS.md#req-graph-singleton-cost) | [One stream driver] | [Graph intake], [Graph jobs], [Graph values] | [Graph baseline], [Graph singleton checks] | Documented |
| [Keep a pending graph with the stage](REQUIREMENTS.md#req-graph-stage-owner) | [DAG lifecycle] | [Graph intake] | [Graph stage checks], [Owned DAG checks], [DAG admission checks] | Documented |
| [Wake an idle DAG on cancellation](REQUIREMENTS.md#req-dag-idle-cancel) | [DAG lifecycle], [Lifecycle contract] | [Graph handler], [Graph intake], [Stream lifecycle], [Stream cancellation], [Stream admission], [Queue provider], [Named route], [Keyed partition] | [Graph stage checks], [Owned DAG checks], [DAG admission checks], [Parallel stream checks], [Mapped intake example] | Documented |
| [Account for a request racing cancellation](REQUIREMENTS.md#req-dag-admission-cutoff) | [DAG lifecycle], [Lifecycle contract] | [Graph intake], [Stream admission], [Graph request], [Live dispatcher] | [Graph stage checks], [Owned DAG checks], [DAG admission checks], [Parallel stream checks] | Documented |
| [Preserve the first terminal cause](REQUIREMENTS.md#req-dag-terminal-order) | [DAG lifecycle], [Lifecycle contract] | [Stream adapters], [Stream cancellation], [Stream admission], [Live dispatcher], [Graph intake], [Graph request], [Graph jobs] | [Stage contracts], [Graph stage checks], [DAG admission checks], [Parallel stream checks] | Documented |
| [Keep overlapping requests independent](REQUIREMENTS.md#req-dag-revision-isolation) | [DAG lifecycle] | [Graph intake], [Graph request] | [DAG admission checks] | Documented |

[One stream driver]: DESIGN.md#graph-stream-driver "Realizes"
[DAG wiring]: DESIGN.md#dag-stream-wiring "Realizes"
[DAG lifecycle]: DESIGN.md#dag-stream-lifecycle "Realizes"
[Graph stage checks]: TESTING.md#graph-stage-checks "Verifies"
[Graph singleton checks]: TESTING.md#graph-singleton-checks "Verifies"
[Graph retirement checks]: TESTING.md#graph-retirement-checks "Verifies"
[Graph baseline]: TESTING.md#graph-baseline "Verifies"
[Owned DAG checks]: TESTING.md#graph-owned-checks "Verifies"
[DAG admission checks]: TESTING.md#dag-admission-checks "Verifies"
[Forwarded graph results]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/dag/borrowed_error.rs "Verifies"
[Mapped intake example]: ../crates/main/cgp-graph/src/docs/examples.md "Verifies"
[Graph handler]: ../crates/main/cgp-graph/src/execution/mod.rs "Implements"
[Graph intake]: ../crates/main/cgp-graph/src/execution/stream.rs "Implements"
[Stage contracts]: ../crates/main/cgp-graph/src/docs/contracts.md "Verifies"

### Graph topology {#graph-topology .traceability}

[Connect handlers by explicit dependencies](REQUIREMENTS.md#need-graph-topology) · [Stream feature](ROADMAP.md#stream-graph-stage) · [Workflow](TESTING.md#explicit-provider-checks "Validates") · [Role selection](TESTING.md#graph-role-checks "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Keep both products reusable](REQUIREMENTS.md#req-retain-graph-products) | [Graph declaration] | [Graph lookup], [Graph macro] | [Declaration checks] | Documented |
| [Require unique endpoints](REQUIREMENTS.md#req-reject-graph-keys) | [Graph declaration] | [Graph lookup], [Graph macro], [Product search], [Indexed edges] | [Declaration checks] | Documented |
| [Size ordinary graph queries](REQUIREMENTS.md#req-graph-query-capacity) | [Graph declaration] | [Graph lookup], [Graph macro], [Product search] | [Declaration checks] | Documented |
| [Choose producers in edge order](REQUIREMENTS.md#req-order-graph-edges) | [DAG provider] | [Explicit wiring], [Incoming edges], [Node inputs], [Graph values] | [Explicit graph checks], [Explicit provider checks] | Documented |
| [Reject invalid DAG wiring](REQUIREMENTS.md#req-check-graph-edges) | [DAG provider] | [Explicit wiring], [Incoming edges], [Node inputs] | [Explicit graph checks] | Documented |
| [Delegate directly to a graph](REQUIREMENTS.md#req-delegate-dag) | [DAG provider] | [Graph handler] | [Explicit provider checks] | Documented |
| [Compose a graph as a handler](REQUIREMENTS.md#req-compose-dag) | [DAG provider] | [Graph macro], [Index attribute], [Graph lookup], [Graph handler], [Worker DAG] | [Explicit provider checks] | Documented. Pipes and parallel groups in all five modes. |
| [Reuse explicit edges on a feed](REQUIREMENTS.md#req-stream-explicit-dag) | [DAG provider] | [Graph intake], [Graph jobs] | [Explicit provider checks] | Documented |
| [Choose a provider for each role](REQUIREMENTS.md#req-bind-graph-roles) | [DAG provider] | [Explicit wiring], [Graph handler], [Graph intake], [Worker DAG] | [Graph role checks] | Documented |

[Graph declaration]: DESIGN.md#graph-topology-plan "Realizes"
[DAG provider]: DESIGN.md#dag-handler-plan "Realizes"
[Graph lookup]: ../crates/main/cgp-graph/src/topology/mod.rs "Implements"
[Product search]: ../crates/main/cgp-graph/src/topology/search.rs "Implements"
[Indexed edges]: ../crates/main/cgp-graph/src/topology/indexed.rs "Implements"
[Graph macro]: ../crates/main/cgp-graph-macros/src/lib.rs "Implements"
[Declaration checks]: TESTING.md#graph-declaration-checks "Verifies"
[Explicit wiring]: ../crates/main/cgp-graph/src/handlers/mod.rs "Implements"
[Incoming edges]: ../crates/main/cgp-graph/src/handlers/dependencies.rs "Implements"
[Node inputs]: ../crates/main/cgp-graph/src/handlers/inputs.rs "Implements"
[Graph role checks]: TESTING.md#graph-role-checks "Verifies"
[Explicit graph checks]: TESTING.md#graph-edge-checks "Verifies"
[Explicit provider checks]: TESTING.md#explicit-provider-checks "Verifies"

### Indexed graph nodes {#graph-generics .traceability}

[Reuse indexed nodes across graphs](REQUIREMENTS.md#need-graph-generics) · [Stream feature](ROADMAP.md#stream-graph-stage) · [Downstream workflow](TESTING.md#graph-generic-checks "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Find a node by type](REQUIREMENTS.md#req-index-graph-nodes) | [Node index] | [Index attribute], [Node table] | [Node index checks] | Documented |
| [Recover the original node product](REQUIREMENTS.md#req-indexed-graph-items) | [Node index] | [Index attribute], [Node table] | [Node index checks] | Documented |
| [Select the index automatically](REQUIREMENTS.md#req-select-graph-index) | [Node index] | [Graph lookup], [Node table], [Indexed edges] | [Indexed graph checks] | Documented |
| [Resolve every indexed edge](REQUIREMENTS.md#req-indexed-graph-capacity) | [Node index] | [Graph lookup], [Index attribute], [Indexed edges] | [Indexed graph checks] | Documented |
| [Check open provider types](REQUIREMENTS.md#req-open-graph-bounds) | [Generic declaration] | [Index attribute], [Graph macro] | [Generic graph checks] | Documented |
| [Resolve each actual edge product](REQUIREMENTS.md#req-resolve-generic-edges) | [Generic declaration] | [Graph macro], [Graph lookup], [Indexed edges] | [Generic graph checks] | Documented |
| [Export a generic graph provider](REQUIREMENTS.md#req-reuse-generic-graph) | [Generic declaration] | [Index attribute], [Graph macro], [Graph lookup], [Indexed edges] | [Generic graph checks] | Documented. Downstream delegation, pipe and parallel group inline. |

[Node index]: DESIGN.md#graph-index-plan "Realizes"
[Generic declaration]: DESIGN.md#graph-generic-plan "Realizes"
[Index attribute]: ../crates/main/cgp-graph-macros/src/index.rs "Implements"
[Node table]: ../crates/main/cgp-graph/src/index.rs "Implements"
[Node index checks]: TESTING.md#graph-index-checks "Verifies"
[Indexed graph checks]: TESTING.md#graph-indexed-edge-checks "Verifies"
[Generic graph checks]: TESTING.md#graph-generic-checks "Verifies"

### Graph signatures {#graph-signatures .traceability}

[Supply inputs to graph handlers](REQUIREMENTS.md#need-graph-signatures) · [Owned joins](TESTING.md#graph-owned-checks "Validates") · [Job limits](TESTING.md#dag-admission-checks "Validates") · [Shared readers pending](TESTING.md#graph-type-checks "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Connect a product of handlers](REQUIREMENTS.md#req-infer-graph-inputs) | [Input resolution], [DAG wiring] | [Explicit wiring], [Graph intake], [Node inputs], [Graph jobs] | [Graph package checks], [Graph stage checks], [Owned DAG checks], [Explicit provider checks] | Documented |
| [Distribute the request to its roots](REQUIREMENTS.md#req-graph-root-ownership) | [Input resolution] | [Explicit wiring], [Node inputs], [Graph values] | [Owned DAG checks], [Stage contracts], [Explicit provider checks] | Documented |
| [Bound ready jobs across one request](REQUIREMENTS.md#req-dag-node-capacity) | [DAG wiring] | [Graph request] | [DAG admission checks] | Documented |
| [Give free slots to ready jobs](REQUIREMENTS.md#req-dag-slot-progress) | [DAG wiring] | [Graph request], [Graph jobs] | [DAG admission checks] | Documented |
| [Use a fixed application command](REQUIREMENTS.md#req-graph-fixed-command) | [Input resolution] | [Explicit wiring], [Graph handler], [Graph intake] | [Graph package checks], [Graph stage checks], [Owned DAG checks], [Explicit provider checks] | Documented |
| [Return the selected result after drain](REQUIREMENTS.md#req-graph-final-output) | [Input resolution], [DAG wiring] | [Explicit wiring], [Graph jobs], [Graph request] | [Graph contracts], [Owned DAG checks], [DAG admission checks] | Documented |
| [Start each reader on its own inputs](REQUIREMENTS.md#req-dag-independent-readers) | [DAG wiring], [Borrowed results] | [Share graph results] | [Graph signature checks] | Planned |
| [Reject unresolved input types](REQUIREMENTS.md#req-reject-graph-sources) | [Input resolution] | [Explicit wiring], [Node inputs] | [Explicit graph checks] | Documented |
| [Keep reader signatures stable](REQUIREMENTS.md#req-borrow-graph-output) | [Borrowed results] | [Borrow one result], [Share graph results] | [Graph signature checks] | Planned |
| [Join borrowed results in edge order](REQUIREMENTS.md#req-borrow-graph-join) | [Borrowed results] | [Share graph results], [Transfer graph results] | [Graph signature checks] | Planned |
| [Reject conflicting ownership](REQUIREMENTS.md#req-check-graph-lifetimes) | [Input resolution], [Borrowed results] | [Explicit wiring], [Borrow one result], [Share graph results], [Node inputs] | [Graph contracts], [Graph signature checks] | Partial. Double moves rejected. Borrow checks pending. |
| [Release one shared result](REQUIREMENTS.md#req-release-graph-value) | [Borrowed results] | [Borrow one result], [Share graph results] | [Graph signature checks] | Planned |
| [Check transfer at worker submission](REQUIREMENTS.md#req-graph-worker-transfer) | [Borrowed results] | [Transfer graph results] | [Graph signature checks] | Planned |

[Borrowed results]: DESIGN.md#borrow-plain-results "Realizes"

[Input resolution]: DESIGN.md#graph-signature-plan "Realizes"
[Graph signature checks]: TESTING.md#graph-type-checks "Verifies"
[Graph jobs]: ../crates/main/cgp-graph/src/execution/jobs.rs "Implements"
[Graph request]: ../crates/main/cgp-graph/src/execution/request.rs "Implements"
[Graph values]: ../crates/main/cgp-graph/src/execution/values.rs "Implements"
[Worker DAG]: ../crates/main/cgp-graph/src/execution/worker.rs "Implements"
[Job binding]: ../crates/main/cgp-concurrency/src/executor/mod.rs "Implements"
[Borrow one result]: ROADMAP.md#borrow-graph-input "Addresses"
[Share graph results]: ROADMAP.md#share-graph-inputs "Addresses"
[Transfer graph results]: ROADMAP.md#transfer-graph-inputs "Addresses"

### Graph branches {#graph-branches .traceability}

[Reuse checks in nested branches](REQUIREMENTS.md#need-graph-branches) · [Planned workflow](TESTING.md#graph-branch-checks "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Keep branch intermediates private](REQUIREMENTS.md#req-hide-graph-locals) | [Branch visibility] | [Scope graph products] | [Graph branch checks] | Partial. Nested calls work. Check privacy under a shared limit. |
| [Read a branch before its sibling finishes](REQUIREMENTS.md#req-graph-branch-progress) | [Branch visibility] | [Scope graph products] | [Graph branch checks] | Partial. Check sibling progress under a shared limit. |
| [Read an export before its scope drains](REQUIREMENTS.md#req-dag-early-export) | [Branch visibility] | [Read branch export] | [Graph branch checks] | Planned |
| [Stop nested work on the first failure](REQUIREMENTS.md#req-nested-dag-drain) | [Branch visibility] | [Scope graph products], [Read branch export] | [Graph branch checks] | Planned |
| [Share the graph limit across scopes](REQUIREMENTS.md#req-share-graph-budget) | [Branch visibility] | [Scope graph products] | [Graph branch checks] | Planned |
| [Publish matching verdicts only](REQUIREMENTS.md#req-separate-graph-revisions) | [Branch visibility] | [Read branch export] | [Graph branch checks] | Planned |

[Branch visibility]: DESIGN.md#graph-product-scopes "Realizes"
[Graph branch checks]: TESTING.md#graph-branch-checks "Verifies"
[Read branch export]: ROADMAP.md#consume-dag-export "Addresses"
[Scope graph products]: ROADMAP.md#scope-graph-inputs "Addresses"

### Graph package {#graph-boundary .traceability}

[Choose graph planning and execution independently](REQUIREMENTS.md#need-graph-boundary) · [Facade isolation](TESTING.md#graph-retirement-checks "Validates") · [Standalone and executable consumers](TESTING.md#graph-package-checks "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Check the graph without a runtime](REQUIREMENTS.md#req-graph-pure-plan) | [Graph dependency direction] | [Explicit wiring], [Graph manifest] | [Consumer builds], [Graph package checks] | Documented |
| [Enable graph execution separately](REQUIREMENTS.md#req-graph-execution-option) | [Graph dependency direction] | [Graph manifest], [Graph intake] | [Consumer builds], [Graph package checks] | Documented |
| [Execute a fixed DAG without a graph scheduler](REQUIREMENTS.md#req-dag-no-runner) | [Graph dependency direction], [DAG wiring] | [Graph intake], [Job binding], [Graph jobs], [Graph values] | [Graph package checks], [Owned DAG checks], [DAG admission checks] | Documented |
| [Exclude dynamic graphs from every build](REQUIREMENTS.md#req-graph-registration-choice) | [Graph dependency direction] | [Facade features], [Facade exports] | [Consumer builds], [Graph retirement checks] | Documented |
| [Retain ownership across the package boundary](REQUIREMENTS.md#req-graph-extracted-owner) | [Graph dependency direction], [DAG lifecycle] | [Graph intake], [Job binding], [Transfer graph results], [Graph jobs], [Graph request] | [Graph stage checks], [Owned DAG checks], [DAG admission checks], [Graph signature checks] | Partial. Shared readers pending. |
| [Use concurrency independently](REQUIREMENTS.md#req-graph-free-facade) | [Graph dependency direction] | [Facade features] | [Consumer builds], [Graph retirement checks] | Documented |

[Graph dependency direction]: DESIGN.md#graph-extraction "Realizes"
[Graph package checks]: TESTING.md#graph-package-checks "Verifies"
[Graph manifest]: ../crates/main/cgp-graph/Cargo.toml "Implements"
[Graph contracts]: ../crates/main/cgp-graph/src/docs/handlers.md "Verifies"
[Facade exports]: ../crates/main/cgp-concurrency/src/lib.rs "Implements"

## Service coordination

### Durable queue {.traceability}

[Recover queued work after a restart](REQUIREMENTS.md#need-durable-queue) · [Planned workflow](TESTING.md#durable-queue-recovery "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Recover an acknowledged item](REQUIREMENTS.md#req-recover-an-acknowledged-item) | [Queue recovery] | [Recover receipt] | [Restart checks] | Planned |
| [Distinguish refusal from uncertain acceptance](REQUIREMENTS.md#req-distinguish-refusal-from-uncertain-acceptance) | [Queue recovery] | [Recover receipt] | [Restart checks] | Planned |
| [Resolve a lost queue receipt](REQUIREMENTS.md#req-resolve-a-lost-queue-receipt) | [Queue recovery] | [Recover receipt] | [Restart checks] | Planned |
| [Reject conflicting queue submissions](REQUIREMENTS.md#req-reject-conflicting-queue-submissions) | [Queue recovery] | [Recover receipt] | [Restart checks] | Planned |
| [Share queue capacity across producers](REQUIREMENTS.md#req-share-queue-capacity-across-producers) | [Queue recovery] | [Bound backlog] | [Restart checks] | Planned |
| [Bound active deliveries](REQUIREMENTS.md#req-bound-active-deliveries) | [Queue recovery] | [Bound backlog] | [Restart checks] | Planned |
| [Limit the size of a queued item](REQUIREMENTS.md#req-limit-the-size-of-a-queued-item) | [Queue recovery] | [Bound backlog] | [Restart checks] | Planned |
| [Claim an item for processing](REQUIREMENTS.md#req-claim-an-item-for-processing) | [Queue recovery] | [Recover claim] | [Restart checks] | Planned |
| [Recognize a redelivered item](REQUIREMENTS.md#req-recognize-a-redelivered-item) | [Queue recovery] | [Recover claim] | [Restart checks] | Planned |
| [Reject an expired delivery claim](REQUIREMENTS.md#req-reject-an-expired-delivery-claim) | [Queue recovery] | [Recover claim] | [Restart checks] | Planned |
| [Retire confirmed work](REQUIREMENTS.md#req-retire-confirmed-work) | [Queue recovery] | [Recover claim] | [Restart checks] | Planned |
| [Bound delivery retries](REQUIREMENTS.md#req-bound-delivery-retries) | [Queue recovery] | [Bound backlog] | [Restart checks] | Planned |
| [Preserve failed queue items](REQUIREMENTS.md#req-preserve-failed-queue-items) | [Queue recovery] | [Bound backlog] | [Restart checks] | Planned |
| [Replay a failed queue item](REQUIREMENTS.md#req-replay-a-failed-queue-item) | [Queue recovery] | [Bound backlog] | [Restart checks] | Planned |
| [Allow independent deliveries to finish out of order](REQUIREMENTS.md#req-allow-independent-deliveries-to-finish-out-of-order) | [Queue recovery] | [Bound backlog] | [Restart checks] | Planned |
| [Stop a queue consumer safely](REQUIREMENTS.md#req-stop-a-queue-consumer-safely) | [Queue recovery] | [Stop consumer] | [Restart checks] | Planned |
| [Inspect outstanding queue work](REQUIREMENTS.md#req-inspect-outstanding-queue-work) | [Queue recovery] | [Stop consumer] | [Restart checks] | Planned |

### Proxy requests {.traceability}

[Proxy independent requests](REQUIREMENTS.md#need-proxy) · [Unscheduled transport workflow](TESTING.md#proxy-checks "Validates") · [Forward target](TESTING.md#forward-checks "Validates") · [Reverse service](TESTING.md#service-choice "Validates") · [Reply correlation](TESTING.md#reply-correlation "Validates") · [Cancellation before dispatch](TESTING.md#proxy-dispatch "Validates") · [Drain a later reply](TESTING.md#response-order "Validates") · [Stalled reader](TESTING.md#independent-bodies "Validates") · [Overlap upload and response](TESTING.md#duplex-checks "Validates") · [Shutdown with an unread reply](TESTING.md#proxy-drain "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Check the requested target](REQUIREMENTS.md#req-proxy-target) | [Proxy composition] | [Forward target] | [Forward checks] | Planned |
| [Use the approved endpoint](REQUIREMENTS.md#req-proxy-endpoint) | [Proxy composition] | [Forward target] | [Forward checks], [Proxy dispatch] | Planned |
| [Keep services independent](REQUIREMENTS.md#req-proxy-service) | [Proxy composition], [Worker selection] | [Reverse service] | [Proxy checks] | Planned |
| [Honor the selected service](REQUIREMENTS.md#req-proxy-choice) | [Proxy composition], [Typed route] | [Reverse service], [Cancel proxy dispatch] | [Service choice], [Proxy dispatch] | Planned |
| [Withdraw a pending proxy request](REQUIREMENTS.md#req-proxy-withdraw) | [Proxy composition], [Validation], [Pool ownership] | [Cancel proxy dispatch] | [Proxy dispatch] | Planned |
| [Check cancellation before dispatch](REQUIREMENTS.md#req-proxy-dispatch) | [Proxy composition], [Pool ownership], [Pool admission] | [Cancel proxy dispatch] | [Proxy dispatch], [Wait cleanup] | Planned |
| [Return the matching response](REQUIREMENTS.md#req-proxy-response) | [Proxy composition], [Pool ownership] | [Forward target], [Reverse service], [Body transfer] | [Proxy checks], [Reply correlation], [Response ownership] | Planned |
| [Handle a missing request report](REQUIREMENTS.md#req-proxy-report-loss) | [Proxy composition] | [Reverse service] | [Reply correlation] | Planned |
| [Drain a later response first](REQUIREMENTS.md#req-proxy-response-order) | [Proxy composition] | [Reverse service], [Body transfer] | [Response order], [Response ownership] | Planned |
| [Finish beside a stalled response](REQUIREMENTS.md#req-proxy-body-progress) | [Proxy composition], [Shared processing] | [Body transfer] | [Independent bodies], [Response order] | Planned |
| [Start reading a streaming response](REQUIREMENTS.md#req-proxy-reader) | [Proxy composition] | [Body transfer] | [Proxy checks], [Response ownership] | Planned |
| [Bound live transfers](REQUIREMENTS.md#req-proxy-transfer) | [Proxy composition] | [Body transfer], [Proxy duplex], [Proxy shutdown] | [Proxy checks], [Response ownership], [Duplex checks], [Proxy drain] | Planned |
| [Serve an early response](REQUIREMENTS.md#req-proxy-duplex) | [Proxy composition] | [Proxy duplex] | [Duplex checks] | Planned |
| [Stop an interrupted transfer](REQUIREMENTS.md#req-proxy-stop) | [Proxy composition] | [Body transfer], [Proxy duplex], [Proxy shutdown] | [Proxy checks], [Response ownership], [Duplex checks], [Proxy drain] | Planned |
| [Stop accepting proxy requests](REQUIREMENTS.md#req-proxy-intake) | [Proxy composition], [Shared processing], [Pool close] | [Proxy shutdown] | [Proxy drain] | Planned |
| [Drain responses during shutdown](REQUIREMENTS.md#req-proxy-drain) | [Proxy composition], [Pool close] | [Proxy shutdown] | [Proxy drain] | Planned |

### Remote retry {.traceability}

[Decide whether to retry a remote request](REQUIREMENTS.md#need-remote-retry) · [Planned workflow](TESTING.md#test-remote-retry "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Report where dispatch failed](REQUIREMENTS.md#req-report-where-dispatch-failed) | [Service boundaries] | [Retry decision] | [Retry checks] | Planned |
| [Identify an unsent request](REQUIREMENTS.md#req-identify-an-unsent-request) | [Service boundaries] | [Retry decision] | [Retry checks] | Planned |
| [Recognize a remote refusal](REQUIREMENTS.md#req-recognize-a-remote-refusal) | [Service boundaries] | [Retry decision] | [Retry checks] | Planned |
| [Distinguish acceptance from completion](REQUIREMENTS.md#req-distinguish-acceptance-from-completion) | [Service boundaries] | [Retry decision] | [Retry checks] | Planned |
| [Report an uncertain remote outcome](REQUIREMENTS.md#req-report-an-uncertain-remote-outcome) | [Service boundaries] | [Retry decision] | [Retry checks] | Planned |
| [Retry a remote request safely](REQUIREMENTS.md#req-retry-a-remote-request-safely) | [Service boundaries] | [Retry decision] | [Retry checks] | Planned |
| [Avoid an unsafe retry](REQUIREMENTS.md#req-avoid-an-unsafe-retry) | [Service boundaries] | [Retry decision] | [Retry checks] | Planned |

### Remote workers {.traceability}

[Share worker capacity across gateways](REQUIREMENTS.md#need-remote-workers) · [Planned workflow](TESTING.md#test-remote-workers "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Choose an available remote worker](REQUIREMENTS.md#req-choose-an-available-remote-worker) | [Service boundaries] | [Worker loss] | [Loss checks] | Planned |
| [Skip a departed worker](REQUIREMENTS.md#req-skip-a-departed-worker) | [Service boundaries] | [Worker loss] | [Loss checks] | Planned |
| [Enforce a shared worker limit](REQUIREMENTS.md#req-enforce-a-shared-worker-limit) | [Service boundaries] | [Worker loss] | [Loss checks] | Planned |
| [Account for a job after worker loss](REQUIREMENTS.md#req-account-for-a-job-after-worker-loss) | [Service boundaries] | [Worker loss] | [Loss checks] | Planned |
| [Avoid duplicate work after worker loss](REQUIREMENTS.md#req-avoid-duplicate-work-after-worker-loss) | [Service boundaries] | [Worker loss] | [Loss checks] | Planned |

### Partition handoff {.traceability}

[Keep related work in order when its owner changes](REQUIREMENTS.md#need-partition-handoff) · [Planned workflow](TESTING.md#test-partition-handoff "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Agree on a key’s owner](REQUIREMENTS.md#req-agree-on-a-keys-owner) | [Service boundaries] | [Transfer key] | [Handoff checks] | Planned |
| [Preserve key order during handoff](REQUIREMENTS.md#req-preserve-key-order-during-handoff) | [Service boundaries] | [Transfer key] | [Handoff checks] | Planned |
| [Protect the new owner’s result](REQUIREMENTS.md#req-protect-the-new-owners-result) | [Service boundaries] | [Transfer key] | [Handoff checks] | Planned |
| [Keep other keys moving](REQUIREMENTS.md#req-keep-other-keys-moving) | [Service boundaries] | [Transfer key] | [Handoff checks] | Planned |

## Diagnostics and performance

### Diagnostics {.traceability}

[Diagnose failures and trace cleanup across tasks](REQUIREMENTS.md#need-diagnostics) · [Diagnose a report](TESTING.md#diagnostic-checks "Validates") · [Trace cleanup](TESTING.md#trace-checks "Validates") · [Choose exports](TESTING.md#export-checks "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Identify the source of a failure](REQUIREMENTS.md#req-report-typed-failure) | [Observation wiring], [Outcome origin], [Job boundary], [Stream diagnostics] | [Diagnose failure], [Diagnose worker] | [Completion origin], [Job outcomes], [Diagnostic checks] | Planned |
| [Exclude raw log entries by default](REQUIREMENTS.md#req-exclude-raw-log-entries-by-default) | [Stream diagnostics] | [Diagnose failure] | [Diagnostic checks] | Planned |
| [Locate a failure across tasks](REQUIREMENTS.md#req-locate-a-failure-across-tasks) | [Stream diagnostics] | [Diagnose failure], [Diagnose worker], [Parent trace], [Trace cleanup] | [Diagnostic checks], [Trace checks] | Planned |
| [Preserve the submitting context](REQUIREMENTS.md#req-preserve-parent-trace) | [Stream diagnostics], [Pool ownership], [Job boundary] | [Parent trace] | [Submission start], [Trace checks] | Planned |
| [Close each trace once](REQUIREMENTS.md#req-close-each-trace-once) | [Stream diagnostics] | [Trace cleanup] | [Trace checks] | Planned |
| [Confirm cleanup after a stop request](REQUIREMENTS.md#req-trace-cleanup-exit) | [Stream diagnostics], [Terminal accounting] | [Trace cleanup] | [Trace checks], [Final counts] | Planned |
| [Control diagnostics per application](REQUIREMENTS.md#req-control-diagnostics-per-application) | [Stream diagnostics] | [Isolate settings] | [Export checks] | Planned |
| [Keep shared pool diagnostics separate](REQUIREMENTS.md#req-pool-diagnostic-scope) | [Stream diagnostics], [Observation wiring], [Load balancing] | [Parent trace], [Isolate settings] | [Trace checks], [Export checks] | Planned |
| [Choose logs and traces independently](REQUIREMENTS.md#req-select-diagnostics) | [Stream diagnostics] | [Isolate settings], [Export diagnostics] | [Export checks] | Planned |
| [Preserve behavior under diagnostics](REQUIREMENTS.md#req-passive-diagnostics) | [Stream diagnostics] | [Export diagnostics] | [Export checks] | Planned |
| [Keep processing during export failure](REQUIREMENTS.md#req-isolate-export-failure) | [Observation wiring], [Stream diagnostics] | [Export diagnostics] | [Diagnostic checks], [Export checks] | Planned |

### Performance {.traceability}

[Measure the cost of concurrency](REQUIREMENTS.md#need-performance) · [Caller workflow](TESTING.md#case-performance "Validates") · [v0.11.0](../CHANGELOG.md#run-more-than-one-request-at-once "Addresses")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Measure the cost of a single graph request](REQUIREMENTS.md#req-measure-the-cost-of-a-single-graph-request) | [Cost comparisons] | [Graph workload] · [v0.11.0] | [Singleton timings] | Partial. v0.13.0 timings only. Repeat for `DagHandlers`. |
| [Compare throughput and memory use](REQUIREMENTS.md#req-compare-throughput-and-memory-use) | [Cost comparisons] | [Stream workload] · [v0.3.0] | [Stream comparison], [Measurement method](TESTING.md#compare-stream-costs "Verifies") | Documented |
| [Compare graph concurrency limits](REQUIREMENTS.md#req-compare-graph-concurrency-limits) | [Cost comparisons] | [Graph workload] · [v0.11.0] | [Overlap timings] | Partial. v0.13.0 timings only. Repeat for `DagHandlers`. |
| [Measure group overhead](REQUIREMENTS.md#req-measure-group-overhead) | [Cost comparisons] | [Group workload] | [Fork baseline] | Documented |

## Other proposals

### Named results {#named-results .traceability}

[Adapt results to named fields](REQUIREMENTS.md#need-named-results) · [Proposed workflow](TESTING.md#named-result-checks "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Select equal results by role](REQUIREMENTS.md#req-label-graph-outputs) | [Named result adapter] | [Name graph results] | [Named result checks] | Planned |
| [Reject a missing or ambiguous field](REQUIREMENTS.md#req-reject-graph-fields) | [Named result adapter] | [Name graph results] | [Named result checks] | Planned |

[Named result adapter]: DESIGN.md#named-result-adapter "Realizes"
[Named result checks]: TESTING.md#named-result-checks "Verifies"
[Name graph results]: ROADMAP.md#name-graph-results "Addresses"

### Conversion {.traceability}

[Convert an input before handing it to a handler](REQUIREMENTS.md#need-conversion) · [Planned workflow](TESTING.md#conversion "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Pass a converted value to the next handler](REQUIREMENTS.md#req-convert-handler-input) | [Conversion rule] | [Convert input] | [Conversion checks] | Planned |
| [Preserve a conversion failure](REQUIREMENTS.md#req-preserve-conversion-error) | [Conversion rule] | [Convert input] | [Conversion checks] | Planned |

### Image approval {#build-approval .traceability}

[Approve the image built for this release](REQUIREMENTS.md#need-build-approval) · [Planned workflow](TESTING.md#build-approval "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Isolate concurrent release runs](REQUIREMENTS.md#req-isolate-build-runs) | [Build ownership] | [Isolate releases] | [Run isolation] | Planned |
| [Keep build resources through the last tool call](REQUIREMENTS.md#req-retain-build-resources) | [Build ownership] | [Isolate releases] | [Run isolation] | Planned |
| [Check one build without Docker](REQUIREMENTS.md#req-check-image-in-memory) | [Image providers] | [In-memory checks] | [Image checks] | Planned |
| [Publish a release without external tools](REQUIREMENTS.md#req-publish-image-in-memory) | [Image providers] | [In-memory release] | [Image checks] | Planned |
| [Identify a failed build operation](REQUIREMENTS.md#req-preserve-build-failure) | [Image providers] | [Service failures] | [Image checks] | Planned |
| [Reject receipts for another image](REQUIREMENTS.md#req-approve-original-image) | [Image providers] | [Original image] | [Image checks] | Planned |

### Build requests {.traceability}

[Choose the build profile and release destination](REQUIREMENTS.md#need-build-requests) · [Planned workflow](TESTING.md#build-requests "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Run the CLI in both profiles](REQUIREMENTS.md#req-run-image-cli) | [Build profiles] | [Image CLI] | [Profile checks] | Planned |
| [Distinguish Debug and Release images](REQUIREMENTS.md#req-distinguish-image-contents) | [Build profiles] | [Image CLI] | [Profile checks] | Planned |
| [Reject a blank build source](REQUIREMENTS.md#req-reject-blank-build-source) | [Build profiles] | [Typed build] | [Profile checks] | Planned |
| [Select the requested build pipeline](REQUIREMENTS.md#req-dispatch-build-request) | [Build profiles] | [Typed build] | [Profile checks] | Planned |
| [Skip reporting a failed build](REQUIREMENTS.md#req-skip-failed-build-report) | [Build profiles] | [Typed build] | [Profile checks] | Planned |
| [Keep a signed artifact locally](REQUIREMENTS.md#req-keep-local-signature) | [Build destinations] | [Local release] | [Destination checks] | Planned |
| [Publish the staged image](REQUIREMENTS.md#req-publish-staged-release) | [Build destinations] | [Local release] | [Destination checks] | Planned |
| [Account for artifacts after a release failure](REQUIREMENTS.md#req-account-for-staged-artifacts) | [Build destinations] | [Local release] | [Destination checks] | Planned |
| [Choose the first compatible image format](REQUIREMENTS.md#req-choose-registry-format) | [Build destinations] | [Registry formats] | [Destination checks] | Planned |
| [Report incompatible image formats](REQUIREMENTS.md#req-reject-registry-formats) | [Build destinations] | [Registry formats] | [Destination checks] | Planned |
| [Return one outcome per build request](REQUIREMENTS.md#req-order-build-outcomes) | [Build admission] | [Build batch] | [Batch checks] | Planned |
| [Bound build requests independently of image checks](REQUIREMENTS.md#req-bound-build-requests) | [Build admission] | [Build batch] | [Batch checks] | Planned |

### Run history and recovery {#workflow-recovery .traceability}

[Track and resume a workflow across attempts](REQUIREMENTS.md#need-workflow-recovery) · [Planned workflow](TESTING.md#workflow-recovery "Validates")

| Requirement | Design | Task or implementation | Verification | Status |
| --- | --- | --- | --- | --- |
| [Keep each run’s history separate](REQUIREMENTS.md#req-isolate-run-history) | [Run history] | [Run events] | [History checks] | Planned |
| [Record one terminal event per run](REQUIREMENTS.md#req-finish-run-history) | [Run history] | [Run events] | [History checks] | Planned |
| [Bound retries of transient failures](REQUIREMENTS.md#req-limit-workflow-attempts) | [Run history] | [Retry operation] | [History checks] | Planned |
| [Stop retries on permanent failure or cancellation](REQUIREMENTS.md#req-stop-workflow-retries) | [Run history] | [Retry operation] | [History checks] | Planned |
| [Resume from the last saved step](REQUIREMENTS.md#req-resume-saved-step) | [Checkpoint policy] | [Resume workflow] | [Replay checks] | Planned |
| [Avoid duplicate effects during recovery](REQUIREMENTS.md#req-account-for-unconfirmed-effect) | [Checkpoint policy] | [Resume workflow] | [Replay checks] | Planned |

[Promotion release]: ../CHANGELOG.md#reuse-borrowed-checks-and-defaults "Delivers"
[Ordered match release]: ../CHANGELOG.md#choose-the-first-matching-handler "Delivers"
[Named route release]: ../CHANGELOG.md#route-a-live-feed-to-bounded-named-outputs "Delivers"
[Final closure release]: ../CHANGELOG.md#stop-intake-when-the-last-output-closes "Delivers"
[Route cancellation release]: ../CHANGELOG.md#cancel-a-route-and-collect-its-outcome-once "Delivers"
[Partition release]: ../CHANGELOG.md#partition-by-a-stable-key "Delivers"
[Publishing release]: ../CHANGELOG.md#publish-revisions-through-named-and-keyed-outputs "Delivers"
[v0.12.0]: ../CHANGELOG.md#connect-two-stages-with-a-bounded-queue "Delivers"
[v0.11.0]: ../CHANGELOG.md#run-more-than-one-request-at-once "Delivers"
[v0.10.0]: ../CHANGELOG.md#stream-native-combinators-and-pipelines "Delivers"
[v0.9.0]: ../CHANGELOG.md#combinators "Delivers"
[v0.8.0]: ../CHANGELOG.md#graphs-on-workers "Delivers"
[v0.7.0]: ../CHANGELOG.md#composable-concurrency "Delivers"
[v0.6.0]: ../CHANGELOG.md#graph-handlers "Delivers"
[v0.5.0]: ../CHANGELOG.md#blocking-work-and-runtime-adapters "Delivers"
[v0.4.0]: ../CHANGELOG.md#handler-operations "Delivers"
[v0.3.0]: ../CHANGELOG.md#run-handlers-as-separate-tasks "Delivers"
[v0.2.0]: ../CHANGELOG.md#join-handlers-inline "Delivers"
[v0.1.0]: ../CHANGELOG.md#spawn-and-cancel-tasks "Delivers"
[Queue release]: ../CHANGELOG.md#declare-a-reusable-pipeline "Delivers"

[Workflow runs]: TESTING.md#log-and-file-workflows "Validates"

[Admission]: DESIGN.md#admit-individual-stream-items "Realizes"
[Batch drop]: DESIGN.md#stop-consuming-a-stream-of-batches "Realizes"
[Batch execution]: DESIGN.md#shared-execution-for-finite-inputs "Realizes"
[Batch handoff]: DESIGN.md#hand-a-completed-batch-to-a-bounded-receiver "Realizes"
[Blocking work]: DESIGN.md#blocking-work "Realizes"
[Branch execution]: DESIGN.md#one-input-per-handler "Realizes"
[Variant routing]: DESIGN.md#dispatch-by-variant "Realizes"
[Borrowed promotions]: DESIGN.md#borrowed-promotions "Realizes"
[Borrowed execution]: DESIGN.md#borrowed-execution "Realizes"
[Ordered match]: DESIGN.md#ordered-match "Realizes"
[Typed route]: DESIGN.md#typed-route "Realizes"
[Stream reuse]: DESIGN.md#route-reuse "Realizes"
[Route outcome]: DESIGN.md#route-outcome "Realizes"
[Route composition]: DESIGN.md#route-composition "Realizes"
[Typed partitions]: DESIGN.md#typed-partitions "Realizes"
[Output identity]: DESIGN.md#observed-output-identity "Realizes"
[Capacity observation]: DESIGN.md#capacity-observation "Realizes"
[Observation wiring]: DESIGN.md#observation-wiring "Realizes"
[Worker selection]: DESIGN.md#worker-selection "Realizes"
[Stream diagnostics]: DESIGN.md#stream-diagnostics "Realizes"
[Load measurement]: DESIGN.md#load-measurement "Realizes"
[Outcome origin]: DESIGN.md#outcome-origin "Realizes"
[Terminal accounting]: DESIGN.md#terminal-accounting "Realizes"
[Map slots]: DESIGN.md#explain-occupied-map-slots "Realizes"
[Load balancing]: DESIGN.md#load-balancing "Realizes"
[Branch selection]: DESIGN.md#choosing-one-branch "Realizes"
[Build admission]: DESIGN.md#build-admission "Realizes"
[Build destinations]: DESIGN.md#build-destinations "Realizes"
[Build ownership]: DESIGN.md#build-ownership "Realizes"
[Build profiles]: DESIGN.md#build-profiles "Realizes"
[Cancellation]: DESIGN.md#cancellation-and-owner-drop "Realizes"
[Checkpoint policy]: DESIGN.md#checkpoint-replay "Realizes"
[Bounded composition]: DESIGN.md#bounded-composition "Realizes"
[Capacity rules]: DESIGN.md#bounded-processing "Realizes"
[Connection delivery]: DESIGN.md#connection-admission-and-delivery "Realizes"
[Connection progress]: DESIGN.md#owned-stage-progress "Realizes"
[Conversion rule]: DESIGN.md#conversion-and-error-lifting "Realizes"
[Cost comparisons]: DESIGN.md#measuring-the-effect-of-a-limit "Realizes"
[Drain]: DESIGN.md#reading-and-waiting "Realizes"
[Execution policy]: DESIGN.md#choosing-execution-policy "Realizes"
[Forking]: DESIGN.md#fork-owned-tasks "Realizes"
[Group selection]: DESIGN.md#selecting-execution-for-a-parallel-group "Realizes"
[Image providers]: DESIGN.md#image-approval "Realizes"
[Limit scope]: DESIGN.md#scope-of-concurrency-limits "Realizes"
[Map admission]: DESIGN.md#admission-errors-and-drop "Realizes"
[Observation]: DESIGN.md#observing-stream-progress "Realizes"
[Package boundaries]: DESIGN.md#dependency-direction-and-ownership "Realizes"
[Peer shutdown]: DESIGN.md#stage-failure-and-early-exit "Realizes"
[Pipe handoff]: DESIGN.md#one-input-through-a-pipe-or-across-branches "Realizes"
[Pool ownership]: DESIGN.md#worker-pool-ownership "Realizes"
[Job boundary]: DESIGN.md#job-boundary "Realizes"
[Pool admission]: DESIGN.md#pool-admission "Realizes"
[Pool close]: DESIGN.md#close-worker-pool "Realizes"
[Provider contracts]: DESIGN.md#provider-contracts "Realizes"
[Publishing]: DESIGN.md#publish-into-a-stream-or-router "Realizes"
[Queue recovery]: DESIGN.md#durable-queue-recovery "Realizes"
[Run history]: DESIGN.md#workflow-history "Realizes"
[Sequential operations]: DESIGN.md#combining-inputs-searching-and-running-effects "Realizes"
[Proxy composition]: DESIGN.md#proxy-composition "Realizes"
[Service boundaries]: DESIGN.md#work-across-service-instances "Realizes"
[Shared processing]: DESIGN.md#shared-bounded-processing "Realizes"
[Source compatibility]: DESIGN.md#source-compatibility "Realizes"
[Stage setup]: DESIGN.md#build-once-and-handle-each-item "Realizes"
[Stream composition]: DESIGN.md#where-to-compose "Realizes"
[Stream inputs]: DESIGN.md#stream-inputs "Realizes"
[Typed queue]: DESIGN.md#stream-queue "Realizes"
[Tag dispatch]: DESIGN.md#bind-a-value-to-its-context "Realizes"
[Task outcomes]: DESIGN.md#cancellation-and-outcomes "Realizes"
[Task ownership]: DESIGN.md#tasks-and-ownership "Realizes"
[Validation]: DESIGN.md#validating-before-a-pipe-continues "Realizes"
[Worker transfers]: DESIGN.md#borrowing-errors-and-worker-boundaries "Realizes"
[Workspace]: DESIGN.md#current-concurrency-workspace "Realizes"

[Count exits]: ROADMAP.md#count-exits "Addresses"
[Count skips]: ROADMAP.md#count-skips "Addresses"
[Queue wait]: ROADMAP.md#queue-wait "Addresses"
[Record queue]: ROADMAP.md#record-queue "Addresses"
[Measure partitions]: ROADMAP.md#measure-partitions "Addresses"
[Count route reads]: ROADMAP.md#count-route-reads "Addresses"
[Read delivery]: ROADMAP.md#read-delivery "Addresses"
[Read capacity]: ROADMAP.md#read-capacity "Addresses"
[Observe closure]: ROADMAP.md#observe-closure "Addresses"
[Compare consumers]: ROADMAP.md#compare-consumers "Addresses"
[Recheck slot]: ROADMAP.md#recheck-slot "Addresses"
[Health recovery]: ROADMAP.md#health-recovery "Addresses"
[Diagnose worker]: ROADMAP.md#diagnose-worker "Addresses"
[Export diagnostics]: ROADMAP.md#export-diagnostics "Addresses"
[Measure route]: ROADMAP.md#measure-route "Addresses"
[Drop pool]: ROADMAP.md#drop-pool "Addresses"
[Pool failure]: ROADMAP.md#pool-failure "Addresses"
[Refuse feed]: ROADMAP.md#refuse-feed "Addresses"
[Recover routed feed]: ROADMAP.md#recover-routed-feed "Addresses"
[Submit from handler]: ROADMAP.md#submit-from-handler "Addresses"
[Stop feed]: ROADMAP.md#stop-feed "Addresses"
[Key health]: ROADMAP.md#key-health "Addresses"
[Bound backlog]: ROADMAP.md#queue-limits "Addresses"
[Build batch]: ROADMAP.md#report-batch-builds "Addresses"
[Close the pool]: ROADMAP.md#pool-closure "Addresses"
[Convert input]: ROADMAP.md#convert-value "Addresses"
[Count jobs]: ROADMAP.md#count-jobs "Addresses"
[Diagnose failure]: ROADMAP.md#diagnose-report "Addresses"
[Identify limits]: ROADMAP.md#identify-limits "Addresses"
[Image CLI]: ROADMAP.md#run-image-cli "Addresses"
[In-memory checks]: ROADMAP.md#check-image-without-docker "Addresses"
[In-memory release]: ROADMAP.md#publish-in-memory "Addresses"
[Isolate releases]: ROADMAP.md#isolate-build-runs "Addresses"
[Isolate settings]: ROADMAP.md#independent-settings "Addresses"
[Local release]: ROADMAP.md#keep-signed-release "Addresses"
[Original image]: ROADMAP.md#approve-original-image "Addresses"
[Other keys]: ROADMAP.md#other-keys "Addresses"
[Parent trace]: ROADMAP.md#parent-trace "Addresses"
[Recover claim]: ROADMAP.md#queue-crash "Addresses"
[Recover receipt]: ROADMAP.md#queue-receipt "Addresses"
[Registry formats]: ROADMAP.md#negotiate-registry-formats "Addresses"
[Resume workflow]: ROADMAP.md#resume-checkpoint "Addresses"
[Forward target]: ROADMAP.md#proxy-forward "Addresses"
[Reverse service]: ROADMAP.md#proxy-reverse "Addresses"
[Cancel proxy dispatch]: ROADMAP.md#proxy-cancel-dispatch "Addresses"
[Body transfer]: ROADMAP.md#proxy-body "Addresses"
[Proxy shutdown]: ROADMAP.md#proxy-shutdown "Addresses"
[Proxy duplex]: ROADMAP.md#proxy-duplex "Addresses"
[Retry decision]: ROADMAP.md#remote-retry "Addresses"
[Retry operation]: ROADMAP.md#retry-operation "Addresses"
[Rotate workers]: ROADMAP.md#rotate-workers "Addresses"
[Measure load]: ROADMAP.md#measure-load "Addresses"
[Balance feed]: ROADMAP.md#balance-feed "Addresses"
[Worker health]: ROADMAP.md#worker-health "Addresses"
[Least loaded]: ROADMAP.md#least-loaded "Addresses"
[Run events]: ROADMAP.md#read-run-history "Addresses"
[Serialize jobs]: ROADMAP.md#serialize-jobs "Addresses"
[Service failures]: ROADMAP.md#preserve-service-failures "Addresses"
[Share capacity]: ROADMAP.md#pool-capacity "Addresses"
[Stop consumer]: ROADMAP.md#queue-shutdown "Addresses"
[Trace cleanup]: ROADMAP.md#trace-cleanup "Addresses"
[Transfer key]: ROADMAP.md#partition-handoff "Addresses"
[Typed build]: ROADMAP.md#select-build-profile "Addresses"
[Worker loss]: ROADMAP.md#remote-workers "Addresses"

[Accumulator]: ../crates/main/cgp-handler-extra/src/accumulate.rs "Implements"
[Batch collector]: ../crates/main/cgp-concurrency/src/batch/mod.rs "Implements"
[Batch dispatcher]: ../crates/main/cgp-concurrency/src/batch/mod.rs "Implements"
[Batch selection]: ../crates/main/cgp-concurrency/src/batch/filter_map.rs "Implements"
[Blocking API]: ../crates/rtes/cgp-concurrency-runtime/src/blocking.rs "Implements"
[Blocking pool]: ../crates/rtes/cgp-concurrency-runtime/src/blocking_executor.rs "Implements"
[Borrowed adapters]: ../crates/main/cgp-handler-extra/src/borrowed.rs "Implements"
[Branch]: ../crates/main/cgp-handler-extra/src/branch.rs "Implements"
[Connection binding]: ../crates/main/cgp-concurrency/src/stream/connection/execution.rs "Implements"
[Context binding]: ../crates/main/cgp-concurrency/src/executor/context.rs "Implements"
[Dual input]: ../crates/tests/cgp-concurrency-tests/examples/stream_fold/main.rs "Implements"
[Executors]: ../crates/main/cgp-concurrency/src/executor/mod.rs "Implements"
[Facade features]: ../crates/main/cgp-concurrency/Cargo.toml "Implements"
[File read]: ../crates/main/cgp-concurrency/examples/unblock.rs "Implements"
[Flat map]: ../crates/main/cgp-concurrency/examples/flat_map/main.rs "Implements"
[For each]: ../crates/main/cgp-concurrency/examples/for_each/main.rs "Implements"
[Fork]: ../crates/main/cgp-concurrency/src/fork/mod.rs "Implements"
[Fork admission]: ../crates/main/cgp-concurrency/src/fork/tasks.rs "Implements"
[Graph workload]: https://github.com/anrim/cgp-concurrency/blob/4a43d9e7122ef0c324e8834f0d84a7444d78b03f/crates/tests/cgp-concurrency-tests/benches/mapped_graphs.rs "Implements"
[Group admission]: ../crates/main/cgp-concurrency/src/fork/spawn.rs "Implements"
[Group workload]: ../crates/tests/cgp-concurrency-tests/benches/task_batches.rs "Implements"
[Handler crate]: ../crates/main/cgp-handler-extra/Cargo.toml "Implements"
[Handler group]: ../crates/main/cgp-concurrency/src/group/mod.rs "Implements"
[Inline]: ../crates/main/cgp-concurrency/src/stream/connection.rs "Implements"
[Inline dispatch]: ../crates/main/cgp-concurrency/src/executor/mod.rs "Implements"
[Join]: ../crates/main/cgp-concurrency/src/join.rs "Implements"
[Keep]: ../crates/main/cgp-handler-extra/src/keep.rs "Implements"
[Live dispatcher]: ../crates/main/cgp-concurrency/src/stream.rs "Implements"
[Queue provider]: ../crates/main/cgp-concurrency/src/stream/queue.rs "Implements"
[Log command]: ../crates/tests/cgp-concurrency-tests/examples/http_logs/command.rs "Implements"
[Macro exports]: ../crates/main/cgp-concurrency/src/lib.rs "Implements"
[Match cases]: ../crates/main/cgp-handler-extra/src/match_handlers.rs "Implements"
[Keyed partition]: ../crates/main/cgp-concurrency/src/stream/partition.rs "Implements"
[Revision publisher]: ../crates/main/cgp-concurrency/examples/publish_revisions.rs "Implements"
[Named route]: ../crates/main/cgp-concurrency/src/stream/route.rs "Implements"
[Route variants]: ../crates/main/cgp-concurrency/examples/route_events.rs "Implements"
[Offload]: ../crates/rtes/cgp-concurrency-runtime/src/offload.rs "Implements"
[Owned predicate]: ../crates/main/cgp-handler-extra/src/keep.rs "Implements"
[Owned stages]: ../crates/main/cgp-concurrency/src/stream/connection/owned.rs "Implements"
[Output delivery]: ../crates/main/cgp-concurrency/src/stream/connection/owned/delivery.rs "Implements"
[Parallel group]: ../crates/main/cgp-concurrency/src/parallel.rs "Implements"
[Parallel policy]: ../crates/main/cgp-concurrency/src/parallel.rs "Implements"
[Partition]: ../crates/main/cgp-concurrency/examples/partition/main.rs "Implements"
[Prelude]: ../crates/main/cgp-concurrency/src/prelude.rs "Implements"
[Publishing fixture]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs "Implements"
[Search]: ../crates/main/cgp-handler-extra/src/search.rs "Implements"
[Stream adapters]: ../crates/main/cgp-handler-extra/src/stream.rs "Implements"
[Forwarding stage]: ../crates/main/cgp-handler-extra/src/stream/forward.rs "Implements"
[Pipe setup]: ../crates/main/cgp-handler-extra/src/stream/pipe.rs "Implements"
[Stream cancellation]: ../crates/main/cgp-concurrency/src/stream/cancellation.rs "Implements"
[Stream admission]: ../crates/main/cgp-concurrency/src/stream/admission.rs "Implements"
[Map dispatch]: ../crates/main/cgp-concurrency/src/stream/dispatch.rs "Implements"
[Stream lifecycle]: ../crates/main/cgp-concurrency/src/stream/lifecycle.rs "Implements"
[Stream workload]: ../crates/tests/cgp-concurrency-tests/benches/stream_reports.rs "Implements"
[Task completion]: ../crates/rtes/cgp-concurrency-runtime/src/completion.rs "Implements"
[Task control]: ../crates/rtes/cgp-concurrency-runtime/src/control.rs "Implements"
[Task dispatch]: ../crates/main/cgp-concurrency/src/executor/task.rs "Implements"
[Task outcome]: ../crates/rtes/cgp-concurrency-runtime/src/outcome.rs "Implements"
[Task spawners]: ../crates/rtes/cgp-concurrency-runtime/src/spawn.rs "Implements"
[Token]: ../crates/rtes/cgp-concurrency-runtime/src/cancellation.rs "Implements"
[Validate]: ../crates/main/cgp-handler-extra/src/validate.rs "Implements"
[Worker handlers]: ../crates/main/cgp-concurrency/src/send_handler.rs "Implements"
[Zip]: ../crates/main/cgp-concurrency/examples/zip/main.rs "Implements"

[Admission cases]: ../crates/tests/cgp-concurrency-tests/tests/fork_handlers/admission.rs "Verifies"
[Admission checks]: TESTING.md#admission-and-cleanup "Verifies"
[Application clones]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs "Verifies"
[Batch checks]: TESTING.md#build-batch "Verifies"
[Batch unit tests]: ../crates/main/cgp-concurrency/src/batch/mod.rs "Verifies"
[Blocking admission]: ../crates/rtes/cgp-concurrency-runtime/src/offload.rs "Verifies"
[Borrowed result]: ../crates/tests/cgp-concurrency-tests/tests/blocking/native.rs "Verifies"
[Branch errors]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/branch_errors.rs "Verifies"
[Branch tests]: ../crates/main/cgp-handler-extra/tests/branch.rs "Verifies"
[Capacity checks]: TESTING.md#bounded-processing-comparison "Verifies"
[Cleanup]: TESTING.md#cancellation-and-owner-drop "Verifies"
[Closure bounds]: ../crates/tests/cgp-concurrency-tests/README.md#check-the-unblock-bounds "Verifies"
[Collection cases]: ../crates/tests/cgp-concurrency-tests/tests/map_collections.rs "Verifies"
[Command calls]: ../crates/tests/cgp-concurrency-tests/examples/http_logs/tests/command.rs "Verifies"
[Command doctests]: ../crates/tests/cgp-concurrency-tests/README.md#dispatch-a-raw-log-command "Verifies"
[Compiler matrix]: ../.github/workflows/tests.yml "Verifies"
[Compose streams]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/composition.rs "Verifies"
[Composed search]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/search.rs "Verifies"
[Construction]: ../crates/tests/cgp-concurrency-tests/benches/README.md#stream-construction "Verifies"
[Consumer builds]: ../scripts/check-facade-features.sh "Verifies"
[Consumer checks]: TESTING.md#consumer-exit "Verifies"
[Conversion checks]: TESTING.md#conversion "Verifies"
[Destination checks]: TESTING.md#build-destinations "Verifies"
[Dual source]: ../crates/tests/cgp-concurrency-tests/examples/stream_fold/tests.rs "Verifies"
[Executor loss]: ../crates/tests/cgp-concurrency-tests/tests/task_ownership/executor_loss.rs "Verifies"
[Executor type checks]: ../crates/main/cgp-concurrency/src/executor/mod.rs "Verifies"
[Facade folds]: ../crates/tests/cgp-concurrency-tests/tests/facade/accumulate.rs "Verifies"
[Failure positions]: ../crates/main/cgp-concurrency/examples/for_each/tests.rs "Verifies"
[File expansion]: ../crates/main/cgp-concurrency/examples/flat_map/tests.rs "Verifies"
[Filter cases]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators.rs "Verifies"
[First poll]: ../crates/tests/cgp-concurrency-tests/tests/facade/handler_streams.rs "Verifies"
[Fold cases]: ../crates/main/cgp-handler-extra/tests/accumulate.rs "Verifies"
[Fork baseline]: ../crates/tests/cgp-concurrency-tests/benches/README.md#fork-handlers-baseline "Verifies"
[Fork cases]: ../crates/tests/cgp-concurrency-tests/tests/fork_handlers.rs "Verifies"
[Fork unit tests]: ../crates/main/cgp-concurrency/src/fork/tests.rs "Verifies"
[Generic outcomes]: ../crates/tests/cgp-concurrency-tests/README.md#check-the-forkoutcomes-boundary "Verifies"
[Group cancellation]: ../crates/tests/cgp-concurrency-tests/tests/fork_handlers/cancellation.rs "Verifies"
[Group positions]: ../crates/main/cgp-concurrency/examples/partition/tests.rs "Verifies"
[Handoff checks]: TESTING.md#test-partition-handoff "Verifies"
[History checks]: TESTING.md#workflow-attempts "Verifies"
[Idle reader]: TESTING.md#owned-stage-progress "Verifies"
[Image checks]: TESTING.md#build-receipts "Verifies"
[Independent build]: TESTING.md#handler-extension-checks "Verifies"
[Inline checks]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/connection.rs "Verifies"
[Inline panic]: ../crates/tests/cgp-concurrency-tests/tests/typed_join.rs "Verifies"
[Join checks]: ../crates/main/cgp-concurrency/src/join.rs "Verifies"
[Join ordering]: ../crates/tests/cgp-concurrency-tests/tests/typed_join.rs "Verifies"
[Live map cases]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map.rs "Verifies"
[Local tasks]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/local.rs "Verifies"
[Loss checks]: TESTING.md#test-remote-workers "Verifies"
[Map checks]: TESTING.md#map-limits-and-delivery "Verifies"
[Map ownership]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership.rs "Verifies"
[Migration cases]: TESTING.md#stream-migration-coverage "Verifies"
[Native control]: ../crates/tests/cgp-concurrency-tests/tests/task_ownership/native_control.rs "Verifies"
[Nested limits]: ../crates/tests/cgp-concurrency-tests/tests/map_collections/admission.rs "Verifies"
[Observer bindings]: TESTING.md#observer-bindings "Verifies"
[Concurrent accounting]: TESTING.md#concurrent-accounting "Verifies"
[Observation costs]: TESTING.md#compare-stream-costs "Verifies"
[Completion origin]: TESTING.md#completion-origin "Verifies"
[Report checks]: TESTING.md#observed-report "Verifies"
[Observation checks]: TESTING.md#stream-observation "Verifies"
[Final count probe]: TESTING.md#final-count-probe "Verifies"
[Final count cost]: TESTING.md#final-count-cost "Verifies"
[Final counts]: TESTING.md#final-counts "Verifies"
[Delivery boundaries]: TESTING.md#delivery-boundaries "Verifies"
[Overlap timings]: https://github.com/anrim/cgp-concurrency/blob/4a43d9e7122ef0c324e8834f0d84a7444d78b03f/crates/tests/cgp-concurrency-tests/benches/README.md#overlapping-approvals "Verifies"
[Owned checks]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/connection/owned.rs "Verifies"
[Owned handoff]: ../crates/main/cgp-concurrency/src/stream/connection/owned.rs "Verifies"
[Owner scenarios]: ../crates/tests/cgp-concurrency-tests/tests/task_ownership/scenarios.rs "Verifies"
[Parallel cases]: ../crates/tests/cgp-concurrency-tests/tests/parallel.rs "Verifies"
[Policy selection]: ../crates/tests/cgp-concurrency-tests/tests/parallel.rs "Verifies"
[Policy type checks]: ../crates/main/cgp-concurrency/src/parallel.rs "Verifies"
[Pool lifecycle]: ../crates/tests/cgp-concurrency-tests/tests/blocking/lifecycle.rs "Verifies"
[Pool settings]: ../crates/tests/cgp-concurrency-tests/tests/blocking/configuration.rs "Verifies"
[Pool shutdown]: TESTING.md#worker-pool-shutdown "Verifies"
[Worker yield]: TESTING.md#worker-yield "Verifies"
[Admission races]: TESTING.md#pool-admission-races "Verifies"
[Affinity progress]: TESTING.md#affinity-progress "Verifies"
[Admission interruption]: TESTING.md#interrupt-admission "Verifies"
[Wait cleanup]: TESTING.md#losing-wait "Verifies"
[Close races]: TESTING.md#pool-close-races "Verifies"
[Pool dependencies]: TESTING.md#pool-dependencies "Verifies"
[Pool job type]: TESTING.md#pool-job-type "Verifies"
[Submission start]: TESTING.md#submission-start "Verifies"
[Admission costs]: TESTING.md#pool-admission-cost "Verifies"
[Limit costs]: TESTING.md#pool-limit-cost "Verifies"
[Pool failure checks]: TESTING.md#pool-failure-checks "Verifies"
[Pool startup]: TESTING.md#pool-startup "Verifies"
[Claim during loss]: TESTING.md#loss-during-admission "Verifies"
[Worker exit]: TESTING.md#pool-exit-checks "Verifies"
[Job isolation]: TESTING.md#job-isolation "Verifies"
[Job outcomes]: TESTING.md#job-outcomes "Verifies"
[Unclaimed reply]: TESTING.md#unclaimed-reply "Verifies"
[Predicate tests]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators.rs "Verifies"
[Producer checks]: TESTING.md#producer-failure "Verifies"
[Profile checks]: TESTING.md#build-profiles "Verifies"
[Queue occupancy]: ../crates/main/cgp-concurrency/src/stream/connection.rs "Verifies"
[Queue composition]: TESTING.md#queue-composition "Verifies"
[Two queues]: TESTING.md#two-queues-in-one-pipe "Verifies"
[Nested queue shutdown]: TESTING.md#shutdown-across-queued-stages "Verifies"
[Queue capacity checks]: TESTING.md#queue-capacity-lookup "Verifies"
[Typed map limits]: TESTING.md#independent-queue-map-limits "Verifies"
[Queue example]: ../crates/main/cgp-concurrency/examples/queue.rs "Verifies"
[Queue owner checks]: TESTING.md#queue-owner "Verifies"
[Queue intake cancellation]: TESTING.md#cancel-during-queue-intake "Verifies"
[Direct map cancellation]: TESTING.md#cancel-a-directly-attached-map "Verifies"
[Queue executors]: TESTING.md#queue-executors "Verifies"
[Queue selection]: TESTING.md#select-records-on-either-side-of-a-queue "Verifies"
[Queue source failure]: TESTING.md#queue-source-failure "Verifies"
[Queue handler failure]: TESTING.md#queue-handler-failure "Verifies"
[Races]: TESTING.md#competing-shutdown-causes "Verifies"
[Rejected input]: ../crates/tests/cgp-concurrency-tests/tests/facade/composition/validation.rs "Verifies"
[Replay checks]: TESTING.md#workflow-checkpoints "Verifies"
[Report doctest]: ../crates/main/cgp-concurrency/src/join.rs "Verifies"
[Restart checks]: TESTING.md#durable-queue-recovery "Verifies"
[Result type]: ../crates/main/cgp-concurrency/src/group/handlers.rs "Verifies"
[Proxy checks]: TESTING.md#proxy-checks "Verifies"
[Reply correlation]: TESTING.md#reply-correlation "Verifies"
[Service choice]: TESTING.md#service-choice "Verifies"
[Forward checks]: TESTING.md#forward-checks "Verifies"
[Proxy dispatch]: TESTING.md#proxy-dispatch "Verifies"
[Response ownership]: TESTING.md#response-ownership "Verifies"
[Response order]: TESTING.md#response-order "Verifies"
[Independent bodies]: TESTING.md#independent-bodies "Verifies"
[Proxy drain]: TESTING.md#proxy-drain "Verifies"
[Duplex checks]: TESTING.md#duplex-checks "Verifies"
[Routed feed checks]: TESTING.md#route-balance-checks "Verifies"
[Nested submission]: TESTING.md#nested-submission "Verifies"
[Retry checks]: TESTING.md#test-remote-retry "Verifies"
[Promotion checks]: TESTING.md#promotion-checks "Verifies"
[Borrowed result checks]: TESTING.md#promotion-result-checks "Verifies"
[Borrowed producer checks]: TESTING.md#promotion-producer-checks "Verifies"
[Promotion compatibility]: TESTING.md#promotion-compatibility "Verifies"
[Borrowed execution checks]: TESTING.md#borrowed-execution-checks "Verifies"
[Match checks]: TESTING.md#match-checks "Verifies"
[Match lifecycle]: TESTING.md#match-lifecycle "Verifies"
[Match types]: TESTING.md#match-types "Verifies"
[Match consumers]: TESTING.md#match-consumers "Verifies"
[Match transfer]: TESTING.md#match-transfer "Verifies"
[Route baseline]: TESTING.md#route-baseline "Verifies"
[Route checks]: TESTING.md#typed-route-checks "Verifies"
[Variant checks]: TESTING.md#variant-checks "Verifies"
[Named handoff]: TESTING.md#route-handoff "Verifies"
[Named closure]: TESTING.md#named-closure "Verifies"
[Route cancellation]: TESTING.md#cancel-route-checks "Verifies"
[Selection recovery]: TESTING.md#extend-the-file-workflow "Verifies"
[Routed pipes]: TESTING.md#routed-pipes "Verifies"
[Output search]: TESTING.md#route-search "Verifies"
[Partition checks]: TESTING.md#partition-checks "Verifies"
[Group ID checks]: TESTING.md#group-id-checks "Verifies"
[Layout setup]: TESTING.md#layout-setup "Verifies"
[Shared assignment]: TESTING.md#shared-assignment "Verifies"
[Assignment transfer]: TESTING.md#assignment-transfer "Verifies"
[Observation baseline]: TESTING.md#observation-baseline "Verifies"
[Output checks]: TESTING.md#observed-output-identity "Verifies"
[Queue space checks]: TESTING.md#capacity-checks "Verifies"
[Policy checks]: TESTING.md#policy-checks "Verifies"
[Ranking samples]: TESTING.md#ranking-samples "Verifies"
[Health checks]: TESTING.md#health-checks "Verifies"
[Diagnostic checks]: TESTING.md#diagnostic-checks "Verifies"
[Trace checks]: TESTING.md#trace-checks "Verifies"
[Export checks]: TESTING.md#export-checks "Verifies"
[Load checks]: TESTING.md#load-checks "Verifies"
[Balance checks]: TESTING.md#balance-checks "Verifies"
[Feed API checks]: TESTING.md#balance-api "Verifies"
[Closing intake]: TESTING.md#closing-intake "Verifies"
[Unified submission]: TESTING.md#unified-submission "Verifies"
[Typed balance]: TESTING.md#typed-balance "Verifies"
[Waiter buffering]: TESTING.md#balance-composition "Verifies"
[Delivery yield]: TESTING.md#feed-yield "Verifies"
[Retry progress]: TESTING.md#retry-progress "Verifies"
[Feed release]: TESTING.md#feed-release "Verifies"
[Router shutdown]: TESTING.md#router-shutdown "Verifies"
[Output closure checks]: TESTING.md#route-closure-probe "Verifies"
[Suspended selection]: TESTING.md#suspended-selection "Verifies"
[Intake boundary]: TESTING.md#intake-boundary "Verifies"
[Receiver disposal]: TESTING.md#route-disposal "Verifies"
[Run isolation]: TESTING.md#build-isolation "Verifies"
[Search cases]: ../crates/main/cgp-handler-extra/tests/search.rs "Verifies"
[Selection cases]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/selection.rs "Verifies"
[Send ownership]: TESTING.md#case-send-recovery "Verifies"
[Shared slots]: ../crates/tests/cgp-concurrency-tests/tests/blocking/offload.rs "Verifies"
[Singleton timings]: https://github.com/anrim/cgp-concurrency/blob/4a43d9e7122ef0c324e8834f0d84a7444d78b03f/crates/tests/cgp-concurrency-tests/benches/README.md#singleton-approval "Verifies"
[Source forms]: ../crates/tests/cgp-concurrency-tests/tests/acceptance/stream_inputs.rs "Verifies"
[Spawned batches]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/ordered_batches.rs "Verifies"
[Storage checks]: TESTING.md#check-stream-storage "Verifies"
[Stream comparison]: ../crates/tests/cgp-concurrency-tests/benches/README.md#bounded-map-comparison "Verifies"
[Two feeds]: ../crates/main/cgp-concurrency/examples/drain_feeds.rs "Verifies"
[Validation tests]: ../crates/main/cgp-handler-extra/tests/validate.rs "Verifies"
[Waits]: TESTING.md#interrupted-waits "Verifies"
[Worker branches]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs "Verifies"
[Worker overlap]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel/overlap.rs "Verifies"
[Worker source]: ../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/stream_map.rs "Verifies"
[Yielding]: ../crates/tests/cgp-concurrency-tests/tests/facade/accumulate/yielding.rs "Verifies"
[Zip checks]: ../crates/main/cgp-concurrency/examples/zip/tests.rs "Verifies"
