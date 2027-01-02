# User needs and requirements

## Purpose

Use these scenarios to decide whether a change preserves caller-visible behavior.

## Scope

These requirements cover local pipelines and proposed coordination across
services. The [matrix](TRACEABILITY.md#requirements-traceability) identifies
existing checks and gaps. See the [roadmap](ROADMAP.md#release-roadmap) for
planned work and the [changelog](../CHANGELOG.md#changelog) for releases.

## Intended use

Compose Rust handlers for one request, a batch or a live feed. Use a
[bounded pipeline](#need-stream-queue) to control how far stages run ahead.
Use a [dependency graph](#need-graph-topology) when a step can start as soon
as its inputs arrive. Limit concurrent requests and jobs per request separately.

## User needs

Each **Acceptance** scenario gives a condition and an observable outcome.
Functional requirements (**FR**) specify behavior. Non-functional requirements
(**NFR**) constrain resource use, responsiveness or compatibility.

| Topic | Design and implementation | Caller workflows |
| --- | --- | --- |
| [Handlers and results](#handlers-and-results) | [Matrix](TRACEABILITY.md#handlers-and-results) | [Coverage](TESTING.md#handlers-and-results) |
| [Queues and routing](#queues-and-routing) | [Matrix](TRACEABILITY.md#queues-and-routing) | [Coverage](TESTING.md#queues-and-routing) |
| [Execution and ownership](#execution-and-ownership) | [Matrix](TRACEABILITY.md#execution-and-ownership) | [Coverage](TESTING.md#execution-and-ownership) |
| [Capacity and worker pools](#capacity-and-worker-pools) | [Matrix](TRACEABILITY.md#capacity-and-worker-pools) | [Coverage](TESTING.md#capacity-and-worker-pools) |
| [Dependency graphs](#dependency-graphs) | [Matrix](TRACEABILITY.md#dependency-graphs) | [Coverage](TESTING.md#dependency-graphs) |
| [Service coordination](#service-coordination) | [Matrix](TRACEABILITY.md#service-coordination) | [Coverage](TESTING.md#service-coordination) |
| [Diagnostics and performance](#diagnostics-and-performance) | [Matrix](TRACEABILITY.md#diagnostics-and-performance) | [Coverage](TESTING.md#diagnostics-and-performance) |
| [Other proposals](#other-proposals) | [Matrix](TRACEABILITY.md#other-proposals) | [Coverage](TESTING.md#other-proposals) |

## Handlers and results

### Pass one handler’s result to the next {#need-pipeline .need}

**Acceptance.** For server A, `443` produces the number 443 and `invalid` leaves the port blank.
Both reports retain A.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Feed typed results into the next handler]{#req-feed-typed-results-into-the-next-handler .requirement satisfies="need-pipeline"} | FR | On success, pass the output to the next handler with its declared type. |
| [Keep individual results available]{#req-keep-individual-results-available .requirement satisfies="need-pipeline"} | FR | A stage that returns results as data lets its successor inspect each value or error. |
| [Stop a pipeline on a stage error]{#req-stop-a-pipeline-on-a-stage-error .requirement satisfies="need-pipeline"} | FR | A failed stage returns its error to the caller and skips every later stage. |

### Choose a handler or reject an item {#need-routing .need}

**Acceptance.** Route an error to alerts and a routine entry to storage. Reject an oversized
error before either handler runs. Recover it, raise the limit and retry. Only the alert service
receives it, once.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Route an item to one handler]{#req-route-an-item-to-one-handler .requirement satisfies="need-routing"} | FR | The chosen handler receives the original item once. Its value or error goes back to the caller. |
| [Keep the original match]{#req-keep-the-original-match .requirement satisfies="need-routing"} | FR | A check can inspect an item by reference and return the original on a match. |
| [Propagate a routing error]{#req-propagate-a-routing-error .requirement satisfies="need-routing"} | FR | If the decision fails, the caller gets that error and neither handler runs. |
| [Abandon a pending decision]{#req-abandon-a-pending-decision .requirement satisfies="need-routing"} | FR | Dropping an undecided call releases the input without dispatching it. |
| [Pass an accepted item unchanged]{#req-pass-an-accepted-item-unchanged .requirement satisfies="need-routing"} | FR | An item that passes validation reaches the next stage unchanged. |
| [Return a validation error]{#req-return-a-validation-error .requirement satisfies="need-routing"} | FR | A rejection skips later stages and returns the application’s rejection error, which can carry the original item. |
| [Distinguish a failed check from rejection]{#req-distinguish-a-failed-check-from-rejection .requirement satisfies="need-routing"} | FR | If the check itself fails, the caller receives the check’s error and later stages are skipped. |

### Process records as they arrive on an open stream {#need-open-stream .need}

**Acceptance.** Display the first warning on an open feed. Pause and resume. Display the next
warning once, without replay or waiting for closure.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Accept a native stream]{#req-accept-a-native-stream .requirement satisfies="need-open-stream"} | FR | Accept a Rust stream directly. Each item is one request, even a whole batch. |
| [Choose how to read a dual source]{#req-choose-how-to-read-a-dual-source .requirement satisfies="need-open-stream"} | FR | For a source supporting both protocols, default to iteration and allow explicit streaming. |
| [Connect a custom stage]{#req-connect-a-custom-stage .requirement satisfies="need-open-stream"} | FR | Accept a named source and expose the custom stage’s output. |
| [Attach the source on first poll]{#req-attach-the-source-on-first-poll .requirement satisfies="need-open-stream"} | FR | Attach once on the first read attempt, even if it returns `Pending`. |
| [Release an unread pipeline]{#req-release-an-unread-pipeline .requirement satisfies="need-open-stream"} | FR | Dropping an unread pipeline releases the owned source and stages without opening or reading the source. |
| [Keep a borrowed source with the caller]{#req-keep-a-borrowed-source-with-the-caller .requirement satisfies="need-open-stream"} | FR | A borrowed source stays on the caller’s thread while workers process its items. |
| [Read and compose a live output stream]{#req-read-and-compose-a-live-output-stream .requirement satisfies="need-open-stream"} | FR | The output can feed another stage or stream adapter before the input closes. |
| [Wake a waiting stream reader]{#req-wake-a-waiting-stream-reader .requirement satisfies="need-open-stream"} | FR | New input wakes a waiting reader while the feed is still open. |
| [Avoid extra storage when adapting a source]{#req-avoid-extra-storage-when-adapting-a-source .requirement satisfies="need-open-stream"} | NFR (resource use) | Adapting an owned native stream for pass-through adds no heap allocations through the first read attempt. |
| [Avoid duplicate array storage]{#req-avoid-duplicate-array-storage .requirement satisfies="need-open-stream"} | NFR (resource use) | For an owned array of 4,096 unsigned 32-bit integers, the pass-through stream, including its input, occupies less space than two such arrays. |

### Run independent checks together {#need-parallel-checks .need}

**Acceptance.** Check a timestamp and count bytes on the same log entry. The count finishes
first but appears second. On a feed, one entry fails once and the next succeeds.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Overlap independent branches]{#req-overlap-independent-branches .requirement satisfies="need-parallel-checks"} | FR | With room for both checks, one can finish while the other is still waiting. |
| [Join results in branch order]{#req-join-results-in-branch-order .requirement satisfies="need-parallel-checks"} | FR | Given one matching input per branch, return every value or error in declaration order. |
| [Check branch inputs]{#req-check-branch-inputs .requirement satisfies="need-parallel-checks"} | FR | Reject mismatched branch inputs at compile time. |
| [Complete an empty join]{#req-complete-an-empty-join .requirement satisfies="need-parallel-checks"} | FR | Joining zero branches returns an empty result on the first poll. |
| [Release a dropped join]{#req-release-a-dropped-join .requirement satisfies="need-parallel-checks"} | FR | Dropping a join releases retained results and inline work immediately and requests abort of unfinished spawned branches. |
| [Report the first listed branch error]{#req-report-the-first-listed-branch-error .requirement satisfies="need-parallel-checks"} | FR | By default, wait for every check on the shared input, then report the first listed error. It stops a single-request handler pipe. |
| [Run parallel checks on a feed]{#req-parallel-feed .requirement satisfies="need-parallel-checks"} | FR | Each input yields one ordered product or one error without closing the feed. A direct group needs no map limit. |
| [Read one request per group]{#req-parallel-demand .requirement satisfies="need-parallel-checks"} | FR | Pull on demand. Resume the same group after an interrupted read. Leave the next request upstream until asked. Dropping the stream releases the source and stops unfinished branches. |
| [Compose parallel stream stages]{#req-parallel-pipe .requirement satisfies="need-parallel-checks"} | FR | A graph can run before, after or inside a group. Direct and lazy attachment pass the whole item, including ordinary errors, under the same command. |
| [Drain a parallel stage in a graph pipe]{#req-parallel-drain .requirement satisfies="need-parallel-checks"} | FR | On cancellation, skip queued calls and drain started checks before or after a graph, including nested groups and groups inside mapped pipes. Report the first terminal cause once per admitted request and leave the next input unread. |
| [Limit copies when starting branches]{#req-limit-copies-when-starting-branches .requirement satisfies="need-parallel-checks"} | NFR (resource use) | Give the last branch the original input and each additional branch one copy. Zero or one branch accepts non-cloneable inputs. |
| [Bound application copies]{#req-bound-application-copies .requirement satisfies="need-parallel-checks"} | NFR (resource use) | For a borrowed application, inline joins and maps use the original. Spawned joins and maps clone it once per run. An owned map shares its application without cloning. Refills add no clones. |
| [Bound the size of an inline join]{#req-bound-the-size-of-an-inline-join .requirement satisfies="need-parallel-checks"} | NFR (resource use) | For 1 KiB results, doubling an inline join from 4 to 8 or 8 to 16 branches increases its size by a factor of at most 2.5. |

### Read results as they become ready {#need-live-results .need}

**Acceptance.** Start two log reads. Display the second request’s latency while the first waits
and the feed stays open. Report the first read’s later failure once.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Handle each accepted item once]{#req-handle-each-accepted-item-once .requirement satisfies="need-live-results"} | FR | In a completed map, each accepted item causes one handler call and produces one value or error. |
| [Deliver ready map results]{#req-deliver-ready-map-results .requirement satisfies="need-live-results"} | FR | A ready value or error wakes the reader even if an earlier item waits and no new input arrives. Simultaneous results may arrive in either order. |
| [Continue after an item error]{#req-continue-after-an-item-error .requirement satisfies="need-live-results"} | FR | An item error leaves the caller free to receive later results. |
| [Wait for demand]{#req-wait-for-demand .requirement satisfies="need-live-results"} | FR | A live map reads no input and starts no work until its immediate consumer requests a result. An independently running stage can make that request while the final reader is paused. |
| [Fix the stream limit at setup]{#req-fix-the-stream-limit-at-setup .requirement satisfies="need-live-results"} | FR | Each concurrent streaming stage reads its own positive limit once at setup and keeps it for the run. |
| [Bound outstanding map items]{#req-stream-limit .requirement satisfies="need-live-results"} | NFR (resource use) | Each admitted item occupies a slot while waiting to start, running or waiting for delivery. Delivery, a skip or disposal frees the slot. Further intake requires both demand and space. |
| [Deliver ready matches and errors]{#req-deliver-ready-matches-and-errors .requirement satisfies="need-live-results"} | FR | A later match or check error can reach the reader while an earlier check waits. |
| [Select or transform matches]{#req-select-or-transform-matches .requirement satisfies="need-live-results"} | FR | A filter keeps original matches. A selecting stage can instead return a transformed value or skip the item. |
| [Free capacity on a skip]{#req-free-capacity-on-a-skip .requirement satisfies="need-live-results"} | FR | A skipped item frees capacity without requiring a result to be read. |
| [Resume an interrupted stream read]{#req-stream-resume .requirement satisfies="need-live-results"} | FR | Dropping a pending read preserves accepted work. The next read can still return its result once. |
| [Drain a mapped stream]{#req-stream-drain .requirement satisfies="need-live-results"} | FR | After input closes, a reader that keeps reading receives one outcome per remaining mapped item before the stream ends. Skipped items produce no output. |
| [Keep pending work after a preview]{#req-keep-pending-work-after-a-preview .requirement satisfies="need-live-results"} | FR | Reaching the end of a one-result preview keeps pending work alive while the caller retains the stream. |
| [Stop a mapped stream]{#req-stop-a-mapped-stream .requirement satisfies="need-live-results"} | FR | Dropping the owner stops intake and releases inline work immediately. Spawned work and its results are released as the executor processes the abort. Delivered values stay usable. |
| [Yield during long runs of skips]{#req-yield-during-long-runs-of-skips .requirement satisfies="need-live-results"} | NFR (responsiveness) | With 16,384 immediately ready skips before a match, the caller regains control and is woken before the skips run out. Resuming delivers the match once without new input. Stopping leaves borrowed input at the first unread item. |

### Get a report in input order {#need-ordered-report .need}

**Acceptance.** Read files A, B and C concurrently. C and B finish before A fails. Report A’s
error, B’s lines and C’s lines once, in that order.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Collect results in input order]{#req-collect-results-in-input-order .requirement satisfies="need-ordered-report"} | FR | After input closes and all calls finish, an ordered map returns one value or error per input in source order. Task failures keep their input positions. |
| [Refill an ordered batch on completion]{#req-refill-an-ordered-batch-on-completion .requirement satisfies="need-ordered-report"} | FR | Each completed call frees a slot even when an earlier result is missing. The limit bounds concurrent calls. The report can retain results for the entire batch. |
| [Preserve ordered selections]{#req-preserve-ordered-selections .requirement satisfies="need-ordered-report"} | FR | Ordered selection preserves matches, explicitly selected empty values and errors in input order. Only skipped items are omitted. |
| [Stop reading at end of input]{#req-stop-reading-at-end-of-input .requirement satisfies="need-ordered-report"} | FR | A report makes no further reads after the first end signal. |
| [Complete an empty report]{#req-complete-an-empty-report .requirement satisfies="need-ordered-report"} | FR | An empty source yields an empty report on the first poll. |
| [Bound each nested map independently]{#req-bound-each-nested-map-independently .requirement satisfies="need-ordered-report"} | NFR (resource use) | Each map fixes its own positive limit on the first poll. The outer limit bounds concurrent batches and each inner limit bounds concurrent items in that batch. |
| [Stop an ordered batch]{#req-stop-an-ordered-batch .requirement satisfies="need-ordered-report"} | FR | Dropping a report stops new reads and releases owned inputs, retained results and inline work. Spawned jobs receive abort requests and exit as their executor runs. |
| [Interrupt an ordered report]{#req-interrupt-an-ordered-report .requirement satisfies="need-ordered-report"} | NFR (responsiveness) | With 16,384 ready items and immediately ready results, the caller regains control and is woken after some items have been read and before the last read. Stopping leaves a borrowed source at the first unread item. |

### Stop reading once the answer is known {#need-search .need}

**Acceptance.** Search an open log with one warning followed by two errors. Return the first
error immediately. Resume at the second error.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Stop at the decisive item]{#req-stop-at-the-decisive-item .requirement satisfies="need-search"} | FR | First-match and any-match consume the first match. All-match consumes the first mismatch. Leave the next item unread. |
| [Stop a search on error]{#req-stop-a-search-on-error .requirement satisfies="need-search"} | FR | If a check returns an error, the search returns that error and leaves the next item unread. |
| [Interrupt a pending search]{#req-interrupt-a-pending-search .requirement satisfies="need-search"} | FR | While a check waits, the search leaves the next item unread even if the caller abandons the search. |
| [Interrupt a ready search]{#req-interrupt-a-ready-search .requirement satisfies="need-search"} | NFR (responsiveness) | With 16,384 immediately ready nonmatches, the caller can interrupt a first-match search after it makes progress and before it reads the last item. The borrowed source resumes at the first unread item. |
| [Search empty input]{#req-search-empty-input .requirement satisfies="need-search"} | FR | With no decision, a search waits for closure. An empty feed then gives no first match, false for any match and true for all matches. |
| [Finish a search with no early decision]{#req-finish-a-search-with-no-early-decision .requirement satisfies="need-search"} | FR | At closure, no matches means no first match and a false any-match answer. An all-match search succeeds if every item matched. |

### Pair, expand or group items and trace failures {#need-grouping .need}

**Acceptance.** Pair file names with contents, expand files into lines and separate warnings.
Preserve input order in both lists. Identify a failed file by its original position even if a
later file finished first.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Pair equal-length inputs]{#req-pair-equal-length-inputs .requirement satisfies="need-grouping"} | FR | Ordinary pairing matches items by position until either source ends. An empty source yields no pairs. |
| [Reject unequal input lengths]{#req-reject-unequal-input-lengths .requirement satisfies="need-grouping"} | FR | When both lengths are known, a mismatch can be reported before either source is read. |
| [Expand log files into lines]{#req-expand-log-files-into-lines .requirement satisfies="need-grouping"} | FR | A live reader can receive a later file’s lines while the first file waits. |
| [Keep expanded results in file order]{#req-keep-expanded-results-in-file-order .requirement satisfies="need-grouping"} | FR | An ordered report places each file’s lines or read error at that file’s position. |
| [Preserve original positions when grouping items]{#req-preserve-original-positions-when-grouping-items .requirement satisfies="need-grouping"} | FR | Grouping makes one decision per item. Both groups keep input order and errors identify original positions. |
| [Trace notification failures]{#req-trace-notification-failures .requirement satisfies="need-grouping"} | FR | Each item triggers one notification attempt under the caller’s concurrency limit. Errors identify the original input positions. |

### Summarize a stream {#need-summary .need}

**Acceptance.** Process six HTTP entries as a batch and a live feed. Both reports show one
malformed entry, four groups and two `GET /cart` requests totaling 200 ms in the same minute.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Fold or reduce an empty stream]{#req-fold-or-reduce-an-empty-stream .requirement satisfies="need-summary"} | FR | On empty input a seeded summary returns its initial value. A summary without a seed returns no value. Neither runs a step. |
| [Start a summary from the first item]{#req-start-a-summary-from-the-first-item .requirement satisfies="need-summary"} | FR | Without a seed, the first item becomes the initial value and only later items require a step. |
| [Read one item per fold step]{#req-read-one-item-per-fold-step .requirement satisfies="need-summary"} | FR | Starting from the initial value, each step consumes one item in order and finishes before the next read. |
| [Handle errors supplied as data]{#req-handle-errors-supplied-as-data .requirement satisfies="need-summary"} | FR | An error supplied as a stream item reaches the summary step, which can count it and continue. |
| [Stop on a summary step error]{#req-stop-on-a-summary-step-error .requirement satisfies="need-summary"} | FR | A failed step returns its error and leaves the rest of a borrowed source unread. |
| [Release a pending summary]{#req-release-a-pending-summary .requirement satisfies="need-summary"} | FR | Dropping a pending summary releases the running value, current item and any owned unread input. |
| [Yield during long folds]{#req-yield-during-long-folds .requirement satisfies="need-summary"} | NFR (responsiveness) | With 16,384 immediately ready items and steps, each poll processes fewer than 8,192 items. Every pause follows progress and wakes the caller. Resuming without new input gives the same total as an uninterrupted fold. |
| [Bound array storage for a fold]{#req-bound-array-storage-for-a-fold .requirement satisfies="need-summary"} | NFR (resource use) | For an owned array of 4,096 signed 32-bit integers, the direct fold future occupies less than the equivalent stream fold future plus 8,192 bytes. Both use the same accumulator and step. |

## Queues and routing

### Recover an item when its receiver closes {#need-send-recovery .need}

**Acceptance.** Close an inbox with A queued, B waiting and C unread. The receiver drains A
once. The sender recovers B and resumes at C.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Recover an unsent item]{#req-recover-an-unsent-item .requirement satisfies="need-send-recovery"} | FR | If a receiver closes while a send waits for space, awaiting the send returns the unsent item. The next input stays unread. |
| [Release undelivered items]{#req-release-undelivered-items .requirement satisfies="need-send-recovery"} | FR | Abandoning a pending send releases the unsent item. Previously delivered items stay with the recipient. |
| [Release an unfinished batch]{#req-release-an-unfinished-batch .requirement satisfies="need-send-recovery"} | FR | Dropping a batch stream releases exactly the items it still owns. The caller can still drain the receiving stage. |

### Finish or stop connected stages together {#need-connected-stages .need}

**Acceptance.** Read once from each of two open feeds. Pause while both owned queues fill. Close
and drain the left feed once. Keep the next right record even if either right stage then fails.
Interrupt and resume the shutdown wait. Receive the original error after both stages exit.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Finish a bounded connection]{#req-finish-a-bounded-connection .requirement satisfies="need-connected-stages"} | FR | On normal closure the next stage receives each accepted item once in send order. A concurrent stage can return results as they become ready. Success follows delivery and both stage exits. |
| [Stop waiting for unread output]{#req-stop-waiting-for-unread-output .requirement satisfies="need-connected-stages"} | FR | A normal shutdown wait stays pending while output remains unread. The caller can keep reading to finish or cancel to release the unread output and await both exits. |
| [Drain feeds independently]{#req-drain-feeds-independently .requirement satisfies="need-connected-stages"} | FR | A reader can drain one closed feed and continue reading the other. Merging preserves the order each feed emits and ends only after both drain. |
| [Select connection execution]{#req-select-connection-execution .requirement satisfies="need-connected-stages"} | FR | Changing the application’s executor binding runs the same connection inline, on a local executor or on a worker without changing the stage definitions. A nested map can use a different context. |
| [Advance owned stages while reading pauses]{#req-advance-owned-stages-while-reading-pauses .requirement satisfies="need-connected-stages"} | FR | On a running executor, owned stages progress without reader or shutdown polls. Each pauses for missing input or capacity and can resume when it returns. |
| [Wake the peer after a stage fails]{#req-wake-the-peer-after-a-stage-fails .requirement satisfies="need-connected-stages"} | FR | A stage failure wakes its blocked peer without a separate signal from the caller. |
| [Release pending work after producer failure]{#req-release-pending-work-after-producer-failure .requirement satisfies="need-connected-stages"} | FR | If the producer fails, the connection stops taking input and releases queued items and unfinished or undelivered work once. Readers and external destinations keep what they already received. |
| [Report early consumer exit]{#req-report-early-consumer-exit .requirement satisfies="need-connected-stages"} | FR | If the consumer finishes successfully with input outstanding, the producer wakes. If this exit starts shutdown, the caller receives a distinct downstream-closed outcome after both stages exit. |
| [Recover from an abandoned connection]{#req-recover-from-an-abandoned-connection .requirement satisfies="need-connected-stages"} | FR | Dropping the consumer input releases queued items immediately, even with a final result pending. Failure or early exit releases remaining input. Await a failed send to recover its item. Dropping the send releases it. Resume a borrowed source at the first unread item. |
| [Resume interrupted forwarding]{#req-resume-interrupted-forwarding .requirement satisfies="need-connected-stages"} | FR | Dropping a forward while its send is blocked releases the pending item once. Accepted items stay queued. The producer can reuse the same sender and resume the borrowed source at its first unread item. |
| [Bound the queue between stages]{#req-bound-the-queue-between-stages .requirement satisfies="need-connected-stages"} | NFR (resource use) | A positive queue limit counts successful sends until receipt. At capacity a serial producer may hold one unsent item and must leave the next input unread. |
| [Yield during continuous forwarding]{#req-yield-during-continuous-forwarding .requirement satisfies="need-connected-stages"} | NFR (responsiveness) | With 16,384 ready inputs, room for all of them and a paused consumer, inline forwarding yields and wakes the caller after progress and before exhausting the source. Stopping leaves the borrowed source at its first unread item. |
| [Bound adjacent stages independently]{#req-bound-adjacent-stages-independently .requirement satisfies="need-connected-stages"} | NFR (resource use) | Each map counts a job from admission through yield, skip or discard, including time before it starts. Count pending sends, queued items and unread connection output separately. |
| [Pause a producer with a result waiting]{#req-pause-a-producer-with-a-result-waiting .requirement satisfies="need-connected-stages"} | NFR (resource use) | When the output queue is full, a producer may hold one result outside the processing limit. It takes no further results until that send completes. |
| [Resume a connection read]{#req-resume-a-connection-read .requirement satisfies="need-connected-stages"} | FR | Dropping a pending read leaves the connection usable. Its next item can still be read once. |
| [Resume a connection shutdown wait]{#req-resume-a-connection-shutdown-wait .requirement satisfies="need-connected-stages"} | FR | Interrupting the wait for shutdown leaves the owner able to resume it and receive the same terminal outcome once. |
| [Stop a blocked connection]{#req-stop-a-blocked-connection .requirement satisfies="need-connected-stages"} | FR | When cancellation starts shutdown, the connection stops intake and wakes blocked senders and receivers. The caller’s wait completes only after both stages exit. |
| [Account for items after cancellation]{#req-account-for-items-after-cancellation .requirement satisfies="need-connected-stages"} | FR | Records already delivered to a reader or accepted by a caller-owned destination stay with the recipient. When cancellation starts shutdown, it releases the connection’s queued items, pending sends, outstanding results and occupied slots. The next input stays unread. |
| [Release a dropped connection]{#req-release-a-dropped-connection .requirement satisfies="need-connected-stages"} | FR | Dropping the owner releases inline work immediately and requests abort of spawned work. Spawned cleanup completes as the executor runs. |
| [Report the first terminal cause]{#req-report-the-first-terminal-cause .requirement satisfies="need-connected-stages"} | FR | After both stages exit, report the first recorded stage error, early consumer exit or cancellation unchanged. |
| [Continue past a connected item error]{#req-continue-past-a-connected-item-error .requirement satisfies="need-connected-stages"} | FR | An item error occupies a map slot until the map yields or discards it. The next stage receives the complete result, including the error. The caller can still receive later items on the same connection. |

### Define a bounded stream pipeline once {#need-stream-queue .need}

**Acceptance.** Declare `type Logs = stream::Queue<Map<Decode>, Map<Report>>;`
with one queue slot. Read an error for a malformed line, then `HTTP 200`
before closure. Drain the feed and receive one successful shutdown outcome.

The [connection rules](#need-connected-stages) govern execution, ordering,
backpressure and shutdown for this pipeline.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Declare queued stages at the type level]{#req-declare-queued-stages .requirement satisfies="need-stream-queue"} | FR | One CGP provider names two compatible `Map`, `Filter` or `FilterMap` stages and their bounded handoff. Both receive the caller’s tag. Changing executor bindings preserves the type. |
| [Configure a stream queue]{#req-configure-a-stream-queue .requirement satisfies="need-stream-queue"} | FR | Setup reads one positive capacity from the application for the run. The caller can use the default field or supply a getter keyed by the queue type. Changing capacity leaves both map limits unchanged. |
| [Start a queue with a connection owner]{#req-start-a-stream-queue .requirement satisfies="need-stream-queue"} | FR | `Logs::start(&app, tag, lines)` returns one owner for reads, waits and cancellation without draining unread output. Inline stages can borrow `app`. Local and worker stages can outlive it on a running executor. |
| [Compose a queue in a stream pipeline]{#req-compose-a-stream-queue .requirement satisfies="need-stream-queue"} | FR | In `PipeHandlers`, `Logs` starts reading its predecessor on first poll and feeds the next stage, including another queue. Drop stops reads and releases both queues. The outer owner can cancel all stages. After all exit, its wait reports the first cause, including inner task failure. |

### Reuse a check without giving up the input {#need-borrowed-promotions .need}

**Acceptance.** A gateway’s borrowed check and its async form choose the same destination.
Propagate a missing-path error on one call. On another, inspect it as data and select a producer
default. Correct the original request and retry.

Each conversion uses a provider type in `cgp-handler-extra`. Propagating
a `Result<T, E>` requires the application's error type `E`.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Make a borrowed check fallible]{#req-promote-computer-ref .requirement satisfies="need-borrowed-promotions"} | FR | `ComputerRef` → `TryComputerRef` wraps the value in `Ok`, including `false`. |
| [Await a synchronous check]{#req-await-computer-ref .requirement satisfies="need-borrowed-promotions"} | FR | `ComputerRef` → `AsyncComputerRef` yields the same value. |
| [Await a fallible check]{#req-await-try-computer-ref .requirement satisfies="need-borrowed-promotions"} | FR | `TryComputerRef` → `HandlerRef` preserves success and failure. |
| [Make an async check fallible]{#req-promote-async-computer-ref .requirement satisfies="need-borrowed-promotions"} | FR | `AsyncComputerRef` → `HandlerRef` wraps the whole output in `Ok`, even an `Err` value. |
| [Propagate a synchronous result]{#req-propagate-sync-result .requirement satisfies="need-borrowed-promotions"} | FR | `ComputerRef` → `TryComputerRef` treats `Err(e)` as failure. |
| [Inspect a synchronous error]{#req-capture-sync-result .requirement satisfies="need-borrowed-promotions"} | FR | `TryComputerRef` → `ComputerRef` returns the complete `Result` as data. |
| [Propagate an asynchronous result]{#req-propagate-async-result .requirement satisfies="need-borrowed-promotions"} | FR | `AsyncComputerRef` → `HandlerRef` treats `Err(e)` as failure. |
| [Inspect an asynchronous error]{#req-capture-async-result .requirement satisfies="need-borrowed-promotions"} | FR | `HandlerRef` → `AsyncComputerRef` yields the complete `Result` as data. |
| [Supply a default independent of the item]{#req-promote-producer-ref .requirement satisfies="need-borrowed-promotions"} | FR | `Producer` → `ComputerRef` uses only the context and tag, for any item type. |
| [Preserve the borrowed call]{#req-promotion-call .requirement satisfies="need-borrowed-promotions"} | FR | Each completed call invokes its source once with the same context, tag and, where applicable, input reference. |
| [Release a suspended borrow]{#req-promotion-drop .requirement satisfies="need-borrowed-promotions"} | FR | An unpolled future makes no call. Dropping a pending promotion drops its inner future and ends the borrow. |
| [Use promotions on the caller]{#req-promotion-local .requirement satisfies="need-borrowed-promotions"} | NFR | Promotions run on the caller without spawning or requiring an executor. |
| [Promote without allocating]{#req-promotion-allocation .requirement satisfies="need-borrowed-promotions"} | NFR | Promoting an allocation-free check adds zero heap allocations. |
| [Promote local inputs]{#req-promotion-bounds .requirement satisfies="need-borrowed-promotions"} | NFR | Promotion adds no `Clone`, `Send`, `Sync` or `'static` bounds. |
| [Use an infallible context]{#req-promotion-infallible .requirement satisfies="need-borrowed-promotions"} | NFR | Conversions between infallible interfaces work without `HasErrorType`. |
| [Keep existing provider choices]{#req-promotion-interop .requirement satisfies="need-borrowed-promotions"} | NFR | Explicit delegation and macro-generated providers preserve the behavior of each selected interface. |

### Choose the first matching handler {#need-ordered-match .need}

**Acceptance.** When rollback and preview match, rollback wins without checking preview. Disable
rollback and try preview and ordinary requests. Rust and HyperShell produce the same type and
agree with native `match` in all three cases. A failed preview guard or arm returns its error,
skips the default and leaves the request reusable. Reuse a boolean policy for selection and
routing.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [End the policy with one wildcard]{#req-match-wildcard .requirement satisfies="need-ordered-match"} | FR | Accept a single product of zero or more cases followed by exactly one wildcard. Reject missing, repeated or misplaced wildcards at compile time. |
| [Declare a match in HyperShell]{#req-match-hypershell .requirement satisfies="need-ordered-match"} | FR | HyperShell bracket syntax produces the same policy type as the Rust product, including for a wildcard alone. |
| [Compose different predicate forms]{#req-match-predicates .requirement satisfies="need-ordered-match"} | FR | Combine [promoted providers](#need-borrowed-promotions) and direct handlers. Each predicate must yield `bool`. |
| [Choose the result type]{#req-match-output .requirement satisfies="need-ordered-match"} | FR | The caller chooses one output type for all arms and the required default. A `bool` result can guard another match. |
| [Reuse a match as a predicate]{#req-match-consumers .requirement satisfies="need-ordered-match"} | FR | One boolean policy works unchanged in `Keep` and `BranchHandlers`. Each consumer evaluates it once and preserves its own ownership rules. A policy error propagates unchanged and skips both branches. |
| [Borrow throughout a match]{#req-match-borrow .requirement satisfies="need-ordered-match"} | FR | Every guard, arm and default receives the original context, code tag and input reference. The caller retains the item. |
| [Start on first poll]{#req-match-lazy .requirement satisfies="need-ordered-match"} | FR | Before the first poll, the match constructs no provider future, even for a wildcard alone. |
| [Match rules in order]{#req-ordered-route-guards .requirement satisfies="need-ordered-match"} | FR | Check each visited case once in declaration order. Run only the first matching arm. |
| [Wait for the current guard]{#req-match-sequential .requirement satisfies="need-ordered-match"} | FR | Run one provider at a time. While a guard is pending, construct no other guard, arm or default future. Advance to the next case only on `Ok(false)`. |
| [Run the default once]{#req-match-default .requirement satisfies="need-ordered-match"} | FR | If all guards return false or there are no guards, invoke the wildcard handler exactly once. |
| [Stop on a matching error]{#req-match-error .requirement satisfies="need-ordered-match"} | FR | Return the original guard, arm or default error immediately. No further handler runs. |
| [Stop a pending match]{#req-match-drop .requirement satisfies="need-ordered-match"} | FR | Dropping during a guard, selected arm or default drops the active future once and releases the borrow. No later case runs. |
| [Reuse a policy independently]{#req-match-reuse .requirement satisfies="need-ordered-match"} | FR | Each invocation starts at the first case, even if another call is pending or was dropped. |
| [Match on the caller]{#req-match-local .requirement satisfies="need-ordered-match"} | NFR | Matching runs without spawning or requiring an executor. |
| [Avoid heap allocation during matching]{#req-match-allocation .requirement satisfies="need-ordered-match"} | NFR | A match over allocation-free providers adds zero heap allocations. |
| [Match local inputs]{#req-match-bounds .requirement satisfies="need-ordered-match"} | NFR | Matching adds no `Clone`, `Send`, `Sync` or `'static` bounds. |
| [Preserve a transferable match]{#req-match-transfer .requirement satisfies="need-ordered-match"} | NFR | A non-`Send` code tag alone must not prevent a `Send` match future when the providers discard the tag and all captured values and inner futures are `Send`. |

### Route an open feed to bounded outputs {#need-stream-routing .need}

**Acceptance.** Read two named outputs on an open feed using
[ordered matching](#need-ordered-match), overlapping rules and a default.

- With A queued, fail selection for B or close its destination. Recover B
  with its error. Cancellation while B waits releases it. In all three
  cases drain A and resume at C.
- Drop the receiver while the sender lives. A is released.
- Close normally with C buffered. Receive A, B and C once in order.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Declare a typed stream route]{#req-declare-stream-route .requirement satisfies="need-stream-routing"} | FR | Declare one typed policy across application executor bindings. Simultaneous runs have independent decisions, capacities and receivers. |
| [Select a destination for one item]{#req-select-borrowed-route .requirement satisfies="need-stream-routing"} | FR | The same policy can run directly and through the router. A synchronous match may return a destination or a selection error. Async checks can suspend. Each policy borrows the original item and receives the application tag. |
| [Require a complete routing decision]{#req-exhaustive-route .requirement satisfies="need-stream-routing"} | FR | Require a nonempty destination enum with CGP `Nil` payloads, including unit variants. Reject an incomplete native match, a different enum or a non-`Nil` payload at compile time. |
| [Distinguish named destinations]{#req-route-identity .requirement satisfies="need-stream-routing"} | FR | Different variants identify different output queues and receiver slots even if application equality considers them equal. No equality implementation is required. |
| [Route by variant name]{#req-route-by-variant-name .requirement satisfies="need-stream-routing"} | FR | Reuse borrowed CGP dispatch to distinguish variants with identical payload types. Deliver the original event once or return it with the selected arm's error. Reject missing arms at compile time. |
| [Compose a terminal route]{#req-compose-stream-route .requirement satisfies="need-stream-routing"} | FR | End a tagged pipe of compatible maps, filters, filter-maps or queues with a route. The selector receives each complete yielded item, including item errors. Each output is a native stream usable by Rust adapters or another map. |
| [Configure bounded outputs]{#req-configure-route-capacity .requirement satisfies="need-stream-routing"} | FR | Read one positive capacity per run from the application at setup. Every output gets that many slots. Changing it leaves map limits and intermediate queues unchanged. |
| [Deliver while the feed stays open]{#req-live-route .requirement satisfies="need-stream-routing"} | FR | Polling the owner alongside the readers delivers a selected item without waiting for another input or input closure. |
| [Start routing on demand]{#req-route-lazy-start .requirement satisfies="need-stream-routing"} | FR | Prepare a route or terminal pipe once. Attach once on first input poll. If the first wait poll finds all readers closed, finish without attachment, starts or reads. Pre-poll cancellation or drop closes outputs without attachment. |
| [Take a named receiver once]{#req-take-route-output .requirement satisfies="need-stream-routing"} | FR | A caller can take each receiver by destination in any order. Taking it again yields no receiver. |
| [Resume after an output search]{#req-route-search .requirement satisfies="need-stream-routing"} | FR | A match or search error on a lent output leaves the next unread item with the reader. The caller can resume or close and drain it. A search error alone never fails the router. |
| [Hold an untaken receiver]{#req-untaken-output .requirement satisfies="need-stream-routing"} | FR | An untaken receiver can buffer up to its configured capacity. Taking and draining it permits the blocked send to finish. |
| [Release abandoned receivers]{#req-abandon-output .requirement satisfies="need-stream-routing"} | FR | Dropping the collection releases only untaken receivers. Dropping a receiver closes its destination and releases each unread item once before drop returns, even with a live sender. Closing a retained receiver lets it drain. |
| [Give the router dedicated outputs]{#req-give-the-router-dedicated-outputs .requirement satisfies="need-stream-routing"} | FR | The caller keeps the receivers. The router is the sole sender and closes its outputs when it stops. Unrelated queues remain usable. |
| [Deliver each item to its selected output]{#req-deliver-each-item-to-its-selected-output .requirement satisfies="need-stream-routing"} | FR | Invoke the chosen policy once per item. A blocked send keeps its destination. Acceptance transfers the original item to that output. A retained receiver can read it exactly once even after the router stops. |
| [Report a routing check failure]{#req-report-a-routing-check-failure .requirement satisfies="need-stream-routing"} | FR | A failed guard or selector stops routing and returns the exact item yielded to the router, including any upstream error, separately from the selection error. No output receives that item and the next router input stays unread. |
| [Keep each output in arrival order]{#req-keep-each-output-in-arrival-order .requirement satisfies="need-stream-routing"} | FR | Each output preserves the order of items arriving at the router, including across keys. A preceding concurrent stage can change that arrival order. |
| [Drain routed outputs after input closes]{#req-drain-routed-outputs-after-input-closes .requirement satisfies="need-stream-routing"} | FR | On normal closure, wait for room, send the pending item, route the remaining input and close outputs. Readers drain each item once in arrival order, then see EOF. |
| [Pause intake at a full output]{#req-pause-intake-at-a-full-output .requirement satisfies="need-stream-routing"} | NFR (resource use) | With one slot, A queued and B waiting, hold at most one item (B) across selection and sending. Leave C unread. Other outputs can drain. If routing continues, freeing a slot delivers B once. |
| [Account for a router item at shutdown]{#req-account-for-a-router-item-at-shutdown .requirement satisfies="need-stream-routing"} | FR | If cancellation wins, release the pending item once and close all sending endpoints before the cancellation call returns, even when idle or never polled again. Dropping the owner has the same effect. Leave the next input unread. |
| [Report destination closure]{#req-report-destination-closure .requirement satisfies="need-stream-routing"} | FR | When the chosen output refuses a send, return the original item and its selected destination once, even after a policy change. Leave the next input unread. Closing one unselected output leaves other outputs usable. |
| [Finish when all outputs close]{#req-idle-outputs-closed .requirement satisfies="need-stream-routing"} | FR | Closing or dropping the last receiver wakes an idle router. Closure observed before a read wins over ready input. A suspended selection retains its item until resolution, cancellation or owner drop. |
| [Settle a read racing the last output closure]{#req-route-poll-close .requirement satisfies="need-stream-routing"} | FR | If the last output closes during an input poll, select a yielded item once and return it with the selection error or refused destination. Honor EOF as exhaustion. After a pending poll, report closure without a second read. |
| [Stop during a long filter scan]{#req-route-skip-yield .requirement satisfies="need-stream-routing"} | NFR (responsiveness) | Close the last output on the first of 4,096 ready skips in an inline `FilterMap` at limit one. Yield before scanning the whole prefix. After yielding, finish without another raw read or a selector call. |
| [Release a panicking selection]{#req-route-unwind .requirement satisfies="need-stream-routing"} | FR | A selector panic unwinds on the caller. Dropping the owner releases the held item and senders. Retained readers can drain accepted items. No item or outcome is returned for the panic. |
| [Resolve a send during shutdown]{#req-resolve-a-send-during-shutdown .requirement satisfies="need-stream-routing"} | FR | Acceptance keeps the item with the receiver. Before acceptance the first recorded cause wins. A recorded failure survives cancellation. Closing a receiver without the router observing it still permits cancellation to win. Owner drop releases an uncollected return. |
| [Drain outputs after the router stops]{#req-drain-outputs-after-the-router-stops .requirement satisfies="need-stream-routing"} | FR | On routing failure, destination closure, cancellation or owner drop, the router closes its outputs to new sends. Retained readers drain accepted items exactly once in order and then see the end of each output. |
| [Interrupt a routing wait]{#req-interrupt-route-wait .requirement satisfies="need-stream-routing"} | FR | Dropping a pending wait releases its exclusive borrow without stopping the run. The caller can resume waiting or request cancellation through the same owner. |
| [Collect the routing outcome]{#req-route-outcome .requirement satisfies="need-stream-routing"} | FR | An interrupted wait preserves the single outcome. Distinguish input exhaustion, all outputs closed while idle, selection failure, a refused send and cancellation. After settlement, collecting it requires no further output reads. A later wait yields `None`. |
| [Resume a borrowed feed]{#req-resume-route .requirement satisfies="need-stream-routing"} | FR | After an early stop, restart on the same borrowed input stream at its next unread item. This guarantee begins at the router input. An earlier stage may have prefetched or reordered raw input. No automatic replay occurs. |

### Keep related items on one partition {#need-stream-partition .need}

**Acceptance.** Interleave three articles on two bounded partitions. Read before closure, pause
one partition and resume. Keep each article on one partition and preserve arrival order even for
colliding keys. Changing the seed leaves this run unchanged. A smaller run rejects a stale
out-of-range index. Apply the [router shutdown rules](#need-stream-routing).

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Declare a keyed partition]{#req-declare-partition .requirement satisfies="need-stream-partition"} | FR | A reusable stream provider names the borrowed key extractor, partition algorithm and group. A partition identifier from another group fails to compile. |
| [Reuse a partition ID]{#req-partition-id-marker .requirement satisfies="need-stream-partition"} | NFR (compatibility) | Callers can copy, compare and transfer a partition ID even when its group marker supports none of those operations. |
| [Partition without copying a key]{#req-partition-borrowed-key .requirement satisfies="need-stream-partition"} | FR | A synchronous or async extractor can return a string slice borrowing the input. The partitioner determines its index before moving the original item, without allocating an owned key. |
| [Configure a fixed partition set]{#req-partition-count .requirement satisfies="need-stream-partition"} | FR | Each run reads a positive partition count and capacity from the application. It exposes one bounded receiver per index. Reject out-of-range indices even from an earlier run of the same group. |
| [Take partition readers by ID]{#req-partition-readers .requirement satisfies="need-stream-partition"} | FR | Enumerate the fixed IDs in index order and take each reader once in any order. A repeated or out-of-range take yields no reader and leaves other slots intact. |
| [Keep a key on one output]{#req-keep-a-key-on-one-output .requirement satisfies="need-stream-partition"} | FR | Take count and seed from one configuration at setup. Equal keys map to the same partition throughout the run, including after a configuration change. |
| [Map equivalent byte keys consistently]{#req-partition-bytes .requirement satisfies="need-stream-partition"} | FR | With a fixed layout the built-in mapping gives the documented index for a string and its UTF-8 bytes. A caller can substitute a different mapping without changing extraction or handoff. |
| [Wait for the assigned partition]{#req-partition-full .requirement satisfies="need-stream-partition"} | FR | When the chosen partition is full the pending item stays assigned to it, even with other slots free. Preserve arrival order across colliding keys. |
| [Settle a stopped partitioned feed]{#req-partition-stop .requirement satisfies="need-stream-partition"} | FR | Extraction errors and invalid assignments stop the run and return the original item. Distinguish the extraction error from an out-of-range index with its configured count. Partitions share the routing shutdown rules. |

## Execution and ownership

### Build with the runtimes the application uses {#need-runtime-choice .need}

**Acceptance.** Build a log parser with handler extensions alone, a Tokio service without Smol
and a Smol service without Tokio.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Support the declared Rust and runtime combinations]{#req-support-the-declared-rust-and-runtime-combinations .requirement satisfies="need-runtime-choice"} | NFR (compatibility) | A Rust 1.89 application with CGP v0.8.0 can build with neither runtime, Tokio only, Smol only or both. Only selected adapters are required. |
| [Use handlers independently]{#req-use-handlers-independently .requirement satisfies="need-runtime-choice"} | NFR (compatibility) | A caller can use the handler extensions without taking a dependency on the concurrency library. |
| [Preserve iterable imports]{#req-preserve-iterable-imports .requirement satisfies="need-runtime-choice"} | NFR (compatibility) | Existing imports for iterable handlers still compile alongside the streaming imports available from the prelude. |
| [Allow a renamed dependency]{#req-allow-a-renamed-dependency .requirement satisfies="need-runtime-choice"} | NFR (compatibility) | `impl_send_handler!` compiles when a caller renames the library dependency. |

### Choose where work runs {#need-execution-placement .need}

**Acceptance.** One 40 ms HTTP record yields one request totaling 40 ms inline and on Tokio and
Smol local and worker executors. The borrowed source stays on the caller’s thread in all five
modes.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Poll borrowed work inline]{#req-poll-borrowed-work-inline .requirement satisfies="need-execution-placement"} | FR | A caller can lend a value to inline work and receive a result that borrows that value after a wait. The work advances when the caller polls it. |
| [Run owned work on a local executor]{#req-run-owned-work-on-a-local-executor .requirement satisfies="need-execution-placement"} | FR | A local task can keep an owned value confined to the caller’s thread across a wait while the caller does other work. |
| [Run independent work on worker threads]{#req-run-independent-work-on-worker-threads .requirement satisfies="need-execution-placement"} | FR | Two independent, ready tasks can run simultaneously on separate worker threads. |
| [Require transferable worker inputs]{#req-require-transferable-worker-inputs .requirement satisfies="need-execution-placement"} | FR | Work and inputs submitted to workers must be safe to transfer between threads and to own beyond submission. |
| [Allow exclusive access on workers]{#req-allow-exclusive-access-on-workers .requirement satisfies="need-execution-placement"} | FR | A worker can filter an item that can move between threads but cannot be shared, provided the check finishes inspecting it before any wait. |

### Change how an application runs the same pipeline {#need-execution-policy .need}

**Acceptance.** Run the same two-word report with and without group counting. Both reports count
two words. Only the instrumented run records one group.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Replace a group provider]{#req-replace-a-group-or-graph-runner .requirement satisfies="need-execution-policy"} | FR | A caller can replace how a group executes while keeping the pipeline and its declared results. |
| [Reject an incompatible execution choice]{#req-reject-an-incompatible-execution-choice .requirement satisfies="need-execution-policy"} | FR | A missing operation, mismatched job list or wrong result type prevents the application from compiling. |
| [Choose where to submit a group]{#req-choose-where-to-submit-a-group .requirement satisfies="need-execution-policy"} | FR | The application can choose the execution context and admission policy for each group of jobs. |
| [Use an ordered group result in generic code]{#req-use-an-ordered-group-result-in-generic-code .requirement satisfies="need-execution-policy"} | FR | A caller can declare the ordered outcome type of a group without knowing the concrete task types. |
| [Choose how to stop a task]{#req-choose-how-to-stop-a-task .requirement satisfies="need-execution-policy"} | FR | A task owner can request a cooperative stop or abort unfinished work without a prior request. |
| [Dispatch a pipeline by its code tag]{#req-dispatch-a-pipeline-by-its-code-tag .requirement satisfies="need-execution-policy"} | FR | A tagged call produces the same result as the selected operation called directly, even if the stages use other tags. |
| [Check the types selected by a tag]{#req-check-the-types-selected-by-a-tag .requirement satisfies="need-execution-policy"} | FR | An incompatible input or result for the selected operation is rejected at compile time. |
| [Keep a selection tag local]{#req-keep-a-selection-tag-local .requirement satisfies="need-execution-policy"} | FR | A tag used only to choose an operation can stay on the caller’s thread while the work runs on a worker. |

### Run blocking work without tying up the executor {#need-blocking-work .need}

**Acceptance.** Complete another request during a blocked file read. Resume the read and return
the byte count. Preserve the original error for a missing file.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Wait for borrowed async work]{#req-wait-for-borrowed-async-work .requirement satisfies="need-blocking-work"} | FR | A synchronous caller can wait for asynchronous work that borrows local data and can receive a borrowed result. |
| [Offload a blocking call]{#req-offload-a-blocking-call .requirement satisfies="need-blocking-work"} | FR | A caller can submit a blocking call without waiting for it to finish. Other requests can make progress. |
| [Check blocking work for transfer]{#req-check-blocking-work-for-transfer .requirement satisfies="need-blocking-work"} | FR | The blocking operation and its result must be safe to transfer between threads and to own beyond submission. |
| [Cancel queued blocking work]{#req-cancel-queued-blocking-work .requirement satisfies="need-blocking-work"} | FR | A blocking call cancelled before it starts never runs, including while waiting for capacity. |
| [Await a running blocking call]{#req-await-a-running-blocking-call .requirement satisfies="need-blocking-work"} | FR | Once a blocking call starts, cancellation or abort permits it to finish. Its owner can still await its result or panic. |
| [Bound blocking pool occupancy]{#req-bound-blocking-pool-occupancy .requirement satisfies="need-blocking-work"} | NFR (resource use) | All handles to one pool share a positive limit on admitted calls, including queued calls. A running call occupies capacity until it exits even if its owner is dropped. |
| [Reject a zero blocking limit]{#req-reject-a-zero-blocking-limit .requirement satisfies="need-blocking-work"} | FR | Setting the blocking limit to zero returns an invalid-input error. |
| [Return the original file error]{#req-return-the-original-file-error .requirement satisfies="need-blocking-work"} | FR | A missing file gives the original file-not-found error as a completed call, distinguishable from a panic or executor failure. |

### Own a task and await its outcome {#need-owned-task .need}

**Acceptance.** Ask a log watcher to stop. The wait stays pending while it closes the log.
Interrupt and resume the wait. Receive the final outcome once.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Start or refuse a task]{#req-start-or-refuse-a-task .requirement satisfies="need-owned-task"} | FR | The caller can await the outcome of an accepted task. When submission allows refusal, an already cancelled request is rejected before the task starts. |
| [Observe a cancellation request]{#req-observe-a-cancellation-request .requirement satisfies="need-owned-task"} | FR | Tasks already waiting and tasks checking later both observe the signal. A task may still complete normally. |
| [Cancel a task and resume a wait]{#req-cancel-a-task-and-resume-a-wait .requirement satisfies="need-owned-task"} | FR | A cancellation wait stays pending until the task exits. Interrupting that wait leaves the owner able to receive the final outcome once. |
| [Abort one task in isolation]{#req-abort-one-task-in-isolation .requirement satisfies="need-owned-task"} | FR | Aborting an unfinished task or dropping its owner requests a stop for that task alone. Other tasks sharing its cancellation signal keep running. |
| [Preserve an outcome after completion]{#req-preserve-an-outcome-after-completion .requirement satisfies="need-owned-task"} | FR | An abort after a task has published its outcome leaves that outcome available. |
| [Distinguish task outcomes]{#req-distinguish-task-outcomes .requirement satisfies="need-owned-task"} | FR | The owner can distinguish completion, cancellation, panic and executor failure. A completed task preserves its application result, including an error. |
| [Preserve the original panic]{#req-preserve-the-original-panic .requirement satisfies="need-owned-task"} | FR | With panic unwinding enabled, a panic during execution takes precedence over a cleanup panic. A cleanup panic alone reaches the owner. |
| [Report a spawned handler failure]{#req-report-a-spawned-handler-failure .requirement satisfies="need-owned-task"} | FR | A task failure in a spawned handler reaches the caller as an application error. |
| [Propagate an inline panic]{#req-propagate-an-inline-panic .requirement satisfies="need-owned-task"} | FR | With unwinding enabled, a panic in an inline handler reaches the caller. Dropping the interrupted operation releases its work. |

### Account for every job in a group at shutdown {#need-job-group .need}

**Acceptance.** Stop the log and metrics groups with one request. The log group finishes while a
metrics job is stopping. Each wait returns one outcome per job in declaration order.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Collect each job outcome]{#req-collect-each-job-outcome .requirement satisfies="need-job-group"} | FR | Waiting for a group returns one outcome per job in the listed order even if one job panics. |
| [Wait after the submitter exits]{#req-wait-after-the-submitter-exits .requirement satisfies="need-job-group"} | FR | A caller can await a group after its submitter exits, including when a job runs an entire pipeline. |
| [Accept an empty group]{#req-accept-an-empty-group .requirement satisfies="need-job-group"} | FR | An empty group succeeds with zero outcomes even if cancellation was already requested. |
| [Defer group submission]{#req-defer-group-submission .requirement satisfies="need-job-group"} | FR | Fallible submission offers jobs in the listed order beginning on the first poll. Dropping it earlier submits none. |
| [Clean up a partially accepted group]{#req-clean-up-a-partially-accepted-group .requirement satisfies="need-job-group"} | FR | Refusal stops submission and requests abort of accepted jobs. Awaiting the refusal waits for their exits. Dropping the submission during cleanup releases the remaining handles without waiting for those exits. |
| [Stop a group of jobs]{#req-stop-a-group-of-jobs .requirement satisfies="need-job-group"} | FR | One request signals all groups sharing a cancellation signal immediately. Groups are independent by default. Callers wait for each group separately. |
| [Submit a group after cancellation]{#req-submit-a-group-after-cancellation .requirement satisfies="need-job-group"} | FR | With an already signalled token, unconditional submission lets the jobs observe cancellation. Fallible submission rejects a nonempty group before any job starts. |
| [Drop a group independently]{#req-drop-a-group-independently .requirement satisfies="need-job-group"} | FR | Dropping a group or its owning wait requests abort only for that group’s unfinished jobs. The shared signal stays unchanged. |

## Capacity and worker pools

Planned for [v0.15](ROADMAP.md#v0.15.0-observe-admission-capacity-and-workload)
and [v0.16](ROADMAP.md#v0.16.0-balance-jobs-across-a-shared-worker-pool).

### See which destinations have room {#need-destination-capacity .need}

**Acceptance.** Start two one-slot queues under one tag. Fill one and leave
its peer empty. In spawned modes drop the setup application. Close and
drain the full queue. Observe one free slot, closed admission and unchanged
shutdown outcomes for both owners.

On a publishing output, take another reader first. Locate A queued and
B waiting. Taking A frees a slot while B still waits. After refill, B
is queued with no pending send. Close admission. Totals remain provisional
until B drains, then show two takes even with the peer open. An early
take stays provisional until the sender records success.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Read available queue capacity]{#req-read-queue-space .requirement satisfies="need-destination-capacity"} | FR | A typed view reports the configured limit, queued items and free slots for one queue, named output or partition. A dequeue frees one slot even while processing continues. |
| [Read bounded queue estimates]{#req-capacity-snapshot .requirement satisfies="need-destination-capacity"} | FR | Each depth is between zero and capacity. Free slots equal capacity minus that reading. Closure and waiting sends can reflect different instants during a handoff. |
| [Locate a pending send]{#req-observe-destination .requirement satisfies="need-destination-capacity"} | FR | The first pending poll of a queue or output send identifies one wait. A suspended selector and an unpolled send contribute zero. A pending send reserves no slot and can still be waiting after space opens. |
| [Clear a waiting send]{#req-clear-pending-send .requirement satisfies="need-destination-capacity"} | FR | A send leaves the pending count once on success, refusal or withdrawal. Only an accepted item enters the queue. |
| [Distinguish closed and full]{#req-observe-closed .requirement satisfies="need-destination-capacity"} | FR | A full open queue can admit again. A closed queue rejects sends even with free space. A retained view shows buffered depth through drain and reports closed and empty after cleanup. |
| [Inspect without taking ownership]{#req-observe-passively .requirement satisfies="need-destination-capacity"} | NFR | Reading a view neither polls the source nor consumes an item or reserves space. Holding a view cannot keep a sender, receiver or task alive. |
| [Read settled values without further activity]{#req-observation-progress .requirement satisfies="need-destination-capacity"} | NFR (responsiveness) | Once the overlapping updates finish, the next capacity or workload read reflects the settled state without another poll, handoff or export. |
| [Keep views specific to a run]{#req-type-observation .requirement satisfies="need-destination-capacity"} | FR | Reject a view for another stage or destination group at compile time. Concurrent runs of the same type have independent views. |
| [Keep output readings tied to their destination]{#req-stable-output-view .requirement satisfies="need-destination-capacity"} | FR | Looking up a variant or partition reports that output's state before and after any reader is taken, closed or dropped. |
| [Check a partition against this run]{#req-observed-partition-range .requirement satisfies="need-destination-capacity"} | FR | For an ID from another run of the same group, look up the index in the current layout. An out-of-range index returns no view. |
| [Preserve observed queue ownership]{#req-observed-owner .requirement satisfies="need-destination-capacity"} | NFR (compatibility) | A spawned queue owner and its views can outlive the setup application. Observation adds no application clones. Retained views keep neither the application nor the recorder alive. |
| [Count routed reads once]{#req-route-delivery-count .requirement satisfies="need-destination-capacity"} | FR | Every successful read from a routed output counts once, through direct polling, a Rust stream adapter or a downstream map. Pending reads, interrupted waits, closure and EOF count zero. |
| [Account for every accepted queue item]{#req-queue-terminal .requirement satisfies="need-destination-capacity"} | FR | Exact totals count each accepted item once as taken or discarded while queued. Closure alone, refusal and withdrawal change none of these totals. |
| [Recognize final queue counts]{#req-final-queue-counts .requirement satisfies="need-destination-capacity"} | FR | Finalize only after closure, drain or disposal of all items, and recording every handoff. Subsequent totals stay identical despite retained senders, pending refusals or other open outputs. |

### Compare unfinished work across consumers {#need-destination-load .need}

**Acceptance.** Disable export. Compare three consumers with one running job,
no work, and one running plus four queued jobs. Expect loads of 1, 0 and 5.
Check room separately in the [capacity view](#need-destination-capacity).
Queue another revision on the first consumer. After its first job finishes,
the unread result leaves one outstanding job. Read the result and start
the next job. All loads reach zero after drain and exit.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Estimate outstanding work]{#req-compare-outstanding .requirement satisfies="need-destination-load"} | FR | At a measured endpoint, estimate queued jobs plus jobs taken but still awaiting first poll or running. Exclude pending submissions and unread terminal results. |
| [Account for an early exit]{#req-finish-before-confirmation .requirement satisfies="need-destination-load"} | FR | If a job exits or is discarded before the sender resumes, the settled estimate excludes it. Late confirmation cannot recreate work or duplicate an outcome. |
| [Distinguish running from outstanding]{#req-observe-running .requirement satisfies="need-destination-load"} | FR | Running covers first poll through exit. A queued or taken but unstarted job contributes to estimated outstanding work alone. |
| [Read load across a handoff]{#req-load-snapshot .requirement satisfies="need-destination-load"} | FR | An estimate spanning a transfer may temporarily miss a job or count it twice. Between transitions, the estimate and running count must match the jobs in their respective states. |
| [Compare load locally]{#req-local-load .requirement satisfies="need-destination-load"} | FR | Compare typed observations of equivalent work without an exporter or tracing subscriber. |
| [Measure one job per input]{#req-measured-consumer .requirement satisfies="need-destination-load"} | FR | A queue feeding one map, filter or filter-map exposes workload with or without a nested observer. Reject workload reads on a raw receiver or a queue feeding multiple processing stages. Observation preserves the original polling behavior. |

### Explain why a stream stopped reading {#need-stream-observation .need}

**Acceptance.** Fill the input queue. Hold one running job and one ready
result in a two-slot map. Read both counts. Deliver the result and observe
intake resume. Check the retained view in these cases.

- Cancel after the queue finishes with a map result unread. Count one
  map delivery, zero reader deliveries and one connection discard.
- Return an item error and panic before another return, both producing
  the same error. Count two deliveries and one handler completion.
  A cleanup failure after return gives one completion and one task error.
- Drop a busy map and account for every admission after cleanup.
  Drop an unpolled pipe and see final zeros with no starts.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Reuse a stage with an observer]{#req-compose-observed-stage .requirement satisfies="need-stream-observation"} | FR | Preserve the tag, limits, executor and output of maps, filters, filter-maps and queues. Observing a nested stage can reuse the application's original capacity bindings at every level. Plain stages require no recorder. |
| [Retain the observed result]{#req-observe-result .requirement satisfies="need-stream-observation"} | FR | Starting an observed stage pairs its normal stream, connection or route result with a per-run view. Nested stages preserve the original item type. |
| [Capture a view during setup]{#req-observer-setup .requirement satisfies="need-stream-observation"} | FR | A configured recorder receives one typed setup event per observed stage and run, including a nested stage that never attaches. The event lets it retain that stage's view. Disabling events leaves the directly returned view usable. |
| [Settle an unattached observation]{#req-unattached-view .requirement satisfies="need-stream-observation"} | FR | Before attachment a prepared stage's view has no final counts. Dropping the unpolled pipeline leaves stable final zeros with no attachment, source read or job start. |
| [Read processing progress]{#req-read-stage-progress .requirement satisfies="need-stream-observation"} | FR | Read waiting, running, ready and cumulative counts for a map, filter or filter-map without driving it. Estimates settle after updates. Retain nested views independently across runs and stages sharing a tag. |
| [Observe borrowed and local work]{#req-observe-local-work .requirement satisfies="need-stream-observation"} | NFR | Inline observers may borrow. Local observers can use `Rc`. Only state that crosses a worker boundary requires transfer. |
| [Identify which limit stopped intake]{#req-identify-which-limit-stopped-intake .requirement satisfies="need-stream-observation"} | FR | With intake paused, distinguish queued items, pending sends, admitted jobs waiting to start, running jobs and results waiting for delivery without consuming a result. |
| [Count each admission once]{#req-count-each-admission-once .requirement satisfies="need-stream-observation"} | FR | Each item accepted for processing counts as one admission. Interrupting and resuming a read does not count that item again. |
| [Account for every delivery]{#req-account-for-every-delivery .requirement satisfies="need-stream-observation"} | FR | Count a stage yield and a connection read separately. A value or error yielded into an unread output counts once at the stage. Only a read returning it counts at the reader. A receipt adds no delivery. |
| [Account for connection output]{#req-connection-output .requirement satisfies="need-stream-observation"} | FR | A retained connection view shows unread output, reader deliveries, discards and whether output accounting has finished, independently of input queue totals. After output closes and cleanup settles, each yield has one stable disposition, including after owner drop. Count each nested handoff at its own reader. |
| [Remove exited jobs from running counts]{#req-remove-exited-jobs-from-running-counts .requirement satisfies="need-stream-observation"} | FR | A job stops counting as running when it exits, even while its result awaits delivery. |
| [Count handler returns independently of delivery]{#req-handler-completions .requirement satisfies="need-stream-observation"} | FR | A value or item error counts as one completion even if discarded or replaced by a cleanup failure. A panic or abort before return counts as zero. Identical caller errors can have different completion counts. |
| [Account for discarded work]{#req-account-for-discarded-work .requirement satisfies="need-stream-observation"} | FR | After cleanup, each admitted item has exactly one disposition at that stage, whether delivered, intentionally skipped or discarded. A plain map has no skips. All occupied slots are free. |
| [Recognize final processing counts]{#req-final-stage-counts .requirement satisfies="need-stream-observation"} | FR | Final totals are unavailable until intake ends, every admission has a disposition and the stage finishes cleanup, including cancelled jobs and unclaimed results. The next and all later reads return identical totals without polling the stage or exporting events. |
| [Count intentional skips separately]{#req-count-intentional-skips-separately .requirement satisfies="need-stream-observation"} | FR | A filter decision to omit an item counts as one skip. After cleanup, deliveries, skips and discards account for every admission exactly once. Delivered errors count as deliveries. |
| [Isolate application counts]{#req-isolate-application-counts .requirement satisfies="need-stream-observation"} | FR | Work in one application instance cannot change another instance’s counts. |
| [Observe a run without changing its results]{#req-observe-a-run-without-changing-its-results .requirement satisfies="need-stream-observation"} | FR | Observation preserves admission, delivery and cancellation rules. Replaying the same inputs and schedule gives the same reads, starts, values and errors. |
| [Preserve cleanup under observation]{#req-preserve-cleanup-under-observation .requirement satisfies="need-stream-observation"} | FR | Cancellation and owner drop release the same work with observation enabled or disabled. |
| [Preserve zero-allocation workloads with observation disabled]{#req-preserve-zero-allocation-workloads-with-observation-disabled .requirement satisfies="need-stream-observation"} | NFR (resource use) | A plain pipeline with zero heap allocations still allocates nothing when observation support is available. A caller requesting a view has enabled observation even with events disabled. |
| [Compare queue observation costs]{#req-queue-observation-cost .requirement satisfies="need-stream-observation"} | FR | On the same bounded pipeline and wait path, report throughput, handoff latency, CPU, allocations and bytes per output. Isolate the cost of final accounting from live observation under contention. Compare disabled, enabled without reads, occasional and per-item reads on each end. |
| [Bound destination labels]{#req-bound-observation-labels .requirement satisfies="need-stream-observation"} | NFR | Per-destination counters use the configured set of outputs or partitions. New article keys create no additional labels. |

### Share a bounded worker pool {#need-worker-pool .need}

**Acceptance.** Direct and feed submissions for one key use the same
[partition index](#req-keep-a-key-on-one-output) with a fixed layout and
mapping. Both see the last slot. Accept one job and withdraw the other.
When the worker takes the job, queue a follow-up. A peer finishes unrelated
work. The first job fails after its submitter leaves. The same worker
runs the follow-up, even after a panic with `std` and unwinding.
Include a custom executor with both bundled providers disabled.

- **Admission.** Drop one submission unpolled. Close another pool before
  polling and recover the job. Neither case calls the key extractor.
- **Close.** Close during a claim. After close, collect one outcome per
  accepted job. Dropping a queued job’s waiter still lets it finish once.
  Repeat with owner drop and abandoned close. Recover each pending job or
  collect its outcome once unless withdrawn.
- **Progress.** Stop during a worker lock wait and recover the job before
  unlock. After repeated lost claims, withdraw at a yield with both locks
  free. Stop between ready jobs in a backlog.
- **Worker loss.** Recover a startup failure after rollback. Lose an idle
  worker during admission. Recover the unsent job or collect its outcome.
  Close reports the failure after its peer finishes.
- **Drain.** Let an accepted handler call another pool during drain.
  Keep that pool available until the caller finishes.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Keep worker groups separate]{#req-pool-scope .requirement satisfies="need-worker-pool"} | FR | Callers select a fixed nonempty worker group and a positive queue capacity. A submission cannot name a worker from another group. |
| [Bind the pool job type]{#req-pool-job-type .requirement satisfies="need-worker-pool"} | FR | An idle pool can select one input of a handler that accepts several types. All submitters use that job and reply type. Reject a different job type at compile time. |
| [Reuse a worker ID]{#req-worker-id-marker .requirement satisfies="need-worker-pool"} | NFR (compatibility) | Callers can copy, compare and transfer a worker ID independently of the group marker's traits. |
| [Bound unfinished work per worker]{#req-pool-worker-limit .requirement satisfies="need-worker-pool"} | NFR (resource use) | A worker runs one job at a time. With queue limit `N` it owns at most `N + 1` unfinished accepted jobs, regardless of submitter or key. |
| [Yield between ready jobs]{#req-worker-yield .requirement satisfies="need-worker-pool"} | NFR (responsiveness) | With 4,096 accepted jobs that complete immediately, the worker yields and schedules a wake before draining the backlog. At that yield the next job is still queued. Resume in order or stop with zero starts for the remaining jobs. |
| [Recover from partial startup]{#req-pool-start-failure .requirement satisfies="need-worker-pool"} | FR | Validate the group before spawning. Cancellation of worker admission or worker loss before the group opens stops startup. Return the error after all started workers exit. No submitter becomes usable. |
| [Identify a startup failure]{#req-startup-cause .requirement satisfies="need-worker-pool"} | FR | Distinguish invalid settings, a refused spawn and loss of an admitted worker. For the latter two return the worker ID and original cause. Preserve an early worker failure through later refusal or rollback. |
| [Abandon pool startup]{#req-startup-drop .requirement satisfies="need-worker-pool"} | FR | Dropping an unpolled start spawns nothing. Dropping during rollback leaves admission closed and releases each worker's resources once as the executor runs. |
| [Start submission on demand]{#req-submit-start .requirement satisfies="need-worker-pool"} | FR | Dropping an unpolled submission releases the job once. A first poll that observes stop or closure returns the original job with its refusal. Neither invokes a policy, claims a slot or consumes a turn. |
| [Claim a slot once]{#req-pool-claim .requirement satisfies="need-worker-pool"} | FR | Before enqueue, direct and feed submissions recheck admission, worker health, space and any required turn. Success transfers the job and commits the turn, visible even after completion. A lost claim retains the job for retry or refusal. |
| [Yield during repeated lost claims]{#req-yield-claim-retries .requirement satisfies="need-worker-pool"} | NFR (responsiveness) | With 4,096 consecutive immediately retryable losses, direct and feed submissions yield and arrange a wake before exhausting the losses. Release all locks and retain the same job without spending a turn. Allow withdrawal or closure before retry. |
| [Wake a parked worker]{#req-pool-worker-wake .requirement satisfies="need-worker-pool"} | FR | While the pool stays open, an accepted job reaches a waiting worker without another submission. If an active worker takes it before the submitter resumes, a later wake cannot duplicate the job or its outcome. |
| [Share admission capacity]{#req-share-admission-capacity .requirement satisfies="need-worker-pool"} | NFR (resource use) | Keyed and balanced submissions share each worker’s queue limit. Only one job can claim the last available slot, even when several callers submit at once. |
| [Free a queue slot when a worker takes a job]{#req-free-a-queue-slot-when-a-worker-takes-a-job .requirement satisfies="need-worker-pool"} | NFR (resource use) | Taking a job frees one queue slot immediately. A running job uses no queue space. |
| [Withdraw a waiting job]{#req-withdraw-a-waiting-job .requirement satisfies="need-worker-pool"} | FR | Withdrawing before acceptance releases the job once without returning or starting it. If one eligible peer remains blocked only on the same lock, a single unlock lets it proceed. |
| [Refuse waiting jobs on closure]{#req-refuse-waiting-jobs-on-closure .requirement satisfies="need-worker-pool"} | FR | Closing the pool wakes waiting submitters. A rejected submission returns the original job with the refusal and the job never starts. |
| [Interrupt a blocked claim]{#req-interrupt-claim .requirement satisfies="need-worker-pool"} | NFR (responsiveness) | After owner stop or inbox closure, a pending submitter can recover its job without waiting for key extraction or a held policy or worker lock. No start or turn. Withdrawal releases the job instead. |
| [Finish admission during graceful close]{#req-pool-close-progress .requirement satisfies="need-worker-pool"} | NFR (responsiveness) | From the first poll of close, only claims past their final open check may still enqueue. With two workers, finish closing admission as their claims settle in turn, even while both jobs remain running. Later submissions cannot extend the drain. |
| [Account for every accepted pool job]{#req-account-for-every-accepted-pool-job .requirement satisfies="need-worker-pool"} | FR | Acceptance transfers ownership to the pool. Graceful closure drains queued and running jobs. Each retained waiter yields one outcome distinguishing a reply, application error, cancellation, panic or worker loss, even when the application uses the same error type as the runtime. |
| [Await pool shutdown]{#req-pool-close .requirement satisfies="need-worker-pool"} | FR | `owner.close().await` consumes the owner and waits for accepted work and worker exit. It requires neither submitter drop nor acknowledgement of results. Retained waiters remain usable. A job can still depend on resources held by an earlier result. |
| [Abandon graceful close]{#req-pool-close-drop .requirement satisfies="need-worker-pool"} | FR | Dropping the unfinished close future has the same effect as dropping the owner, including before the first poll, during admission shutdown and during drain. Admission never reopens. |
| [Resolve a claim racing owner drop]{#req-pool-drop-claim .requirement satisfies="need-worker-pool"} | FR | Stop prevents new claims. A claim already past its final check can still win before its inbox closes. Successful enqueue gives the pool the job. Otherwise return the pending job once unless withdrawn, with no start or turn. |
| [Drop the owner without waiting for a claim]{#req-pool-drop-progress .requirement satisfies="need-worker-pool"} | NFR (responsiveness) | With a submitter paused during admission and a job held in execution, owner drop returns before either resumes. All inboxes are closed to later sends on return. |
| [Stop work when the pool owner is dropped]{#req-stop-work-when-the-pool-owner-is-dropped .requirement satisfies="need-worker-pool"} | FR | On surviving workers cancel queued and taken but unstarted jobs with zero starts. Request stop for running jobs. Each retained waiter receives one outcome after cleanup even if the worker never polls again. Preserve results completed before or during stop. |
| [Keep accepted jobs when a submitter leaves]{#req-keep-accepted-jobs-when-a-submitter-leaves .requirement satisfies="need-worker-pool"} | FR | A caller can transfer the single waiter returned by direct submission to another caller. The job continues after its submitter leaves and its waiter can collect the outcome once. |
| [Isolate a failed pool job]{#req-isolate-a-failed-pool-job .requirement satisfies="need-worker-pool"} | FR | Return the original application error once. After cleanup the same worker can run the next job for that key. Peers continue independently. |
| [Contain a panicking job]{#req-pool-job-panic .requirement satisfies="need-worker-pool"} | FR | With runtime `std` and unwinding, a panic during construction, polling or cleanup yields one task panic after cleanup, even after a value or error returned. Preserve the first panic. The worker can serve the next job. |
| [Run jobs on a custom executor]{#req-portable-job .requirement satisfies="need-worker-pool"} | NFR (compatibility) | With both bundled providers disabled, custom local and worker bindings preserve values, application errors and stop outcomes through the same submission API. Panic isolation depends on runtime `std` and unwinding. No extra task per job is required. |
| [Release an abandoned reply]{#req-pool-unclaimed .requirement satisfies="need-worker-pool"} | FR | Dropping a waiter alone leaves accepted work running or queued. Release the unclaimed value or error once, whether the waiter left before or after publication. With runtime `std` and unwinding, a destructor panic cannot escape cleanup, replace the recorded outcome or stop the worker. |
| [Settle work after worker loss]{#req-worker-lost .requirement satisfies="need-worker-pool"} | FR | Unexpected worker loss closes admission and refuses waiting submissions even while the owner is idle. Preserve completed results, fail stranded jobs once after cleanup and let surviving workers drain. No accepted job is retried. |
| [Resolve a claim racing worker loss]{#req-loss-claim .requirement satisfies="need-worker-pool"} | FR | If the final open check sees loss or closure wins the send, return the unsent job without a turn. If enqueue wins, commit any applicable turn once and preserve the job's outcome even when the caller resumes after closure. |
| [Report worker failure on close]{#req-pool-close-failure .requirement satisfies="need-worker-pool"} | FR | After all workers exit, close returns the typed ID and task failure of the first failed worker in pool order, even if it had no jobs. Close succeeds when only individual jobs failed. |
| [Resolve worker loss racing stop]{#req-loss-stop-order .requirement satisfies="need-worker-pool"} | FR | If owner stop is visible when worker loss is recorded, cancel that worker's unresolved jobs. Loss recorded first preserves their task failures through later owner drop. Preserve actual results and cleanup panics in either order. |
| [Choose a worker with room]{#req-choose-a-worker-with-room .requirement satisfies="need-worker-pool"} | FR | Unkeyed round robin skips ineligible workers, waits when all are full and includes a worker again when space opens. Competing callers have no guaranteed turn order. |
| [Keep a key on its assigned worker]{#req-keep-a-key-on-its-assigned-worker .requirement satisfies="need-worker-pool"} | FR | Affinity submissions wait for space on the assigned worker even when another worker has room. |
| [Reuse a partition assignment for affinity]{#req-share-assignment .requirement satisfies="need-worker-pool"} | FR | For the same key, count and seed, one mapping selects the same partition and worker index across direct and feed calls. Fix it at startup. Resolve once after the open check, across retries. Extraction or range errors return the unsent job and cause without taking a turn. |
| [Serialize jobs for the same key]{#req-serialize-jobs-for-the-same-key .requirement satisfies="need-worker-pool"} | FR | Direct and feed affinity jobs with the same key on one pool start in acceptance order, each after its predecessor exits. Upstream reordering can change acceptance order. A rotating submission of that key may overlap them. |
| [Submit from a handler]{#req-handler-submit .requirement satisfies="need-worker-pool"} | NFR (compatibility) | A local handler can submit local data. A worker handler can move a non-shareable job even when extraction holds a shareable field across suspension. Check transfer of the whole worker future, including captured tags and borrows. |
| [Drain a handler that calls another pool]{#req-pool-dependency .requirement satisfies="need-worker-pool"} | FR | Closing a caller pool leaves an independent target pool available to accepted handlers. If the target closes before a child submission, the parent can recover the refused job. Progress requires that the child can run without waiting for the parent to exit. |
| [Keep unrelated jobs moving]{#req-keep-unrelated-jobs-moving .requirement satisfies="need-worker-pool"} | FR | While a claim on A is paused, an independent caller needing neither A nor the same policy turn can submit to an eligible B and finish there. A health update for B can take effect independently. |
| [Compare admission across independent workers]{#req-pool-admission-cost .requirement satisfies="need-worker-pool"} | FR | Compare throughput, CPU time and handoff latency for one, two and four queues. Separate selection, contention and queueing. Vary inbox capacity and feed limit independently and include backpressure in tail latency. |

### Balance an open feed across workers {#need-stream-balance .need}

**Acceptance.** Two feeds share a [bounded pool](#need-worker-pool).
Report one preparation error. Match two valid revisions to their feed
positions despite reversed completion. Submit directly under the same
policy and check the next turn.

- **Load.** Both queues have space. With steady [estimates](#req-compare-outstanding),
  prefer the idle peer over the busy worker next in rotation. Race for
  its last slot. Admit one and retry the other without another read.
  Deliver an earlier result despite repeated losses. Stop one feed while
  the other continues to submit and drain.
- **Affinity.** Block submission to A. Leave B unread on that feed while
  another feed finishes work on B.
- **Closure.** Close during an idle read. Hold a claim and make input ready.
  Leave it unread, drain accepted results and collect the feed outcome.
  With a lent route receiver, recover the refused job, queued revision
  and blocked router send separately.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Share selection across submission paths]{#req-shared-balancing .requirement satisfies="need-stream-balance"} | FR | Direct and stream callers share one turn per policy per pool. Only acceptance advances it. Least-loaded ties rotate independently of round robin. |
| [Reuse local observations for selection]{#req-reuse-load-samples .requirement satisfies="need-stream-balance"} | FR | Direct and stream callers rank a fixed sample per attempt. Sampling consumes neither a job nor a turn. A stale estimate can affect ranking but cannot authorize a submission. Round robin needs no load estimate. |
| [Rank only eligible candidates]{#req-nonempty-candidates .requirement satisfies="need-stream-balance"} | FR | With no eligible workers, wait without calling the selector. Otherwise pass a nonempty sample and require one worker ID from the selected group. |
| [Reject an invalid worker choice]{#req-reject-worker-choice .requirement satisfies="need-stream-balance"} | FR | A selection outside the sampled candidates returns the unsent job with a selection error and leaves all turns unchanged. A valid choice that loses its slot triggers a recheck. |
| [Resume a blocked submission]{#req-wake-eligible .requirement satisfies="need-stream-balance"} | FR | A change in capacity or health during wait registration cannot be missed. Recheck before sleeping and on wake. Cancellation and closure settle the wait without another update. |
| [Balance an existing pipeline]{#req-balance-pipeline .requirement satisfies="need-stream-balance"} | FR | The same start call accepts a native stream or a tagged stream pipe. No input reads before polling. Submit each complete yielded item, including item errors. Changing the feed limit leaves stage and pool limits intact. |
| [Check the prepared job type]{#req-prepared-job .requirement satisfies="need-stream-balance"} | FR | The job handler and any key extractor must accept the actual feed item. Reject a plain revision consumer for a stream of results at compile time. A caller can report preparation errors upstream and keep submitting later valid revisions. |
| [Select a balancing policy]{#req-declare-stream-balance .requirement satisfies="need-stream-balance"} | FR | Use the same typed policy for direct and feed submission. Switch between round robin, estimated load and affinity on one mapped pool without changing the handler or executor. Reject a foreign group or affinity without an assignment at compile time. |
| [Make progress across affinity feeds]{#req-affinity-progress .requirement satisfies="need-stream-balance"} | FR | While A awaits acceptance, B stays unread even at limit two. Another feed or direct caller can use B’s idle worker. After acceptance, limit two lets B finish first. Limit one waits for A’s delivery before reading B. |
| [Collect identified job outcomes]{#req-live-worker-outcome .requirement satisfies="need-stream-balance"} | FR | Deliver ready outcomes while a later submission waits or repeatedly loses claims. Each carries its feed position and the same result or failure as direct submission. An application error or isolated job panic leaves intake open. Normal input closure drains accepted work before reporting completion. |
| [Correlate results with feed positions]{#req-feed-position .requirement satisfies="need-stream-balance"} | FR | Number each run's immediate inputs from zero after upstream filtering and reordering. Return that position with every job outcome and any refusal, even for identical jobs completed out of order. |
| [Stop before reusing a position]{#req-position-limit .requirement satisfies="need-stream-balance"} | FR | After accepting position `u64::MAX`, stop before another input read, drain accepted results and report the position limit unless another end was recorded first. The next item remains on a lent stream. |
| [End an idle feed on pool closure]{#req-idle-pool-close .requirement satisfies="need-stream-balance"} | FR | The first poll of graceful close wakes an idle feed even while a claim delays inbox closure. Stop before another read, drain accepted outcomes and report pool closure without a refusal. A feed first polled after intake stops leaves a lazy pipe unattached. |
| [Settle a read racing pool closure]{#req-feed-poll-close .requirement satisfies="need-stream-balance"} | FR | If closing begins during a source poll, honor EOF as exhaustion. A pending poll ends in pool closure without another read. A yielded job awaits refusal with its position, skipping selection, unless the caller withdraws it. |
| [Collect the feed outcome once]{#req-feed-outcome .requirement satisfies="need-stream-balance"} | FR | After the result stream ends, collect exhaustion, pool closure, refusal, cancellation or position limit once. Earlier and repeated calls return no outcome and do no work. |
| [Bound outstanding feed items]{#req-balance-feed-limit .requirement satisfies="need-stream-balance"} | NFR (resource use) | With a feed limit of two and an open source of three jobs, at most two items are pending, accepted or awaiting delivery in total. Taking a result permits one refill. Other callers can use spare worker capacity while the feed is at its limit. |
| [Yield while delivering ready results]{#req-feed-yield .requirement satisfies="need-stream-balance"} | NFR (responsiveness) | With 4,096 ready outcomes at feed limit two, an eager collector yields and receives a wake before draining all results. The caller can resume or cancel intake and still collect every accepted outcome once. |
| [Recover a refused stream item]{#req-balance-refusal .requirement satisfies="need-stream-balance"} | FR | Wait for acceptance before reading another item. Refusal ends intake permanently for that run. Polling to drain earlier outcomes cannot read ahead. Return the refused job and cause once after drain. |
| [Release a stopped feed input]{#req-feed-release .requirement satisfies="need-stream-balance"} | NFR (resource use) | When the feed records its end, release its owned input without waiting for accepted outcomes or run drop. Preserve the recorded end and all accepted waiters. |
| [Resume the immediate input]{#req-resume-balanced-input .requirement satisfies="need-stream-balance"} | FR | After refusal the next item remains unread on a lent stream. Earlier stages may prefetch within their own limits. A retained connection owner still reports an upstream failure. |
| [Recover a routed feed on pool closure]{#req-route-balance .requirement satisfies="need-stream-balance"} | FR | With a lent routed output, drain pool results and recover any pool refusal. Closing the retained reader preserves queued items and returns a blocked send through the router. No automatic replay or double delivery. |
| [Resolve refusal and cancellation]{#req-balance-refusal-race .requirement satisfies="need-stream-balance"} | FR | Acceptance transfers ownership to the pool. Before acceptance, the first recorded cause wins. A recorded refusal preserves the job for return. Cancellation first withdraws it once without a return or start. |
| [Stop one feed independently]{#req-withdraw-feed .requirement satisfies="need-stream-balance"} | FR | Winning cancellation releases the pending submission before returning, without repolling. Repeated requests do nothing. Peers can take the next slot while accepted results drain. Drop withdraws pending work and abandons unread results. Other callers and accepted jobs continue. |
| [Configure initial worker health]{#req-configure-health .requirement satisfies="need-stream-balance"} | FR | At startup fix which workers require a first passing check. Reject invalid positions before spawning. Startup returns without awaiting checks, even when all workers require one. Default pools need no health configuration. |
| [Publish health for a typed worker]{#req-publish-health .requirement satisfies="need-stream-balance"} | FR | Enumerate a pool's worker IDs and publish health in commit order. Reject a foreign group at compile time and an out-of-range ID at update. A publisher for a closed pool cannot affect its replacement. |
| [Respect worker health checks]{#req-health-eligibility .requirement satisfies="need-stream-balance"} | FR | Workers without a check start healthy. A configured worker qualifies only after a passing result. Recheck health and capacity at acceptance. Later changes leave accepted jobs in place. |
| [Stop pending health updates]{#req-stop-health-update .requirement satisfies="need-stream-balance"} | FR | Owner stop or inbox closure releases a health writer blocked on a worker lock. Releasing the lock later cannot apply the abandoned update. |
| [Preserve affinity through a health change]{#req-health-affinity .requirement satisfies="need-stream-balance"} | FR | A keyed submission waits for its assigned worker to recover and have space or for the pool to close. No peer accepts that job. |
| [Choose by estimated load]{#req-least-outstanding .requirement satisfies="need-stream-balance"} | FR | Choose the first minimum in rotation order using one outstanding work estimate per eligible worker, even with export disabled. A stale estimate can favor a busier worker. Sample again after a lost claim. |

## Dependency graphs

Graphs currently move each result to one consumer. [Shared inputs](ROADMAP.md#typed-graph)
and [one job limit across nested graphs](ROADMAP.md#scoped-graph) are planned.

### Attach one graph to one request or a feed {#need-graph-stage .need}

**Acceptance.** Check one revision, then use the same graph on an open feed. Interrupt and
resume a read. Recover the failed revision’s outcome and process the next revision successfully
before closure.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Attach without consuming]{#req-attach-graph-lazily .requirement satisfies="need-graph-stage"} | FR | A graph accepts a native pinned source directly. Preparing and attaching it read no input. Empty input runs no steps. |
| [Compose a prepared graph stage]{#req-graph-stage-pipe .requirement satisfies="need-graph-stage"} | FR | A graph runs alone or in a pipe. Set up once and attach the predecessor once on first poll, even across interrupted reads. Custom `AttachStream<S>` inputs declare a cancellation policy. Generic adapters can forward graph, map or filter results and require `Item: Clone` for cloneable results. A result-only logger and a generic adapter work in either order with direct or lazy attachment. |
| [Reuse the attached topology]{#req-dag-stage-reuse .requirement satisfies="need-graph-stage"} | NFR (resource use) | For 80 requests on one direct feed, wire each job once. Start each request with fresh values and error state. |
| [Limit direct graph intake]{#req-graph-stage-demand .requirement satisfies="need-graph-stage"} | NFR (resource use) | An unpolled graph admits nothing. A direct graph returns one settled result before asking its predecessor for another request. |
| [Settle one graph per item]{#req-settle-graph-item .requirement satisfies="need-graph-stage"} | FR | A drained stage yields one result after cleanup for every admitted request. An application error leaves the next request usable. |
| [Use the same stage for a direct call]{#req-graph-one-path .requirement satisfies="need-graph-stage"} | NFR (compatibility) | Process a direct call as a singleton through the same stage. Preserve the tag and error mapping. Require no map limit. |
| [Keep the singleton adapter lightweight]{#req-graph-singleton-cost .requirement satisfies="need-graph-stage"} | NFR (resource use) | Across 1,024 warmed direct calls to a one-node inline identity DAG, total allocations, queues and task submissions must each be no higher than for the same calls on v0.13.0. |
| [Keep a pending graph with the stage]{#req-graph-stage-owner .requirement satisfies="need-graph-stage"} | FR | Dropping a read leaves the admitted request resumable. Dropping its stage stops intake and releases inline work or requests abort of spawned work. |
| [Wake an idle DAG on cancellation]{#req-dag-idle-cancel .requirement satisfies="need-graph-stage"} | FR | Cancellation wakes an idle graph without admitting work. A pre-cancelled singleton starts no jobs. Direct, lazy and owned attachment stop at the source. Apply the same rule to graph predicates, parallel branches and mapped graphs feeding a route, a partition or either side of a queue. Drain accepted work and leave later input unread. Ordinary jobs require no token. |
| [Account for a request racing cancellation]{#req-dag-admission-cutoff .requirement satisfies="need-graph-stage"} | FR | Cancellation before a pull leaves the item upstream. If cancellation is visible after the pull but before dispatch, return one cancellation error without starting the job. Drain started work and leave later items unread. A producer declared with `DrainResults` or `owned_map.drain_results()` owns intake until it finishes. |
| [Preserve the first terminal cause]{#req-dag-terminal-order .requirement satisfies="need-graph-stage"} | FR | The first job failure or cancellation stops new jobs for that request. Drain active work and report that cause once, even if cleanup fails. On cancellation, maps and filters on either side stop reading, skip queued calls, drain active calls and preserve upstream errors. Inline pipes preserve borrowed application errors. |
| [Keep overlapping requests independent]{#req-dag-revision-isolation .requirement satisfies="need-graph-stage"} | FR | With two slots, a ready revision can finish before a blocked peer. Each has its own job budget and results. A failure leaves its peer usable. |

### Connect handlers by explicit dependencies {#need-graph-topology .need}

**Acceptance.** Bind the graph to an existing command. Two producers return distinct scores of
the same type. Reversing their edges swaps the join inputs on a direct call and a feed,
regardless of completion order. Signatures stay unchanged.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Keep both products reusable]{#req-retain-graph-products .requirement satisfies="need-graph-topology"} | NFR (compatibility) | Ordinary node and edge products retain their exact CGP types when used in a graph. Imported providers need no local wrapper. |
| [Require unique endpoints]{#req-reject-graph-keys .requirement satisfies="need-graph-topology"} | FR | Every tuple names one source and one destination by type. Reject missing endpoints and duplicate nodes, including aliases for the same provider. |
| [Size ordinary graph queries]{#req-graph-query-capacity .requirement satisfies="need-graph-topology"} | FR | Ordinary products accept up to 16 nodes and 16 edges by default. Each excess count fails compilation unless its own limit is raised. Raising a limit preserves the resolved connections. |
| [Choose producers in edge order]{#req-order-graph-edges .requirement satisfies="need-graph-topology"} | FR | An explicit edge selects the named producer even when outputs have equal types. One input passes through intact. Several form a product in incoming edge order. |
| [Reject invalid DAG wiring]{#req-check-graph-edges .requirement satisfies="need-graph-topology"} | FR | Without an executor, reject empty graphs, self or forward dependencies, wrong handler signatures, a wrong final result and repeated moves of an owned output. |
| [Delegate directly to a graph]{#req-delegate-dag .requirement satisfies="need-graph-topology"} | FR | `DagHandlers` is the sole graph provider. Binding `HandlerComponent` to the checked graph preserves `CanHandle<Code, Input>` without a forwarding handler or a caller-supplied proof. |
| [Compose a graph as a handler]{#req-compose-dag .requirement satisfies="need-graph-topology"} | FR | Two distinct graphs compose in the same pipe or parallel group without path parameters. The pipe passes the first result to the second graph. The group supplies the same input to both. |
| [Reuse explicit edges on a feed]{#req-stream-explicit-dag .requirement satisfies="need-graph-topology"} | FR | The checked graph runs directly and on a native feed with the same input order, admission limit, failure and cancellation rules as the owned stage. |
| [Choose a provider for each role]{#req-bind-graph-roles .requirement satisfies="need-graph-topology"} | FR | An application can replace a provider or bind two distinct roles to the same implementation without changing any edges. Reject a missing or incompatible binding. |

### Reuse indexed nodes across graphs {#need-graph-generics .need}

**Acceptance.** Add `#[cgp_index]` to a node product shared by two graphs with different edges.
Both retain their types. Two applications delegate and compose the same generic graph with
different providers, without search limits or node positions.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Find a node by type]{#req-index-graph-nodes .requirement satisfies="need-graph-generics"} | FR | Each distinct provider type selects its position in declaration order. Reject missing keys and duplicates, including aliases for one type. |
| [Recover the original node product]{#req-indexed-graph-items .requirement satisfies="need-graph-generics"} | NFR (compatibility) | A caller can recover the exact original ordered product from the index for values, pipes and parallel groups without redeclaring the members. |
| [Select the index automatically]{#req-select-graph-index .requirement satisfies="need-graph-generics"} | FR | Callers can index the node product without changing the graph declaration, even through imports, renames or macro expansion. Equivalent products resolve to the same graph type. |
| [Resolve every indexed edge]{#req-indexed-graph-capacity .requirement satisfies="need-graph-generics"} | FR | Indexed graphs require no node or edge capacity. A missing endpoint beyond the ordinary limits still fails compilation. |
| [Check open provider types]{#req-open-graph-bounds .requirement satisfies="need-graph-generics"} | FR | A caller can leave types, lifetimes, const parameters and associated types open without a sample implementation. Node types must remain provably distinct. |
| [Resolve each actual edge product]{#req-resolve-generic-edges .requirement satisfies="need-graph-generics"} | FR | Each instantiation uses its own edges and preserves the same positions as a concrete declaration, even when the edge counts differ. |
| [Export a generic graph provider]{#req-reuse-generic-graph .requirement satisfies="need-graph-generics"} | NFR (compatibility) | A downstream caller uses an exported generic graph with direct delegation, a pipe and a parallel group without referencing a generated table or a macro helper crate. |

### Supply inputs to graph handlers {#need-graph-signatures .need}

**Acceptance.** With two slots, a smoke test reads a single build while policy loading waits. The scan starts when the policy arrives and finishes before smoke returns. Both see the same image and approval waits for both receipts.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Connect a product of handlers]{#req-infer-graph-inputs .requirement satisfies="need-graph-signatures"} | FR | A node with no incoming edge takes the request. Every other node takes only the results selected by its incoming edges. A join can include the original request by selecting a root that returns it unchanged. |
| [Distribute the request to its roots]{#req-graph-root-ownership .requirement satisfies="need-graph-signatures"} | FR | One root takes the original request by move. For N roots, the graph makes N−1 request clones. A single root needs no Clone bound. |
| [Bound ready jobs across one request]{#req-dag-node-capacity .requirement satisfies="need-graph-signatures"} | NFR (resource use) | With three ready roots and a limit of one or two, active jobs per request never exceed the configured limit. |
| [Give free slots to ready jobs]{#req-dag-slot-progress .requirement satisfies="need-graph-signatures"} | FR | A join waiting for input uses no slot. With two slots, two ready roots can start together. Releasing either lets a third start before the other root returns. |
| [Use a fixed application command]{#req-graph-fixed-command .requirement satisfies="need-graph-signatures"} | NFR (compatibility) | A caller can bind the same checked graph to a fixed application command for direct and stream use without naming internal search paths. Each job receives the intended command. |
| [Return the selected result after drain]{#req-graph-final-output .requirement satisfies="need-graph-signatures"} | FR | The final declaration selects the output. A ready output waits for all required cleanup, and a failure in an independent job still fails the request. |
| [Start each reader on its own inputs]{#req-dag-independent-readers .requirement satisfies="need-graph-signatures"} | FR | With two slots, one build feeds smoke before policy arrives and scan before smoke finishes. A reader never starts before all its inputs arrive. |
| [Reject unresolved input types]{#req-reject-graph-sources .requirement satisfies="need-graph-signatures"} | FR | A node with no incoming edge fails to compile if it cannot accept the request, even when exactly one earlier producer returns the type it needs. |
| [Keep reader signatures stable]{#req-borrow-graph-output .requirement satisfies="need-graph-signatures"} | FR | A producer returns a plain non-cloneable `T`. An inline or local reader borrows `&T` across an await. Adding a reader changes neither signature. |
| [Join borrowed results in edge order]{#req-borrow-graph-join .requirement satisfies="need-graph-signatures"} | FR | A reader with several incoming edges borrows each value in edge order. It runs once all of its own inputs and a slot are available. |
| [Reject conflicting ownership]{#req-check-graph-lifetimes .requirement satisfies="need-graph-signatures"} | FR | Reject two moves, a move competing with a borrow, or a reference escaping from a job or join at compile time. |
| [Release one shared result]{#req-release-graph-value .requirement satisfies="need-graph-signatures"} | FR | The shared value is released once after the last user exits on success, failure, cancellation or owner drop. |
| [Check transfer at worker submission]{#req-graph-worker-transfer .requirement satisfies="need-graph-signatures"} | NFR (compatibility) | Run transferable single readers and borrowed joins on Tokio and Smol workers. Accept local-only captures inline and locally. Reject them at worker submission. |

### Reuse checks in nested branches {#need-graph-branches .need}

**Acceptance.** Security and license checks borrow one image. At a limit of two, logging can use the license verdict before its branch drains. Publication waits for both verdicts, a log receipt and successful cleanup. A late failure suppresses publication for that revision only.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Keep branch intermediates private]{#req-hide-graph-locals .requirement satisfies="need-graph-branches"} | FR | A nested graph receives inputs through its incoming edges. Only its last result is visible outside. Edges can select equal results from different branches without tags. |
| [Read a branch before its sibling finishes]{#req-graph-branch-progress .requirement satisfies="need-graph-branches"} | FR | An outer consumer with all its inputs ready may use a free slot while an unrelated branch is pending. |
| [Read an export before its scope drains]{#req-dag-early-export .requirement satisfies="need-graph-branches"} | FR | With a free slot, an outer reader can consume a finished export while an independent effect inside that same scope is pending. A failed effect still fails the request. |
| [Stop nested work on the first failure]{#req-nested-dag-drain .requirement satisfies="need-graph-branches"} | FR | Failure or cancellation stops new jobs throughout the request. Drain active jobs and return the first cause once, even after an early result. |
| [Share the graph limit across scopes]{#req-share-graph-budget .requirement satisfies="need-graph-branches"} | NFR (resource use) | A limit of two permits at most two active jobs across all nested graphs of one request. A limit of one still allows a child to finish. Overlapping requests keep separate budgets. |
| [Publish matching verdicts only]{#req-separate-graph-revisions .requirement satisfies="need-graph-branches"} | FR | With two revisions in flight, publish each successful revision once after all its jobs and logging succeed. A late failure in either branch blocks only that revision. |

### Choose graph planning and execution independently {#need-graph-boundary .need}

**Acceptance.** Check a graph without an executor, then enable execution and run it on a feed.
The topology stays fixed even with all features. A facade-only caller builds without graph
dependencies.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Check the graph without a runtime]{#req-graph-pure-plan .requirement satisfies="need-graph-boundary"} | NFR (portability) | With execution disabled the graph package checks the handler inputs and expected output for a specific application and command without depending on the concurrency facade or an executor. |
| [Enable graph execution separately]{#req-graph-execution-option .requirement satisfies="need-graph-boundary"} | FR | Enabling execution runs the checked declaration as a handler or native stream with the application’s existing executor selection. |
| [Execute a fixed DAG without a graph scheduler]{#req-dag-no-runner .requirement satisfies="need-graph-boundary"} | NFR (packaging) | A checked DAG runs through native stream operations and the application’s executor without a graph runner binding or a separate graph scheduling loop. |
| [Exclude dynamic graphs from every build]{#req-graph-registration-choice .requirement satisfies="need-graph-boundary"} | NFR (packaging) | Every feature combination excludes runtime graph registration, custom graph runners, the dedicated graph scheduler and the retired `cgp-concurrency-macros` crate. |
| [Retain ownership across the package boundary]{#req-graph-extracted-owner .requirement satisfies="need-graph-boundary"} | FR | The DAG stage retains ownership of every admitted job through completion, cancellation and drain. Dropping the owner releases inline work and requests abort of spawned tasks. |
| [Use concurrency independently]{#req-graph-free-facade .requirement satisfies="need-graph-boundary"} | NFR (packaging) | A facade-only build includes neither the graph package nor the retired graph macro crate in its normal dependencies. |

## Service coordination

These [service contracts](DESIGN.md#work-across-service-instances) and the
[proxy workflow](ROADMAP.md#proxy-work) are unscheduled.

### Recover queued work after a restart {#need-durable-queue .need}

**Acceptance.** After a lost reply, recover the receipt by batch ID and release the producer’s
copy. Restart with storage intact. Crash after saving the batch but before confirmation. The
replacement consumer recognizes the ID, skips the write and confirms. After another restart,
find one saved batch, no queued copy and one free slot.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Recover an acknowledged item]{#req-recover-an-acknowledged-item .requirement satisfies="need-durable-queue"} | FR | The queue takes responsibility when it durably accepts an item, even if the receipt is lost. The receipt identifies the accepted item. With storage intact, accepted work survives a restart after the producer releases its copy. |
| [Distinguish refusal from uncertain acceptance]{#req-distinguish-refusal-from-uncertain-acceptance .requirement satisfies="need-durable-queue"} | FR | A definite refusal returns the original item. If acceptance is uncertain, the producer gets the item ID and an unknown outcome. |
| [Resolve a lost queue receipt]{#req-resolve-a-lost-queue-receipt .requirement satisfies="need-durable-queue"} | FR | Within the queue’s stated retention window, lookup or repeat submission of the same ID and contents recovers the recorded receipt without adding another item. Unknown outcomes outside that guarantee cause no automatic retry. |
| [Reject conflicting queue submissions]{#req-reject-conflicting-queue-submissions .requirement satisfies="need-durable-queue"} | FR | While an ID is retained, reusing it with different contents returns a conflict and preserves the original item. |
| [Share queue capacity across producers]{#req-share-queue-capacity-across-producers .requirement satisfies="need-durable-queue"} | NFR (resource use) | Ready, delayed and claimed items share the outstanding limit until processing is confirmed or the item is durably set aside. With one slot free, only one competing send succeeds. The other producer can tell whether it waits or is refused. |
| [Bound active deliveries]{#req-bound-active-deliveries .requirement satisfies="need-durable-queue"} | NFR (resource use) | The queue limits simultaneous claims separately from outstanding items. A released, expired or settled claim frees one delivery slot. |
| [Limit the size of a queued item]{#req-limit-the-size-of-a-queued-item .requirement satisfies="need-durable-queue"} | NFR (resource use) | A producer knows the maximum item size. A larger item is refused before acceptance and consumes no slot. |
| [Claim an item for processing]{#req-claim-an-item-for-processing .requirement satisfies="need-durable-queue"} | FR | Competing consumers can hold only one current, time-limited claim for an item. Its holder can renew it or give it up for another consumer. |
| [Recognize a redelivered item]{#req-recognize-a-redelivered-item .requirement satisfies="need-durable-queue"} | FR | Delivery is at least once. If a claim expires with attempts remaining, another consumer can receive the same ID and contents under a new claim. |
| [Reject an expired delivery claim]{#req-reject-an-expired-delivery-claim .requirement satisfies="need-durable-queue"} | FR | Only the current claim can renew, release or confirm an item. Late actions from a previous attempt leave the current claim intact. |
| [Retire confirmed work]{#req-retire-confirmed-work .requirement satisfies="need-durable-queue"} | FR | Once the queue records confirmation, repeating it for the same attempt is safe. The item stays retired across queue and consumer restarts. |
| [Bound delivery retries]{#req-bound-delivery-retries .requirement satisfies="need-durable-queue"} | FR | A retryable failure delays redelivery by the configured interval. The attempt limit includes the first delivery and expired attempts and survives restart. A permanent failure skips retries. |
| [Preserve failed queue items]{#req-preserve-failed-queue-items .requirement satisfies="need-durable-queue"} | FR | Permanent failures and exhausted retries leave a durable record of the item, its ID, cause and attempt count. Other items can proceed. |
| [Replay a failed queue item]{#req-replay-a-failed-queue-item .requirement satisfies="need-durable-queue"} | FR | A deliberate replay admits the failed item under its original ID with a fresh attempt limit. A refused replay leaves the failed record available. |
| [Allow independent deliveries to finish out of order]{#req-allow-independent-deliveries-to-finish-out-of-order .requirement satisfies="need-durable-queue"} | FR | While one item is delayed or claimed, a later item can finish first if delivery capacity is available. |
| [Stop a queue consumer safely]{#req-stop-a-queue-consumer-safely .requirement satisfies="need-durable-queue"} | FR | A stopping consumer takes no new claims. It can finish and confirm active work or relinquish it. Unclaimed items stay available to other consumers. |
| [Inspect outstanding queue work]{#req-inspect-outstanding-queue-work .requirement satisfies="need-durable-queue"} | FR | A caller can see counts of ready, claimed, delayed and failed items and the age of the oldest outstanding item without taking a delivery. |

### Proxy independent requests {#need-proxy .need}

**Acceptance.** Deny a forward target or stop during a successful check.
Neither triggers lookup. Change the resolver answer after approval and
connect to the approved endpoint. Cancel before dispatch with zero attempts.

- **Isolation.** Stall Blue while Green finishes. Return identical failures
  in reverse order to the correct callers.
- **Streaming.** Read the first chunk before the rest is ready. Pause an
  upload and read an early response on the same exchange.
- **Capacity.** Let the later request acquire the only permit. Finish its
  response to unblock the earlier request. Check reuse after disconnect.
- **Shutdown.** With one permit, accept two requests and leave a third
  unread. Finish or discard the unread first reply. The second completes
  and the third never starts.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Check the requested target]{#req-proxy-target .requirement satisfies="need-proxy"} | FR | The application authorizes a forward target before resolution. A denied target causes no lookup or dispatch. |
| [Use the approved endpoint]{#req-proxy-endpoint .requirement satisfies="need-proxy"} | FR | Resolve an allowed target once per attempt. Lookup failure or endpoint denial stops before dispatch. If the attempt proceeds, connect to the endpoint approved for that request without another lookup. |
| [Keep services independent]{#req-proxy-service .requirement satisfies="need-proxy"} | FR | With caller and transfer capacity available, a request to Green can finish while admission to Blue is blocked. |
| [Honor the selected service]{#req-proxy-choice .requirement satisfies="need-proxy"} | FR | Choose once for a live reverse proxy request. Failed or cancelled selection skips submission. Wait for space in the selected pool or return its refusal on closure. Never fall through to a peer. |
| [Withdraw a pending proxy request]{#req-proxy-withdraw .requirement satisfies="need-proxy"} | FR | A visible stop skips or interrupts target checks, service selection, lookup and submission. A stop during a successful check prevents the next operation even in the same poll. Cancellation wins a tie with available capacity. Accepted jobs stay with the pool. |
| [Check cancellation before dispatch]{#req-proxy-dispatch .requirement satisfies="need-proxy"} | FR | Stop a permit wait immediately. A peer can take the next permit despite blocked error reporting. A stop at final dispatch yields one cancellation and zero attempts. A later stop signals live exchanges and preserves completed results. Never replay automatically. |
| [Return the matching response]{#req-proxy-response .requirement satisfies="need-proxy"} | FR | Each caller receives its own response or error, including identical errors returned out of order before dispatch. A body failure after delivery starts cannot produce a second response. |
| [Handle a missing request report]{#req-proxy-report-loss .requirement satisfies="need-proxy"} | FR | When a request task fails without its normal report, interrupt only its unfinished exchange or preserve its completed response. Never replay or send a second reply based on that failure. |
| [Drain a later response first]{#req-proxy-response-order .requirement satisfies="need-proxy"} | FR | When a later independent request holds the only exchange permit, its caller can consume or discard its body before an earlier request finishes. Collecting ordered reports must allow both transfers to complete. |
| [Finish beside a stalled response]{#req-proxy-body-progress .requirement satisfies="need-proxy"} | FR | With two call slots and two exchange permits, a stalled response body leaves an independent request able to finish or report a service error before the first reader resumes. |
| [Start reading a streaming response]{#req-proxy-reader .requirement satisfies="need-proxy"} | FR | With a body larger than its buffer, the caller receives headers and can read the first chunk before the relay finishes. Reading frees space for the next chunk. |
| [Bound live transfers]{#req-proxy-transfer .requirement satisfies="need-proxy"} | NFR (resource use) | With one exchange allowed, block the next exchange through the last read or discard and both relay exits. At one chunk per direction, at most two chunks await a reader across the exchange. |
| [Serve an early response]{#req-proxy-duplex .requirement satisfies="need-proxy"} | FR | A stalled upload leaves response capacity available in the same exchange. Stopping the upload for a final response preserves the response reader and relay. |
| [Stop an interrupted transfer]{#req-proxy-stop .requirement satisfies="need-proxy"} | FR | A deadline or disconnect stops both directions. Capacity returns after cleanup even if the caller leaves before collecting the reply. Unrelated requests can continue. |
| [Stop accepting proxy requests]{#req-proxy-intake .requirement satisfies="need-proxy"} | FR | Graceful stop prevents another input poll and leaves active calls running. Settle a request yielded by a poll already in progress once, including a refusal if its pool closes before admission. |
| [Drain responses during shutdown]{#req-proxy-drain .requirement satisfies="need-proxy"} | FR | Continue serving or disposing of replies while the pool closes. With one permit, an unread first reply must not strand the second accepted request. Finish shutdown only after active calls settle, the pool exits and transfers finish cleanup. |

### Decide whether to retry a remote request {#need-remote-retry .need}

**Acceptance.** Lose the reply to an accepted order. Report its ID, destination and unknown
outcome. Retry within the service’s window and recover the result with exactly one order.
Correct and resubmit a refused request without duplication.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Report where dispatch failed]{#req-report-where-dispatch-failed .requirement satisfies="need-remote-retry"} | FR | An unknown route returns a routing error before any service is called. |
| [Identify an unsent request]{#req-identify-an-unsent-request .requirement satisfies="need-remote-retry"} | FR | When a known service cannot be contacted before sending, the caller learns the destination and that the request was never sent. |
| [Recognize a remote refusal]{#req-recognize-a-remote-refusal .requirement satisfies="need-remote-retry"} | FR | An explicit refusal identifies the request and destination. It confirms that the service neither accepted nor performed the requested work. |
| [Distinguish acceptance from completion]{#req-distinguish-acceptance-from-completion .requirement satisfies="need-remote-retry"} | FR | A receipt identifies the request and destination and confirms acceptance only. Completion reports the result for that same request, including any application error. |
| [Report an uncertain remote outcome]{#req-report-an-uncertain-remote-outcome .requirement satisfies="need-remote-retry"} | FR | After a lost reply, the caller gets the request ID and destination. Without a receipt or result, acceptance is unknown. With a receipt but no result, only completion is unknown. |
| [Retry a remote request safely]{#req-retry-a-remote-request-safely .requirement satisfies="need-remote-retry"} | FR | When the service supports retries by ID, resending the same request in its retry window produces one effect and returns its outcome. |
| [Avoid an unsafe retry]{#req-avoid-an-unsafe-retry .requirement satisfies="need-remote-retry"} | FR | If the service offers no retry guarantee or its retry window has expired, an uncertain outcome reaches the caller without automatic retry. |

### Share worker capacity across gateways {#need-remote-workers .need}

**Acceptance.** Two gateways compete for the last worker slot. Only one job enters. After worker
loss, the other gateway identifies it and returns the recorded result unchanged. If none exists,
report unknown completion without starting a replacement.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Choose an available remote worker]{#req-choose-an-available-remote-worker .requirement satisfies="need-remote-workers"} | FR | An unkeyed job can start on a worker with space while another worker is full. |
| [Skip a departed worker]{#req-skip-a-departed-worker .requirement satisfies="need-remote-workers"} | FR | After learning that a worker has left, a gateway sends it no jobs until it rejoins. |
| [Enforce a shared worker limit]{#req-enforce-a-shared-worker-limit .requirement satisfies="need-remote-workers"} | NFR (resource use) | When two gateways submit jobs for the last slot on an available worker, exactly one job is accepted. The other waits or receives a refusal. |
| [Account for a job after worker loss]{#req-account-for-a-job-after-worker-loss .requirement satisfies="need-remote-workers"} | FR | After worker loss, lookup by job ID through a surviving gateway preserves known acceptance and returns any recorded result, including a failure. If no result is known, the caller sees that completion is unknown. |
| [Avoid duplicate work after worker loss]{#req-avoid-duplicate-work-after-worker-loss .requirement satisfies="need-remote-workers"} | FR | Neither worker loss nor repeated lookups automatically resubmit the job. |

### Keep related work in order when its owner changes {#need-partition-handoff .need}

**Acceptance.** Move account A while A1 runs and A2 waits. B1 on another partition can finish
during the move. A2 starts only after A1 settles. A late reply cannot overwrite the recorded
result.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Agree on a key’s owner]{#req-agree-on-a-keys-owner .requirement satisfies="need-partition-handoff"} | FR | Gateways with the same partition assignment choose the same owner for a key, including after a gateway restart. |
| [Preserve key order during handoff]{#req-preserve-key-order-during-handoff .requirement satisfies="need-partition-handoff"} | FR | The new owner waits for the earlier accepted job’s outcome before starting the next job for that key. An unknown outcome keeps the next job waiting. |
| [Protect the new owner’s result]{#req-protect-the-new-owners-result .requirement satisfies="need-partition-handoff"} | FR | After handoff only the new owner can commit the next result. A late reply from the previous owner cannot overwrite a settled outcome. |
| [Keep other keys moving]{#req-keep-other-keys-moving .requirement satisfies="need-partition-handoff"} | FR | While a key waits for its previous owner’s outcome, another key on an unaffected partition can finish if its worker has capacity. |

## Diagnostics and performance

[Diagnostics](ROADMAP.md#v0.17.0-diagnose-failures-and-trace-work-across-tasks)
are planned. The [benchmark matrix](TRACEABILITY.md#performance) distinguishes
current measurements from graph comparisons still using the v0.13 baseline.

### Diagnose failures and trace cleanup across tasks {#need-diagnostics .need}

**Acceptance.** Two HTTP reports share a tag. Trace one read failure to
its report, stage and item. Cancel the other and distinguish the request
from cleanup. Export for one application only. Preserve both outcomes,
[stage counts](#need-stream-observation) and [handler completions](#req-handler-completions).

Submit from both applications to one worker. Change the parent before
first poll. Attribute each job to its caller and check which subscriber
gets each feed and worker record.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Identify the source of a failure]{#req-report-typed-failure .requirement satisfies="need-diagnostics"} | FR | A local record distinguishes a malformed item, a read failure and a spawned task failure even when two causes produce the same application error. A cleanup panic after a handler return is a task failure. The caller receives the original typed result. |
| [Exclude raw log entries by default]{#req-exclude-raw-log-entries-by-default .requirement satisfies="need-diagnostics"} | FR | Default HTTP diagnostics omit the original log line. |
| [Locate a failure across tasks]{#req-locate-a-failure-across-tasks .requirement satisfies="need-diagnostics"} | FR | A failure or cancellation can be traced across tasks to its run, stage and item even when two runs use the same operation tag. |
| [Preserve the submitting context]{#req-preserve-parent-trace .requirement satisfies="need-diagnostics"} | FR | Logs and spans follow the submitting run, stage and item across tasks. Capture the pool submission's parent once on first poll. Preserve it through retries, execution and cleanup without leaking it to another job. An unpolled submission captures nothing and emits no job record. |
| [Close each trace once]{#req-close-each-trace-once .requirement satisfies="need-diagnostics"} | FR | A run’s trace ends exactly once on success, failure, explicit cancellation or owner drop. |
| [Confirm cleanup after a stop request]{#req-trace-cleanup-exit .requirement satisfies="need-diagnostics"} | FR | The caller can distinguish an abort request from observed task exit, including cleanup that finishes after owner drop. |
| [Control diagnostics per application]{#req-control-diagnostics-per-application .requirement satisfies="need-diagnostics"} | FR | Each application’s log filters and trace sampling choices affect only its own output. |
| [Keep shared pool diagnostics separate]{#req-pool-diagnostic-scope .requirement satisfies="need-diagnostics"} | FR | Feed settings govern intake and delivery records. Pool settings govern job execution and cleanup records. A shared worker preserves the submitting parent without inheriting the feed's recorder or export settings. |
| [Choose logs and traces independently]{#req-select-diagnostics .requirement satisfies="need-diagnostics"} | FR | An application can enable logs, tracing, both or neither and supply its own subscribers and exporters. Local observation works without them. |
| [Preserve behavior under diagnostics]{#req-passive-diagnostics .requirement satisfies="need-diagnostics"} | NFR | For identical inputs and controlled scheduling, diagnostic settings leave readings, worker choices, outcomes and cleanup unchanged. |
| [Keep processing during export failure]{#req-isolate-export-failure .requirement satisfies="need-diagnostics"} | NFR (responsiveness) | Each record lost to a full or closed sink or a failed export increments the affected application's loss count once. Submission, delivery and cleanup continue without waiting for the exporter. |

### Measure the cost of concurrency {#need-performance .need}

**Acceptance.** Process the same 4,096 HTTP records with one stage and with two, allowing eight
items per stage. Require identical reports. Compare time to first result, records per second and
peak heap.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Measure the cost of a single graph request]{#req-measure-the-cost-of-a-single-graph-request .requirement satisfies="need-performance"} | FR | For the same graph input, callers can compare time to first result and allocation count for a direct call and a one-request stream. |
| [Compare throughput and memory use]{#req-compare-throughput-and-memory-use .requirement satisfies="need-performance"} | FR | For equivalent reports, callers can compare time to first result, throughput and peak heap use under the same execution conditions. |
| [Compare graph concurrency limits]{#req-compare-graph-concurrency-limits .requirement satisfies="need-performance"} | FR | Callers can compare throughput at one and two concurrent graph requests with the same workload and account for every result. |
| [Measure group overhead]{#req-measure-group-overhead .requirement satisfies="need-performance"} | FR | Callers can measure the cost of starting and waiting for a group at a given job count and execution setting. |

## Other proposals

### Adapt results to named fields {#need-named-results .need}

**Acceptance.** Select two same-typed verdicts by name in reverse producer order without
changing either producer.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Select equal results by role]{#req-label-graph-outputs .requirement satisfies="need-named-results"} | FR | An adapter supplies the selected fields in the consumer’s declared order. |
| [Reject a missing or ambiguous field]{#req-reject-graph-fields .requirement satisfies="need-named-results"} | FR | Reject a missing, repeated or wrongly typed requested field at compile time. |

### Convert an input before handing it to a handler {#need-conversion .need}

**Acceptance.** Narrow a port number before dispatch. The handler receives 443 once. Overflow
returns the conversion error without a call.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Pass a converted value to the next handler]{#req-convert-handler-input .requirement satisfies="need-conversion"} | FR | For an infallible conversion or a successful fallible conversion, the next handler receives the converted value exactly once. |
| [Preserve a conversion failure]{#req-preserve-conversion-error .requirement satisfies="need-conversion"} | FR | If conversion fails, the caller receives the original cause in the application error and no later handler runs. |

### Approve the image built for this release {#need-build-approval .need}

**Acceptance.** Drop release A during a tool call. B uses the shared pool to publish its own
signed image during A’s cleanup. Repeat B with receipts for A’s image and stop before signing.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Isolate concurrent release runs]{#req-isolate-build-runs .requirement satisfies="need-build-approval"} | FR | Releases sharing clients and a blocking pool use distinct workspaces, candidates and temporary keys. Ending one run leaves the others usable. |
| [Keep build resources through the last tool call]{#req-retain-build-resources .requirement satisfies="need-build-approval"} | NFR (resource use) | Even if the caller drops a run, its temporary files and keys remain usable through the last active tool call and are released once that call exits. |
| [Check one build without Docker]{#req-check-image-in-memory .requirement satisfies="need-build-approval"} | FR | With in-memory providers, the same pipeline builds once and both checks inspect that image without invoking Docker. |
| [Publish a release without external tools]{#req-publish-image-in-memory .requirement satisfies="need-build-approval"} | FR | In-memory staging, signing and publication use the same approved digest and make zero external tool calls. |
| [Identify a failed build operation]{#req-preserve-build-failure .requirement satisfies="need-build-approval"} | FR | A service error reports the failed operation, its original cause and the image digest when available. |
| [Reject receipts for another image]{#req-approve-original-image .requirement satisfies="need-build-approval"} | FR | Signing starts only when all required receipts match the original build digest. Even if they all agree on another image, the caller sees the failed check and both digests. |

### Choose the build profile and release destination {#need-build-requests .need}

**Acceptance.** Submit Debug, local Release and published Release together. Debug finishes last.
Return profiles in order. Verify the local artifact after cleanup and the published tag. A local
failure affects only that result.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Run the CLI in both profiles]{#req-run-image-cli .requirement satisfies="need-build-requests"} | FR | The same smoke test runs the CLI successfully in both Debug and Release images. |
| [Distinguish Debug and Release images]{#req-distinguish-image-contents .requirement satisfies="need-build-requests"} | FR | Debug includes symbols and debugging tools. The minimal Release image contains a stripped binary. |
| [Reject a blank build source]{#req-reject-blank-build-source .requirement satisfies="need-build-requests"} | FR | A blank source fails before any service call. |
| [Select the requested build pipeline]{#req-dispatch-build-request .requirement satisfies="need-build-requests"} | FR | A valid typed request runs only the selected profile under the caller’s tag and returns the common build outcome. |
| [Skip reporting a failed build]{#req-skip-failed-build-report .requirement satisfies="need-build-requests"} | FR | A failed build returns its error without calling the reporting service. |
| [Keep a signed artifact locally]{#req-keep-local-signature .requirement satisfies="need-build-requests"} | FR | Without a repository, the build uses the local format and makes no registry calls. The returned artifact and signature remain usable after cleanup. |
| [Publish the staged image]{#req-publish-staged-release .requirement satisfies="need-build-requests"} | FR | With a repository, staging can overlap the checks. Publication requires a matching staging receipt and the caller can verify the tag and signature against the approved digest. |
| [Account for artifacts after a release failure]{#req-account-for-staged-artifacts .requirement satisfies="need-build-requests"} | FR | If the run fails after staging, the caller can determine which artifacts remain under the application’s ownership policy. |
| [Choose the first compatible image format]{#req-choose-registry-format .requirement satisfies="need-build-requests"} | FR | For a registry build the first builder preference supported by the registry is selected before building exactly once. |
| [Report incompatible image formats]{#req-reject-registry-formats .requirement satisfies="need-build-requests"} | FR | If no format is shared, the caller receives both supported sets and the builder never runs. |
| [Return one outcome per build request]{#req-order-build-outcomes .requirement satisfies="need-build-requests"} | FR | A batch returns every success and error in submission order, even when later builds finish first. |
| [Bound build requests independently of image checks]{#req-bound-build-requests .requirement satisfies="need-build-requests"} | NFR (resource use) | At a batch limit of two, a third request waits for an admitted request to finish. Checks within a release use their own limit. |

### Track and resume a workflow across attempts {#need-workflow-recovery .need}

**Acceptance.** Overlap two runs. One fails permanently. The other retries a transient error,
saves A and resumes at B after interruption. Keep separate histories and one final outcome per
run.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Keep each run’s history separate]{#req-isolate-run-history .requirement satisfies="need-workflow-recovery"} | FR | A run’s history starts with its own start event and contains only its own progress, even when two runs interleave. |
| [Record one terminal event per run]{#req-finish-run-history .requirement satisfies="need-workflow-recovery"} | FR | Each completed run has exactly one terminal event matching its outcome, including when it needed several attempts. |
| [Bound retries of transient failures]{#req-limit-workflow-attempts .requirement satisfies="need-workflow-recovery"} | FR | The application sets the attempt limit, including the first call. A transient failure permits another attempt within that limit. Success or exhaustion ends retries. |
| [Stop retries on permanent failure or cancellation]{#req-stop-workflow-retries .requirement satisfies="need-workflow-recovery"} | FR | A failure classified as permanent or cancellation before the next attempt prevents that attempt from starting. |
| [Resume from the last saved step]{#req-resume-saved-step .requirement satisfies="need-workflow-recovery"} | FR | After restoring a checkpoint for A, B receives the saved output without another invocation of A. |
| [Avoid duplicate effects during recovery]{#req-account-for-unconfirmed-effect .requirement satisfies="need-workflow-recovery"} | FR | If B produced an external effect before its checkpoint was saved, the caller can determine whether B is replayed and prevent the same effect from being applied twice. |
