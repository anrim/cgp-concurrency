# User needs and requirements

## Purpose

This document describes what callers need from CGP Concurrency and the behavior they can expect for each need.

## Scope

The requirements cover streams, batches, dependency graphs, coordination within and across services, and visibility into progress and resource use. The [matrix](TRACEABILITY.md#requirements-traceability) distinguishes current checks from planned work, including proposals for the build application and workflow recovery.

## Intended use

CGP Concurrency is a stream-native asynchronous framework for building distributed streaming applications in Rust. Callers combine handlers into pipelines, limit concurrent work and read results while input is still arriving. The same pipeline can process a live feed, a batch or a single request.

Callers can [define a bounded stream pipeline once](#need-stream-queue)
and let each application choose where it runs and how many results can
wait between stages.

Callers can express dependencies between steps as a directed acyclic graph (DAG). Independent steps can run concurrently. Several requests can follow the same graph at once, with separate limits on active requests and on steps within each request.

## User needs

Each need has an acceptance scenario and a table of requirements. Functional requirements (FR) describe what callers can do and observe. Non-functional requirements (NFR) specify constraints on resource use, responsiveness and compatibility.

### Pass one handler’s result to the next {#need-pipeline .need}

**Acceptance.** Given server A and port text `443`, the report shows A and the number 443. Given A and `invalid`, it still shows A and leaves the port blank.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Feed typed results into the next handler]{#req-feed-typed-results-into-the-next-handler .requirement satisfies="need-pipeline"} | FR | The next handler receives the previous handler’s successful output with its declared type. |
| [Keep individual results available]{#req-keep-individual-results-available .requirement satisfies="need-pipeline"} | FR | When a stage returns individual results as data, the next stage can inspect each value or error. |
| [Stop a pipeline on a stage error]{#req-stop-a-pipeline-on-a-stage-error .requirement satisfies="need-pipeline"} | FR | A failed stage returns its error to the caller and skips every later stage. |

### Choose a handler or reject an item {#need-routing .need}

**Acceptance.** A log collector sends an error entry to the alert service and a routine entry to storage. An oversized error entry reaches neither. The collector recovers it, raises the size limit and retries. The alert service receives it once and storage receives no copy.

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

**Acceptance.** A log viewer displays a warning as it arrives. After the viewer pauses and resumes, it displays the next warning once, without replaying the first or waiting for the feed to close.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Accept a native stream]{#req-accept-a-native-stream .requirement satisfies="need-open-stream"} | FR | A caller can pass a Rust stream directly. Each item is one request, even when the item is a whole batch. |
| [Choose how to read a dual source]{#req-choose-how-to-read-a-dual-source .requirement satisfies="need-open-stream"} | FR | When a source supports iteration and streaming, the caller can choose either sequence. An iterable input uses iteration by default. |
| [Connect a custom stage]{#req-connect-a-custom-stage .requirement satisfies="need-open-stream"} | FR | A caller can feed a named source through a custom stage and read its output. |
| [Attach the source on first poll]{#req-attach-the-source-on-first-poll .requirement satisfies="need-open-stream"} | FR | The source is attached once, on the first read attempt, even if the reader must wait and retry. |
| [Release an unread pipeline]{#req-release-an-unread-pipeline .requirement satisfies="need-open-stream"} | FR | Dropping the output before the first read releases the owned source and stages without opening or reading the source. |
| [Keep a borrowed source with the caller]{#req-keep-a-borrowed-source-with-the-caller .requirement satisfies="need-open-stream"} | FR | A caller may lend the pipeline a source that stays on the caller’s thread while workers process its items. |
| [Read and compose a live output stream]{#req-read-and-compose-a-live-output-stream .requirement satisfies="need-open-stream"} | FR | The output can feed another stage or stream adapter before the input closes. |
| [Wake a waiting stream reader]{#req-wake-a-waiting-stream-reader .requirement satisfies="need-open-stream"} | FR | New input wakes a waiting reader while the feed is still open. |
| [Avoid extra storage when adapting a source]{#req-avoid-extra-storage-when-adapting-a-source .requirement satisfies="need-open-stream"} | NFR (resource use) | Adapting an owned native stream for pass-through adds no heap allocations through the first read attempt. |
| [Avoid duplicate array storage]{#req-avoid-duplicate-array-storage .requirement satisfies="need-open-stream"} | NFR (resource use) | For an owned array of 4,096 unsigned 32-bit integers, the pass-through stream, including its input, occupies less space than two such arrays. |

### Run independent checks together {#need-parallel-checks .need}

**Acceptance.** A log reader starts a timestamp check and a byte count on the same entry. The count finishes while the timestamp check waits. The report still shows the timestamp first and the count second.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Overlap independent branches]{#req-overlap-independent-branches .requirement satisfies="need-parallel-checks"} | FR | With room for both checks, one can finish while the other is still waiting. |
| [Join results in branch order]{#req-join-results-in-branch-order .requirement satisfies="need-parallel-checks"} | FR | With one matching input per branch, a join returns every value or error in the order the branches were listed. |
| [Check branch inputs]{#req-check-branch-inputs .requirement satisfies="need-parallel-checks"} | FR | The compiler rejects an input list that does not match the branches. |
| [Complete an empty join]{#req-complete-an-empty-join .requirement satisfies="need-parallel-checks"} | FR | Joining zero branches returns an empty result on the first poll. |
| [Release a dropped join]{#req-release-a-dropped-join .requirement satisfies="need-parallel-checks"} | FR | Dropping a join releases retained results and inline work immediately and requests abort of unfinished spawned branches. |
| [Report the first listed branch error]{#req-report-the-first-listed-branch-error .requirement satisfies="need-parallel-checks"} | FR | By default, checks on one input return the first error in the listed order only after all checks finish. That failure skips the next stage. |
| [Limit copies when starting branches]{#req-limit-copies-when-starting-branches .requirement satisfies="need-parallel-checks"} | NFR (resource use) | Each additional branch needs one copy of the shared input. The last branch receives the original. Zero or one branch accepts an input that cannot be copied. |
| [Bound application copies]{#req-bound-application-copies .requirement satisfies="need-parallel-checks"} | NFR (resource use) | With a borrowed application, an inline join or map uses the original and a spawned join or map clones it once per run. A map that takes ownership shares the supplied application without cloning it. Refilling a slot makes no further application copy. |
| [Bound the size of an inline join]{#req-bound-the-size-of-an-inline-join .requirement satisfies="need-parallel-checks"} | NFR (resource use) | For 1 KiB results, doubling an inline join from 4 to 8 or 8 to 16 branches increases its size by a factor of at most 2.5. |

### Read results as they become ready {#need-live-results .need}

**Acceptance.** With two log reads pending, a monitor displays the second request’s latency before the feed closes. When the first read later fails, the monitor reports that error once.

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

**Acceptance.** An analyst reads files A, B and C concurrently. C and B finish before A fails. The report lists A’s error, then B’s lines and C’s lines, each once.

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

**Acceptance.** An operator searches an open log containing a warning followed by two errors. The first search returns the first error while the log is open. A second search starts at the second error.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Stop at the decisive item]{#req-stop-at-the-decisive-item .requirement satisfies="need-search"} | FR | A first-match or any-match search stops on the first match. An all-match search stops on the first mismatch. The decisive item is consumed and the next stays unread. |
| [Stop a search on error]{#req-stop-a-search-on-error .requirement satisfies="need-search"} | FR | If a check returns an error, the search returns that error and leaves the next item unread. |
| [Interrupt a pending search]{#req-interrupt-a-pending-search .requirement satisfies="need-search"} | FR | While a check waits, the search leaves the next item unread even if the caller abandons the search. |
| [Interrupt a ready search]{#req-interrupt-a-ready-search .requirement satisfies="need-search"} | NFR (responsiveness) | With 16,384 immediately ready nonmatches, the caller can interrupt a first-match search after it makes progress and before it reads the last item. The borrowed source resumes at the first unread item. |
| [Search empty input]{#req-search-empty-input .requirement satisfies="need-search"} | FR | With no decision, a search waits for closure. An empty feed then gives no first match, false for any match and true for all matches. |
| [Finish a search with no early decision]{#req-finish-a-search-with-no-early-decision .requirement satisfies="need-search"} | FR | At closure, no matches means no first match and a false any-match answer. An all-match search succeeds if every item matched. |

### Pair, expand or group items and trace failures {#need-grouping .need}

**Acceptance.** An analyst pairs file names with their contents, expands each file into lines and separates warnings from other entries. Both lists preserve input order. A failed file is identifiable by its original position, even if a later file finished first.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Pair equal-length inputs]{#req-pair-equal-length-inputs .requirement satisfies="need-grouping"} | FR | Ordinary pairing matches items by position until either source ends. An empty source yields no pairs. |
| [Reject unequal input lengths]{#req-reject-unequal-input-lengths .requirement satisfies="need-grouping"} | FR | When both lengths are known, a mismatch can be reported before either source is read. |
| [Expand log files into lines]{#req-expand-log-files-into-lines .requirement satisfies="need-grouping"} | FR | A live reader can receive a later file’s lines while the first file waits. |
| [Keep expanded results in file order]{#req-keep-expanded-results-in-file-order .requirement satisfies="need-grouping"} | FR | An ordered report places each file’s lines or read error at that file’s position. |
| [Preserve original positions when grouping items]{#req-preserve-original-positions-when-grouping-items .requirement satisfies="need-grouping"} | FR | Grouping makes one decision per item. Both groups keep input order and errors identify original positions. |
| [Trace notification failures]{#req-trace-notification-failures .requirement satisfies="need-grouping"} | FR | Each item triggers one notification attempt under the caller’s concurrency limit. Errors identify the original input positions. |

### Summarize a stream {#need-summary .need}

**Acceptance.** A batch report and a live report over the same six HTTP log entries each count one malformed entry and four groups. Both report two requests to `GET /cart` totaling 200 ms in the same minute.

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

### Recover an item when its receiver closes {#need-send-recovery .need}

**Acceptance.** An inbox closes with A queued, B waiting for space and C unread. The receiver can read A once. The sender gets B back and can resume the batch at C.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Recover an unsent item]{#req-recover-an-unsent-item .requirement satisfies="need-send-recovery"} | FR | If a receiver closes while a send waits for space, awaiting the send returns the unsent item. The next input stays unread. |
| [Release undelivered items]{#req-release-undelivered-items .requirement satisfies="need-send-recovery"} | FR | Abandoning a pending send releases the unsent item. Previously delivered items stay with the recipient. |
| [Release an unfinished batch]{#req-release-an-unfinished-batch .requirement satisfies="need-send-recovery"} | FR | Dropping a batch stream releases exactly the items it still owns. The caller can still drain the receiving stage. |

### Finish or stop connected stages together {#need-connected-stages .need}

**Acceptance.** A reader gets one item from each of two open feeds. With owned stages, the reader pauses while both feeds fill their queues. Closing the left feed drains its queued records once, and a new right-hand record still arrives. If either stage on the right fails, the reader keeps that record. The caller can interrupt the wait for shutdown, resume it and receive the original error once both stages exit.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Finish a bounded connection]{#req-finish-a-bounded-connection .requirement satisfies="need-connected-stages"} | FR | On normal closure the next stage receives each accepted item once in send order. A concurrent stage can return results as they become ready. Success follows delivery and both stage exits. |
| [Stop waiting for unread output]{#req-stop-waiting-for-unread-output .requirement satisfies="need-connected-stages"} | FR | A normal shutdown wait stays pending while output remains unread. The caller can keep reading to finish or cancel to release the unread output and await both exits. |
| [Drain feeds independently]{#req-drain-feeds-independently .requirement satisfies="need-connected-stages"} | FR | A reader can drain one closed feed and continue reading the other. Merging preserves the order each feed emits and ends only after both drain. |
| [Select connection execution]{#req-select-connection-execution .requirement satisfies="need-connected-stages"} | FR | Changing the application’s executor binding runs the same connection inline, on a local executor or on a worker without changing the stage definitions. A nested map can use a different context. |
| [Advance owned stages while reading pauses]{#req-advance-owned-stages-while-reading-pauses .requirement satisfies="need-connected-stages"} | FR | Once started on a running executor, both owned stages can advance without the caller polling the reader or the shutdown wait. Each stops when it needs input or reaches its limit and can resume when input or capacity becomes available. |
| [Wake the peer after a stage fails]{#req-wake-the-peer-after-a-stage-fails .requirement satisfies="need-connected-stages"} | FR | A stage failure wakes its blocked peer without a separate signal from the caller. |
| [Release pending work after producer failure]{#req-release-pending-work-after-producer-failure .requirement satisfies="need-connected-stages"} | FR | If the producer fails, the connection stops taking input and releases queued items and unfinished or undelivered work once. Readers and external destinations keep what they already received. |
| [Report early consumer exit]{#req-report-early-consumer-exit .requirement satisfies="need-connected-stages"} | FR | If the consumer finishes successfully with input outstanding, the producer wakes. If this exit starts shutdown, the caller receives a distinct downstream-closed outcome after both stages exit. |
| [Recover from an abandoned connection]{#req-recover-from-an-abandoned-connection .requirement satisfies="need-connected-stages"} | FR | Dropping the consumer’s input releases queued items immediately, even if the consumer still has a final result to deliver. Consumer failure or early exit also releases any remaining input. Awaiting a failed send returns the unsent item. Dropping the send releases it. A borrowed source resumes at the first unread item. |
| [Resume interrupted forwarding]{#req-resume-interrupted-forwarding .requirement satisfies="need-connected-stages"} | FR | Dropping a forward while its send is blocked releases the pending item once. Accepted items stay queued. The producer can reuse the same sender and resume the borrowed source at its first unread item. |
| [Bound the queue between stages]{#req-bound-the-queue-between-stages .requirement satisfies="need-connected-stages"} | NFR (resource use) | A positive queue limit counts successful sends until receipt. At capacity a serial producer may hold one unsent item and must leave the next input unread. |
| [Yield during continuous forwarding]{#req-yield-during-continuous-forwarding .requirement satisfies="need-connected-stages"} | NFR (responsiveness) | With 16,384 ready inputs, room for all of them and a paused consumer, inline forwarding yields and wakes the caller after progress and before exhausting the source. Stopping leaves the borrowed source at its first unread item. |
| [Bound adjacent stages independently]{#req-bound-adjacent-stages-independently .requirement satisfies="need-connected-stages"} | NFR (resource use) | Each map counts a job from admission, even before it starts, until the map yields its result, observes a skip or discards the job. A pending send, accepted queue entries and unread connection output count separately from each map’s limit. |
| [Pause a producer with a result waiting]{#req-pause-a-producer-with-a-result-waiting .requirement satisfies="need-connected-stages"} | NFR (resource use) | When the output queue is full, a producer may hold one result outside the processing limit. It takes no further results until that send completes. |
| [Resume a connection read]{#req-resume-a-connection-read .requirement satisfies="need-connected-stages"} | FR | Dropping a pending read leaves the connection usable. Its next item can still be read once. |
| [Resume a connection shutdown wait]{#req-resume-a-connection-shutdown-wait .requirement satisfies="need-connected-stages"} | FR | Interrupting the wait for shutdown leaves the owner able to resume it and receive the same terminal outcome once. |
| [Stop a blocked connection]{#req-stop-a-blocked-connection .requirement satisfies="need-connected-stages"} | FR | When cancellation starts shutdown, the connection stops intake and wakes blocked senders and receivers. The caller’s wait completes only after both stages exit. |
| [Account for items after cancellation]{#req-account-for-items-after-cancellation .requirement satisfies="need-connected-stages"} | FR | Records already delivered to a reader or accepted by a caller-owned destination stay with the recipient. When cancellation starts shutdown, it releases the connection’s queued items, pending sends, outstanding results and occupied slots. The next input stays unread. |
| [Release a dropped connection]{#req-release-a-dropped-connection .requirement satisfies="need-connected-stages"} | FR | Dropping the owner releases inline work immediately and requests abort of spawned work. Spawned cleanup completes as the executor runs. |
| [Report the first terminal cause]{#req-report-the-first-terminal-cause .requirement satisfies="need-connected-stages"} | FR | The first cause the connection records determines the outcome, whether it is a stage error, early consumer exit or cancellation. After both stages exit, the caller receives that outcome unchanged, including the original error if a stage failed first. |
| [Continue past a connected item error]{#req-continue-past-a-connected-item-error .requirement satisfies="need-connected-stages"} | FR | An item error occupies a map slot until the map yields or discards it. The next stage receives the complete result, including the error. The caller can still receive later items on the same connection. |

### Define a bounded stream pipeline once {#need-stream-queue .need}

**Acceptance.** A log reader declares
`type Logs = stream::Queue<Map<Decode>, Map<Report>>;`.
With one queue slot, a malformed line produces an item error.
The next valid line produces `HTTP 200` before the feed closes. After
closure the reader drains the feed and gets one successful outcome.

The [connection rules](#need-connected-stages) govern execution, ordering,
backpressure and shutdown for this pipeline.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Declare queued stages at the type level]{#req-declare-queued-stages .requirement satisfies="need-stream-queue"} | FR | A caller names two stream stages and their bounded handoff in one CGP provider type. Either stage can be a `Map`, `Filter` or `FilterMap` that accepts its input type. Both stages receive the caller’s code tag. The same type works across application executor bindings. |
| [Configure a stream queue]{#req-configure-a-stream-queue .requirement satisfies="need-stream-queue"} | FR | Setup reads one positive capacity from the application for the run. The caller can use the default field or supply a getter keyed by the queue type. Changing capacity leaves both map limits unchanged. |
| [Start a queue with a connection owner]{#req-start-a-stream-queue .requirement satisfies="need-stream-queue"} | FR | `Logs::start(&app, tag, lines)` returns one owner. The caller can read results, wait for both stages to finish or cancel without draining unread output. Inline stages can borrow the application. After starting local or worker stages the caller can drop the setup application while the executor keeps running. |
| [Compose a queue in a stream pipeline]{#req-compose-a-stream-queue .requirement satisfies="need-stream-queue"} | FR | Inside `PipeHandlers`, `Logs` receives the previous stage’s output and passes its results to the next stage, which can be another queue. The first poll starts reading. Dropping the pipe stops source reads and releases both queues. With nested queues, the outer owner can cancel all stages. Its wait reports the first cause, including an inner task failure, once all stages exit. |

### Route an open feed to bounded outputs {#need-stream-routing .need}

**Acceptance.** A collector routes log entries A, B and C to one service. If routing B fails or the service closes before accepting B, the collector gets B back with the error. Cancelling while B waits releases it. In each case C stays unread and readers drain accepted entries, including A, to the end. If the source closes normally with C buffered, the service receives A, B and C once in order.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Give the router dedicated outputs]{#req-give-the-router-dedicated-outputs .requirement satisfies="need-stream-routing"} | FR | The caller keeps the receivers. The router is the sole sender and closes its outputs when it stops. Unrelated queues remain usable. |
| [Deliver each item to its selected output]{#req-deliver-each-item-to-its-selected-output .requirement satisfies="need-stream-routing"} | FR | The router makes one decision per item by predicate, variant or key. Acceptance transfers ownership to the selected output. The receiver can read each accepted item exactly once even if the router stops. |
| [Report a routing check failure]{#req-report-a-routing-check-failure .requirement satisfies="need-stream-routing"} | FR | A failed predicate stops routing and returns the original item with the error. No output receives that item and the next input stays unread. |
| [Keep a key on one output]{#req-keep-a-key-on-one-output .requirement satisfies="need-stream-routing"} | FR | All items with the same key go to the same output for the duration of the run. |
| [Keep each output in arrival order]{#req-keep-each-output-in-arrival-order .requirement satisfies="need-stream-routing"} | FR | Each output preserves the source order of all items assigned to it, even across keys. |
| [Drain routed outputs after input closes]{#req-drain-routed-outputs-after-input-closes .requirement satisfies="need-stream-routing"} | FR | When the source closes normally, the router waits for space to send the pending item, routes any remaining input and closes its outputs to further sends. Readers receive each item once in arrival order, then see the end of their output. |
| [Pause intake at a full output]{#req-pause-intake-at-a-full-output .requirement satisfies="need-stream-routing"} | NFR (resource use) | When the selected output is full, at most one item waits for space. The next input stays unread while other outputs can drain. While routing continues, freeing a slot delivers the waiting item once. |
| [Account for a router item at shutdown]{#req-account-for-a-router-item-at-shutdown .requirement satisfies="need-stream-routing"} | FR | If cancellation or owner drop ends a pending send, the router releases the item once. The item is neither returned nor delivered, and the next input stays unread. |
| [Report destination closure]{#req-report-destination-closure .requirement satisfies="need-stream-routing"} | FR | When destination closure ends a pending send, routing stops. The caller gets the original item back once with the closure error. The next input stays unread. |
| [Resolve a send during shutdown]{#req-resolve-a-send-during-shutdown .requirement satisfies="need-stream-routing"} | FR | Once accepted, the item stays with the receiver. Before acceptance, the first event the router records wins. Closure first preserves the item for return even if cancellation follows. Cancellation first releases it even if the destination then closes. Dropping the owner releases any uncollected return. |
| [Drain outputs after the router stops]{#req-drain-outputs-after-the-router-stops .requirement satisfies="need-stream-routing"} | FR | On routing failure, destination closure, cancellation or owner drop, the router closes its outputs to new sends. Readers drain accepted items exactly once in order and then see the end of each output. |

### Build with the runtimes the application uses {#need-runtime-choice .need}

**Acceptance.** A log parser builds with handler extensions alone. A service using only Tokio can add concurrency with no Smol dependency. The same choice works for a Smol service without Tokio.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Support the declared Rust and runtime combinations]{#req-support-the-declared-rust-and-runtime-combinations .requirement satisfies="need-runtime-choice"} | NFR (compatibility) | A Rust 1.89 application with CGP v0.8.0 can build with neither runtime, Tokio only, Smol only or both. Only selected adapters are required. |
| [Use handlers independently]{#req-use-handlers-independently .requirement satisfies="need-runtime-choice"} | NFR (compatibility) | A caller can use the handler extensions without taking a dependency on the concurrency library. |
| [Preserve iterable imports]{#req-preserve-iterable-imports .requirement satisfies="need-runtime-choice"} | NFR (compatibility) | Existing imports for iterable handlers still compile alongside the streaming imports available from the prelude. |
| [Allow a renamed dependency]{#req-allow-a-renamed-dependency .requirement satisfies="need-runtime-choice"} | NFR (compatibility) | The graph and worker macros compile when a caller renames the library dependency. |

### Choose where work runs {#need-execution-placement .need}

**Acceptance.** Given one 40 ms HTTP request, the same report returns one request totaling 40 ms inline and on both local and worker executors for Tokio and Smol. The borrowed source stays on the caller’s thread in all five cases.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Poll borrowed work inline]{#req-poll-borrowed-work-inline .requirement satisfies="need-execution-placement"} | FR | A caller can lend a value to inline work and receive a result that borrows that value after a wait. The work advances when the caller polls it. |
| [Run owned work on a local executor]{#req-run-owned-work-on-a-local-executor .requirement satisfies="need-execution-placement"} | FR | A local task can keep an owned value confined to the caller’s thread across a wait while the caller does other work. |
| [Run independent work on worker threads]{#req-run-independent-work-on-worker-threads .requirement satisfies="need-execution-placement"} | FR | Two independent, ready tasks can run simultaneously on separate worker threads. |
| [Require transferable worker inputs]{#req-require-transferable-worker-inputs .requirement satisfies="need-execution-placement"} | FR | Work and inputs submitted to workers must be safe to transfer between threads and to own beyond submission. |
| [Allow exclusive access on workers]{#req-allow-exclusive-access-on-workers .requirement satisfies="need-execution-placement"} | FR | A worker can filter an item that can move between threads but cannot be shared, provided the check finishes inspecting it before any wait. |

### Change how an application runs the same pipeline {#need-execution-policy .need}

**Acceptance.** A developer runs the same two-word report with ordinary execution and with group counting enabled. Both return the same report and count two words. The second run records exactly one group.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Replace a group or graph runner]{#req-replace-a-group-or-graph-runner .requirement satisfies="need-execution-policy"} | FR | A caller can replace how a group or graph executes while keeping the pipeline and its declared results. |
| [Reject an incompatible execution choice]{#req-reject-an-incompatible-execution-choice .requirement satisfies="need-execution-policy"} | FR | A missing operation, mismatched job list or wrong result type prevents the application from compiling. |
| [Choose where to submit a group]{#req-choose-where-to-submit-a-group .requirement satisfies="need-execution-policy"} | FR | The application can choose the execution context and admission policy for each group of jobs. |
| [Use an ordered group result in generic code]{#req-use-an-ordered-group-result-in-generic-code .requirement satisfies="need-execution-policy"} | FR | A caller can declare the ordered outcome type of a group without knowing the concrete task types. |
| [Choose how to stop a task]{#req-choose-how-to-stop-a-task .requirement satisfies="need-execution-policy"} | FR | A task owner can request a cooperative stop or abort unfinished work without a prior request. |
| [Dispatch a pipeline by its code tag]{#req-dispatch-a-pipeline-by-its-code-tag .requirement satisfies="need-execution-policy"} | FR | A tagged call produces the same result as the selected operation called directly, even if the stages use other tags. |
| [Check the types selected by a tag]{#req-check-the-types-selected-by-a-tag .requirement satisfies="need-execution-policy"} | FR | An incompatible input or result for the selected operation is rejected at compile time. |
| [Keep a selection tag local]{#req-keep-a-selection-tag-local .requirement satisfies="need-execution-policy"} | FR | A tag used only to choose an operation can stay on the caller’s thread while the work runs on a worker. |

### Run blocking work without tying up the executor {#need-blocking-work .need}

**Acceptance.** While a file read is blocked, the service completes another request. After the read resumes, the caller gets the byte count. A read of a missing file returns the original file error.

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

**Acceptance.** A service starts a log watcher and asks it to stop. While the watcher is still closing its log, the wait stays pending. The service can interrupt the wait, resume it and receive the watcher’s final outcome once.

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

### Share a bounded worker pool {#need-worker-pool .need}

**Acceptance.** Two collectors compete for the last queue slot. One job is accepted and the other is withdrawn. When a worker takes the accepted job, a follow-up for the same key can queue. A different worker finishes unrelated work. The first job fails after its submitter leaves. The follow-up then runs. Closing the pool yields one outcome per accepted job and the withdrawn job never starts.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Share admission capacity]{#req-share-admission-capacity .requirement satisfies="need-worker-pool"} | NFR (resource use) | All submitters share each worker’s queue limit. Only one unkeyed job can claim the last available slot, even when several callers submit at once. |
| [Free a queue slot when a worker takes a job]{#req-free-a-queue-slot-when-a-worker-takes-a-job .requirement satisfies="need-worker-pool"} | NFR (resource use) | Taking a job frees one queue slot immediately. A running job uses no queue space. |
| [Withdraw a waiting job]{#req-withdraw-a-waiting-job .requirement satisfies="need-worker-pool"} | FR | Withdrawing before acceptance releases the job once without returning or starting it. |
| [Refuse waiting jobs on closure]{#req-refuse-waiting-jobs-on-closure .requirement satisfies="need-worker-pool"} | FR | Closing the pool wakes waiting submitters. A rejected submission returns the original job with the refusal and the job never starts. |
| [Account for every accepted pool job]{#req-account-for-every-accepted-pool-job .requirement satisfies="need-worker-pool"} | FR | Acceptance transfers ownership to the pool. Graceful closure lets queued and running jobs finish with one outcome each. |
| [Stop work when the pool owner is dropped]{#req-stop-work-when-the-pool-owner-is-dropped .requirement satisfies="need-worker-pool"} | FR | Dropping the pool owner closes admission. Remaining waiters receive one outcome per accepted job. Queued jobs report cancellation without starting. Running jobs receive a stop request and report their outcome after exit. Completed outcomes stay available. |
| [Keep accepted jobs when a submitter leaves]{#req-keep-accepted-jobs-when-a-submitter-leaves .requirement satisfies="need-worker-pool"} | FR | A submitter’s departure leaves its accepted jobs running or queued. A caller waiting for their outcomes can still receive them. |
| [Isolate a failed pool job]{#req-isolate-a-failed-pool-job .requirement satisfies="need-worker-pool"} | FR | A job error or an unwinding panic yields one failure for that job. Unrelated jobs can finish and the next job for the same key can start after the failed job exits. |
| [Choose a worker with room]{#req-choose-a-worker-with-room .requirement satisfies="need-worker-pool"} | FR | For jobs without a key, workers with queue space take turns accepting jobs. Full queues are skipped. Submission waits while all queues are full. |
| [Keep a key on its assigned worker]{#req-keep-a-key-on-its-assigned-worker .requirement satisfies="need-worker-pool"} | FR | Within a fixed pool, jobs for a key wait for space on the assigned worker even when another worker has room. |
| [Serialize jobs for the same key]{#req-serialize-jobs-for-the-same-key .requirement satisfies="need-worker-pool"} | FR | Jobs sharing a key start in acceptance order. Each waits for the previous job for that key to finish. |
| [Keep unrelated jobs moving]{#req-keep-unrelated-jobs-moving .requirement satisfies="need-worker-pool"} | FR | A blocked key leaves other workers free to accept and finish jobs for different keys. |

### Account for every job in a group at shutdown {#need-job-group .need}

**Acceptance.** A service sends one stop request to its log and metrics groups. The log group finishes while a metrics job is still stopping. Waiting for each group returns one outcome per job in its original position.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Collect each job outcome]{#req-collect-each-job-outcome .requirement satisfies="need-job-group"} | FR | Waiting for a group returns one outcome per job in the listed order even if one job panics. |
| [Wait after the submitter exits]{#req-wait-after-the-submitter-exits .requirement satisfies="need-job-group"} | FR | A caller can await a group after its submitter exits, including when a job runs an entire pipeline or graph. |
| [Accept an empty group]{#req-accept-an-empty-group .requirement satisfies="need-job-group"} | FR | An empty group succeeds with zero outcomes even if cancellation was already requested. |
| [Defer group submission]{#req-defer-group-submission .requirement satisfies="need-job-group"} | FR | Fallible submission offers jobs in the listed order beginning on the first poll. Dropping it earlier submits none. |
| [Clean up a partially accepted group]{#req-clean-up-a-partially-accepted-group .requirement satisfies="need-job-group"} | FR | Refusal stops submission and requests abort of accepted jobs. Awaiting the refusal waits for their exits. Dropping the submission during cleanup releases the remaining handles without waiting for those exits. |
| [Stop a group of jobs]{#req-stop-a-group-of-jobs .requirement satisfies="need-job-group"} | FR | One request signals all groups sharing a cancellation signal immediately. Groups are independent by default. Callers wait for each group separately. |
| [Submit a group after cancellation]{#req-submit-a-group-after-cancellation .requirement satisfies="need-job-group"} | FR | With an already signalled token, unconditional submission lets the jobs observe cancellation. Fallible submission rejects a nonempty group before any job starts. |
| [Drop a group independently]{#req-drop-a-group-independently .requirement satisfies="need-job-group"} | FR | Dropping a group or its owning wait requests abort only for that group’s unfinished jobs. The shared signal stays unchanged. |

### Catch invalid dependencies before work starts {#need-graph-validation .need}

**Acceptance.** Parsing requires classification and classification requires parsing. The caller gets a cycle error before either step or an unrelated valid step starts.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Check graph input types]{#req-check-graph-input-types .requirement satisfies="need-graph-validation"} | FR | The compiler rejects a step whose input type differs from its prerequisite’s output type. |
| [Prevent a second move]{#req-prevent-a-second-move .requirement satisfies="need-graph-validation"} | FR | The compiler rejects a second transfer of a single-use output. |
| [Reject invalid graphs before execution]{#req-reject-invalid-graphs-before-execution .requirement satisfies="need-graph-validation"} | FR | At runtime, the caller receives a validation error before any runner or step starts if the graph has a zero step limit, a cycle, an unknown step or a reference to another graph. |
| [Validate the whole graph]{#req-validate-the-whole-graph .requirement satisfies="need-graph-validation"} | FR | Validation includes steps outside the requested outputs, even when the caller requests no results. |
| [Validate before cancellation]{#req-validate-before-cancellation .requirement satisfies="need-graph-validation"} | FR | A graph already signalled to stop still reports invalid dependencies before it reports cancellation. |

### Run steps when their dependencies are ready {#need-graph-execution .need}

**Acceptance.** A log analyzer parses a record once. With capacity for two checks, a counter finishes while an alert check waits. Both see the same parsed record, and requesting the alert result first puts it first in the report.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Start steps with satisfied prerequisites]{#req-start-steps-with-satisfied-prerequisites .requirement satisfies="need-graph-execution"} | FR | By default a step starts once all its prerequisites succeed and capacity is free, even if an unrelated step waits. |
| [Order steps without passing data]{#req-order-steps-without-passing-data .requirement satisfies="need-graph-execution"} | FR | A caller can make a step wait for an earlier step to succeed without passing its result along. |
| [Respect the graph step limit]{#req-respect-the-graph-step-limit .requirement satisfies="need-graph-execution"} | NFR (resource use) | The number of active steps in a graph stays within its positive limit, including when several become ready together. |
| [Move or share graph outputs]{#req-move-or-share-graph-outputs .requirement satisfies="need-graph-execution"} | FR | A caller can give one result to a single owner or share the same value among several readers without copying it. |
| [Release a shared result after its last read]{#req-release-a-shared-result-after-its-last-read .requirement satisfies="need-graph-execution"} | FR | The graph releases its share after the last registered read, even if an unused output handle still exists. |
| [Return requested outputs in caller order]{#req-return-requested-outputs-in-caller-order .requirement satisfies="need-graph-execution"} | FR | A successful run returns exactly the requested outputs in the order the caller chose. |
| [Run unrequested steps]{#req-run-unrequested-steps .requirement satisfies="need-graph-execution"} | FR | On success each declared step runs exactly once, even when the caller requests no outputs. |

### Reuse a graph in a pipeline or another graph {#need-graph-reuse .need}

**Acceptance.** The same endpoint lookup returns `example.org:443` for `example.org` both as a pipeline stage and as a step in a larger graph. The nested lookup releases its slot in the parent only after its last step exits.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Reuse a graph as one operation]{#req-reuse-a-graph-as-one-operation .requirement satisfies="need-graph-reuse"} | FR | A graph has the same inputs and results when used in a pipeline or as a step in another graph. |
| [Choose steps for each request]{#req-choose-steps-for-each-request .requirement satisfies="need-graph-reuse"} | FR | Two requests using the same graph definition can run different steps and choose different sources for their outputs independently. |
| [Hold a parent slot for a nested graph]{#req-hold-a-parent-slot-for-a-nested-graph .requirement satisfies="need-graph-reuse"} | NFR (resource use) | A nested graph uses its own step limit and occupies one parent slot until all its work finishes. |
| [Select graph outputs in Rust and Hypershell]{#req-select-graph-outputs-in-rust-and-hypershell .requirement satisfies="need-graph-reuse"} | FR | Rust and Hypershell can select the same results, including a specific occurrence of a repeated command. |
| [Reject invalid command references]{#req-reject-invalid-command-references .requirement satisfies="need-graph-reuse"} | FR | A Hypershell graph rejects an ambiguous reference or a reference to a later command. |
| [Set one limit per graph run]{#req-set-one-limit-per-graph-run .requirement satisfies="need-graph-reuse"} | FR | A Hypershell graph requires one limit source, either a fixed value or one application value read once per run. |
| [Reject incomplete graph runs]{#req-reject-incomplete-graph-runs .requirement satisfies="need-graph-reuse"} | FR | If a custom runner reports success with steps unfinished and no prior error or cancellation, the caller receives an incomplete-run error. |

### Run the same graph for several requests at once {#need-concurrent-graphs .need}

**Acceptance.** Two log files A and B use the same checks. With two requests allowed, B finishes while A waits. In a second run A fails first. The caller still receives B’s result once and can finish reading the feed.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Match a direct graph call]{#req-match-a-direct-graph-call .requirement satisfies="need-concurrent-graphs"} | FR | A stream containing one request returns the same outcome as running that request directly. |
| [Deliver a ready peer]{#req-deliver-a-ready-peer .requirement satisfies="need-concurrent-graphs"} | FR | A second request can return its result while the first is waiting and the feed remains open. |
| [Isolate overlapping graph requests]{#req-isolate-overlapping-graph-requests .requirement satisfies="need-concurrent-graphs"} | FR | Failure of one request reaches the caller as that request’s error. An independent peer can still finish successfully. |
| [Bound graph requests and steps independently]{#req-bound-graph-requests-and-steps-independently .requirement satisfies="need-concurrent-graphs"} | NFR (resource use) | The request limit bounds graphs in flight. Each request’s step limit applies independently within its graph. |
| [Run separate graphs on separate workers]{#req-run-separate-graphs-on-separate-workers .requirement satisfies="need-concurrent-graphs"} | FR | With two workers available, one ready step in each of two requests can run simultaneously. |
| [Resume a read with active graphs]{#req-resume-a-read-with-active-graphs .requirement satisfies="need-concurrent-graphs"} | FR | Interrupting a read preserves both requests. The caller can resume reading and collect both outcomes without restarting either request. |
| [Drain accepted requests after input closes]{#req-drain-accepted-requests-after-input-closes .requirement satisfies="need-concurrent-graphs"} | FR | After input closes, each outstanding request yields exactly one outcome before the stream ends. |
| [Cancel overlapping graphs together]{#req-cancel-overlapping-graphs-together .requirement satisfies="need-concurrent-graphs"} | FR | After input closes, the caller can signal both active requests through their shared scope. Each stops starting steps and reports cancellation after its own steps exit, unless it recorded a failure first. |
| [Stop graph intake on an open feed]{#req-stop-graph-intake-on-an-open-feed .requirement satisfies="need-concurrent-graphs"} | FR | The caller controls intake separately from graph cancellation. Stopping intake before signalling active graphs lets the caller drain their outcomes and resume the open source at the first unread request. The signal alone leaves the map free to read more requests. |
| [Drop a stream of active graphs]{#req-drop-a-stream-of-active-graphs .requirement satisfies="need-concurrent-graphs"} | FR | Dropping the stream stops intake, releases inline runs immediately and requests abort of spawned steps. Their cleanup completes as the executor runs. |

### Stop a graph and keep the original error {#need-graph-shutdown .need}

**Acceptance.** A log check fails while another waits. No further checks start. The caller signals the waiting check to stop and receives the first error only after the waiting check exits.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Drain active steps after failure]{#req-drain-active-steps-after-failure .requirement satisfies="need-graph-shutdown"} | FR | By default the first observed failure stops new starts. The caller receives that failure after active steps exit, even if cancellation or a second failure follows. |
| [Drain a graph after a task failure]{#req-drain-a-graph-after-a-task-failure .requirement satisfies="need-graph-shutdown"} | FR | By default, a spawned task failure that triggers shutdown prevents further steps from starting. The caller receives the failure as an application error only after active steps exit. |
| [Keep cancellation under caller control]{#req-keep-cancellation-under-caller-control .requirement satisfies="need-graph-shutdown"} | FR | A handler error alone leaves the graph’s cancellation signal unchanged. |
| [Determine when a parallel step fails]{#req-determine-when-a-parallel-step-fails .requirement satisfies="need-graph-shutdown"} | FR | A parallel step reports failure after all its branches finish. An independent step that reports an error during that wait takes precedence. |
| [Cancel a graph scope]{#req-cancel-a-graph-scope .requirement satisfies="need-graph-shutdown"} | FR | Cancelling a parent immediately signals its descendants. Cancelling a child leaves the parent and siblings unaffected. |
| [Await a cancelled graph]{#req-await-a-cancelled-graph .requirement satisfies="need-graph-shutdown"} | FR | Cancelling a valid graph stops new steps and waits for active steps to exit. By default the caller receives cancellation unless the graph had already recorded a failure. |
| [Release a dropped graph run]{#req-release-a-dropped-graph-run .requirement satisfies="need-graph-shutdown"} | FR | Dropping a run releases queued inputs, retained outputs and inline work immediately. Spawned steps receive abort requests and finish cleanup as the executor runs. |

### Recover queued work after a restart {#need-durable-queue .need}

**Acceptance.** A log collector loses the reply to a submission, recovers the receipt by batch ID and releases its copy. The queue restarts with storage intact. A consumer saves the batch and crashes before confirming it. Its replacement recognizes the same ID at the destination, skips the duplicate write and confirms processing. After another restart the destination holds one batch, the queue has no outstanding copy and the slot is free.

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

### Decide whether to retry a remote request {#need-remote-retry .need}

**Acceptance.** A service accepts an order but its reply is lost. The caller sees the order ID, destination and an unknown outcome. Retrying the same order within the service’s retry window returns the completed result and leaves exactly one order. If the service refuses the request, the caller can correct it and resubmit it without duplicating the order.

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

**Acceptance.** Two gateways compete for the last free slot on one worker. Only one job is accepted. The worker disappears before replying. Through the other gateway the caller can still identify the accepted job. A recorded result is returned unchanged. Without a result the caller sees that completion is unknown and no replacement job starts automatically.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Choose an available remote worker]{#req-choose-an-available-remote-worker .requirement satisfies="need-remote-workers"} | FR | An unkeyed job can start on a worker with space while another worker is full. |
| [Skip a departed worker]{#req-skip-a-departed-worker .requirement satisfies="need-remote-workers"} | FR | After learning that a worker has left, a gateway sends it no jobs until it rejoins. |
| [Enforce a shared worker limit]{#req-enforce-a-shared-worker-limit .requirement satisfies="need-remote-workers"} | NFR (resource use) | When two gateways submit jobs for the last slot on an available worker, exactly one job is accepted. The other waits or receives a refusal. |
| [Account for a job after worker loss]{#req-account-for-a-job-after-worker-loss .requirement satisfies="need-remote-workers"} | FR | After worker loss, lookup by job ID through a surviving gateway preserves known acceptance and returns any recorded result, including a failure. If no result is known, the caller sees that completion is unknown. |
| [Avoid duplicate work after worker loss]{#req-avoid-duplicate-work-after-worker-loss .requirement satisfies="need-remote-workers"} | FR | Neither worker loss nor repeated lookups automatically resubmit the job. |

### Keep related work in order when its owner changes {#need-partition-handoff .need}

**Acceptance.** Account A moves to a new worker while update A1 runs and A2 waits. B1 on another partition can finish during the move. A2 starts only after A1 is settled. A late reply from the previous worker leaves the recorded result intact.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Agree on a key’s owner]{#req-agree-on-a-keys-owner .requirement satisfies="need-partition-handoff"} | FR | Gateways with the same partition assignment choose the same owner for a key, including after a gateway restart. |
| [Preserve key order during handoff]{#req-preserve-key-order-during-handoff .requirement satisfies="need-partition-handoff"} | FR | The new owner waits for the earlier accepted job’s outcome before starting the next job for that key. An unknown outcome keeps the next job waiting. |
| [Protect the new owner’s result]{#req-protect-the-new-owners-result .requirement satisfies="need-partition-handoff"} | FR | After handoff only the new owner can commit the next result. A late reply from the previous owner cannot overwrite a settled outcome. |
| [Keep other keys moving]{#req-keep-other-keys-moving .requirement satisfies="need-partition-handoff"} | FR | While a key waits for its previous owner’s outcome, another key on an unaffected partition can finish if its worker has capacity. |

### Find out why a stream is stalled or failed {#need-diagnostics .need}

**Acceptance.** A monitor with a two-item limit shows one running job and one result waiting for delivery. Reading the counts leaves the result available. A failure or cancellation can be traced to the right report, stage and item while another report runs. After cleanup the caller can account for every admitted item as delivered, skipped or discarded.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Identify which limit stopped intake]{#req-identify-which-limit-stopped-intake .requirement satisfies="need-diagnostics"} | FR | Without consuming a result, a caller can distinguish queued items, blocked senders, admitted jobs waiting to start, running jobs and results waiting for delivery. |
| [Count each admission once]{#req-count-each-admission-once .requirement satisfies="need-diagnostics"} | FR | Each item accepted for processing counts as one admission. Interrupting and resuming a read does not count that item again. |
| [Account for every delivery]{#req-account-for-every-delivery .requirement satisfies="need-diagnostics"} | FR | Each value or error handed to the caller counts as one delivery. A pending or interrupted read counts as zero deliveries. |
| [Remove exited jobs from running counts]{#req-remove-exited-jobs-from-running-counts .requirement satisfies="need-diagnostics"} | FR | A job stops counting as running when it exits. Returning a value or an item error counts as completion. A panic or abort before return does not. |
| [Account for discarded work]{#req-account-for-discarded-work .requirement satisfies="need-diagnostics"} | FR | Each item still held by a stage when shutdown releases it counts as one discard. After cleanup a plain map’s deliveries plus discards equal admissions. |
| [Count intentional skips separately]{#req-count-intentional-skips-separately .requirement satisfies="need-diagnostics"} | FR | A filter decision to omit an item counts as one skip. After cleanup, deliveries, skips and discards account for every admission exactly once. Delivered errors count as deliveries. |
| [Isolate application counts]{#req-isolate-application-counts .requirement satisfies="need-diagnostics"} | FR | Work in one application instance cannot change another instance’s counts. |
| [Observe a run without changing its results]{#req-observe-a-run-without-changing-its-results .requirement satisfies="need-diagnostics"} | FR | Enabling observation preserves which inputs are read, which jobs start and which values or errors reach the caller. |
| [Preserve cleanup under observation]{#req-preserve-cleanup-under-observation .requirement satisfies="need-diagnostics"} | FR | Cancellation and owner drop release the same work with observation enabled or disabled. |
| [Preserve zero-allocation workloads with observation disabled]{#req-preserve-zero-allocation-workloads-with-observation-disabled .requirement satisfies="need-diagnostics"} | NFR (resource use) | A workload with zero heap allocations still allocates nothing when observation is available but recording is disabled. |
| [Locate a failure across tasks]{#req-locate-a-failure-across-tasks .requirement satisfies="need-diagnostics"} | FR | A failure or cancellation can be traced across tasks to its run, stage and item even when two runs use the same operation tag. |
| [Control diagnostics per application]{#req-control-diagnostics-per-application .requirement satisfies="need-diagnostics"} | FR | Each application’s log filters and trace sampling choices affect only its own output. |
| [Close each trace once]{#req-close-each-trace-once .requirement satisfies="need-diagnostics"} | FR | A run’s trace ends exactly once on success, failure, explicit cancellation or owner drop. |
| [Exclude raw log entries by default]{#req-exclude-raw-log-entries-by-default .requirement satisfies="need-diagnostics"} | FR | Default HTTP diagnostics omit the original log line. |

### Measure the cost of concurrency {#need-performance .need}

**Acceptance.** A maintainer runs the same 4,096 HTTP records with one processing stage and with two, allowing eight items per stage. Both produce the same report. For each run the maintainer can compare time to first result, records per second and peak heap use.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Measure the cost of a single graph request]{#req-measure-the-cost-of-a-single-graph-request .requirement satisfies="need-performance"} | FR | For the same graph input, callers can compare time to first result and allocation count for a direct call and a one-request stream. |
| [Compare throughput and memory use]{#req-compare-throughput-and-memory-use .requirement satisfies="need-performance"} | FR | For equivalent reports, callers can compare time to first result, throughput and peak heap use under the same execution conditions. |
| [Compare graph concurrency limits]{#req-compare-graph-concurrency-limits .requirement satisfies="need-performance"} | FR | Callers can compare throughput at one and two concurrent graph requests with the same workload and account for every result. |
| [Measure group overhead]{#req-measure-group-overhead .requirement satisfies="need-performance"} | FR | Callers can measure the cost of starting and waiting for a group at a given job count and execution setting. |

### Convert an input before handing it to a handler {#need-conversion .need}

**Acceptance.** A caller passes a port number to a handler that accepts a narrower integer type. The handler receives 443 once. A value above the target range returns the conversion error without contacting the handler.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Pass a converted value to the next handler]{#req-convert-handler-input .requirement satisfies="need-conversion"} | FR | For an infallible conversion or a successful fallible conversion, the next handler receives the converted value exactly once. |
| [Preserve a conversion failure]{#req-preserve-conversion-error .requirement satisfies="need-conversion"} | FR | If conversion fails, the caller receives the original cause in the application error and no later handler runs. |

### Approve the image built for this release {#need-build-approval .need}

**Acceptance.** Two releases share a pool. The caller drops A during a tool call. B passes its checks and publishes its own signed image while A finishes cleanup. Repeating B with all receipts naming A’s image stops the release before signing.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Isolate concurrent release runs]{#req-isolate-build-runs .requirement satisfies="need-build-approval"} | FR | Releases sharing clients and a blocking pool use distinct workspaces, candidates and temporary keys. Ending one run leaves the others usable. |
| [Keep build resources through the last tool call]{#req-retain-build-resources .requirement satisfies="need-build-approval"} | NFR (resource use) | Even if the caller drops a run, its temporary files and keys remain usable through the last active tool call and are released once that call exits. |
| [Check one build without Docker]{#req-check-image-in-memory .requirement satisfies="need-build-approval"} | FR | With in-memory providers, the same pipeline builds once and both checks inspect that image without invoking Docker. |
| [Publish a release without external tools]{#req-publish-image-in-memory .requirement satisfies="need-build-approval"} | FR | In-memory staging, signing and publication use the same approved digest and make zero external tool calls. |
| [Identify a failed build operation]{#req-preserve-build-failure .requirement satisfies="need-build-approval"} | FR | A service error reports the failed operation, its original cause and the image digest when available. |
| [Reject receipts for another image]{#req-approve-original-image .requirement satisfies="need-build-approval"} | FR | Signing starts only when all required receipts match the original build digest. Even if they all agree on another image, the caller sees the failed check and both digests. |

### Choose the build profile and release destination {#need-build-requests .need}

**Acceptance.** A caller submits Debug, local Release and published Release together. Debug finishes last. The caller gets the requested profiles in order, can verify the local artifact after cleanup and can verify the published tag. If the local build fails, only its result becomes an error.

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

**Acceptance.** Two runs overlap. One fails permanently. The other retries a transient failure and saves step A. After interruption, the caller resumes at B using A’s saved result. Each run has its own history and one final outcome.

| Requirement | Type | Expected behavior |
| --- | --- | --- |
| [Keep each run’s history separate]{#req-isolate-run-history .requirement satisfies="need-workflow-recovery"} | FR | A run’s history starts with its own start event and contains only its own progress, even when two runs interleave. |
| [Record one terminal event per run]{#req-finish-run-history .requirement satisfies="need-workflow-recovery"} | FR | Each completed run has exactly one terminal event matching its outcome, including when it needed several attempts. |
| [Bound retries of transient failures]{#req-limit-workflow-attempts .requirement satisfies="need-workflow-recovery"} | FR | The application sets the attempt limit, including the first call. A transient failure permits another attempt within that limit. Success or exhaustion ends retries. |
| [Stop retries on permanent failure or cancellation]{#req-stop-workflow-retries .requirement satisfies="need-workflow-recovery"} | FR | A failure classified as permanent or cancellation before the next attempt prevents that attempt from starting. |
| [Resume from the last saved step]{#req-resume-saved-step .requirement satisfies="need-workflow-recovery"} | FR | After restoring a checkpoint for A, B receives the saved output without another invocation of A. |
| [Avoid duplicate effects during recovery]{#req-account-for-unconfirmed-effect .requirement satisfies="need-workflow-recovery"} | FR | If B produced an external effect before its checkpoint was saved, the caller can determine whether B is replayed and prevent the same effect from being applied twice. |
