# Testing

## Definition of done

A task is done when its caller can observe the promised change under the stated
conditions and the check for that outcome passes in the same commit.

A feature is done when all three criteria pass.

| Criterion | Evidence required |
| --- | --- |
| [Validate the user need](#validation) | Run the linked acceptance scenario through the caller API. Show the expected result in one workflow, including any failure or recovery the scenario calls for. Separate checks of the parts count as partial validation. |
| [Verify each requirement](#verification) | Link every applicable functional and non-functional requirement to a passing test, build check, measurement or documented review. Record a separate verdict for each row, even when one check covers several rows. |
| Cover supported execution modes | Run the same behavior checks in every mode the feature supports. Record the results per mode and explain any exclusions. Use a shared scenario with different executors where possible. |

Use inline, Tokio local, Smol local, Tokio worker and Smol worker for behavior
common to all five. Count where the handler runs. For example, a Tokio caller
can still run a handler inline. A spawned task has four applicable modes.
For compile-time requirements, record the applicable build configurations.

Keep the feature open while any applicable result is missing or failing.
A link to a related test or a one-off local experiment alone leaves the check
open. Update the [matrix](TRACEABILITY.md#requirements-traceability) and [record the results](#tracing-results-to-requirements) in the PR.

A release is ready when every included feature meets these criteria, the
features work together in the release’s caller workflow and the
[required checks](#local-checks-and-ci) pass on the candidate commit.

## Verification {.verification}

Check each requirement against its expected behavior. Use the
[traceability matrix](TRACEABILITY.md#requirements-traceability) to link the caller's scenario to
its need and each check to its requirement. Keep open work with its
feature in the [roadmap](ROADMAP.md#roadmap).
Use the [changelog](../CHANGELOG.md#changelog) to find which outcomes changed.

Check each requirement at the smallest boundary that can expose a regression. For behavior,
name the event and expected outcome. For a resource budget, specify the workload, executor,
metric, and limit. Record the observed result on the PR alongside the requirement link.

For a judgment call, record what the reviewer examined. To check test sensitivity, try the
suspected fault in a temporary checkout. Control event order with futures, channels, or barriers. To test a wakeup, observe `Pending`,
release the gate, and require a wake before polling again.

| Test | Where and how |
| --- | --- |
| Unit | Use Rust `#[test]` in the owning module. Drive portable futures with `futures-lite` and keep executor-specific regressions in the adapter crate. |
| Facade integration | Exercise public wiring, types, and lifecycle behavior in the feature’s integration target in `cgp-concurrency-tests`. Use `async-channel` gates to control progress. |
| Release acceptance | Put caller-visible release scenarios in the downstream crate’s `tests/acceptance/` directory and register them in its `main.rs`. [Acceptance suite](../crates/tests/cgp-concurrency-tests/tests/acceptance) |
| Provider contract | Run shared assertions on the supported Tokio and Smol executors. Exercise a replacement provider when the requirement promises custom wiring. [Shared scenarios](../crates/tests/cgp-concurrency-tests/tests/task_ownership/scenarios.rs) |
| Property | Compare outcomes with an independent rule. Enumerate small case sets. The downstream test crate uses [Proptest](https://github.com/proptest-rs/proptest) to generate graphs and shrink failures. |
| Doctest | Use rustdoc to compile and run public examples. Pair a `compile_fail` example with a supported use to check a type restriction. |
| Benchmark | Use Criterion for elapsed time and throughput, `cpu-time` for process CPU, and `mod-alloc` for allocations. Compare revisions on the same workload and executor, measuring time and heap use separately. [Benchmark guide](../crates/tests/cgp-concurrency-tests/benches/README.md) |

## Validation {.validation}

Validate a user need by checking that a caller can complete a representative workflow and use its result.
Choose a workflow that fits the library’s [intended use](REQUIREMENTS.md#intended-use).
Put the caller’s workflow and its expected outcome in one runnable facade example. Embed
the file with `include_str!` in a rustdoc example so CI tests what callers run.
[Map doctest](../crates/main/cgp-concurrency/src/batch/map.rs) · [Example commands](../README.md#run-the-examples)

For finite `Map`, the admission regression proves a failed job frees a slot. The example borrows
a local log and checks that an error keeps its input position. The
[facade test](../crates/tests/cgp-concurrency-tests/tests/facade/main.rs) varies the context
limit and holds a tagged call pending while a direct call fills its own slots.

Record local results and downstream feedback separately. For performance targets, validate the budget
against the caller’s workload. [Admission regression](../crates/tests/cgp-concurrency-tests/tests/map_collections/admission.rs) · [Caller example](../crates/main/cgp-concurrency/examples/map.rs)

For a supported CLI, exercise the command as a user, then check its exit status and output
with `assert_cmd`. [CLI testing](https://docs.rs/assert_cmd/latest/assert_cmd/)

## Caller coverage {.verification .validation}

Select a caller need in the first column to open its matrix section.
The section links to the original need and back to the workflow. Find a
check in the matrix’s **Verification** column, then follow the requirement
and design links in that row. See [planned checks](#checks-for-planned-features)
for future work.

| Caller need | Verification | Validation |
| --- | --- | --- |
| [Pass one handler’s result to the next](TRACEABILITY.md#pipeline){#case-pipeline .verification .validation} | The join rustdoc feeds the result product to a reporting handler. Validation tests check that a rejected input skips subsequent dispatch. | The inline [report](../crates/main/cgp-concurrency/src/join.rs) preserves the server name when the port is invalid. |
| [Choose a handler or reject an item](TRACEABILITY.md#routing){#case-routing .verification .validation} | [Branch selection](../crates/main/cgp-handler-extra/tests/branch.rs) and [validation](../crates/main/cgp-handler-extra/tests/validate.rs) run on the caller. [Rejection before dispatch](../crates/tests/cgp-concurrency-tests/tests/facade/composition/validation.rs) is checked in all five. | [Log collector](../crates/tests/cgp-concurrency-tests/examples/log_collector.rs) rejects an oversized error before either destination sees it. The caller raises the limit and retries. Alerts receive the error once and storage receives only the routine entry. Both handlers run inline. |
| [Process records as they arrive on an open stream](TRACEABILITY.md#open-stream){#case-open-stream .verification .validation} | [Source forms](../crates/tests/cgp-concurrency-tests/tests/acceptance/stream_inputs.rs) cover reading a result before closure. [Setup](../crates/tests/cgp-concurrency-tests/tests/facade/handler_streams.rs) checks first-poll attachment. [Composition](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/composition.rs) passes one map’s output through `take(1)` into another. [HTTP placement](../crates/tests/cgp-concurrency-tests/examples/http_logs/tests/executors.rs) checks the source stays with the caller in all five. | [Log preview](../crates/main/cgp-handler-extra/examples/log_preview.rs) reads one warning and resumes for a later arrival. The publisher accepts revision histories in all three source forms inline. |
| [Run independent checks together](TRACEABILITY.md#parallel-checks){#case-parallel-checks .verification .validation} | Reversed completion and error precedence are gated [for inline joins](../crates/tests/cgp-concurrency-tests/tests/typed_join.rs) and [inline groups](../crates/tests/cgp-concurrency-tests/tests/parallel.rs). Spawned tests cover [local groups](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/local.rs) and [worker results and panics](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs). [Branch failure tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/branch_errors.rs) cover all four spawned configurations. | The [join](../crates/tests/cgp-concurrency-tests/tests/typed_join.rs) starts both checks, finishes the second first and returns both outcomes in the requested order. |
| [Read results as they become ready](TRACEABILITY.md#live-results){#case-live-results .verification .validation} | [Ready delivery](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/stream_map.rs) covers spawned maps. [Ownership](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership.rs) covers all five. [Live selection](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/selection.rs) gates a skip, a match and a predicate error on an open feed across all five. | The [HTTP log workflow](../crates/tests/cgp-concurrency-tests/examples/http_logs/workflow.rs) displays the later sample first, then reports the earlier read error in the [inline acceptance test](../crates/tests/cgp-concurrency-tests/tests/acceptance/http_logs.rs). |
| [Get a report in input order](TRACEABILITY.md#ordered-report){#case-ordered-report .verification .validation} | [Ordered collection](../crates/tests/cgp-concurrency-tests/tests/map_collections.rs) and [nested limits](../crates/tests/cgp-concurrency-tests/tests/map_collections/admission.rs) use inline gates. Spawned filter tests retain selected results and errors. The five-mode HTTP placement check uses one record and one slot. [Ordered batch tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/ordered_batches.rs) cover all four spawned configurations. | The [file report](../crates/main/cgp-concurrency/examples/flat_map/tests.rs) keeps the first file’s error in the first position even when it finishes last. |
| [Stop reading once the answer is known](TRACEABILITY.md#search){#case-search .verification .validation} | [Search cases](../crates/main/cgp-handler-extra/tests/search.rs) check the decisive item and unread tail. [Composed searches](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/search.rs) use borrowed data inline, local values on both runtimes and whole worker jobs on both. | A [second search](../crates/tests/cgp-concurrency-tests/tests/facade/sequential.rs) resumes at the next unread item on the open feed. |
| [Pair, expand or group items and trace failures](TRACEABILITY.md#grouping){#case-grouping .verification .validation} | The inline [zip](../crates/main/cgp-concurrency/examples/zip/tests.rs), [flat-map](../crates/main/cgp-concurrency/examples/flat_map/tests.rs), [partition](../crates/main/cgp-concurrency/examples/partition/tests.rs) and [notification](../crates/main/cgp-concurrency/examples/for_each/tests.rs) cases check these operations separately. | [File grouping](../crates/tests/cgp-concurrency-tests/examples/log_collector.rs) pairs names with contents and expands files into lines. The last file finishes first. After the caller drains a full warning queue, both groups keep input order and the failed middle file keeps index 1 in all five modes. |
| [Summarize a stream](TRACEABILITY.md#summary){#case-summary .verification .validation} | [Sequential steps and errors](../crates/main/cgp-handler-extra/tests/accumulate.rs) run on the caller. [Facade cases](../crates/tests/cgp-concurrency-tests/tests/facade/accumulate.rs) cover local values and whole worker jobs. The HTTP caller folds dispatched results in all five. | The [HTTP report](../crates/tests/cgp-concurrency-tests/tests/acceptance/http_logs.rs) checks the same counts and latency totals over the same six records. |
| [Recover an item when its receiver closes](TRACEABILITY.md#send-recovery){#case-send-recovery .verification .validation} | The [publishing tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs) close a full inbox or drop a pending send and check where each document ends up. | The receiver keeps the queued item. The sender recovers the waiting item and resumes at the unread tail. |
| [Finish or stop connected stages together](TRACEABILITY.md#connected-stages){#case-connected-stages .verification .validation} | [Executor selection](#connection-execution) and [map limits](#map-limits-and-delivery) cover all five modes. Check [inline reads](#inline-connection), [shutdown waits](#inline-shutdown) and [owned stages](#queue-capacity-and-reads) for backpressure and recovery. | Drain left and read a fresh right record [inline](#two-live-feeds) and [on both runtimes](#owned-stage-progress). Keep it after [consumer exit](#consumer-exit) or [producer failure](#failure-on-a-live-feed). [Cancellation](#connected-stages) preserves delivered records. |
| [Define a bounded stream pipeline once](TRACEABILITY.md#stream-queue){#case-stream-queue .verification .validation} | [One queue type](#queue-executors) runs in all five modes. The [pipe test](#queue-composition) checks attachment and delivery through adjacent stages. | The [log reader](#stream-queue) reports a bad line, reads a valid status on the open feed and then drains. |
| [Build with the runtimes the application uses](TRACEABILITY.md#runtime-choice){#case-runtime-choice .verification .validation} | The [consumer build checks](../scripts/check-facade-features.sh) inspect the dependency tree, build the runtime combinations and compile a consumer using a Cargo alias. [CI](../.github/workflows/tests.yml) checks the minimum Rust version. | The handler extensions build alone. Each service can select one runtime without depending on the other. |
| [Choose where work runs](TRACEABILITY.md#execution-placement){#case-execution-placement .verification .validation} | Borrowing and transfer rules have [type checks](../crates/main/cgp-concurrency/src/executor/mod.rs). Both [local executors](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/local.rs) retain owned local values. Both [worker pools](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs) run two branches simultaneously on distinct threads. | The [same report](../crates/tests/cgp-concurrency-tests/examples/http_logs/tests/executors.rs) keeps its borrowed input on the caller and reports one 40 ms request in all five modes. |
| [Change how an application runs the same pipeline](TRACEABILITY.md#execution-policy){#case-execution-policy .verification .validation} | [Admission](../crates/tests/cgp-concurrency-tests/tests/fork_handlers/admission.rs) covers refusals on all four spawned configurations. A [custom owner](../crates/tests/cgp-concurrency-tests/tests/task_ownership/native_control.rs) checks cooperative and forced shutdown. [Tagged calls](#tagged-calls-and-group-shutdown) check the input and result types at compile time. | The [same report](../crates/main/cgp-concurrency/examples/parallel.rs) returns two words with either execution choice. The counting version records one group. |
| [Run blocking work without tying up the executor](TRACEABILITY.md#blocking-work){#case-blocking-work .verification .validation} | [Configuration](../crates/tests/cgp-concurrency-tests/tests/blocking/configuration.rs) covers both runtimes’ local and worker adapters. [Admission tests](../crates/rtes/cgp-concurrency-runtime/src/offload.rs) cancel before admission and after taking a slot. [Pool lifecycle](../crates/tests/cgp-concurrency-tests/tests/blocking/lifecycle.rs) checks cancellation, slot release and task failure on both runtimes. | [File service](../crates/tests/cgp-concurrency-tests/examples/file_service.rs) completes a health request during a blocked read, then returns the fixture byte count and preserves `NotFound` on a missing file. Both runtimes pass with local and worker executors. |
| [Own a task and await its outcome](TRACEABILITY.md#owned-task){#case-owned-task .verification .validation} | [Owner scenarios](../crates/tests/cgp-concurrency-tests/tests/task_ownership/scenarios.rs) cover cancellation and interrupted drain on all four spawned configurations, with separate [executor-loss cases](../crates/tests/cgp-concurrency-tests/tests/task_ownership/executor_loss.rs). [Inline graph panic cleanup](#graph-panic-cleanup) checks release on drop. | The [custom Tokio owner](../crates/tests/cgp-concurrency-tests/tests/task_ownership/native_control.rs) interrupts its wait after signalling cancellation, resumes it and receives the result. The [Smol worker](../crates/main/cgp-concurrency/examples/spawn.rs) acknowledges shutdown. |
| [Account for every job in a group at shutdown](TRACEABILITY.md#job-group){#case-job-group .verification .validation} | [Fork](../crates/tests/cgp-concurrency-tests/tests/fork_handlers.rs), [partial admission](../crates/tests/cgp-concurrency-tests/tests/fork_handlers/admission.rs) and [shared cancellation](../crates/tests/cgp-concurrency-tests/tests/fork_handlers/cancellation.rs) exercise all four spawned configurations. [Pre-cancelled submissions](#tagged-calls-and-group-shutdown) start one job or refuse it, depending on the operation. | One signal [stops two groups](../crates/tests/cgp-concurrency-tests/tests/fork_handlers/cancellation.rs). One finishes while the other waits. The [pipeline example](../crates/main/cgp-concurrency/examples/fork_pipeline.rs) runs on all four spawned configurations. |
| [Catch invalid dependencies before work starts](TRACEABILITY.md#graph-validation){#case-graph-validation .verification .validation} | The [graph builder doctests](../crates/main/cgp-concurrency/src/graph/mod.rs) reject mismatched inputs and repeated moves. [Direct runs](../crates/tests/cgp-concurrency-tests/tests/dispatch/graph_runs.rs) check validation errors and zero starts in all five, including pre-cancelled runs. [Generated graphs](../crates/tests/cgp-concurrency-tests/tests/graphs/graph/properties.rs) exercise additional shapes inline. | A [cycle in a separate part of the graph](../crates/tests/cgp-concurrency-tests/tests/graphs/graph.rs) prevents even a valid root from starting. |
| [Run steps when their dependencies are ready](TRACEABILITY.md#graph-execution){#case-graph-execution .verification .validation} | [Direct runs](../crates/tests/cgp-concurrency-tests/tests/dispatch/graph_runs.rs) check ownership, last-reader release and unrequested work in all five. [Graph scheduling](../crates/tests/cgp-concurrency-tests/tests/graphs/graph.rs) and the [executor cases](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor.rs) check prerequisites and requested results. | [Log report](../crates/tests/cgp-concurrency-tests/examples/graph_workflows.rs) parses once and shares the same record. The counter finishes while the alert waits. The requested alert appears first in all five modes. |
| [Reuse a graph in a pipeline or another graph](TRACEABILITY.md#graph-reuse){#case-graph-reuse .verification .validation} | [Hypershell and Rust](../crates/tests/cgp-concurrency-tests/tests/graphs/hypershell.rs) agree across all five. Direct runs cover incomplete runners. The [parent and child limit test](../crates/tests/cgp-concurrency-tests/tests/graphs/graph_stage.rs) runs inline. [Request-specific steps and outputs](#mapped-graph-requests) run in all five modes. | [Endpoint lookup](../crates/tests/cgp-concurrency-tests/examples/graph_workflows.rs) returns `example.org:443` in a pipeline and a one-slot parent graph. The queued sibling starts after the last child step exits in all five modes. |
| [Run the same graph for several requests at once](TRACEABILITY.md#concurrent-graphs){#case-concurrent-graphs .verification .validation} | [Nine mapped graph cases](../crates/tests/cgp-concurrency-tests/tests/dispatch/mapped_graphs/configurations.rs) exercise all five, including peer failure, resumed reads, independent limits, owner drop and caller-owned cancellation. | The inline [approval workflow](../crates/tests/cgp-concurrency-tests/tests/acceptance/graph_checks.rs) lets B finish while A waits or after A fails. The spawned cases use a separate application context. |
| [Stop a graph and keep the original error](TRACEABILITY.md#graph-shutdown){#case-graph-shutdown .verification .validation} | [Direct lifecycle](../crates/tests/cgp-concurrency-tests/tests/dispatch/graph_runs/lifecycle.rs) and [nested scopes](../crates/tests/cgp-concurrency-tests/tests/dispatch/graph_runs/nested.rs) exercise all five. Drop releases inline work immediately. Spawned cleanup is observed by awaiting release. [Panic cases](#graph-panic-cleanup) cover inline unwinding and draining an active sibling on spawned executors. | The [caller](../crates/main/cgp-concurrency/examples/cancel_graph.rs) asks the waiting step to stop and gets the first failure after cleanup. |
| [Measure the cost of concurrency](TRACEABILITY.md#performance){#case-performance .verification .validation} | The [benchmark report](../crates/tests/cgp-concurrency-tests/benches/README.md) records workload, settings, expected outputs and measurements. Graph approval timings use inline execution. The spawn and fork workloads also exercise runtime configurations. | The HTTP comparison records first delivery, throughput and peak heap for one and two stages in all five modes. A downstream budget needs measurements on that caller’s workload. |

The validation evidence comes from workflows maintained in this repository.
Independent caller feedback is still open.

To repeat the focused verification run, use

```sh
cargo nextest run --locked -p cgp-concurrency-tests -p cgp-handler-extra --all-features
```

### Connection execution {.verification .validation}

Check the [connected stage requirements](TRACEABILITY.md#connected-stages)
with the [same maps](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership/connected.rs)
in all five modes. Only the context passed to `start` selects the stage
executor. The [mixed example](../crates/main/cgp-concurrency/examples/connect_map.rs)
runs inline handlers in an owned local consumer. The reverse case keeps
a [borrowed coordinator](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership/connected/paused.rs)
inline while the handlers run in owned tasks.

Run `cargo test --locked -p cgp-concurrency --all-features --doc stream::connection`.
The [compile checks](../crates/main/cgp-concurrency/src/stream/connection/execution.rs)
reject borrowed local inputs and non-`Send` worker inputs. The same
[generic helper](../crates/tests/cgp-concurrency-tests/tests/dispatch/connection.rs)
starts a borrowed inline feed, local `Rc` values and worker `Cell` values
through `App::Executor` across all five modes. The [owned
checks](#queue-capacity-and-reads) keep the worker owner transferable even
when the factory borrows local data.

### Type-level stream queue {#stream-queue .verification .validation}

Run the [log reader](../crates/main/cgp-concurrency/examples/queue.rs)
with `cargo run --locked -p cgp-concurrency --no-default-features --example queue`.
It starts `stream::Queue<Map<Decode>, Map<Report>>` under the `Log` tag
with one queue slot. Expect `invalid status` for `GET /cart ?` and
`HTTP 200` for the next line before closing the feed. Read to the end
and collect `Drained`. The example borrows a local string, so it runs inline.
[Queue requirements](TRACEABILITY.md#stream-queue)

#### Read a queued stream {#queue-executors .verification}

The [executor cases](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership/connected.rs)
run the same queue inline and on Tokio and Smol local and worker executors.
In `queued_stream_delivers_an_error_then_a_new_record_before_close`,
prepare a stream with one item ready. Confirm the item stays unread until
the first poll. Fail that item, send a new one, receive B and close the feed.

#### Queue source failure {.verification}

In `queued_stream_ends_on_spawned_source_failure`, deliver 7 before making
the next source read panic. With panic unwinding enabled, the inline
reader observes the panic. Both local and both worker executors end the
stream without turning the task failure into an item error.
Repeat with `start`. Interrupt a wait, read to EOF and request cancellation.
The spawned owner’s resumed wait reports `TaskFailed(Panicked(...))`
with the original message. The next returns `None`.

#### Queue handler failure {.verification}

In `queued_handler_panic_is_an_item_error_on_spawned_executors`, close
the first handler’s inbox. Inline, the panic unwinds. On both runtimes,
local and worker maps convert the panic to an application error. The
second map returns `Ok(Err(...))`, then a fresh inbox delivers 7.
Close the feed and check for `Drained` once. The same `Rc` tag selects
the handler in all five modes.

#### Select records on either side of a queue {.verification}

Run `queue_selects_records_on_either_side_of_the_handoff` in the
[executor cases](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership/connected.rs)
in all five modes. Put an error-only `Filter` before the queue, then
after it. Both pipelines must return just `Ok(Err("invalid"))`.
Check that an upstream `FilterMap` skips an empty item and forwards the
error. A downstream `FilterMap` must skip `None`, forward the original
error and still deliver the next value, `Ok(7)`.

#### Independent queue map limits {.verification}

In `typed_queue_keeps_independent_map_limits`, run the first map with
one slot, the queue with one and the second map with two in all five
modes. Hold A and B. C queues, D waits and E stays unread. Deliver B’s
error first. Only C can start, and E is read once. Release the remaining
records individually and check that all four arrive.

Reverse the limits in `typed_queue_limits_the_downstream_map_to_one_slot`.
With two upstream slots, either A or B can reach the single downstream
slot first. Gate that handler. One item queues, one waits to send and
one remains in the first map. Cancel and check that E stayed unread,
only one handler started and all five items were released.

#### Queue capacity lookup {.verification}

In `queued_stages_release_a_full_custom_queue_on_drop`, keep both map
limits at one and gate A in the second map. With the default one-slot
field, B queues, C waits and D stays unread. Select a two-slot field
with `UseField` on the same application. B and C queue, D waits and E
stays unread. For each capacity, drop the stream, check the unread count
and account for all five items in every mode. After spawned cleanup,
verify that only A started.

The [lookup test](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/composition.rs)
uses `UseContext` with `HasField` keyed by the exact queue type. Drop the
stream before polling it. Expect one capacity lookup and zero source reads.

#### Cancel during queue intake {.verification}

In `typed_queue_cancel_leaves_the_next_input_unread`, give the first map
eight slots. On each spawned executor, cancel from the first source read
with seven more records ready. Repeat by dropping the owner. Only the
first read begins. The [intake test](../crates/main/cgp-concurrency/src/stream/connection.rs)
also checks that an item returned during shutdown never reaches the map.
Inline, interrupt a pending read, make a second record ready and cancel
before polling again. Resume the borrowed source at that record.
After explicit cancellation, the owner reports `Cancelled`.

#### Cancel a directly attached map {.verification}

Repeat the [intake check](#cancel-during-queue-intake) in all five modes
with `direct_map_cancel_leaves_the_next_input_unread`. Build the producer
with `Map::owned` and pass `map.attach(source)` to `connect`. The same
read counts and shutdown outcomes must hold even though the map was
attached before the connection existed.

In the [owned map wakeup test](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map.rs),
use eight slots and eight ready items. Expect one wake before the first
handler starts, then no extra wake on any ready result. An idle feed
must wait for a fresh item. Check that the new item wakes the reader
and reaches its handler on the following poll.

#### Queue owner {.verification}

In `typed_queue_uses_the_context_capacity_and_executor`, start both
stages with A gated and each map limited to one. Drive inline progress
with a borrowed wait. On spawned executors, let the queue fill without
polling the owner. In all modes, interrupt a wait while A is gated.

| `queue_capacity` | Before releasing A | Outcome |
| --- | --- | --- |
| 1 | B queued, C waiting to send, D and E unread | Return an item error for B, deliver C through E, then collect `Drained` once. |
| 2 | B and C queued, D waiting to send, E unread | Cancel with A blocked, account for each item and collect `Cancelled` once. |

On local and worker executors, start a queued `FilterMap` followed by a
`Map` and drop the setup application before reading. Expect one application
copy per stage and no more through drain. The filter skips an empty item
and preserves the original `Rc` on local executors and `Arc` on workers.

#### Compose a queue in a pipe {#queue-composition .verification}

In `queue_in_a_pipe_keeps_the_stages_on_both_sides`, run a `FilterMap`,
the queue and a final map in all five modes. Leave both inputs unread
until the first poll. Skip `Ok(None)` and receive the original `bad input`
error through both queued stages. Send a fresh record on the open feed.
Poll the pipe until the final map starts, release its gate and expect
`Ok(7)` before closing the feed.

The [inline pipe test](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/composition.rs)
uses borrowed counters. At construction, expect one capacity lookup and
zero reads. Poll, check that the preceding stage saw one row and release
the blocked recording step. The final map receives the decision for row 7.
The lookup and read counts stay at one through the end of the stream.

#### Two queues in one pipe {.verification}

In `two_queues_in_a_pipe_drain_or_release_the_open_source`, run two
queues in sequence in all five modes. Check that the source stays
unread until the first poll. Pass an error and a fresh value through
both queues while the feed stays open. Each queue adds one `Ok` around
the input result. Check both layers, close the feed and read to the end.
Repeat with an open feed, drop the pipe and wait for the sender to
observe the source being released.

#### Shutdown across queued stages {.verification}

Run the [nested queue cases](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership/connected.rs)
inline and on Tokio and Smol local and worker executors.

- In `nested_queue_cancel_stops_the_original_source`, repeat the
  [intake check](#cancel-during-queue-intake) through a second queue.
  In `dropping_two_queues_stops_the_original_source`, drop a two-queue
  pipe. In both cases the next ready record must stay unread.
- In `nested_queues_on_both_sides_drain_once`, put a queue on each side
  of a third. Interrupt the wait, read 7 and 8, then expect `Drained`
  once and `None` on the next wait.
- In `nested_queue_reports_the_original_source_failure_once`, repeat
  the [source panic](#queue-source-failure) inside the first queue.
  Inline, the panic unwinds. On spawned executors, request cancellation
  after EOF. Expect the original `TaskFailed` once, then `None`.
- In `nested_queue_failure_releases_a_blocked_report_without_a_read`,
  block the final handler and make the original feed panic. Use only
  `wait` to drive shutdown. A spawned owner must report the original
  failure and release the handler without being dropped. Inline, drop
  the owner after catching the panic and check immediate release.

The [owner test](../crates/main/cgp-concurrency/src/stream/connection/owned.rs)
`interrupted_cancellation_waits_for_the_last_exit` gates four task exits.
Interrupt cancellation and release both outer tasks and one inner task.
The resumed wait must stay pending until the last inner task exits.
Check one abort per task and one `Cancelled` outcome.

### Inline connection {.verification .validation}

The [two tagged handlers](../crates/main/cgp-concurrency/examples/connect_inline.rs)
borrow the same application and return two reports before the caller
closes the source. The [dispatch tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/connection.rs)
gate the consumer with A queued and B waiting. Interrupting the read
leaves C unread. The reader gets A, B and C in order on resumption and
can still receive a fresh D. The [queue test](../crates/main/cgp-concurrency/src/stream/connection.rs)
checks the pending item entered before the next source read at capacities
one and three.

Dropping the owner at that pause immediately releases both stages,
queued A and pending B exactly once. The borrowed source resumes at C.

In `forwarding_yields_before_reading_the_borrowed_tail`, give the queue
room for all 16,384 ready inputs. Gate the consumer and poll once.
Require at least one read and a wake before exhaustion. Drop the owner
and check the borrowed source resumes at the first unread item. Repeat
with a custom stage using `stream::CooperativeReads` through the facade.

In a separate test the consumer collects pairs. Taking A wakes the
blocked send of B while the read is still pending. Interrupting that
read leaves A in the consumer. The next read returns the pair once.

These checks passed inline without a runtime. The reader drives both
stages, even in builds that enable Tokio and Smol. For independent
progress, see [owned connections](#owned-connections).

```sh
cargo test --locked -p cgp-concurrency --no-default-features --lib connection::
cargo test --locked -p cgp-concurrency-tests --no-default-features --test dispatch connection::
cargo test --locked -p cgp-concurrency --no-default-features --doc connection::
cargo test --locked -p cgp-concurrency-tests --no-default-features --test acceptance a_closed_log
```

#### Inline shutdown {.verification}

The [inline lifecycle tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/connection.rs)
cover three points in shutdown.

- **Read to EOF.** Drop guards record one release per stage before the
  first wait. That wait returns `Drained` and the next returns `None`.
- **Wait with unread output.** Repeated waits advance neither stage.
  With two queue slots, the first wait holds A for the reader while B stays
  queued. A second wait stays pending and the consumer count stays at one.
  Reading then yields A, B and C in order. A separate drop check confirms
  that the owner releases its held result once.
- **Interrupt the final wait.** Read the last result held by a pending
  wait, then interrupt another wait while the consumer exits. The resumed
  wait drives the last exit and returns `Drained` once.

The tests expect `ConsumerEndedEarly` when the consumer leaves queued input
or drops the receiver before or during the first source read.

#### Two live feeds {.verification .validation}

The [acceptance suite](../crates/tests/cgp-concurrency-tests/tests/acceptance/main.rs)
and facade doctest run the same [two-feed example](../crates/main/cgp-concurrency/examples/drain_feeds.rs)
inline without a runtime. Permits control when each consumer can read.
The caller closes only the sources. Each connection closes its own queue
and one wait covers both stage exits.

The reader gets one record from each open log. The example fills both
one-slot queues and closes left. After both queued records arrive, left
reaches EOF. A fresh right record wakes the pending merged read. Closing
right ends the merge. The reader compares IDs against successful sends per
feed, leaving cross-feed order free. Releasing the merged reader lets both
waits return `Drained`.

### Owned connections {.verification .validation}

The [shared scenarios](../crates/tests/cgp-concurrency-tests/tests/dispatch/connection/owned.rs)
run on Tokio and Smol local and worker executors. They check the thread
that polls each stage. The [local example](../crates/main/cgp-concurrency/examples/connect_owned.rs)
shares a non-`Send` counter. The worker factory borrows a counter on the
caller and moves a `Send` value that lacks `Sync` through the queue. Inline
execution has no independent task to advance while the reader pauses.

Run `cargo test --locked -p cgp-concurrency-tests --all-features --test dispatch connection::owned`.

#### Queue capacity and reads {.verification}

Interrupt a read with A queued and B waiting. Check C stays unread,
then drain A through C and deliver a fresh D. Interrupt the wait with
the last output unread and again during consumer cleanup. Only one wait
can collect success. The [handoff tests](../crates/main/cgp-concurrency/src/stream/connection/owned.rs)
check that withholding a receipt keeps the next item queued and that a
closed queue with unread input cannot count as drained. The
[delivery test](../crates/main/cgp-concurrency/src/stream/connection/owned/delivery.rs)
stops delivery with the item still queued and again just after the reader
removes it from the output channel. Both paths release the item without
sending a receipt to the consumer.

After the producer closes, let the consumer expand one input into 256
outputs. Check each ID in order and collect `Drained` once. The publisher
must resume across polling yields without another input wake.

Gate the consumer with two items queued and a third send pending. Drop
the owner. Both receivers close as the executor runs and the fourth item
stays unread. Panic each stage separately and require the original task
failure once both exit. With a result waiting when the producer panics,
the next read after `TaskFailed` must return EOF.

#### Progress while the reader pauses {#owned-stage-progress .verification .validation}

Pause the [owned two-feed reader](../crates/tests/cgp-concurrency-tests/tests/dispatch/connection/owned.rs)
after one record per feed.
Both producers request a third record, proving the second entered each
one-slot queue. Close left, drain it to EOF, then release right. Deliver
the queued and fresh right records and collect both outcomes.

On a single connection, poll neither the reader nor the wait. With A
queued and B waiting, release the consumer. It takes A, B enters the
queue and C waits while D stays unread. Observe both stages through
signals and counters before reading. Drain A through D once in order.

### Map limits and delivery {.verification}

Run `cargo test --locked -p cgp-concurrency-tests --all-features --test dispatch stream_map::`.
The [connected maps](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership/connected.rs)
use two map slots and one queue slot in all five modes. In both directions,
read all five results while the feed stays open, then close it and collect
`Drained`.

The [context binding tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
move an application into `Map::owned` with a non-`Send` tag in all five modes.
Read two results through one slot and require zero application clones across
the refill. The [log example](../crates/main/cgp-concurrency/examples/connect_map.rs)
uses an application that does not implement `Clone`.

- **Downstream.** Hold A and B, with C queued, D waiting to send and E
  unread. Deliver B first, once as a success and once as an item error.
  Only C can replace B. Reading E proves D entered the queue.
- **Upstream.** Queue A and block the send of B. Release C. A spawned C
  finishes while inline C needs a poll. Neither map yields C until B can
  enter the queue. D and E stay unread until the consumer resumes.
- **Owner drop.** Interrupt two waits with B unread, then drop the
  connection. Check that running A, unread B, queued C and pending D are
  released immediately inline or as the executor runs. E stays unread.
- **Spawned calls.** A [gated spawner](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership/connected/paused.rs)
  holds B before its first poll. Let B finish with a success or an item
  error while the coordinator pauses with a borrowed source. Both states
  keep C queued. After one refill, drop the owner and observe cleanup as
  the executor runs.
- **Two maps inline.** The [review and recording test](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/composition.rs)
  sets two review slots and one recording slot. Check that the recorder
  reads its limit once at setup and that owner drop releases every held row.
- **Two connected maps in all five modes.** In `two_maps_account_for_each_handoff`,
  use the application's two upstream slots and override the downstream
  limit to one with a `FieldGetter`. With one queue slot, observe four
  source reads, three upstream yields and one downstream admission.
  One item remains in each map, one is queued, one awaits a send and the
  fifth stays unread. Drain all five IDs once. Repeat with cancellation
  and check that neither map transfers another item.

The [selection checks](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/selection.rs)
cover a skipped item freeing its slot. A live map delivers `Ok(None)` as data.

#### Shared bounded processing checks {#bounded-processing-comparison .verification}

Check [call preparation and delivery](DESIGN.md#shared-bounded-processing)
for [live maps](TRACEABILITY.md#live-results), [ordered reports](TRACEABILITY.md#ordered-report)
and [connected stages](TRACEABILITY.md#connected-stages). Compare
[connected map limits](#map-limits-and-delivery) with
[live and ordered refill](#admission-and-cleanup). Preserve item errors,
skips and input positions. `single_slot_owned_map_can_be_read_without_pinning`
calls `next()` directly on the inline identity map over `stream::iter(0..10)`.
Check [wakeups during direct attachment](#cancel-a-directly-attached-map)
and compare `owned_map` with `stream_map` in the
[stream benchmark](../crates/tests/cgp-concurrency-tests/benches/README.md#streams).

In `pending_item_enters_the_queue_before_the_next_source_read`, check
occupancy with one and three slots. With A–C queued and D waiting, E
must stay unread. Free one slot and require D to enter before E is read.

Run the [heap cases](../crates/tests/cgp-concurrency-tests/benches/streams.rs)
after warm-up with
`cargo bench --profile dev --locked -p cgp-concurrency-tests --features heap-profile --bench streams`.
The inline connection checks every ID and `Drained`. The ordered map keeps
its report until delivery. Running the same harness on the earlier
implementation (`add1611`) and the shared adapters gave identical allocation
counts, allocated bytes and peak heap in these six cases.

| Path | Allocations for 64 items | Allocations for 4,096 items |
| --- | ---: | ---: |
| Connection, capacity 1 | 84 | 4,053 |
| Connection, capacity 16 | 70 | 4,039 |
| Ordered map, limit 8 | 71 | 4,109 |

### Consumer exit {.verification .validation}

Exercise `connect_with` in all five modes. Let both factories borrow
a local `Rc`, then drop it before the first read. Only the prepared
stages need to cross an executor boundary. Check the result and final wait.

Run `cargo test --locked -p cgp-concurrency-tests --all-features --test dispatch connection::consumer_exit`.
The [five-mode workflow](../crates/tests/cgp-concurrency-tests/tests/dispatch/connection/consumer_exit.rs)
drains left, delivers a fresh right record and keeps it across right
consumer failure or early success.

With A queued, B blocked and C unread, only the send's own wakeup lets the
producer continue. Check that A is released while producer cleanup is
gated. Await the send to recover B or drop it to release B. Interrupt the
wait. In the drop case, also interrupt a read after the consumer publishes
its error. Neither EOF nor the outcome can arrive before cleanup. Collect
the original consumer error or `ConsumerEndedEarly` once, even after a
rejected cleanup send.

In all five modes, repeat with `StageSender::forward` and an item that is
`Send` and lacks `Sync`, `Clone` and `Debug`. After consumer exit, recover B
and resume the borrowed source at C. In a separate run, drop the blocked
forward, observe B released and resume with the same sender. The reader
receives A and C once each. Repeat with three slots. On closure, recover
D and resume at E. On drop, release D and deliver A, B, C and E in order.

In `empty_queue_exit_precedes_cleanup_failure`, the consumer drops its
input with the queue empty and returns EOF or an error in the same poll.
Only after the consumer stream drops does the producer recover a rejected
send and call `output.fail("cleanup")`. All five modes returned
`ConsumerEndedEarly` for EOF and the original `ConsumerFailed` for an error.
The second wait returned `None` and the reader reached EOF.

The owned source releases C at producer exit. The inline
[borrowed source](../crates/main/cgp-concurrency/examples/recover_send.rs)
resumes at C. Inline checks also verify that consumer failure wakes idle
forwarding before new input arrives, leaves that input unread and keeps
inner item errors separate from the terminal error.

The [`connect_with` doctest](../crates/main/cgp-concurrency/src/stream/connection.rs)
uses `StageSender<_>` for an infallible producer and consumer. With one queue
slot, the inline consumer takes A. B enters the queue before the consumer
exits. Only the rejected C returns to the producer.

In all five modes, let the consumer drop its input and wait for the producer
to observe `closed()`. The reader still receives the consumer’s final result
before `ConsumerEndedEarly`. Repeat with A queued, closing the producer
before and after input drop. Check A is released before reading past the
final result. Both orders give `ConsumerEndedEarly`. Taking A first from
the closed queue gives `Drained`.

Separately, drop the owner with A queued and a listener pending in all
five modes. Check that the listener wakes and A is released before
polling the listener again. Repeat with an unstarted builder. This last
check runs once because `start` selects the executor.

### Failure on a live feed {.verification .validation}

Run `cargo test --locked -p cgp-concurrency-tests --all-features --test dispatch producer_failure`.
The [two-feed workflow](../crates/tests/cgp-concurrency-tests/tests/dispatch/connection/producer_failure.rs)
fails the right producer after a fresh record reaches the reader and an
external archive. Keep the record and all three archived IDs. Left still
reports success in all five modes.

#### Producer failure {.verification}

Observe the blocked receive's own wakeup and the consumer exit while
producer cleanup stays gated. Interrupt the wait, resume it, then release
cleanup. Only the resumed wait drives the last inline exit. Collect the
original error once and check EOF.

In the [handler checks](../crates/tests/cgp-concurrency-tests/tests/dispatch/connection/cancellation.rs),
report failure through a retained endpoint after a handler takes its input.
Observe the pending read wake and the handler release its item before
producer cleanup finishes. Repeat with failure during the handler poll.
Whether the handler returns an item or stays pending, the reader gets EOF
and the wait returns the producer error once.

Run two more cases in all five modes.

- Queue A and B. Archive A, report failure and skip A in a filter. The
  filter asks for another item in the same poll. B must be released without
  reaching the archive. The wait returns the original failure once.
- Hold A unread and let the producer advance to a failure on its next poll.
  Inline, a second wait leaves the producer paused until the reader takes A.
  On both runtimes, the producer reports failure and the wait finishes
  without a read. In either case the reader then sees EOF.

In the [connected map](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership/connected.rs),
fail immediately after sending C. A is running. B stays pending inline.
On spawned maps, finish B and hold it first in the map, then in a separate
run at the reader. Release A, B and queued C once. Leave D unread. Check
nested task cleanup separately from the stage exits. The
[handoff test](../crates/main/cgp-concurrency/src/stream/connection/owned.rs)
confirms a full output slot clears without a receipt.

### Cancelling connected stages {#connected-stages .verification .validation}

The [cancellation tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/connection/cancellation.rs)
run inline and on Tokio and Smol local and worker executors.
[Connected stage matrix](TRACEABILITY.md#connected-stages)

```sh
cargo test --locked -p cgp-concurrency-tests --all-features --test dispatch -- connection:: stream_map::ownership::connected
cargo test --locked -p cgp-concurrency --no-default-features --lib connection::
```

#### Interrupted waits {.verification}

Read A and leave B unread after an external destination accepts both.
Interrupt the normal wait and call `request_cancel()`. Also exercise
`cancel()` with an interrupted wait and with an awaited outcome.
Resuming with `wait()` yields `Cancelled` once. The reader keeps A,
the archive keeps both IDs and the connection releases B without a read.
Inline release is immediate. The [gated task handles](../crates/main/cgp-concurrency/src/stream/connection/owned.rs)
verify one abort request per task before the first poll, hold the last exit
across two interrupted waits and check that neither request is repeated.

#### Cancellation and owner drop {.verification}

Block a send on a full queue and a receive on an empty queue in separate
runs. Cancel or drop the owner and observe both stages exit. Repeat the
[map check](#map-limits-and-delivery) with A running, B unread, C queued
and D waiting. E stays unread. Observe nested map cleanup separately
from the two stage exits.

In `cancel_releases_three_queued_items_and_one_pending_send`, pause the
consumer with A–C queued and D waiting. In each of the five modes,
cancellation releases A–D and leaves E available from the source.

In the [owned filter check](../crates/tests/cgp-concurrency-tests/tests/dispatch/connection/owned.rs),
queue A and B. Archive A, call `request_cancel()` from the filter and skip A.
The filter must leave B out of the archive even when it asks for B in the
same poll. Collect `Cancelled` once. Run on Tokio and Smol local and worker
executors. The inline poll already borrows the owner exclusively. The
[producer failure check](#producer-failure) exercises that read boundary
in all five modes.

In all five modes, read to EOF after a consumer failure and keep the producer
endpoint alive. Check that the owner holds the error until dropped without
calling `wait()`. The error must be released immediately, even while the
retained sender can still attempt a rejected send.

#### Competing shutdown causes {.verification}

Trigger producer failure, consumer failure, early consumer exit and
cancellation in both orders for every pair that can occur together.
When a stage stops first, hold producer cleanup open across the second
signal and interrupt the wait. Cancellation first can prevent the second
stage from running. Collect only the first outcome after both exits.

With one result unread, retain the producer endpoint so a late failure
can still reach the connection. Report failure before cancellation and
observe the pending wait wake without a read. Reverse the order and
check that the late error leaves `Cancelled` intact.

After the reader reaches EOF, call `cancel()` before collecting the outcome.
Drop that wait and resume with `wait()`. Expect `Drained` once and `None`
on a subsequent cancellation.

The [inline](../crates/main/cgp-concurrency/src/stream/connection.rs) and
[owned](../crates/main/cgp-concurrency/src/stream/connection/owned.rs)
tests put a failure in the outcome channel and leave the channel open.
This models the owner waking before the reporting thread calls `close`.
Collect the error, then cancel inline or wait again on the owned
connection. Both calls must return `None`.

### Checks for planned features {.verification .validation}

Use independent observations to detect missed or duplicate work. Run each
scenario in every supported execution mode and record any exclusions.

#### Router shutdown {.verification .validation}

Validate [routing an open feed](TRACEABILITY.md#stream-routing)
by predicate, variant and key. Give the
router the only senders for two dedicated capacity-one outputs.
Keep a third queue independent and verify it can send and receive after
each router exit. Use a borrowed source. Route one item to the first output and leave
it there. Feed the router A, B and C, all destined for the second output.
Wait until A is queued, B is blocked and C is still unread. Keep both
receivers alive. Track reads, successful sends and releases by item ID.

First free a slot without stopping. Check that
B is accepted once before another input is taken. Interleave two keys that share
an output, pause it and resume. Compare each key's destination
and each output's order with the input.
Start each shutdown case from the original blocked send.

| Action while B waits | Expected result |
| --- | --- |
| Close the destination to new sends | The closure error returns the original B once. Check that B is still live until the caller drops it. |
| Cancel the router, then repeat by dropping its owner | Observe one release of B without a return or delivery. Freeing space cannot restart the send. |
| End the input feed with C buffered | The send stays pending until A is read. Receive B, then C. Drain the outputs at different rates and observe both end. Compare each ordered list of IDs with the expected assignments and the successful sends. |

In a separate run, fail the predicate for B
before dispatch. Check that the caller gets the original B and the predicate
error. Count one decision for B and none for C.

For either error, cancellation and owner drop, drain both outputs.
Check that each queued item arrives once, B appears on neither output and
both readers reach the end without any caller closing the remaining outputs.
Resume the source at C.

Race closure with cancellation using the same blocked send. Gate
the second event on the router recording the first. Delay collection of
the outcome. Closure first returns B once. Cancellation first releases B
once. Drop the owner before collecting a closure error in a separate run
and observe one release of B. In all three cases C remains unread.

For a separate check just after enqueue,
read A to free a slot. Pause the router after the destination accepts B
and cancel before the caller observes success. Only the destination can
yield B, exactly once.

#### Worker pool shutdown {.verification .validation}

Validate [the shared pool](TRACEABILITY.md#worker-pool)
with two collectors, two workers and one queue slot per worker. Record
acceptance, starts, exits, releases and outcomes independently by job ID.

1. Hold both workers busy and queue B1 on the second. Have both collectors
   submit for key A on the first worker. Call the accepted job A1. Withdraw the waiting
   submission. Expect one release, no returned job
   and zero starts even after space opens.
2. Let the first worker take A1. Hold it running and have the same collector
   queue A2 immediately.
   The other collector's submission A3 waits. Let the second
   worker finish B1 while A3 waits. Check worker assignments
   and verify that the idle worker takes no job for A.
3. Drop A1's submitter while
   another caller retains the ability to wait. Close the pool and check that
   A3 comes back with the refusal.
   Fail A1 and require A2 to start only after A1 exits. Collect
   one outcome per accepted ID.

Repeat with a panic in A1 under unwinding.
Keep B1 active through the failure and verify it still finishes. In a third
run, let A1 exit and A2 start, then close just after A3 is accepted. Check
that A3 runs after A2 and yields one outcome. Also submit to an already
closed pool and verify the original job returns without starting.

For pool owner drop, retain
waiters for a completed job, a running job and an accepted queued job.
Keep a fourth submission waiting. Drop the pool owner. Expect the fourth
job back with a refusal, cancellation and zero starts for the queued job,
and a stop request for the running job. Gate its cleanup and check that
its waiter stays pending until exit. Compare the three accepted IDs with
three outcomes, including the unchanged completed result.

Separately have two callers compete for the last slot
with unkeyed jobs. Count one acceptance before another slot opens. Submit
the same key from both callers and compare the order of starts with the
order of acceptance. Rotate unkeyed work across three
workers. Fill one queue, check turns among the other two, then reopen
the first and verify it participates again.

#### Stream observation {.verification .validation}

Validate [diagnosis of a stalled or failed stream](TRACEABILITY.md#diagnostics).
Compare each report's counters with independently recorded item IDs and
task exits. Interrupt and resume a read to check admissions.
Distinguish queue and processing limits
by holding the queue full with a job running. On spawned executors also
pause a job before it starts and let it finish while delivery is paused.
Read the counts at each point without consuming the result. Inline, poll
to advance the job and check the counts before and after delivery.

| Event | Completions | Deliveries | Skips | Discards |
| --- | --- | --- | --- | --- |
| Reader receives a value or item error | 1 | 1 | 0 | 0 |
| A filter finishes and omits the item | 1 | 0 | 1 | 0 |
| Reader receives a spawned task’s panic as an error | 0 | 1 | 0 | 0 |
| Shutdown releases a job before start or during execution | 0 | 0 | 0 | 1 |
| Shutdown releases a completed result before delivery | 1 | 0 | 0 | 1 |

After cleanup, check zero waiting jobs, running jobs and retained results.
Each admitted ID must appear exactly once in deliveries, skips or discards.
A plain map has no skips. Filter four items with one match, one intentional
skip, one delivered error and one interrupted job. Check two deliveries,
one skip and one discard. Exclude records still upstream. Interleave a
second report with the same tag. Check each application's counts
while one finishes and the other waits.

- Measure allocations with recording disabled.
  Repeat the identity pipeline measurement
  with observation available but turned off. The allocation count must stay at zero.
- Compare recording on and off
  for the same reads, starts and outcomes. Compare releases and exits
  after cancellation and after owner drop.
- Trace each failure and cancellation to
  its run, stage and item. Give the applications opposite filters and sampling
  settings and compare their output.
  Include a unique marker in a log line and check that default diagnostics
  omit it.

Check one trace ending on success, failure,
explicit cancellation and owner drop. Cancel a connected run, await
cleanup and drop the owner. Verify that the cancellation still identifies
the correct run, stage and item and the drop adds no second ending.

#### Convert a handler input {#conversion .verification .validation}

Run the planned [conversion pipe](TRACEABILITY.md#conversion) without a
runtime. Widen 443 from `u16` to `u32` and narrow it back. Count one
call to the receiving handler with 443. Repeat the narrowing with 65,536.
Require zero calls and inspect the original conversion cause in the
application error. Exercise both an already matching error and one that
needs raising.

#### Image approval {#build-approval .validation}

Exercise the planned [release workflow](TRACEABILITY.md#build-approval)
with two concurrent releases. Drop A while its last tool call is gated.
Finish B and verify its signed image, then let A exit. Run again with
every receipt for B naming A’s image. Expect rejection before signing.

##### Run isolation {#build-isolation .verification}

Share the clients and a blocking pool with room for B while A waits.
Record workspace paths, candidate names and key identities for each run.
Check A’s tool can still access its files after caller drop, B uses only
its own resources and the last call releases A’s temporary resources.

##### Image checks and service errors {#build-receipts .verification}

- Substitute in-memory providers in the [build example](../crates/main/cgp-concurrency/examples/build/README.md).
  Count one build and zero external commands. Compare both check inputs,
  staging, signing and publication against the original digest. Keep the
  local command, approval test and Docker preview buildable.
- Change each receipt in turn, then all together. Require the check name,
  expected and observed digests, and zero signing calls.
- Inject distinct service errors before the image exists and after staging.
  Verify the operation and original cause in each case and the digest only
  in the latter.

#### Build requests {.validation}

Submit [Debug, local Release and published Release](TRACEABILITY.md#build-requests)
as one batch. Verify the local signature after cleanup and the published tag
and signature at the registry. Repeat with a failed local build.

##### Profile selection {#build-profiles .verification}

Reject a blank source with zero service calls. For each valid request
record the original tag, one call to the chosen pipeline and none to the
other. Compare the result type and run the same CLI smoke test on both
images. Inspect Debug for symbols and debugging tools and Release for a
stripped binary. Fail each build in turn and require its error with zero
report calls.

##### Destination and format {#build-destinations .verification}

- Without a repository, require the local format and zero registry calls,
  including discovery. Verify the returned artifact and signature after cleanup.
- Offer two common formats in reverse preference order at the registry.
  Require the builder’s first compatible choice and one build. With disjoint
  sets require both sets in the error and zero builds.
- Gate staging and both checks until all have started. Withhold the staging
  receipt and observe no signing or publication. Release it and verify the
  published digest and signature. In a separate run fail after staging and
  compare the remaining local files and registry entries with the
  [ownership policy](DESIGN.md#build-destinations).

##### Batch order and capacity {#build-batch .verification}

Set the batch limit to two and hold Debug. While local Release runs its
checks, count two admitted requests and no third start. Fail local Release,
observe one admission and finish published Release before releasing Debug.
Require success, error and success in submission order. Count concurrent
checks separately from admitted requests.

#### Run history and recovery {#workflow-recovery .validation}

Interleave two [workflows](TRACEABILITY.md#workflow-recovery). Fail one
permanently. Let the other retry A successfully, save its result and stop
before B. Resume it using the saved state. Compare both histories with an
independent log of calls and effects.

##### History and attempts {#workflow-attempts .verification}

Require one start per run, only that run’s progress and one terminal event
matching its outcome. With a limit of two, count two calls for a transient
failure followed by success and two for repeated transient failure. Count
one for a permanent error. Gate the retry decision, cancel after the first
failure and require no second call.

##### Checkpoint recovery {#workflow-checkpoints .verification}

Restore A’s saved result into B and check A’s invocation count did not
increase. Separately, save A on its first call and interrupt B after its
external effect but before its checkpoint. Resume and compare B’s attempts
with the declared replay policy. Count one call to A and exactly one
external effect at the destination, even if B ran twice.

### Work across service instances {.verification .validation}

Before scheduling distributed work, run the relevant scenario in separate
processes with a downstream caller and its transport.

- For [queue recovery](TRACEABILITY.md#durable-queue), run
  the [restart scenario](#durable-queue-recovery) with persistent storage
  and a destination that recognizes repeated item IDs.
- For [remote retry](TRACEABILITY.md#remote-retry){#test-remote-retry .verification .validation},
  distinguish an unknown route with zero calls,
  a known but unreachable destination and
  a lost reply after sending.
  Lose the receipt and check that acceptance is unknown. Keep the receipt
  but lose the result and check that only completion is unknown. In both
  cases verify the request ID and destination. Retry the same order ID
  within the guarantee and count one order. Check a refusal with zero
  orders, then resubmit a corrected request and count one order. Hold the service after issuing a
  receipt, then return a result. Repeat with an application error and
  require a completed request in both runs. Require zero automatic retries
  after expiry or without a guarantee.
- For [worker loss](TRACEABILITY.md#remote-workers){#test-remote-workers .verification .validation},
  route around a full worker. Have two
  gateways compete for the last slot and
  count one acceptance. Disconnect the worker before and after recording
  completion. Look up the job through the surviving gateway
  twice. Preserve confirmed acceptance and require the recorded success
  or application error if available. Otherwise require unknown completion.
  Check zero replacement starts while a different job progresses.
  Track destinations from departure through rejoin.
- For [partition handoff](TRACEABILITY.md#partition-handoff){#test-partition-handoff .verification .validation},
  compare key assignments across gateways before
  and after restart. Move A while A1 is active. Leave its completion
  unknown and hold A2 until A1 is settled. Finish B on another partition.
  Settle A1, then check that A2 can start. Send old-owner
  replies before and after the new result and verify only the new owner
  can commit it.

#### Durable queue recovery {.verification .validation}

Run this proposed acceptance scenario with separate producer, queue and
consumer processes. Keep storage intact. Record accepted IDs, delivery
attempts, destination writes and confirmations independently.

1. Submit a batch to a queue with one outstanding slot. Suppress the reply
   after durable acceptance. Recover the receipt by ID
   and check that only one item exists. Release the producer’s copy.
2. Restart the queue. Compare the delivered
   ID and contents with the original batch. Record the batch at the destination
   and stop the consumer before it confirms processing.
3. Expire the claim. Redeliver the batch
   to another consumer with a new claim. Verify the destination recognizes
   the ID and avoids a second write. Confirm processing, suppress the reply
   and repeat that confirmation.
4. Restart the queue and consumer again. Submit and read a later marker.
   Require one original acceptance, two deliveries of that batch, one
   destination write, one retirement and one slot returned. Verify no
   outstanding copy remains. Record how the destination prevented duplicates.

Use controlled time for expiry and retry boundaries. Check each case
against the provider's declared limits.

| Boundary | Independent check |
| --- | --- |
| Refused or unknown | Refuse before acceptance and recover the original batch. Lose a reply after acceptance and observe an unknown outcome with its ID. Outside the retention window count zero automatic retries. |
| Conflicting submissions | Reuse an ID with different contents. Require a conflict and confirm the original contents are unchanged. |
| Outstanding work | Race two producers for the last slot. Hold the winner ready, claimed and delayed in turn. Admit no further item until confirmation or a durable move to failed work. Exercise both releases separately. |
| Active claims | Leave outstanding capacity above the claim limit. Hold the last claim, then release, expire or confirm it. Observe one new claim in each run. |
| Item size | Compare the maximum size with one byte over. Reject the larger item with no loss of capacity. |
| Claim ownership | Race two consumers, renew the winning claim past its original expiry, then relinquish it. After reassignment reject stale renewals, releases and confirmations. |
| Retries | Set a limit of two attempts. Restart during the retry delay. Check no early delivery, exactly two attempts for repeated transient failures or expired claims and one for a permanent failure. Finish B while A waits. |
| Failed work | Restart and check the original ID, contents, cause and attempt count. Request replay while full, verify the record survives, then free space and observe one new attempt under the same ID. |
| Consumer shutdown | Stop while one claim is active and another item is ready. Confirm the active item or relinquish it. Only the replacement can claim further work. |
| Backlog | Hold one item in each state. Compare counts and oldest outstanding age with the acceptance log before and after restart. Reading the counts must cause zero claims. |

## Stream verification {.verification}

Run the three-source caller and HTTP acceptance cases without runtime features.
The [sequential](../crates/tests/cgp-concurrency-tests/tests/facade/sequential.rs) and [selection](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/selection.rs) regressions exercise the direct combinators.

```sh
cargo +1.89.0 test --locked -p cgp-concurrency-tests --no-default-features --test acceptance
```

Check that a collection stays intact as one request, a borrowed iterator
supplies several requests and an empty live source wakes on arrival. End the
feed explicitly and drain its last item before EOF. The HTTP cases exercise live preview, finite reporting and the optional header. Each acceptance
case should expose a distinct outcome promised to a caller. Put runtime
variants, internal counters and boundary cases in the relevant regression suite.

Run the live admission and ownership checks and the ordered collection cases:

```sh
cargo +1.89.0 test --locked -p cgp-concurrency-tests --all-features --test dispatch stream_map
cargo +1.89.0 test --locked -p cgp-concurrency-tests --test map_collections
cargo bench --locked -p cgp-concurrency-tests --bench streams
```

The stream benchmark checks the fold checksum and bounded map output. Include
`--features heap-profile` for allocation and retained-memory measurements.

Run the HTTP workflow. Its preview delivers a
sample before EOF and exposes a stalled read error on resumption. Its report
compares the same source window across all three pipeline configurations.

```sh
cargo +1.89.0 test --locked -p cgp-concurrency-tests --all-features --example http_logs
```

For finite comparisons, run `finite` and `map_results` against v0.9. Use
`streams` and `stream_reports` against the earlier stream branches. Record
revisions, toolchain, inputs and limits alongside singleton and sustained
CPU costs, first delivery, full drain, allocations and retained results under
paused consumption. [Benchmark commands](../crates/tests/cgp-concurrency-tests/benches/README.md)

### Stream migration coverage {.verification}

Exercise each public workflow through its native stream entry. Use a singleton
for one request, adapt a finite iterator once at entry, and pass an open feed
directly. A collection can itself be one request. Check ordering, errors,
borrowing and cancellation at the boundary the caller uses.

Share fixtures with direct tests of primitives and finite compatibility adapters.
The publishing and HTTP workflows exercise both entry points. Keep public
snippets and benchmark callers consistent with the examples they demonstrate.

The [v0.10 migration inventory](https://github.com/anrim/cgp-concurrency/blob/v0.10.0/TESTING.md#migration-progress-on-the-integration-candidate) records the examples and suites exercised at `6ce5360` and reconciles the acceptance-test counts.

### Composition and borrowing {.verification}

- Start with two local test stages over a stack-pinned, borrowed source.
  Count one build per stage at construction. On first poll, check one attachment
  per stage before any item call. Drop an unpolled preview and observe both
  the stage destructor and source closure. A pass-through iterator supports
  calling `.next().await` directly.
  Poll after the temporary constructor borrow ends. Hand the result to a
  generic stream consumer. Use `UseContext` to dispatch the adapted result
  to the [wired fold report](../crates/tests/cgp-concurrency-tests/examples/stream_fold/main.rs)
  as `(seed, output.take(1))`. Also apply `take` between two maps.
- Import the facade prelude and `TryStreamExt` together and call
  `.into_stream()` on a result stream. Check the public
  conversion trait separately from the common caller imports. With both
  traits in scope, verify qualified calls select the intended conversion.
- Give a wired `Computer<App, ...>` an observable effect, such as skipping
  the first line. Call it once before constructing the pipeline. Verify the
  adjusted input reaches the stages. When testing a concurrent map, also
  verify its item handlers receive the application, tag and adjusted items.
  Construction through `Computer<&App, ...>` alone does not inherit that wiring.
- Run one wired `PipeHandlers` report containing `stream::Fold<Step>`, validation and
  save. Supply a singleton, an adapted borrowed iterator and an open feed.
  Keep the feed open after the first reading and verify the save waits for closure.
  Compare the native binding with the iterable compatibility binding.
  Check one save per success and none after a fold or validation failure.
  Repeat with a source implementing both protocols whose paths yield
  distinguishable values. Return an owned summary after borrowing application
  fields as stream items. Check the seed on empty input and the unread tail
  after a failing sequential step.
- Exercise an ordinary application handler that accepts raw logs. Count one
  build and one first-poll attachment of each stage per consumed stream. Compare its
  output with direct report dispatch on the same records. Keep a non-cloneable
  seed out of item handlers. Test a concrete application and a runtime-generic
  provider with borrowed data. Catch accidental `'static` requirements with
  stack-local application fields and a pinned source.
- Wire the outer command under a different tag. Show that passing this tag
  straight to stages that only implement the original tag fails to compile.
  Pair it with a working handler that explicitly selects the original tag.
- Check `Send` on both finite and streaming fold futures using a non-`Send`
  code tag. Isolate the tag by using a step that discards its marker before
  constructing a transferable future. Separately allow a genuinely local
  step to retain an `Rc` across an await and reject its transfer.

### Choose the records before comparing reports {.verification}

Use the same finite source window for the batch, single map and named
multi-map pipe. Limit the source before the first map and drain each run.
Compare an order-insensitive summary. Separately force reverse completion
and verify that the finite vector still follows input order.

Test output selection independently. Hold A, which will fail, and let B
succeed. With `take(1)` after the map, deliver B and stop. A report can save
without observing A's failure. With `take(1)` before the map, only A enters.
Release it and verify the fatal error prevents saving. Also exercise
`take(1000)` over a longer successful feed and count 1,000 fold steps.
Track admissions separately from deliveries.

### Admission and cleanup {.verification}

Use gates, wake observations, drop guards and counters. Count successful
upstream reads separately from polls returning `Pending`. Keep the source
open until a result reaches the caller.

Compare live admission and batch refill
at limit two. On spawned executors, hold one admitted job before its first
poll while the other runs. Check two source reads and no third admission.
With a live map, check that delivery, a skip or disposal releases each slot
once. For the ordered report, hold A and complete B, C and D in turn.
Track at most two active calls and three retained results before A finishes.
Release A and compare all four results in input order.

For nested maps, set both limits to
two. Hold two items active in each of two batches. Check that a third batch
waits for an outer slot, even when one inner call finishes.

1. With limit two, admit A and B. Block A. Let B finish. Require B to reach
   the caller before A. Repeat with B returning an error. Pause the consumer
   and check that the source still owns C. Where tasks progress independently,
   also hold B complete but undelivered and verify no refill. In a separate
   run, leave capacity available and the source pending. Completing an
   admitted call must wake the consumer without another source event.
2. Poll again and admit C. Close the source with work outstanding. Release
   the remaining calls and check each result arrives once before EOF.
   Repeat with two stages and independent limits. Include any intermediate
   storage in the count for its owner.
3. Drop a pending `next()`, resume and check the same call completes once.
   Separately drop the stream or return early from its consumer. Track
   pending, retained, unread and delivered values. Drive local and worker
   executors until drop guards confirm cleanup. Preserve delivered values.
4. Hold A behind a gate, deliver B through `take(1)` and observe `None`.
   Keep the owning adapter alive and verify A is still retained. Drop the
   owner and observe cleanup. Repeat with `map.as_mut().take(1)` on a pinned
   map. Dropping the borrowed adapter leaves the original map resumable.
   Test resumption and dropping the original owner separately. A temporary
   pin handle alone does not own stack-pinned storage.
5. Run the shared cases inline and on Tokio and Smol local and worker tasks.
   Check placement, application clone counts, panic conversion for spawned
   work and a borrowed source feeding owned worker items. Check the composed
   log job with one `impl_send_handler!` declaration. Omit it in a negative
   case and confirm the missing bound is on the submitted pipe. Pair a rejected
   worker future with a transferable example. Check `Send` on the complete
   coordinator only when the source, application and consumer permit it.
   Pass a converted concrete stream through a generic `Stream + Send`
   function. A `Send` source alone cannot guarantee transfer after conversion.
6. Check responsiveness with 16,384 immediately ready inputs. Use the
   progress checks below without fixing an internal yield interval.

| Operation | Observable result |
| --- | --- |
| [Fold](../crates/tests/cgp-concurrency-tests/tests/facade/accumulate/yielding.rs) | Each poll processes fewer than 8,192 items, including the last. Each pending poll makes progress and wakes the caller. Resume to the expected sum or stop and check the borrowed tail. |
| [Filter](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/selection.rs) | Append a match after the skips. Pause with skips left, observe a wake, then resume to one match or drop and read the next untouched input. |
| [Ordered map](../crates/tests/cgp-concurrency-tests/tests/map_collections.rs) | At limits 1 and 16,384, interrupt the report after a wake and before exhaustion. The next borrowed item follows the last admission. |
| [Search](../crates/tests/cgp-concurrency-tests/tests/facade/sequential.rs) | With no match, interrupt the search after at least one read and before the final read. Resume the source at the first unread item. |

### Check stream storage {.verification}

Measure the size of the owned values separately from heap allocations.
Use 4,096 elements of four bytes each.

- The [pass-through doctest](../crates/tests/cgp-concurrency-tests/README.md#check-native-stream-conversion)
  checks that the entire output stream occupies less than 32,768 bytes,
  including the unsigned input array. Check zero extra heap allocations
  through the first read separately.
- The [array fold](../crates/main/cgp-handler-extra/tests/accumulate.rs)
  compares two pending folds with the same signed array, accumulator
  and step. The direct fold must occupy less than the stream fold’s size
  plus 8,192 bytes.

### Compare stream costs {.verification}

Use the [benchmark guide](../crates/tests/cgp-concurrency-tests/benches/README.md).
Compare an inline stream map with ordinary Rust `map` and `buffer_unordered`
using the same work, limit and consumer. Measure time to first result and
steady throughput separately. For spawned comparisons, match submission
and cleanup on the same runtime. Report the executor and workload. Compare
one map around the full log handler with two maps, including the extra task
submissions. Measure the overhead of periodic yields on an always-ready fold.

Pause delivery at a fixed limit and increase input length using a lazy
source and fixed-size payloads. Record peak admitted items, retained results,
allocations and peak live bytes. Keep the sink constant in size. Measure
growing report state separately. Distinguish scheduler allocations from
boxing a stream or future. Record observations and explain regressions
before setting any numerical performance target.

## Local checks and CI {.verification}

For composition changes, run the [composition regressions](../crates/tests/cgp-concurrency-tests/tests/facade/composition.rs)
to check how a batch, graph and local fork each report a failed item.
In the [validation cases](../crates/tests/cgp-concurrency-tests/tests/facade/composition/validation.rs),
the caller validates the input in both pipes. Only the parallel branches
and graph nodes use the selected executor. Test inline execution without
runtime features and local and worker tasks on both Tokio and Smol.
Rejection must skip graph registration, job handlers and runtime lookup.
Accepted inputs exercise both branches, a graph node failure and an invalid
graph limit.

```sh
cargo test --locked -p cgp-concurrency-tests --all-features --test facade composition::
cargo test --locked -p cgp-concurrency-tests --no-default-features --test facade composition::validation
```

The [parallel tests](../crates/tests/cgp-concurrency-tests/tests/parallel.rs) hold
each branch pending in turn. Both must finish before the map admits another
item, even when the first declared error is already known. A separate test
records which provider ran and checks error precedence under both explicit
and context selection. Facade doctests reject reversed joins with matching
signatures, a custom provider with the wrong output type and a fork spawner
configured for the wrong jobs.

```sh
cargo test --locked -p cgp-concurrency-tests --no-default-features --test parallel
cargo test --locked -p cgp-concurrency --no-default-features --doc -- parallel::ParallelHandlers ExecutesHandlers fork::Fork
```

For DAG changes, run the graph and Hypershell regressions without a runtime.
The facade doctests run the [graph examples](../README.md#run-the-examples) and
check rejected types and repeated moves. The [two-root example](../crates/main/cgp-concurrency/examples/graph_checks.rs)
checks that each branch starts when its own inputs are ready and approval waits for both.

```sh
cargo nextest run --locked -p cgp-concurrency-tests --no-default-features --test graphs
cargo test --locked -p cgp-concurrency --no-default-features --doc
```

The [parallel graph example](../crates/main/cgp-concurrency/examples/parallel_graph.rs)
and executor tests share an [overlap check](../crates/main/cgp-concurrency/examples/parallel_graph/overlap.rs).
Both handlers register asynchronously. A regression test polls both on one
thread before moving them to separate threads. An observer wakes the first,
waits for it to hold a worker inside its poll, then wakes the second. It checks
that both polls run on distinct threads away from the caller before releasing
either handler. Nextest also runs the example on Tokio and Smol.

The [node tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs)
check dependency limits and pause the coordinator after admission. The worker
must drop an unrequested output exactly once and report its thread ID from
`Drop` before the caller polls the join again. Both checks use the same
watchdog to report stalls. The events establish the order.

```sh
cargo test --locked -p cgp-concurrency-tests --all-features --test dispatch executor::parallel
cargo test --locked -p cgp-concurrency --features tokio,smol --example parallel_graph
cargo run --locked -p cgp-concurrency --features tokio,smol --example parallel_graph
```

The [executor wiring tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
run a pipe with parallel branches, a promoted join and a promoted map with the
same handler types on inline and worker applications. The tests also check task
failures and dropping a bounded map with queued input. The context tests
count application clones for a two-branch join and a map with one
slot. For a borrowed application, inline calls borrow and local and worker
calls clone once per run, even across refills. The same tests check
[maps that take ownership](#map-limits-and-delivery).

The [local task tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/local.rs)
use `Rc` on Tokio and Smol. After one poll admits the branches, the test waits
for them on the same thread without polling the owner. It checks cancellation,
abort on drop, task errors and shared outputs.

The [graph tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor.rs)
compare readiness, limits, requested order and validation with the same inline
pipe. All three providers invoke the configured runner. The
[example](../crates/main/cgp-concurrency/examples/graph_registration.rs) exercises
each binding, checks the complete worker future with `impl_send_handler!` and
runs as a facade doctest.

The same command exercises [worker graph cancellation](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/lifecycle.rs).
Gated nodes hold the outer and inner graphs open. Channel closure shows when each
graph releases an owned or shared payload while spare handles survive. The tests
also drop a group during an error drain and a pending join during cancellation.

```sh
cargo test --locked -p cgp-concurrency-tests --all-features --test dispatch executor
cargo run --locked -p cgp-concurrency --features tokio,smol --example graph_registration
```

The [Hypershell tests](../crates/tests/cgp-concurrency-tests/tests/graphs/hypershell.rs)
compare fan-out, repeated-command edges and shared terminal order with hand-written
Rust graphs in all five execution configurations. Gated roots exercise one and
two slots and a one-slot failure while the second gate is held. Each call reads
its configured limit once. The Tokio and Smol tests also submit a nested graph.
The example exercises the inline alias without a runtime. The parallel node tests
also hold two Hypershell readers inside their polls until an observer sees
distinct thread IDs. Both polls must be active together.

```sh
cargo test --locked -p cgp-concurrency-tests --all-features --test graphs hypershell
cargo run --locked -p cgp-concurrency --no-default-features --example hypershell
```

The [graph property tests](../crates/tests/cgp-concurrency-tests/tests/graphs/graph/properties.rs)
run in the `graphs` suite. One checks cycle rejection against reachability,
then releases handlers in generated orders on valid graphs. After each completion,
the runner must fill available slots with eligible nodes. The other moves a vector
through a chain of handlers and checks that every shared input retains its original
allocation and position in the result.

For a larger repeatable run, set the case count per property and the seed.

```sh
PROPTEST_CASES=10000 PROPTEST_RNG_SEED=42 cargo test --locked -p cgp-concurrency-tests --no-default-features --test graphs graph::properties
```

On failure, Proptest prints a smaller counterexample and saves the failing seed in
`properties.proptest-regressions` beside the test. Commit that file with the fix so
subsequent runs replay the failure. For a CI failure, copy the seed line from the
test output into the same file locally.

For `Map`, `FilterMap` and `Filter`, run these checks from the workspace root without runtime features.
The [nested map test](../crates/tests/cgp-concurrency-tests/tests/map_collections/admission.rs)
checks independent stage limits and counts lookups across refills. The [predicate pipe](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators.rs)
checks borrowed inputs, a custom code tag and item errors. Repeat it with both
adapters to run the whole pipe as one owned task with `InlineExecution` inside it.
The executor wiring tests above exercise a separate worker task per map item.

```sh
cargo nextest run --locked -p cgp-concurrency-tests --no-default-features --test dispatch --test facade --test map_collections --test parallel
cargo test --locked -p cgp-concurrency --no-default-features --lib batch::
cargo test --locked -p cgp-concurrency --no-default-features --doc
cargo run --locked -p cgp-concurrency --no-default-features --example map
cargo run --locked -p cgp-concurrency --no-default-features --example map_limits
cargo run --locked -p cgp-concurrency --no-default-features --example filter_map
cargo run --locked -p cgp-concurrency --no-default-features --example filter
```

The `Map` doctests also run [Zip](../crates/main/cgp-concurrency/examples/zip/main.rs)
and [FlatMap](../crates/main/cgp-concurrency/examples/flat_map/main.rs). Run their
focused tests to check length mismatches before either iterator advances and
to verify the output when successful and failed reads finish in reverse order.

```sh
cargo test --locked -p cgp-concurrency --no-default-features --example zip --example flat_map
```

The [Partition test](../crates/main/cgp-concurrency/examples/partition/tests.rs)
counts predicate calls and checks both groups when later decisions finish first. The
[ForEach tests](../crates/main/cgp-concurrency/examples/for_each/tests.rs) hold
sends pending with full inboxes and compare delivery under limits of one and
two. Both check failures by original input position.

```sh
cargo test --locked -p cgp-concurrency --no-default-features --example partition --example for_each
```

Run both filters and the owned predicate pipe on both runtimes. Inspect the
`Filter` compile-fail diagnostic to confirm the worker check rejects the `Rc`
held across the predicate's await.

```sh
cargo test --locked -p cgp-concurrency-tests --all-features --test dispatch -- filter input_combinators
cargo +1.89.0 test --locked -p cgp-concurrency --no-default-features --doc -- batch::filter::Filter --show-output
```

The [single-item handoff](../crates/main/cgp-concurrency/src/executor/tests.rs)
checks that a completed call can release its context while a full queue
holds up delivery. Dropping the send releases only the undelivered item.

```sh
cargo test --locked -p cgp-concurrency --no-default-features --lib executor::tests
```

For `Fork`, check empty admission and fresh tokens without a runtime. On both
adapters, the [admission tests](../crates/tests/cgp-concurrency-tests/tests/fork_handlers/admission.rs)
exercise partial refusal and interrupted rollback. The
[cancellation tests](../crates/tests/cgp-concurrency-tests/tests/fork_handlers/cancellation.rs)
hold one group pending while another drains after a shared request. The facade doctests
exercise the [application example](../crates/main/cgp-concurrency/examples/fork.rs) and the
[explicit executor example](../crates/main/cgp-concurrency/README.md#bind-a-spawner-directly).

```sh
cargo test --locked -p cgp-concurrency --no-default-features --lib fork::
cargo nextest run --locked -p cgp-concurrency-tests --all-features --test fork_handlers
cargo test --locked -p cgp-concurrency --all-features --doc
cargo run --locked -p cgp-concurrency --features smol --example fork
```

Nextest runs unit and integration tests in isolated processes. Its timeout bounds a stalled
concurrency test. To run the remaining workspace tests separately, use
`cargo nextest run --locked --workspace --all-features -E 'not binary(=acceptance)'`.
Run doctests with `cargo test --doc` and benchmarks locally with `cargo bench`. [Nextest configuration](../.config/nextest.toml)

Before review, run the workflow’s checks from the workspace root with its tool versions and
environment settings. Rustup selects the development compiler from the pinned toolchain.
Linux CI runs on PRs and pushes to `main`. [CI workflow](../.github/workflows/tests.yml) · [Rust toolchain](../rust-toolchain.toml)

For CGP changes, also check provider wiring locally with
`cargo cgp check --locked --workspace --all-features --all-targets`. [CGP knowledge base](https://github.com/contextgeneric/cgp-knowledge-base)

For dependency updates, check compatibility with the CGP target and minimum Rust version.
`cargo update --dry-run` shows updates within manifest requirements. Cargo-edit’s
`cargo upgrade --dry-run --incompatible allow` shows possible requirement changes.
Verify any cross-target support claim by checking the dependency chain on that target.

### Log, file and graph workflows {.verification .validation}

The [dispatch tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/workflows.rs)
run the [examples](../crates/tests/cgp-concurrency-tests/README.md#run-the-caller-workflows)
inline and repeat [file grouping](#case-grouping), [graph execution](#case-graph-execution)
and [graph reuse](#case-graph-reuse) on Tokio and Smol local and worker
executors. [Validation and branch selection](#case-routing) run on the caller.
The [file service](../crates/tests/cgp-concurrency-tests/examples/file_service.rs)
uses a [blocking pool](#case-blocking-work), so only the four runtime modes apply.

All 16 cases passed locally. To repeat them, run

```sh
cargo nextest run --locked -p cgp-concurrency-tests --all-features \
  --test dispatch --test blocking -E 'test(workflows::) | test(serves_health_during_a_file_read)'
```

### Cancelling a queued blocking call {.verification}

Hold the only native worker busy on Tokio and Smol. Cancel a second call,
release the worker and check that the closure never ran, the outcome is
`Cancelled` and the slot is free. An occupied slot alone cannot tell the
caller whether admission has finished.

The [runtime test](../crates/rtes/cgp-concurrency-runtime/src/offload.rs)
controls both orders. Cancel before `admit()` and check that it returns no
job. Then hold the closure returned by `admit()` and cancel. The drain stays
pending and the slot stays occupied until the worker checks cancellation.

### Tagged calls and group shutdown {.verification}

The [log command doctests](../crates/tests/cgp-concurrency-tests/README.md#dispatch-a-raw-log-command)
compile the valid `Ingest` call. With the same tag, a numeric input in place
of text and a numeric result in place of `Summary` each fail to compile.

The [admission cases](../crates/tests/cgp-concurrency-tests/tests/fork_handlers/admission.rs)
use an already signalled token on Tokio and Smol local and worker executors.
`fork_cancellable_with` starts one job that observes cancellation.
`try_fork_with` returns `SpawnError::Cancelled` with zero starts.

```sh
cargo test --locked -p cgp-concurrency-tests --all-features --doc
cargo nextest run --locked -p cgp-concurrency-tests --all-features --test fork_handlers -E 'test(admission::)'
```

### Graph panic cleanup {.verification}

With unwinding enabled, the [lifecycle tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/graph_runs/lifecycle.rs)
hold one sibling open and panic another step. The queued step never starts.
Inline, the caller catches the original panic and drops the interrupted run.
The guards confirm one release per input, active step and retained result.
On both runtimes' local and worker executors, the run stays pending until
the sibling exits and then returns the converted panic as a handler error.

### Mapped graph requests {.verification .validation}

The [dispatch cases](../crates/tests/cgp-concurrency-tests/tests/dispatch/mapped_graphs/configurations.rs)
run nine caller behaviors inline and on both runtimes’ local and worker
executors. Each test name identifies its configuration and behavior, for example
`mapped_graphs::configurations::spawned::tokio_worker::resume_after_source_closure`.
The request-limit case gives concurrent requests different node limits.

- [Request-specific steps](../crates/tests/cgp-concurrency-tests/tests/dispatch/mapped_graphs.rs)
  hold A open while B finishes. Only B registers and runs the signing step.
  B returns a signed scan and A returns its original scan.
- [Cancellation and intake](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership/mapped_graphs.rs)
  lend the map an open feed with a two-request cutoff. After cancellation,
  A and B each yield one outcome on exit. Dropping the adapter leaves C
  available on the original feed. Without the cutoff, polling after A exits
  admits C while B is still gated.

The inline
[build approval workflow](../crates/tests/cgp-concurrency-tests/tests/acceptance/graph_checks.rs)
reads B before A’s eventual error and exercises caller-owned shutdown. Closing the
feed and signalling the parent yields two cancellations and zero approvals.
A separate [worker overlap test](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs)
gates one node from each request on different worker threads before either finishes.
The [parallel node failure tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/graph_runs/parallel.rs)
check the original graph error after active parallel work finishes.

Run the matrix together with the inline workflow using

```sh
cargo nextest run --locked -p cgp-concurrency-tests --all-features -E 'test(mapped_graphs::configurations) | test(graph_checks::)'
```

For direct graph validation and lifecycle checks, run the shared executor cases
using `cargo nextest run --locked -p cgp-concurrency-tests --all-features --test dispatch -E 'test(graph_runs::)'`.

### Handler extension checks {.verification}

The [Keep doctest](../crates/main/cgp-handler-extra/README.md#keep-one-item)
selects one owned item using only CGP. The [worker tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
register `cgp_handler_extra::Keep` and submit items through the facade's
`Filter` on Tokio and Smol. This requires both crates to use the same type.

The [branch tests](../crates/main/cgp-handler-extra/tests/branch.rs) record
each call before its future is polled. They check both choices, predicate
errors and failures from either branch. Separate cancellation tests drop
the singleton stream while the predicate borrows the input and while the selected
branch owns it. The fixture requires a `Send` stream with a non-`Send` tag.
The [example](../crates/main/cgp-handler-extra/examples/branch.rs) adapts an
iterator once and checks one routing result per document.

The [validation test](../crates/main/cgp-handler-extra/tests/validate.rs) records
the calls in a tagged pipe on an open feed. Only acceptance starts processing.
Only rejection builds a source error. After a predicate error, the next request
succeeds, and closing the source ends the output. The
[article example](../crates/main/cgp-handler-extra/examples/validate.rs) retries
the original rejected article through a singleton stream and checks the missing-limit error.

The [accumulation tests](../crates/main/cgp-handler-extra/tests/accumulate.rs)
cover the seed, first item, order, pending steps and unread input after failure.
The [downstream tests](../crates/tests/cgp-concurrency-tests/tests/facade/accumulate.rs)
check borrowed names, release of owned inputs on drop, local `Rc` values and
whole worker jobs on Tokio and Smol.
The `stream_fold` example type-checks one report for vector and stream inputs.
Its tests run the demo and check the input cutoff, borrowed tail and save counts
on each failure path. [Report tests](../crates/tests/cgp-concurrency-tests/examples/stream_fold/tests.rs)
The [publishing pipe](../crates/tests/cgp-concurrency-tests/examples/publish_summary.rs)
must report two matches and one error. A draft contributes neither.

The [site tests](../crates/tests/cgp-concurrency-tests/examples/publish_site/tests.rs)
hold six article calls open across two sections and check that releasing
each gate wakes the pipeline. The first body load fails last. Its revision
ID must still appear before later pages. The tests compare the formatted
reports with the [documented preview](../crates/tests/cgp-concurrency-tests/examples/publish_site/README.md#expected-output)
and check that an all-draft section keeps its name.
An unread revision and a body that fails if polled detect searches past a
decision and attempts to render invalid input. Dropping a pending render
must close its body receiver.

The [delivery tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs)
drain the review queue while publication waits for space. Closing the full
destination returns the unsent document. Dropping the pending call releases
it. Both leave the queued document available.

The [search tests](../crates/main/cgp-handler-extra/tests/search.rs) inspect the
remaining iterator after a decision, an error or drop during a pending predicate.
The [downstream searches](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/search.rs)
reuse the publishing predicate with borrowed titles, local `Rc` values and
owned worker jobs on both runtimes.

```sh
cargo test --locked -p cgp-handler-extra
cargo test --locked -p cgp-concurrency-tests --all-features --test facade accumulate
cargo test --locked -p cgp-concurrency-tests --all-features --test dispatch -- input_combinators::search filters_overlap_on_distinct_worker_threads
cargo run --locked -p cgp-handler-extra --example search
cargo run --locked -p cgp-handler-extra --example branch
cargo run --locked -p cgp-handler-extra --example validate
cargo run --locked -p cgp-concurrency-tests --no-default-features --example publish_summary
cargo run --locked -p cgp-concurrency-tests --no-default-features --example stream_fold
cargo test --locked -p cgp-concurrency-tests --no-default-features --example stream_fold
cargo run --locked -p cgp-concurrency-tests --no-default-features --example publish_site
cargo test --locked -p cgp-concurrency-tests --no-default-features --example publish_site
cargo test --locked -p cgp-concurrency-tests --no-default-features --test dispatch input_combinators::publishing
bash scripts/check-facade-features.sh
cargo package --locked --workspace --exclude cgp-concurrency-tests
```

The feature script builds each library and its examples separately. It checks
that the handler extensions have no dependency on the facade or its
runtime crates, even through examples and tests. The facade re-exports
`Keep`, `AttachStream` and `CooperativeReads` from the extensions.
CI builds the publishable archives together so
Cargo verifies the facade against the packaged extensions. It also runs
workspace doctests and warning-free documentation checks.

## Tracing results to requirements

Start with [caller coverage](#caller-coverage) for a workflow. For an individual
check, search the [matrix](TRACEABILITY.md#requirements-traceability) for
its testing section ID or test file path. If the match is a link definition,
search for its label to find every requirement that uses it. For example,
`#map-limits-and-delivery` defines `[Map checks]` for both live maps and
connected stages. Follow each row to the design rule and the requirement.

```sh
rg -nF '#map-limits-and-delivery' docs/TRACEABILITY.md
rg -nF '[Map checks]' docs/TRACEABILITY.md
rg -nF 'req-bound-adjacent-stages-independently' docs/REQUIREMENTS.md docs/TRACEABILITY.md CHANGELOG.md
cargo nextest list --locked --workspace --all-features
cargo test --locked --workspace --all-features --doc -- --list
```

In the PR, link the requirement and the caller’s workflow. Record the command,
configuration, commit and observed outcome. Link the evidence from the
matrix and record a verdict for each applicable mode.
