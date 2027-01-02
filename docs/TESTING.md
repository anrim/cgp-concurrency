# Testing

[Local checks and CI](#local-checks-and-ci) · [Caller coverage](#caller-coverage) ·
[Streams](#stream-verification) · [Connections](#connection-checks) ·
[Routing](#typed-route-checks) · [Graphs](#graph-checks) ·
[Parallel streams](#parallel-stream-checks) · [Planned checks](#checks-for-planned-features)

## Definition of done

| Scope | Required evidence |
| --- | --- |
| Task | Demonstrate the promised outcome under the stated conditions in the same commit. |
| Feature | [Verify](#verification) each applicable FR and NFR, then [validate](#validation) the complete workflow, including failure and recovery. Record each verdict separately. |
| Release | All included features pass, work together in the release workflow and pass [CI checks](#local-checks-and-ci) on the candidate commit. |

Cover every supported mode. **All five** means inline, Tokio local, Smol
local, Tokio worker and Smol worker. Count where the handler runs. A Tokio
caller can run a handler inline. Spawned work has four modes. For type
checks, record build configurations.

Keep missing or failed checks open in the [matrix](TRACEABILITY.md#requirements-traceability).
Track proposals in the [roadmap](ROADMAP.md#roadmap) and shipped changes
in the [changelog](../CHANGELOG.md#changelog).
A link, partial workflow or one-off experiment alone is insufficient.
[Record results and exclusions](#tracing-results-to-requirements) on the PR.

## Verification {.verification}

Use the smallest check that exposes a regression. Name the triggering event
and expected result. For budgets, specify workload, executor, metric and
limit. For reviews, identify what was examined. To check test sensitivity,
introduce the suspected fault in a temporary checkout.

Control event order with futures, channels or barriers. To prove a wakeup,
observe `Pending`, release the gate and require a wake before polling again.
Timeouts only detect stalls.

| Test | Where and how |
| --- | --- |
| Unit | Use Rust `#[test]` in the owning module. Drive portable futures with `futures-lite` and keep executor-specific regressions in the adapter crate. |
| Facade integration | Exercise public wiring, types, and lifecycle behavior in the feature’s integration target in `cgp-concurrency-tests`. Use `async-channel` gates to control progress. |
| Release acceptance | Put caller-visible release scenarios in the downstream crate’s `tests/acceptance/` directory and register them in its `main.rs`. [Acceptance suite](../crates/tests/cgp-concurrency-tests/tests/acceptance) |
| Provider contract | Run shared assertions on the supported Tokio and Smol executors. Exercise a replacement provider when the requirement promises custom wiring. [Shared scenarios](../crates/tests/cgp-concurrency-tests/tests/task_ownership/scenarios.rs) |
| Property | Compare outcomes with an independent rule. Enumerate small case sets or generate inputs and shrink failures. |
| CGP contract | Use `check_components!` or `delegate_and_check_components!` for the actual context, tag, input and output. For a stream, constrain the attached item type too. |
| Doctest | Run the public example. Pair a `compile_fail` case with the supported call and check the intended diagnostic. |
| Benchmark | Use Criterion for elapsed time and throughput, `cpu-time` for process CPU, and `mod-alloc` for allocations. Compare revisions on the same workload and executor, measuring time and heap use separately. [Benchmark guide](../crates/tests/cgp-concurrency-tests/benches/README.md) |

## Validation {.validation}

Run the [caller’s scenario](REQUIREMENTS.md#intended-use) end to end.
Embed the runnable facade example with `include_str!` in rustdoc so CI tests
the same file. [Map doctest](../crates/main/cgp-concurrency/src/batch/map.rs) ·
[Example commands](../README.md#run-the-examples)

For example, the [Map caller](../crates/main/cgp-concurrency/examples/map.rs)
checks error positions in a borrowed log. The [admission test](../crates/tests/cgp-concurrency-tests/tests/map_collections/admission.rs)
checks slot reuse. The [facade test](../crates/tests/cgp-concurrency-tests/tests/facade/main.rs)
checks independent limits on concurrent calls.

Measure performance against the caller’s workload. Keep local evidence and
downstream feedback separate. For a CLI, check exit status and output with
[`assert_cmd`](https://docs.rs/assert_cmd/latest/assert_cmd/).

## Caller coverage {.verification .validation}

Each need links to its [matrix section](TRACEABILITY.md#requirements-traceability).
**Verification** covers individual promises. **Validation** covers the full
scenario. Planned rows describe expected results.

[Handlers and results](#handlers-and-results) ·
[Queues and routing](#queues-and-routing) ·
[Execution and ownership](#execution-and-ownership) ·
[Capacity and worker pools](#capacity-and-worker-pools) ·
[Dependency graphs](#dependency-graphs) ·
[Service coordination](#service-coordination) ·
[Diagnostics and performance](#diagnostics-and-performance) ·
[Other proposals](#other-proposals)

### Handlers and results

| Caller need | Verification | Validation |
| --- | --- | --- |
| [Pass one handler’s result to the next](TRACEABILITY.md#pipeline){#case-pipeline .verification .validation} | The join rustdoc feeds the result product to a reporting handler. Validation tests check that a rejected input skips subsequent dispatch. | The inline [report](../crates/main/cgp-concurrency/src/join.rs) preserves the server name when the port is invalid. |
| [Choose a handler or reject an item](TRACEABILITY.md#routing){#case-routing .verification .validation} | [Branch selection](../crates/main/cgp-handler-extra/tests/branch.rs) and [validation](../crates/main/cgp-handler-extra/tests/validate.rs) run on the caller. [Rejection before dispatch](../crates/tests/cgp-concurrency-tests/tests/facade/composition/validation.rs) is checked in all five. | [Log collector](../crates/tests/cgp-concurrency-tests/examples/log_collector.rs) rejects an oversized error before either destination sees it. The caller raises the limit and retries. Alerts receive the error once and storage receives only the routine entry. Both handlers run inline. |
| [Process records as they arrive on an open stream](TRACEABILITY.md#open-stream){#case-open-stream .verification .validation} | [Source forms](../crates/tests/cgp-concurrency-tests/tests/acceptance/stream_inputs.rs) cover reading a result before closure. [Setup](../crates/tests/cgp-concurrency-tests/tests/facade/handler_streams.rs) checks first-poll attachment. [Composition](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/composition.rs) passes one map’s output through `take(1)` into another. [HTTP placement](../crates/tests/cgp-concurrency-tests/examples/http_logs/tests/executors.rs) checks the source stays with the caller in all five. | [Log preview](../crates/main/cgp-handler-extra/examples/log_preview.rs) reads one warning and resumes for a later arrival. The publisher accepts revision histories in all three source forms inline. |
| [Run independent checks together](TRACEABILITY.md#parallel-checks){#case-parallel-checks .verification .validation} | Reversed completion and error precedence are gated [for inline joins](../crates/tests/cgp-concurrency-tests/tests/typed_join.rs) and [inline groups](../crates/tests/cgp-concurrency-tests/tests/parallel.rs). Spawned tests cover [local groups](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/local.rs) and [worker results and panics](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs). [Branch failure tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/branch_errors.rs) cover all four spawned configurations. [Direct, mapped and piped groups](#parallel-stream-checks) run in all five modes, including cancellation after a graph. | The [join](../crates/tests/cgp-concurrency-tests/tests/typed_join.rs) starts both checks, finishes the second first and returns both outcomes in the requested order. |
| [Read results as they become ready](TRACEABILITY.md#live-results){#case-live-results .verification .validation} | [Ready delivery](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/stream_map.rs) covers spawned maps. [Ownership](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership.rs) covers all five. [Live selection](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/selection.rs) gates a skip, a match and a predicate error on an open feed across all five. | The [HTTP log workflow](../crates/tests/cgp-concurrency-tests/examples/http_logs/workflow.rs) displays the later sample first, then reports the earlier read error in the [inline acceptance test](../crates/tests/cgp-concurrency-tests/tests/acceptance/http_logs.rs). |
| [Get a report in input order](TRACEABILITY.md#ordered-report){#case-ordered-report .verification .validation} | [Ordered collection](../crates/tests/cgp-concurrency-tests/tests/map_collections.rs) and [nested limits](../crates/tests/cgp-concurrency-tests/tests/map_collections/admission.rs) use inline gates. Spawned filter tests retain selected results and errors. The five-mode HTTP placement check uses one record and one slot. [Ordered batch tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/ordered_batches.rs) cover all four spawned configurations. | The [file report](../crates/main/cgp-concurrency/examples/flat_map/tests.rs) keeps the first file’s error in the first position even when it finishes last. |
| [Stop reading once the answer is known](TRACEABILITY.md#search){#case-search .verification .validation} | [Search cases](../crates/main/cgp-handler-extra/tests/search.rs) check the decisive item and unread tail. [Composed searches](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/search.rs) use borrowed data inline, local values on both runtimes and whole worker jobs on both. | A [second search](../crates/tests/cgp-concurrency-tests/tests/facade/sequential.rs) resumes at the next unread item on the open feed. |
| [Pair, expand or group items and trace failures](TRACEABILITY.md#grouping){#case-grouping .verification .validation} | The inline [zip](../crates/main/cgp-concurrency/examples/zip/tests.rs), [flat-map](../crates/main/cgp-concurrency/examples/flat_map/tests.rs), [partition](../crates/main/cgp-concurrency/examples/partition/tests.rs) and [notification](../crates/main/cgp-concurrency/examples/for_each/tests.rs) cases check these operations separately. | [File grouping](../crates/tests/cgp-concurrency-tests/examples/log_collector.rs) pairs names with contents and expands files into lines. The last file finishes first. After the caller drains a full warning queue, both groups keep input order and the failed middle file keeps index 1 in all five modes. |
| [Summarize a stream](TRACEABILITY.md#summary){#case-summary .verification .validation} | [Sequential steps and errors](../crates/main/cgp-handler-extra/tests/accumulate.rs) run on the caller. [Facade cases](../crates/tests/cgp-concurrency-tests/tests/facade/accumulate.rs) cover local values and whole worker jobs. The HTTP caller folds dispatched results in all five. | The [HTTP report](../crates/tests/cgp-concurrency-tests/tests/acceptance/http_logs.rs) checks the same counts and latency totals over the same six records. |

### Queues and routing

| Caller need | Verification | Validation |
| --- | --- | --- |
| [Recover an item when its receiver closes](TRACEABILITY.md#send-recovery){#case-send-recovery .verification .validation} | The [publishing tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs) close a full inbox or drop a pending send and check where each document ends up. | The receiver keeps the queued item. The sender recovers the waiting item and resumes at the unread tail. |
| [Finish or stop connected stages together](TRACEABILITY.md#connected-stages){#case-connected-stages .verification .validation} | [Executor selection](#connection-execution) and [map limits](#map-limits-and-delivery) cover all five modes. Check [inline reads](#inline-connection), [shutdown waits](#inline-shutdown) and [owned stages](#queue-capacity-and-reads) for backpressure and recovery. | Drain left and read a fresh right record [inline](#two-live-feeds) and [on both runtimes](#owned-stage-progress). Keep it after [consumer exit](#consumer-exit) or [producer failure](#failure-on-a-live-feed). [Cancellation](#connected-stages) preserves delivered records. |
| [Define a bounded stream pipeline once](TRACEABILITY.md#stream-queue){#case-stream-queue .verification .validation} | [One queue type](#queue-executors) runs in all five modes. The [pipe test](#queue-composition) checks attachment and delivery through adjacent stages. | The [log reader](#stream-queue) reports a bad line, reads a valid status on the open feed and then drains. |
| [Reuse a check without giving up the input](TRACEABILITY.md#borrowed-promotions){#case-borrowed-promotions .verification .validation} | [Nine conversions](#promotion-checks), [compatibility](#promotion-compatibility) and [zero allocations](#borrowed-execution-checks) on the caller. | The [gateway](#promotion-workflow) propagates an error, inspects it on another call and selects a producer default. |
| [Choose the first matching handler](TRACEABILITY.md#ordered-match){#case-ordered-match .verification .validation} | [Dispatch](#match-checks), [drop and reuse](#match-lifecycle) and [allocation](#borrowed-execution-checks) on the caller. Compile [Rust and HyperShell policies](#match-types) and check [transfer](#match-transfer). | Compare with native Rust `match`, then [reuse a boolean policy](#match-consumers) in two consumers. |
| [Route an open feed](TRACEABILITY.md#stream-routing){#case-stream-routing .verification .validation} | [Typed selection](#typed-route-checks), [variant dispatch](#variant-checks), [bounded handoff](#route-handoff), [selection recovery](#extend-the-file-workflow), [final closure](#named-closure) and [cancellation](#cancel-route-checks) run on the caller. [Indexed shutdown](#router-shutdown) runs inline. [Publishing](#routed-pipes) runs with all five upstream bindings. | Read two files before EOF, recover a rejected third file and resume at the fourth. Retry a rejected log entry explicitly. Route one revision by event name and stop on the last reader close. Drain both file readers after exhaustion. Cancel a blocked send, drain accepted files and restart at the next unread file. Send drafts to review and partition approved revisions by article. |
| [Keep keys together](TRACEABILITY.md#stream-partition){#case-stream-partition .verification .validation} | [Article feed](#partition-checks), [key assignment](#shared-assignment) and [shutdown](#router-shutdown) run on the caller. [Publishing](#routed-pipes) exercises all five upstream bindings. | Pause a partition with room on its peer, change the layout and drain colliding keys in order. Reject a stale ID on a smaller run. |

### Execution and ownership

| Caller need | Verification | Validation |
| --- | --- | --- |
| [Build with the runtimes the application uses](TRACEABILITY.md#runtime-choice){#case-runtime-choice .verification .validation} | The [consumer build checks](../scripts/check-facade-features.sh) inspect the dependency tree, build the runtime combinations and compile a consumer using a Cargo alias. [CI](../.github/workflows/tests.yml) checks the minimum Rust version. | The handler extensions build alone. Each service can select one runtime without depending on the other. |
| [Choose where work runs](TRACEABILITY.md#execution-placement){#case-execution-placement .verification .validation} | Borrowing and transfer rules have [type checks](../crates/main/cgp-concurrency/src/executor/mod.rs). Both [local executors](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/local.rs) retain owned local values. Both [worker pools](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs) run two branches simultaneously on distinct threads. | The [same report](../crates/tests/cgp-concurrency-tests/examples/http_logs/tests/executors.rs) keeps its borrowed input on the caller and reports one 40 ms request in all five modes. |
| [Change how an application runs the same pipeline](TRACEABILITY.md#execution-policy){#case-execution-policy .verification .validation} | [Admission](../crates/tests/cgp-concurrency-tests/tests/fork_handlers/admission.rs) covers refusals on all four spawned configurations. A [custom owner](../crates/tests/cgp-concurrency-tests/tests/task_ownership/native_control.rs) checks cooperative and forced shutdown. [Tagged calls](#tagged-calls-and-group-shutdown) check the input and result types at compile time. | The [same report](../crates/main/cgp-concurrency/examples/parallel.rs) returns two words with either execution choice. The counting version records one group. |
| [Run blocking work without tying up the executor](TRACEABILITY.md#blocking-work){#case-blocking-work .verification .validation} | [Configuration](../crates/tests/cgp-concurrency-tests/tests/blocking/configuration.rs) covers both runtimes’ local and worker adapters. [Admission tests](../crates/rtes/cgp-concurrency-runtime/src/offload.rs) cancel before admission and after taking a slot. [Pool lifecycle](../crates/tests/cgp-concurrency-tests/tests/blocking/lifecycle.rs) checks cancellation, slot release and task failure on both runtimes. | [File service](../crates/tests/cgp-concurrency-tests/examples/file_service.rs) completes a health request during a blocked read, then returns the fixture byte count and preserves `NotFound` on a missing file. Both runtimes pass with local and worker executors. |
| [Own a task and await its outcome](TRACEABILITY.md#owned-task){#case-owned-task .verification .validation} | [Owner scenarios](../crates/tests/cgp-concurrency-tests/tests/task_ownership/scenarios.rs) cover cancellation and interrupted drain on all four spawned configurations, with separate [executor-loss cases](../crates/tests/cgp-concurrency-tests/tests/task_ownership/executor_loss.rs). | The [custom Tokio owner](../crates/tests/cgp-concurrency-tests/tests/task_ownership/native_control.rs) interrupts its wait after signalling cancellation, resumes it and receives the result. The [Smol worker](../crates/main/cgp-concurrency/examples/spawn.rs) acknowledges shutdown. |
| [Account for every job in a group at shutdown](TRACEABILITY.md#job-group){#case-job-group .verification .validation} | [Fork](../crates/tests/cgp-concurrency-tests/tests/fork_handlers.rs), [partial admission](../crates/tests/cgp-concurrency-tests/tests/fork_handlers/admission.rs) and [shared cancellation](../crates/tests/cgp-concurrency-tests/tests/fork_handlers/cancellation.rs) exercise all four spawned configurations. [Pre-cancelled submissions](#tagged-calls-and-group-shutdown) start one job or refuse it, depending on the operation. | One signal [stops two groups](../crates/tests/cgp-concurrency-tests/tests/fork_handlers/cancellation.rs). One finishes while the other waits. The [pipeline example](../crates/main/cgp-concurrency/examples/fork_pipeline.rs) runs on all four spawned configurations. |

### Capacity and worker pools

| Caller need | Verification | Validation |
| --- | --- | --- |
| [Inspect admission capacity](TRACEABILITY.md#destination-capacity){#case-destination-capacity .verification .validation} | Planned [queue and output readings](#capacity-checks). | Locate a waiting send and account for each accepted item through drain or discard. |
| [Compare unfinished work](TRACEABILITY.md#destination-load){#case-destination-load .verification .validation} | Planned [load samples](#load-checks). | Distinguish idle and busy consumers with equal free space. |
| [Explain a stall](TRACEABILITY.md#stream-observation){#case-stream-observation .verification .validation} | Planned [stage accounting](#stream-observation) across bindings. | Release one result, see intake resume and distinguish a stage yield from a reader delivery. |
| [Share worker capacity](TRACEABILITY.md#worker-pool){#case-worker-pool .verification .validation} | Planned [pool ownership](#worker-pool-shutdown) and [close checks](#pool-close-races) on four spawned modes. | Compete for one slot, preserve affinity order and report idle worker loss after peer exit. |
| [Distribute a feed](TRACEABILITY.md#stream-balance){#case-stream-balance .verification .validation} | Planned [balancing checks](#balance-checks) on four spawned modes. | Correlate reversed outcomes, share turns with direct jobs and race two feeds for the last slot. |

### Dependency graphs

| Caller need | Verification | Validation |
| --- | --- | --- |
| [Attach one graph to one request or a feed](TRACEABILITY.md#graph-stage){#case-graph-stage .verification .validation} | [Single jobs](#graph-stage-checks), [owned joins](#graph-owned-checks) and [concurrent drain](#dag-admission-checks) run inline and on both runtimes’ local and worker executors. | The [inline publisher](../crates/main/cgp-graph/examples/revisions.rs) resumes an interrupted read, receives the draft error and checks the next revision before closing the feed. |
| [Connect handlers by explicit dependencies](TRACEABILITY.md#graph-topology){#case-graph-topology .verification .validation} | [Product checks](#graph-declaration-checks) and [handler checks](#graph-edge-checks) cover ordinary and indexed graphs with and without execution. | [Provider checks](#explicit-provider-checks) run pipes and parallel groups in all five modes. [Role checks](#graph-role-checks) swap handlers inline and run context bindings in all five modes. |
| [Reuse indexed nodes across graphs](TRACEABILITY.md#graph-generics){#case-graph-generics .verification .validation} | [Product lookup](#graph-index-checks), [index selection](#graph-indexed-edge-checks) and [open aliases](#graph-generic-checks) compile with and without execution. | A downstream consumer delegates two exported graphs and runs their pipe and parallel group inline. |
| [Supply inputs to graph handlers](TRACEABILITY.md#graph-signatures){#case-graph-signatures .verification .validation} | [Signature checks](#graph-package-checks) cover input types. [Owned joins](#graph-owned-checks) and [per-request limits](#dag-admission-checks) run in all five modes. | The [inline approval](../crates/main/cgp-graph/examples/publish.rs) takes the inspection report before the policy and returns receipts on both sides of a failed lookup. [Shared readers](#graph-type-checks) remain open. |
| [Reuse checks in nested branches](TRACEABILITY.md#graph-branches){#case-graph-branches .verification .validation} | [Budget and early result checks](#graph-branch-checks) are pending in all five modes. | Hold a license job after its verdict is ready. Log the verdict early and publish only after the whole request succeeds. |
| [Choose graph planning and execution independently](TRACEABILITY.md#graph-boundary){#case-graph-boundary .verification .validation} | [Facade isolation](#graph-retirement-checks) covers all runtime combinations. | A [downstream consumer](#graph-package-checks) checks the graph without an executor, then builds it with execution enabled for no runtime, Tokio, Smol and both. |

### Service coordination

| Caller need | Verification | Validation |
| --- | --- | --- |
| [Recover queued work](TRACEABILITY.md#durable-queue){#case-durable-queue .verification .validation} | Planned · [Restart the queue and consumer](#durable-queue-recovery) | Redeliver a batch after a crash. Count one write and one slot returned. |
| [Proxy independent requests](TRACEABILITY.md#proxy-requests){#case-proxy .verification .validation} | Unscheduled [application transport checks](#proxy-checks). | Deny before lookup, isolate a stalled service and stop intake while active calls drain. |
| [Retry a remote request](TRACEABILITY.md#remote-retry){#case-remote-retry .verification .validation} | Planned · [Lose a receipt or a reply](#test-remote-retry) | Retry within the guarantee and count one order. |
| [Share remote workers](TRACEABILITY.md#remote-workers){#case-remote-workers .verification .validation} | Planned · [Disconnect a worker](#test-remote-workers) | Recover the recorded result or report unknown completion without restarting the job. |
| [Move a partition](TRACEABILITY.md#partition-handoff){#case-partition-handoff .verification .validation} | Planned · [Change owners during an update](#test-partition-handoff) | Settle A1 before A2 while B progresses. Ignore late replies from the old owner. |

### Diagnostics and performance

| Caller need | Verification | Validation |
| --- | --- | --- |
| [Investigate a failure](TRACEABILITY.md#diagnostics){#case-diagnostics .verification .validation} | Planned [diagnoses](#diagnostic-checks), [cleanup](#trace-checks) and [export](#export-checks). | Trace one failed report and its cancelled peer under independent settings. |
| [Measure the cost of concurrency](TRACEABILITY.md#performance){#case-performance .verification .validation} | The [benchmark report](../crates/tests/cgp-concurrency-tests/benches/README.md) records workload, settings, expected outputs and measurements. The spawn and fork workloads also exercise runtime configurations. | The HTTP comparison records first delivery, throughput and peak heap for one and two stages in all five modes. Repeat graph timings for `DagHandlers`. Check downstream budgets on the caller’s workload. |

### Other proposals

| Caller need | Verification | Validation |
| --- | --- | --- |
| [Select named fields](TRACEABILITY.md#named-results){#case-named-results .verification .validation} | Planned · [Reorder two verdicts](#named-result-checks) | Select equally typed values by name. |
| [Convert inputs](TRACEABILITY.md#conversion){#case-conversion .verification .validation} | Planned · [Narrow a port number](#conversion) | Deliver 443 once and reject overflow before dispatch. |
| [Approve an image](TRACEABILITY.md#build-approval){#case-build-approval .verification .validation} | Planned · [Overlap two releases](#build-approval) | Publish B during A’s cleanup. Reject receipts for the wrong image. |
| [Choose a build profile](TRACEABILITY.md#build-requests){#case-build-requests .verification .validation} | Planned · [Submit three builds](#build-requests) | Return results in request order and isolate a failed build. |
| [Resume a workflow](TRACEABILITY.md#workflow-recovery){#case-workflow-recovery .verification .validation} | Planned · [Interrupt a retry](#workflow-recovery) | Resume from the saved step and keep each run’s history separate. |

## Running the workflow suites

The examples above cover repository workflows. Independent caller feedback
remains open. Run the downstream and handler suites from the workspace root.

```sh
cargo nextest run --locked -p cgp-concurrency-tests -p cgp-handler-extra --all-features
```

## Connection checks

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

## Selection and routing checks

### Borrowed handler adapters {.verification .validation}

#### Reuse a gateway check {#promotion-workflow .validation}

The [acceptance suite](../crates/tests/cgp-concurrency-tests/tests/acceptance/main.rs)
runs the [gateway example](../crates/main/cgp-handler-extra/examples/borrowed.rs)
to validate [borrowed promotions](TRACEABILITY.md#borrowed-promotions)
on one non-cloneable request.

1. For `/preview`, call `CheckDeployment::try_compute_ref` directly
   and await `PromoteAsync<CheckDeployment>`. Both select Green.
2. Clear the path. Get the original missing-path error and zero default calls.
3. On a fresh call use `TryPromote<CheckDeployment>` to inspect the error.
   Explicitly select the producer default once, get Blue, correct the
   request and verify Green again.

#### Verify the borrowed conversions {#promotion-checks .verification}

The [extension tests](../crates/main/cgp-handler-extra/tests/borrowed.rs)
check all [nine conversions](DESIGN.md#borrowed-promotions) with providers
implementing only the source trait. Compare each with a direct call.
Check one invocation, context, non-unit tag and input address where applicable.
Exercise true, false and error results. Reach `HandlerRef` from
`ComputerRef` in both promotion orders.

Drop an unpolled future and expect zero calls. Gate each async source,
poll twice and count one start. Wake it to completion, including
`Ok(false)`. Separately drop it pending. Observe one cleanup, reuse
the input immediately and verify no later completion.

##### Propagate or inspect results {#promotion-result-checks .verification}

Round-trip success and error through `TryPromote` in both directions,
sync and async. Assert exact types. For a computer returning `Err(e)`,
expect `Ok(Err(e))` through `Promote` and `Err(e)` through `TryPromote`.
The [compile-fail examples](../crates/main/cgp-handler-extra/src/borrowed.rs)
reject propagation from a plain value or mismatched error type. Inspect
the rustdoc output for `E0599` at `try_compute_ref` and `handle_ref` respectively.
Repeat the pending checks in both async directions.

##### Use an input-independent default {#promotion-producer-checks .verification}

Use `Promote<P>` on a standalone `Producer` over unrelated request and
document types. Change the context setting between calls. Expect one
fresh default per call under the original tag and both items intact.

##### Check caller compatibility {#promotion-compatibility .verification}

Build `cgp-handler-extra` independently on Rust 1.89 with no default
features. Compile both infallible paths without `HasErrorType`. Check
`delegate_components!`, `check_components!` and delegation by tag and
input type. Give one provider different answers for `TryComputerRef`,
`TryComputer` over a reference and direct `HandlerRef`. Verify each
explicit choice against existing `PromoteRef` chains.

The [downstream fixture](../crates/tests/cgp-concurrency-tests/tests/borrowed.rs)
uses full `cgp` v0.8.0 as a test-only dependency. Check the producer
through the wired default. Compare sync and async `#[cgp_computer]`
providers and their promotions with the original functions for both
plain and `Result` outputs. Then run one promoted check through the
facade's `Keep` and the extension crate's `BranchHandlers`. Check the
returned item and selected arm separately for true, false and error.

#### Check execution on the caller {#borrowed-execution-checks .verification}

The [allocation test](../crates/tests/cgp-concurrency-tests/tests/borrowed_allocations.rs)
runs alone because `mod-alloc` counts allocations across the process.
Measure direct calls, all nine promotions and an ordered match separately
after setup. The match skips one case, then selects the next arm or
propagates the default's error.
Each group of ready calls must finish in one poll with zero allocations
on success and failure. The request, success value and error borrow a
local `Rc` and cannot be cloned. Use a non-`Send` tag and run inline
without spawning or binding an executor.
Tokio and Smol modes apply to the
[pipeline](#routed-pipes).
The [wiring test](../crates/tests/cgp-concurrency-tests/tests/borrowed.rs)
checks `Send` on the [complete future](DESIGN.md#borrowing-errors-and-worker-boundaries)
with a transferable tag since `PromoteRef` can capture it.

```sh
cargo +1.89.0 build --locked -p cgp-handler-extra --no-default-features
cargo nextest run --locked -p cgp-handler-extra -p cgp-concurrency-tests \
  --test borrowed --test borrowed_allocations --test acceptance \
  -E 'binary(~borrowed) | test(~borrowed_gateway)'
cargo test --locked -p cgp-handler-extra --doc borrowed -- --show-output
```

#### Choose an ordered case {#match-checks .verification .validation}

The [gateway](../crates/main/cgp-handler-extra/examples/match_handlers.rs)
compares [ordered matching](TRACEABILITY.md#ordered-match) with a native
`match`. The [acceptance suite](../crates/tests/cgp-concurrency-tests/tests/acceptance/main.rs)
reuses the same request after guard and arm failures. The
[controlled providers](../crates/tests/cgp-concurrency-tests/tests/borrowed/match_handlers.rs)
record each invocation **before returning the future**. Count polls
separately. Check the original context, non-unit tag and input address.
Distinguish rollback from default even when both return Blue.

| Condition | Calls in order | Outcome |
| --- | --- | --- |
| Both guards match | Rollback → rollback arm | Blue |
| Only preview matches | Rollback → preview → preview arm | Green |
| Neither matches | Rollback → preview → default | Blue |
| `Product![Wildcard<DefaultBlue>]` | Default | Blue |
| Rollback guard fails | Rollback | Original guard error |
| Rollback arm fails | Rollback → rollback arm | Original arm error |
| Rollback is false and preview guard fails | Rollback → preview | Original preview guard error |
| Preview arm fails | Rollback → preview → preview arm | Original arm error |
| Default fails | Rollback → preview → default | Original default error |

##### Suspend, drop and repeat a match {#match-lifecycle .verification}

Drop before polling with guarded arms and with a wildcard alone.
Expect zero provider calls, including the default. Hold the first guard
pending across repeated polls. Count one guard invocation, multiple
polls and zero other calls. Wake it with false, true or an error in
separate runs. Only false advances to the next guard. Suspend the selected
arm and the default separately. Repoll with a fresh waker, then release
the provider and check that it returns its result or error without
restarting dispatch. Check at most one active provider per match throughout.

Drop during a guard, selected arm and default separately. Verify one
cleanup, immediate reuse of the request and no calls after a wake. Interleave
two calls on different inputs, then retry after drop. Each starts at
the first case and follows its own decisions.

##### Check the public matching API {#match-types .verification}

Compile the [direct policy](DESIGN.md#ordered-match) downstream.
In the gateway, use `delegate_and_check_components!` to check
`HandlerRefComponent` for `(Deploy, Request)` and call it through `CanHandleRef`.
The [eligibility example](../crates/tests/cgp-concurrency-tests/examples/eligible.rs)
combines promoted `ComputerRef`, `TryComputerRef` and
`AsyncComputerRef` guards with a direct `HandlerRef`, a promoted arm
and a producer default. Adapt a `Handler` over `&Request` with
`PromoteRef`. Use a boolean match as another match's guard.

In the [downstream match tests](../crates/tests/cgp-concurrency-tests/tests/borrowed/match_handlers.rs),
require exact type equality between HyperShell and the native CGP
product for both the rollout and a wildcard alone. In the
[named destination check](../crates/tests/cgp-concurrency-tests/tests/acceptance/publish_revisions.rs),
define both `SendTo` aliases outside `hypershell!` and require the exact
policy type from the [publisher](../crates/main/cgp-concurrency/examples/publish_revisions.rs).
Run it directly and through `Route`. Approved revisions reach publishing
and drafts reach review.

In the generated `cgp_handler_extra` docs, search for `MatchWithPredicates`
and `predicate`. Both aliases should lead to the `MatchHandlers` struct.

The [rustdoc tests](../crates/main/cgp-handler-extra/src/match_handlers.rs)
require `HandlerRef` for each invalid policy separately. Expect `E0277`
for an empty product, a case without a wildcard, a case after a wildcard
and two wildcards. Expect `E0271` for a numeric guard, an arm that disagrees
with the wildcard and an arm that disagrees with a later matching pair.
Stable rustdoc accepts any compilation error in a `compile_fail` example.
The [Documentation job](../.github/workflows/tests.yml) also runs
all `cgp-handler-extra` doctests on the pinned nightly to check the
annotated error codes for matching and borrowed promotions.

##### Reuse one boolean policy {#match-consumers .verification .validation}

In the [downstream example](../crates/tests/cgp-concurrency-tests/examples/eligible.rs),
use the same boolean `MatchHandlers` alias
`Eligible` directly and in both consumers below. Run inline with fresh
non-cloneable items under the same tag. Check the direct call, both
consumers and the nested policy against the expected guard and arm
sequence for each status. Track ownership by item ID and drop count.

| Decision | Facade `Keep<Eligible>` | `BranchHandlers<Eligible, Publish, Review>` |
| --- | --- | --- |
| True | Return the original in `Ok(Some(item))`. | Only Publish receives the original. |
| False | Drop the item once and return `Ok(None)`. | Only Review receives the original. |
| Policy error | Drop the item once and return the same error. | Drop the item once, start neither branch and return the same error. |

##### Check transfer of the complete match {#match-transfer .verification}

The [transfer tests](../crates/tests/cgp-concurrency-tests/tests/borrowed/match_handlers.rs)
use a shareable context and item, a non-`Send` tag containing `Rc` and
direct `HandlerRef` providers that discard the tag before returning
`Send` futures. Pass the complete `MatchHandlers::handle_ref` future
to a helper requiring `Send`. Include a suspending guard, arm and default.
No executor is needed for this compile check.

As a control, retain the tag across an await in one provider. The call
must still run inline and fail the `Send` check. Upstream `PromoteRef`
can retain the tag too. Keep this bound local to the check. Inspect
the diagnostic for the retained `Rc` tag because it has no error code.

```sh
cargo nextest run --locked -p cgp-concurrency-tests \
  --test borrowed --test borrowed_allocations --test acceptance \
  -E 'test(~match_handlers) | test(~publish_revisions) | binary(=borrowed_allocations)'
cargo test --locked -p cgp-handler-extra --doc MatchHandlers -- --show-output
cargo +nightly-2026-10-17 test --locked -p cgp-handler-extra --doc -- --show-output
```

### Typed routing on a live feed {#typed-route-checks .verification .validation}

The [file example](../crates/main/cgp-concurrency/examples/route_files.rs)
validates [stream routing](TRACEABILITY.md#stream-routing) on the caller.
The facade doctest and [downstream acceptance test](../crates/tests/cgp-concurrency-tests/tests/acceptance/main.rs)
lend a pinned feed to the owner under a non-unit tag with one slot per
output. Compare a direct borrowed check with routing the same file.
Take the text receiver first and try taking it again. Send the plain text
file after reading the Markdown file. Once both arrive, buffer an unsupported
file and `next.md`. Recover the third file and its error after exactly three
decisions. Both readers reach EOF. Let the owner leave scope and lend the
same stream to a fresh run. Read `next.md` before closing the feed.
Expect four decisions in total and exhaustion on the second run.

The [focused tests](../crates/tests/cgp-concurrency-tests/tests/routing.rs)
exercise the facade without an executor binding.

- Check native `ComputerRef` and `TryComputerRef`, their promotions and
  `Computer` and `TryComputer` over `&Request` against expected variants
  and errors. Application equality groups Blue, Green and Maintenance.
  Compare discriminants and take the middle receiver first. Verify the
  original path at each output. The file example needs no equality implementation.
- Route to a single destination, then reject an empty path. Recover the
  rejected request with its error and drain only the accepted request.
- Gate the first of two overlapping guards. Record reads, selector calls
  before polling and guard evaluations by path. Both readers stay pending
  until releasing the gate wakes the owner. Preview takes the first
  matching arm. An ordinary request takes the default.
- Read capacity once at setup, including an unpolled run. Change it before
  polling. Fill two queues in the same run and check each holds the original
  limit of one or two items. The owner holds the next item. Dropping before
  polling makes no reads and closes every output.
  [Resume after backpressure](#route-handoff) on a standalone route.
  Vary the [map, queue and route limits](#route-baseline) independently.

The [routing doctests](../crates/main/cgp-concurrency/src/stream/route.rs)
accept unit variants and the downstream tests also use explicit `Nil`.
The pinned nightly checks the error codes for missing `route_capacity`,
a predicate returning `bool`, an empty enum, a non-`Nil` payload, an
incomplete guarded match, the wrong enum, the wrong code tag and an
incompatible input.

The [reader test](../crates/tests/cgp-concurrency-tests/tests/routing.rs)
forwards both variants of a `Result`. Read the error with `try_next`,
then collect one item through a borrowed `take`. Repeat with an owning
`take`. Its drop closes the reader. Expect the blocked item back from
the owner and the next item still in the source.

The [extended file workflow](#extend-the-file-workflow) checks guard and
arm failures, panic cleanup and explicit retry.

```sh
cargo nextest run --locked -p cgp-concurrency-tests --no-default-features \
  --test routing --test acceptance -E 'binary(=routing) | test(~route_files) | test(~route_events)'
cargo +nightly-2026-10-17 test --locked -p cgp-concurrency --no-default-features --doc -- stream::route:: stream::partition::
```

#### Route by a borrowed variant {#variant-checks .verification .validation}

The [release events example](../crates/main/cgp-concurrency/examples/route_events.rs)
runs as a [facade doctest](../crates/main/cgp-concurrency/src/stream/route.rs)
and [downstream acceptance test](../crates/tests/cgp-concurrency-tests/tests/acceptance/main.rs).
Under one `Release` tag, pass a single non-cloneable revision through
Build, Test and Publish. Compare [borrowed dispatch](DESIGN.md#typed-route)
with native `match`. Count one arm call for the direct check and one for
routing each event. Use the revision from each reader to create the next
event while the feed stays open. Close each reader after its event.
Check that publication returns the original string buffer and all three
readers reach EOF without extra items. Collect `OutputsClosed` and then
`None` with the input sender still live.
The pinned nightly checks that omitting the Publish arm rejects the route
with `E0277` even for a Build-only feed.

The [async tests](../crates/tests/cgp-concurrency-tests/tests/routing/variants.rs)
declare the output variants in a different order and gate each arm once
for success and once for failure. Check that only the expected arm starts
and every reader stays pending. Releasing the gate must wake the owner.
On success only the selected reader gets the event, exactly once. On error
the caller gets the event and the arm's error, every reader reaches EOF
without an item and the next input stays unread. Check the original variant,
revision contents and buffer address in both cases. Both workflows run
inline with no executor binding.
[Stream routing](TRACEABILITY.md#stream-routing)

#### Wait for space and drain named outputs {#route-handoff .verification .validation}

In the second [file example](../crates/main/cgp-concurrency/examples/route_files.rs)
scenario, close the feed while three Markdown files share one slot. Read the
first text file and free space for the pending sends. Collect `Exhausted`
once, then `None`, before reading the last file from each queue. The
[downstream scenario](../crates/tests/cgp-concurrency-tests/tests/acceptance/main.rs)
must finish without any external wake.

The [handoff tests](../crates/tests/cgp-concurrency-tests/tests/routing/handoff.rs)
run inline with both `MatchHandlers` and borrowed variant dispatch. Track
input reads, selector calls, deliveries and releases by ID. Count a call
as soon as the router requests a future, even if it never polls that future.
With capacity one, queue P at the peer and A at the selected output.
Block B and leave C unread. Require a wake when reading A or closing the
selected output.

- Drain P and reverse the policy. Take the previously untaken receiver.
  After reading A, verify B is already readable there when the source
  yields C. Only C follows the changed policy to the peer.
- Close the feed with C and Q buffered. Draining P leaves B blocked.
  Reading A admits B and leaves C waiting. Read B, collect exhaustion,
  then drain Q and C. Expect ABC and PQ in order and EOF on both readers.
- Reverse the policy and close the selected output. Recover B once with
  its original destination, drain A and P, and restart on the lent source at C.
  The caller controls when B is released. Repeat with each output as
  the original destination.
- Interleave two runs of the same type with opposite policies and capacities
  one and two. Queue distinct items at the same named output in both runs.
  Fill the two-slot peer before taking its receiver. Free one slot at a time.
  Completing one run leaves the other blocked until its own reader frees
  space. Check each run's IDs separately.

[Stream routing](TRACEABILITY.md#stream-routing) · [Cancellation checks](#cancel-route-checks)

#### Resume a feed after a failed selection {#extend-the-file-workflow .verification .validation}

The [recovery tests](../crates/tests/cgp-concurrency-tests/tests/routing/recovery.rs)
repeat the [live file workflow](#typed-route-checks) with `MatchHandlers`
on the caller. Lend a pinned input with four ready files. Track reads,
policy calls, guard checks and selected arms by path. Use a separate queue
for release notifications and check it still works after each exit.

- Both guards match `intro.md`. Only the first runs. Both reject `notes.txt`
  and the default sends it to Text. Leave both deliveries queued.
- Suspend the guard for `review.md`. Check three reads and decisions.
  Wake it with an error. Repeat with a successful guard and a failing arm.
  Collect the original file and the precise error once, then `None`.
  Drain both accepted files to EOF while the feed stays open. Only the
  caller releases the rejected file.
- In unwind builds, panic in the selected arm for the third file. Catch
  the panic outside the owner's scope. Check the panic payload and one
  release of the held file, then drain both accepted files to EOF.
  Panic-abort builds cannot exercise unwinding.

After each exit, lend the same feed to the same route type with fresh
receivers. Read `next.md` once before closing the feed. Expect four reads
and decisions across both runs, then exhaustion and EOF.

The [explicit retry test](../crates/tests/cgp-concurrency-tests/tests/routing/retry.rs)
repeats [log validation](#case-routing) with `Validate` on a borrowed entry.
Only the routine entry reaches destination selection and storage. Recover
the oversized entry with its size, raise the limit and resubmit it.
Check that alerts receive the original string allocation once.

[Stream routing](TRACEABILITY.md#stream-routing) · [Cancellation checks](#cancel-route-checks)

#### Stop intake when the last output closes {#named-closure .verification .validation}

The [release events example](#variant-checks) finishes on reader closure
without another input. The [downstream tests](../crates/tests/cgp-concurrency-tests/tests/routing/closure.rs)
exercise the public route inline. Use three receivers in six orders, close
or drop each and poll between closures or just after the last. Register
a fresh waker on each poll. Across all [96 cases](../crates/tests/cgp-concurrency-tests/tests/support/route_closure.rs)
require a wake of the latest waiter and no further input poll. One wake may cover several
closures before the next poll. Drop all outputs before polling with a ready item,
then recover it by starting a fresh route on the same input.

- [Input polls](../crates/tests/cgp-concurrency-tests/tests/routing/intake.rs)
  compare an open and a closed inline queue pipe. Both prepare once.
  Only the open run attaches, reads, starts upstream work and selects.
  Close inside a source poll. A pending poll must wake the owner without
  another read. EOF yields `Exhausted`. For an item, count one selector
  invocation before polling its future and recover the item with its
  error or destination. [Compare filter scans](#intake-boundary).
- [Suspended dispatch](../crates/tests/cgp-concurrency-tests/tests/routing/variants.rs)
  interrupts a wait and drops all receivers during approval. A fresh wait
  stays pending until the arm resolves. Check the original buffer and
  precise error or destination. Collect the outcome once. Restart on the
  same input and check that only the next event's buffer reaches its lane.
- [Bounded sends](../crates/tests/cgp-concurrency-tests/tests/routing/handoff.rs)
  retain the peer when a slot is abandoned and resume a lent source after
  refusal. Drop the taken reader or its untaken slot with A queued and B
  blocked. A is released before repolling. Pass the returned B through
  an independent retry queue.
  Close retained readers with C ready before repolling. Drain A and P
  after `OutputsClosed`. After each stop, restart on the same live feed,
  route C once and drain both readers to EOF. Count reads, decisions and
  releases per ID. [Receiver disposal](#route-disposal)

[Stream routing](TRACEABILITY.md#stream-routing) · [Cancellation checks](#cancel-route-checks)

#### Cancel a route and collect its outcome once {#cancel-route-checks .verification .validation}

The [file example](../crates/main/cgp-concurrency/examples/route_files.rs)
queues `notes.txt` and `a.md` before `b.md` blocks. Interrupt the wait,
call `request_cancel` and drain both readers to EOF. Collect `Cancelled`
once, then `None`. A fresh route on the same input delivers only `c.md`.
The [acceptance test](../crates/tests/cgp-concurrency-tests/tests/acceptance/main.rs)
requires the entire workflow to finish without an external wake.

The [downstream tests](../crates/tests/cgp-concurrency-tests/tests/routing.rs)
run inline. Separately cancel and drop the owner in each pending state.
Observe releases and drain retained readers **before** another wait.
Repeat the cancellation request before and after collection. Require
exactly one outcome. Restart on the same borrowed input.

- [Before attachment](../crates/tests/cgp-concurrency-tests/tests/routing/intake.rs),
  prepare a queue pipe once. Require zero attachments, reads and starts
  until a fresh run takes the first item.
- [On a live feed](../crates/tests/cgp-concurrency-tests/tests/routing/recovery.rs),
  stop before polling, while idle and during a suspended Markdown guard.
  Repeat with both readers closed during the guard. Observe one release of
  the held file, no arm call for it and no further intake. Count decisions
  by path and releases on an independent queue.
  Interrupt a wait while the guard is pending. Signal a guard error and
  require it to wake the replacement wait. Cancel before the next poll.
  The error stays unread, the file is released and the owner reports
  `Cancelled` once. If the owner polls first, [selection fails](#extend-the-file-workflow).
- [With a full output](../crates/tests/cgp-concurrency-tests/tests/routing/handoff.rs),
  check both ordered predicates and variant dispatch. If the reader closes
  just before or after cancellation, the owner releases B once. Resuming
  the wait after close instead returns B and its original destination.
  Also collect `Cancelled` with both full readers still untaken, then take
  each reader and drain it to EOF.
- **Between wake and acceptance**, read A to wake the blocked sender.
  Cancel or drop before polling again and require B to be released.
  Repeat after resuming the send. Only the reader can yield B then.
  Check the peer, per-item releases and restart at C in both orders.
- [Inside the owner](../crates/main/cgp-concurrency/src/stream/route.rs),
  poll the driver through refusal and pause before collection. Cancel,
  then collect the original B once or drop the owner and check the
  uncollected allocation is released. Check that A drains and C stays
  unread. The public wait combines recording and collection in one poll.

[Stream routing](TRACEABILITY.md#stream-routing) · [Indexed shutdown](#router-shutdown)

#### Check terminal stages and independent limits {#route-baseline .verification}

A standalone route and a `PipeHandlers` chain use the same `StartRoute`
call. The [intake tests](../crates/tests/cgp-concurrency-tests/tests/routing/intake.rs)
count one setup, one attachment and no upstream work before the first
poll. Close every reader, cancel or drop the unpolled owner and require
zero attachments. With 4,096 ready inputs and space for all of them,
check that the route yields and wakes its caller before exhaustion.
Drain all IDs in order.

The [limit test](../crates/tests/cgp-concurrency-tests/tests/routing/limits.rs)
sets the producer map, intermediate queue and route to (3, 2, 1),
(2, 3, 1), (2, 3, 2) and (2, 1, 2) with one downstream consumer. The last
two changes isolate the route and queue capacities. Require one lookup
per setting. Hold the producer calls and count raw reads and starts
up to the map limit. Release them and hold the consumer. Count one item
in the consumer, one blocked send and exactly the configured queue depth.
Release the consumer. The router selects one more item than its capacity.
Taking one item wakes the owner and permits one more selection.
Account for all 16 input IDs after draining.

The [handoff tests](../crates/tests/cgp-concurrency-tests/tests/routing/handoff.rs)
change the policy during a blocked send and interleave two runs with
opposite settings and one or two slots. Cancel the first while the second
is blocked. Only freeing a slot on the second wakes its send. Repeat with
both runs draining normally.

[Stream routing](TRACEABILITY.md#stream-routing) · [Publishing](#routed-pipes)

#### Partition an article feed {#partition-checks .verification .validation}

The [article example](../crates/main/cgp-concurrency/examples/partition_articles.rs)
and [acceptance test](../crates/tests/cgp-concurrency-tests/tests/acceptance/main.rs)
exercise [stream partitioning](TRACEABILITY.md#stream-partition) inline. With
two one-slot partitions and seed 11, expect alpha and beta at index 0
and gamma at index 1. Read gamma before EOF. Leave beta waiting behind
alpha with space on the peer. Expect three decisions until alpha drains.
Change the count and seed mid-run and close the feed. Check the full order
alpha 1, beta 1, alpha 2 and gamma 1, gamma 2. A fresh one-slot run
rejects the old ID for index 1 and delivers gamma 3 at index 0.

The [facade tests](../crates/tests/cgp-concurrency-tests/tests/routing/partition.rs)
also send alpha to a different valid index with a custom mapper.
Reject both the first invalid index (beta) and `usize::MAX` (gamma).
Recover the original buffer with the exact attempted index and the
configured count. A failed key extraction carries
the application error instead. In both cases restart at the next
unread revision. [Shutdown checks](#router-shutdown) · [Pipeline checks](#routed-pipes)

##### Read one layout at setup {#layout-setup .verification}

A Rust 1.89 probe with CGP v0.8.0 alternated settings on each read.
For count and seed pairs (2, 11) and (3, 22), separate getters
produced (2, 22) and (3, 11). One `ChainGetters` lookup of the
nested layout preserved the pair. Partition and pool fixtures
using identical snapshots agreed on 48 sample indices.

The [stage getters](../crates/tests/cgp-concurrency-tests/tests/routing/partition.rs)
count one layout read and one separate capacity read per run. Both
count and capacity use `NonZeroUsize`, which excludes zero. Change the
settings with one send pending and before the next run's first poll.
The original run still blocks at capacity one and maps the next article
to index 0. The second takes two at index 1 with no further getter calls.
A direct `UseField` lookup works with a borrowed group and input.
The probe's nested `ChainGetters` required a `'static` key, so keep that
bound off the stage. Repeat the snapshot check for mapped workers in v0.16.

##### Check typed IDs independently of their markers {#group-id-checks .verification}

Use a group containing `Rc` with no derives. Require `Copy + Eq + Send + Sync`
on the [ID](DESIGN.md#typed-partitions). In the probe, deriving copy
and equality added group bounds. `PhantomData<Group>` prevented transfer.
Index-only implementations and `PhantomData<fn() -> Group>` passed.
The [partition tests](../crates/tests/cgp-concurrency-tests/tests/routing/partition.rs)
require those traits on `PartitionId`. Enumerate 0 and 1, take both in
reverse order while iterating and reject repeat takes. After shrinking
to one partition, reject the old ID for 1 and reuse the old ID for 0
exactly once. The
[lookup doctest](../crates/main/cgp-concurrency/src/stream/partition.rs)
rejects a foreign group's ID. The [nightly routing check](#typed-route-checks)
requires the type mismatch diagnostic `E0308`. It also rejects a missing
`layout` at setup and a `ByKey` mapper that returns a string instead of
a `usize` index.
In v0.16 repeat for `WorkerId`. Reject interchanging the two types
even with the same group marker.

##### Share one key assignment {#shared-assignment .verification}

A Rust 1.89 probe used CGP v0.8.0 and a deterministic fixture hash
with the [`ByKey` contract](DESIGN.md#typed-partitions).
Across 24 assignments, a promoted `Computer` and a suspended `Handler`
passed the original string slice to the mapper. The partition and
affinity models agreed for a fixed layout. Changing the seed affected
only the new layout. Peak heap usage stayed flat during assignment.
An owned key via `PromoteRef`, extraction failure, invalid index and
an out-of-range ID from a larger run also behaved as expected.

Rust rejected a foreign partition ID, affinity on a submitter without
an assignment and a borrowed output forced through `HandlerRef`.
An independent integer calculation and a Rust 1.89 CGP `Computer`
agreed on eight [seeded assignments](DESIGN.md#typed-partitions)
for both `&str` and `&[u8]`. The public `StableHash` test runs both forms
of each [fixed case](../crates/tests/cgp-concurrency-tests/tests/support/assignment.rs),
including a ninth case that changes only the seed's highest bit.
Keep the two forms of å distinct at the byte level.

| Rust string | Count | Seed | Index |
| --- | ---: | ---: | ---: |
| `""` | 7 | 0 | 5 |
| `"article"` | 7 | 0 | 3 |
| `"article"` | 7 | 11 | 0 |
| `"article"` | 7 | `0x8000_0000_0000_000b` | 4 |
| `"å"` | 7 | 11 | 6 |
| `"a\u{30a}"` | 7 | 11 | 3 |
| `"article"` | 1 | 22 | 0 |
| `"article"` | 3 | 11 | 2 |
| `"article"` | 3 | 22 | 1 |

The [isolated allocation test](../crates/tests/cgp-concurrency-tests/tests/partition_allocations.rs)
uses `mod-alloc` in a single-test binary. Measure the public `ByKey` call
including future creation and all polls, outside channel setup. A promoted
computer and a handler that yields once must each allocate zero times.
Compare the original nonempty string's address and contents with the
mapper input and the delivered revision. Count one extraction per delivery.
In v0.16 replay those fixtures through direct and feed affinity.
Require the same index on both paths. Change health and space
between retries and require one extraction, one mapping and zero
rotating turns. On either assignment error recover the job before
any worker starts it.

##### Transfer the key without sharing the job {#assignment-transfer .verification}

Rust 1.89 and CGP v0.8.0 ran a model `ByKey` and `Affinity` through
real `Map` handlers on Tokio and Smol local and worker bindings. Each
revision had a `String` and a `Cell<u8>`. The tag was non-`Send`.
Returning a ready key or suspending with just `&str` gave the same
index as direct assignment and preserved the string's storage.

Four worker builds failed as expected. The extractor, `ByKey` or
`Affinity` captured the whole revision by reference in three cases.
The fourth retained the tag for the mapper. The [direct check](../crates/tests/cgp-concurrency-tests/tests/partition_allocations.rs)
requires the suspended `ByKey` future to be `Send` with a `Cell` in
the item and an `Rc` tag. Construct the mapper tag after awaiting the
key. Repeat the complete call with the v0.16 submitter at the
[worker boundary](#nested-submission).

#### Router shutdown {.verification .validation}

The [indexed tests](../crates/tests/cgp-concurrency-tests/tests/routing/partition.rs)
apply the [named handoff](#route-handoff), [closure](#named-closure)
and [cancellation rules](#cancel-route-checks) on the caller. Queue P
on the peer, fill the other partition with A and hold B while C stays
unread. Count reads and assignments by ID. Count releases on a separate
queue. After early exit, drain the peer to EOF and restart at C.

| Action | Expected result |
| --- | --- |
| Close the full reader | Return B once with index 0. Drain A after closure. |
| Drop the reader or its untaken slot | Release A before polling the sender. Return B and keep P. |
| Cancel or drop before polling, during extraction or while B waits | Close the senders and release only the held item immediately. Repeat during extraction with both readers closed. |
| Take the full reader and free A's slot | Wake the waiting send. After acceptance, cancellation and owner drop both leave B with its reader. |
| Close the feed with ready input buffered | The [article workflow](#partition-checks) drains all assigned items in arrival order. |

Both stages use the same [owner](#cancel-route-checks) for recorded
refusals, cancellation and one-time collection.

##### Dispose of one routed output {#route-disposal .verification}

In a Rust 1.89 probe, dropping the last `async-channel` 2.5.0 receiver
resolved `Sender::closed()` but left A queued while the sender lived.
Closing first and calling `try_recv` until empty released A immediately.
The pending send returned the original B and a peer stayed usable.
Closing and reading A instead counted no discard. Separate runtime
`discard` calls released both queued values even when the first
destructor panicked under unwinding.

Across 64 two-thread races with `try_send`, the discard count equalled
the number accepted and each value was released once. The [shared disposal test](../crates/tests/cgp-concurrency-tests/tests/routing/closure.rs)
forces reader drop on a second thread before and after acceptance for
both output types. Check the returned allocation on refusal and its
immediate release on discard while the sender is live.
In v0.15 retain a view and check closed, empty and
`accepted = taken + discarded` after settlement. Refusal adds nothing.

##### Observe all outputs closing {#route-closure-probe .verification}

The 22 routing, [balancing](#balance-composition) and [proxy](#proxy-checks)
checks passed with Rust 1.89, CGP v0.8.0, `async-channel` 2.5.0 and
`futures-util` 0.3.34 with controlled polls and no runtime binding.
They exercised the facade's `CooperativeReads` and reproduced the
private `Calls` mapping step. The [shared checks](../crates/tests/cgp-concurrency-tests/tests/routing/closure.rs) run
the full set of closure orders on both public output types.

The router model passed all 96 combinations of three receivers,
six close orders, close or drop per receiver, and polling between
closures or only at the end.
Arm a counting waker before closing. A prior wake can cover several
closures. Require a wake and no further source poll once all close.
With a ready input, check closure wins before a read. With a held
item, finish the suspended selector or blocked send instead.

The probe pinned the input and sequential closure future separately.
Borrowing their `take_until` stream through the forwarding loop left
`take_result()` available to distinguish closure from normal EOF.
Interrupting a wait preserved the call. Cancellation released a
blocked item immediately unless refusal was already recorded.

##### Close during a suspended selection {#suspended-selection .verification}

Eight caller-driven cases used a real `HandlerRef`, `take_until`,
`then` and a bounded channel. Closing the last receiver during
selection left B pending across another poll. Resuming the selector
returned B with its error or the closed destination. Clearing the
pinned driver released B immediately. Dropping only the pinned
reference retained B until scope exit. C stayed unread.

The [named route](#named-closure) covers both arm results and
[stopping during a guard](#cancel-route-checks). For indexed outputs,
[suspend extraction](#router-shutdown). Interrupt the owner's wait,
close the last receiver and resume waiting.
Require one decision in progress. Resolve it in both ways. Separately
leave it suspended and cancel without another poll. Verify one release,
no return or send and one `Cancelled` outcome. Repeat with owner drop
and check the release alone.

##### Close before or during a read {#intake-boundary .verification}

Attaching a prepared `Queue` before checking an already closed
destination allowed a raw read on all four spawned bindings. Both
`Queue::stream` and lazy attachment of the already prepared queue
skipped that read under `take_until`. An open destination received
the item. This used the existing queue and a model closure guard.

Ten controlled cases exercised the same guard for routing and
balancing. The [intake tests](../crates/tests/cgp-concurrency-tests/tests/routing/intake.rs)
cover the poll results below inline with named and indexed outputs.
The [pipeline checks](#routed-pipes) also exercise spawned stages. Repeat with the public pool. Count attachments, starts, source polls and returned items.

| Last receiver or inbox closes | Expected outcome |
| --- | --- |
| Before first poll | One setup, zero attachments, starts or reads. Report idle closure. |
| Inside a poll returning `Pending` | Wake and report closure without a second source poll. |
| Inside a poll returning EOF | Report exhaustion. |
| Inside a poll returning an item | Route or partition once and recover the item with its error or destination. A closed pool refuses the job with its position before calling a policy. |

Count provider invocations **before** they return a future. In a
`take_until` and `then` probe, closing before the read skipped both calls.
Closing inside it gave one `HandlerRef` call on the route path and
zero key calls in the [submission model](#submission-start).
Count at the immediate input. A separately started connection may
already have read ahead.

**Close during a scan.** A Rust 1.89 probe closed the destination
on the first of 4,096 ready skips followed by one value. A native
`filter_map` read all 4,097 inputs in one poll despite the outer
budget. Both `CooperativeReads` before the filter and inline
`FilterMap<TryPromote<ReturnInput>>` yielded after 64 reads and
woke the caller. The next poll observed closure with no further read.
The [named route](#named-closure) checks all three paths at map limit one.
The partitioner shares the inline filter-map check and the same driver.
Expect `OutputsClosed` and zero selections on the yielding paths.
For the native control, settle the yielded item under the rule above.
The exact budget is private.

#### Compose a terminal route {#routed-pipes .verification .validation}

The [publishing example](../crates/main/cgp-concurrency/examples/publish_revisions.rs)
and [acceptance test](../crates/tests/cgp-concurrency-tests/tests/acceptance/main.rs)
exercise [named routing](TRACEABILITY.md#stream-routing) and
[keyed partitions](TRACEABILITY.md#stream-partition) together. Use the
same ordered policy directly and in `Route`. Read draft 0 before sending
the next revision. Lend the publishing receiver to `Partition`. With
one slot per reader, wait for draft 5 while beta 3 waits behind alpha 2.
Count exactly three partition reads. Gamma 4 must still be at the desk.
Drain gamma 1 before closing the input. Expect exactly 0 and 5 at review,
2 and 3 at the shared reader and 1 and 4 at its peer. Drain all three
to EOF and collect `Exhausted` from both owners.

The [wiring test](../crates/tests/cgp-concurrency-tests/tests/routing/contracts.rs)
delegates a borrowed selector through `UseContext`. Check both setup
providers and the tagged `ByKey` assignment with CGP. Require the exact
`StartRoute` output and outcome types for an async `then` stream and
its named reader. Use `zip`, `map` and `collect` on the two final readers
and check the pairs and both owners' outcomes.

The [refusal test](../crates/tests/cgp-concurrency-tests/tests/routing/partition.rs)
counts raw reads P, A, B, C separately from assignments P, A, B.
Close the selected partition with B blocked, keeping its peer open.
Recover B with index 0, drain A and P, then restart at C on the same
lent receiver. Check both outcomes and one release per revision.

##### Run upstream stages across executor bindings {.verification}

The [executor suite](../crates/tests/cgp-concurrency-tests/tests/dispatch/routing.rs)
runs inline and with Tokio and Smol local and worker tasks. Run the
publisher with a map limit of one to keep input order. Check the handler
thread against the caller. Run owned queues with `Rc` payloads inline and
locally, and `Arc` on workers. Verify the reader receives the same
allocation. The [worker doctest](../crates/main/cgp-concurrency/src/stream/route.rs)
rejects `Rc` at a worker map before a route.

| Boundary | Expected evidence |
| --- | --- |
| `Filter` then `Route` | Skip zero. Feed the receiver through a Rust adapter to another tagged map and get 8 from 7. |
| `FilterMap` then `Route` | Skip `None`, deliver an item error and then a success. Closing all outputs on the first of 4,096 skips wakes the caller and prevents a second scan. |
| Embedded `Queue` | Dropping the owner or closing every reader before the first poll releases the source with zero reads. Drain the same values as the separately owned queue. |
| Lent `Queue` | Collect `Drained` after EOF. After the last reader closes on an open feed, cancel the queue and collect `Cancelled`. On all four spawned bindings, deliver one item before a source panic. Observe EOF at the route and one `TaskFailed` outcome on the queue. |

The [mapped closure tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/routing/closure.rs)
repeat all 96 idle schedules on each binding. Close during the immediate
input poll that yields a mapped item or EOF. Recover the item after one
selection or preserve exhaustion. With a one-slot map, keep peers open
and check that closing or dropping the full reader wakes the blocked send.
Require release of A, return of B and zero reads of C. Separately, close
all outputs while selection of B is suspended. Poll the owner again before
resuming selection. Require a wake from the decision gate and recover
either the original refusal or the selection error.

The [file tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/routing/files.rs)
gate three concurrent reads on all five bindings. One poll starts all inline
handlers. Local tasks start on the caller thread after yielding to the
runtime. Workers run on a different thread. Check that selection stays
on the caller. Fail files 1 and 0 in that order with identical read errors.
Keep the warning reader full while file 2 becomes eligible. Poll the owner
again and require it to stay blocked until reading the first warning wakes it.
Require warning indices 1 and 0 in arrival order, then the successful file.
Separately reject an outer map error for B. Return the read error and
the guard error separately and deliver only A. A lent map has three raw
reads and two router reads. Restart at C without another raw read.
Dropping an embedded map releases C instead. Wait for spawned cleanup
before checking that no handler retains the file.

Run the [facade configurations](#local-checks-and-ci) on Rust 1.89.
Run the five execution modes with both runtime features enabled.

```sh
cargo run --locked -p cgp-concurrency --no-default-features --example publish_revisions
cargo nextest run --locked -p cgp-concurrency-tests --all-features \
  --test routing --test dispatch --test acceptance \
  -E 'binary(=routing) | test(/^routing::/) | test(~publish_revisions)'
```

##### Stop a search on a routed output {#route-search .verification .validation}

The [search tests](../crates/tests/cgp-concurrency-tests/tests/routing/search.rs)
lend named and indexed receivers to `Find::find_stream`. Pause the
predicate on A, queue B and block the send of C. Resolve the predicate
with a match or error. Either result leaves B queued, C blocked and D
unread. Resuming delivers B, C and D and exhausts the route. Closing
before taking B returns C in `DestinationClosed` and leaves B drainable.
Check the routing outcome independently of the search result.
[Stream routing](TRACEABILITY.md#stream-routing)

## Graph checks

[Dependency boundary](#graph-package-checks) · [Stream attachment](#graph-stage-checks) ·
[Job limits](#dag-admission-checks) · [Edges](#graph-edge-checks) ·
[Roles](#graph-role-checks) · [Generic graphs](#graph-generic-checks) ·
[Parallel checks](#parallel-stream-checks)

### Graph retirement and v0.13 controls {#graph-retirement-checks .verification .validation}

[Task 0](ROADMAP.md#extract-graph-package) removed the registered API.
Check [facade isolation](TRACEABILITY.md#graph-boundary) with
`bash scripts/check-facade-features.sh`. Consumer and test trees must
include only the selected runtimes. The script also compiles
`impl_send_handler!` through a renamed facade.

The workspace and consumer built with neither, either and both runtimes.
The facade package, dependencies and exports contained no registration
API, runner bindings, graph scheduler or `cgp-concurrency-macros`.

```sh
cargo check --locked --workspace --no-default-features --all-targets
cargo check --locked --workspace --no-default-features --features cgp-concurrency-tests/tokio --all-targets
cargo check --locked --workspace --no-default-features --features cgp-concurrency-tests/smol --all-targets
cargo check --locked --workspace --all-features --all-targets
cargo package --locked --allow-dirty -p cgp-concurrency --list
```

#### Baseline for the replacement {#graph-baseline .verification}

[Archived measurements and reproduction recipe](https://github.com/anrim/cgp-concurrency/blob/ac103a89c0790ff1aa2d9a2457dd3b6fd7b1da19/docs/TESTING.md#graph-baseline)
cover [v0.13.0](https://github.com/anrim/cgp-concurrency/tree/v0.13.0)
on Rust 1.100.1 for `aarch64-apple-darwin`. All 45 mapped request checks
passed across the five execution modes.

After warm-up, 1,024 inline identity calls returned the expected values
with **19,456 allocations** in the default test profile. The calls created
2,048 deques and 1,024 internal ready queues, with zero task submissions
or channel queues.

### Compare one direct call with v0.13 {#graph-singleton-checks .verification}

Use an isolated `mod-alloc` test process for each revision. Select
inline execution, limit one and a single identity handler on `u32`.
Use the same toolchain, profile and inputs. Warm the executor and the
call once. Count allocations across 1,024 complete direct calls,
including stage construction, polling and drop. Verify the returned
values. Keep harness setup and reporting outside the measured interval.
Record queue creation and task submissions separately by instrumentation
or inspection of both call paths.

- [Task 0](#graph-baseline) records the v0.13.0 counts and reproduction recipe.

The [isolated identity test](../crates/tests/cgp-concurrency-tests/tests/dag_allocations.rs)
allows **3,072 allocations** for the same 1,024 calls in the default
test profile, below the v0.13.0 limit of 19,456. A ready input needs
no cancellation waiter. Allocate one only when a read stalls. The
[inline path](../crates/main/cgp-graph/src/execution/jobs.rs) uses
no ready queue, graph deque, channel queue or task submission.
Recheck this bound after adding joins and shared readers.

```sh
cargo test --locked -p cgp-concurrency-tests --test dag_allocations -- --nocapture
```

### Attach a graph to native input {#graph-stage-checks .verification .validation}

The [revision example](../crates/main/cgp-graph/examples/revisions.rs)
checks the graph’s `u32` input and output at compile time.
`delegate_and_check_components!` binds it as the application's `Publish` handler. The
[acceptance suite](../crates/tests/cgp-concurrency-tests/tests/acceptance/main.rs)
runs it directly, drops a pending read, recovers the draft error and
receives the next revision before closing the feed.

Use [inline gates](../crates/tests/cgp-concurrency-tests/tests/dispatch/dag.rs)
and a pinned source. Compare a direct call, `once` and `iter` under one command.

| Check | Expected result |
| --- | --- |
| Setup | Count one setup and attachment. No reads before polling. Empty input and early drop start no jobs. All 80 requests keep their order across job and predecessor errors. |
| Composition | Pass a borrow through two graphs and inspect both `Result` layers. Forward success and failure through `Fuse` after a graph and a nested graph with a map. `ReturnInput` passes the prepared graph through. `FilterMap` can skip a failed revision and keep the next. |
| [Direct attachment](../crates/tests/cgp-concurrency-tests/tests/dispatch/dag/direct.rs) | Delegate `ComputerComponent` to the pipe. Compute with `()` and attach. Compare with `stream` for `Fuse` on either side of a map, on both sides of nested `Map<_>` and with a final map. Include a source accepting only `Once<u16>` before a map and graph. |
| [Borrowed errors](../crates/tests/cgp-concurrency-tests/tests/dispatch/dag/borrowed_error.rs) | Fail one job, hold a peer and cancel during cleanup. Require the original slice once, then EOF. Try `Map` and `Fuse` in both orders, a final map and nested `FilterMap`. Never wrap the failure in `Ok` or run the filter. |
| Generic adapters | Check `Item: Clone` on both paths and clone a successful non-`Copy` result. Try `Log` and `Fuse` in both orders. The logger sees the error once. |
| Cancellation | Check idle wakeup on both paths for a mapped graph, a piped map and a graph inside a group. Cancel before, during and after a pull. During a pull, a returned item yields one error with zero starts. A pending pull ends without another source wake. After dispatch, drain the job. Leave the next item unread. Dropping a read preserves a job. Dropping the owner releases it. |
| Two map slots | Cancel while filling the second slot. A queued success becomes cancellation and an error keeps its cause. Neither call starts. Leave the third input unread. Let an already running call finish. |

[Spawned checks](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/dag.rs)
cover both runtimes, local and worker. Verify the thread and progress
without polling the graph. Count one application clone per job binding
over 80 requests. Check recovery, direct dispatch, abort on drop and drain
on cancellation. After a successful graph, cancel a map on its second pull.
Expect two cancellations and the third input unread.

[CGP contracts](../crates/main/cgp-graph/src/docs/contracts.md) check the
provider and attached item. The [generic helper](../crates/main/cgp-handler-extra/tests/stream.rs)
uses only `StreamPipeline`. Accept custom `AttachStream<S>` sources with
`Interruptible`. Reject missing cancellation wiring, the wrong command,
a bare input in place of `Result`, an incompatible drain error and a
worker job without `SendHandler`.

```sh
cargo nextest run --locked -p cgp-concurrency-tests --all-features --test dispatch --test acceptance -E 'test(/dag::|failed_revision_survives/)'
cargo +nightly-2026-10-17 test --locked -p cgp-graph --features execution --doc
```

The [concurrent cases](#dag-admission-checks) also drop the owner during drain.

Long pipes can produce large symbol names. On macOS, a nine-stage
graph and map pipe passed Rust 1.89 type checking but hit the linker's
`name.size() <= maxLength` assertion. The same binary built and ran with
`-Csymbol-mangling-version=v0 -Cdebuginfo=0` on the consumer crate.

### Check the graph dependency boundary {#graph-package-checks .verification .validation}

The [consumer check](../scripts/check-facade-features.sh) builds the
[publishing example](../crates/main/cgp-graph/examples/publish.rs)
outside the workspace with default features disabled. It checks the
package’s normal and build dependencies for the facade and runtimes.
For `(Publish, Revision)`, `Build` supplies the image to `Inspect`.
The join takes the report before the policy and must return a `Receipt`.
The [explicit graph checks](#graph-edge-checks) cover both lookup methods.

The [public bound tests](../crates/main/cgp-graph/tests/plan.rs) accept
a local, non-cloneable request and wire a pipe's whole product into a
delegated consumer. Run the doctests with pinned nightly to check the
compiler error codes.

- With default features, [`Graph!`](../crates/main/cgp-graph/src/docs/graph.md)
  checks node identity and edge endpoints. [`DagHandlers::check`](../crates/main/cgp-graph/src/docs/handlers.md)
  checks dependency order, handler signatures and ownership.
- With `execution`, also run the [stream examples](../crates/main/cgp-graph/src/docs/examples.md)
  and check [CGP provider contracts](../crates/main/cgp-graph/src/docs/contracts.md).

```sh
cargo check --locked -p cgp-graph --test plan
cargo +nightly-2026-10-17 test --locked -p cgp-graph --doc
cargo +nightly-2026-10-17 test --locked -p cgp-graph --features execution --doc
bash scripts/check-facade-features.sh
cargo package --locked --workspace --exclude cgp-concurrency-tests --features cgp-graph/execution
```

Cargo verifies `cgp-graph-macros` before `cgp-graph`. The
[consumer script](../scripts/check-facade-features.sh) imports `Graph!`
through `cgp-graph` with execution disabled and keeps both packages out of
the facade’s dependency tree. It also builds the
publishing and revision examples with `execution` enabled for no runtime,
Tokio, Smol and both. The [owned stage](#graph-owned-checks) uses
`BindHandler` for one job or many. It needs no runner, per-item
registration or separate scheduler.

Verify all packages together in [publish order](CONTRIBUTING.md#release).
Before the release version bump, Cargo can reuse a cached copy of a
workspace dependency such as `cgp-handler-extra` at the same version.
If an archive builds against stale code, repeat verification with a fresh
`CARGO_HOME`.
The [removal check](#graph-retirement-checks) covers the facade separately.

### Join owned inputs at one slot {#graph-owned-checks .verification .validation}

Run [the publishing example](../crates/main/cgp-graph/examples/publish.rs)
directly and as a feed with the same `Publish` command. `Approve` takes
`Report` before `Policy` even though `LoadPolicy` is declared before `Inspect`.
Verify receipts for revisions 1 and 2 on either side of the failed policy lookup for 0.

- [Inline checks](../crates/tests/cgp-concurrency-tests/tests/dispatch/dag/owned.rs)
  check both the CGP handler and the attached computer.
  Attach to a pinned feed without consuming it. After one result, cancel
  an idle read and verify the wake before offering the next item. The
  lender keeps that item.
  Join a predecessor’s `Result` with a validated value and recover after
  the join fails. Move a non-cloneable request through a pipe. Count two
  clones for three roots. Hold one root to exclude later work. Check release
  on owner drop and cancellation. An always-ready feed must yield, wake
  the reader and leave the next request unread when cancelled.
- Read success, producer failure and success from the same feed. Compare
  both revision IDs and count joins and drops at each delivery. An unused
  effect can also fail the request. Release its unused value before the
  next job starts.
- [Executor checks](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/dag.rs)
  bind each job once across 80 requests on Tokio and Smol, locally and on
  workers. Verify the thread for each producer and the join, direct calls,
  failure recovery, abort and drain.
- [Compile-time contracts](../crates/main/cgp-graph/src/docs/contracts.md)
  reject a missing cancellation field or a `usize` job limit at CGP setup. Execution rejects a
  second consuming root without `Clone` and a worker consumer missing
  `SendHandler`.

```sh
cargo run --locked -p cgp-graph --features execution --example publish
cargo nextest run --locked -p cgp-concurrency-tests --all-features --test dispatch -E 'test(/dag::/)'
cargo +nightly-2026-10-17 test --locked -p cgp-graph --features execution --doc
```

### Bound concurrent jobs within a request {#dag-admission-checks .verification .validation}

The [admission tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/dag/admission.rs)
run inline, on Tokio and Smol local executors, and on both worker pools.
Use start notifications and release gates to control completion order.

- **Capacity.** Gate three independent roots. Count active and peak
  jobs. At one slot hold a root and verify the next waits. At two slots
  hold two roots. Release either and require the third to start while
  the other still waits. List a join with a missing input ahead of
  ready work. It must take no permit. Allow either order among peers.
  With three slots, leave the unrelated root blocked. Check that the
  join waits for both inputs and starts before that root finishes.
  Verify the execution thread for each root and the join.
- **Drain.** Hold an independent effect after the selected value is
  ready. The terminal result waits for it. Fail that effect and require
  the error. Fail two jobs in reverse declaration order, with cancellation
  before either failure, between failures and absent. Keep the first
  observed cause, block queued work and release all inputs.
  Repeat both cancellation orders in a pipe. Require one error after
  cleanup, then end of stream with the next request unread.
  Drop a pending read and resume it. Drop the stage during execution
  and during drain and verify both job gates close.
- **Request isolation.** Reuse bounded `Map` with request limit two.
  Gate A and B, leave C unread. Complete B, admit C, then fail A.
  Require C to finish with its own inputs. Check each request’s peak
  at node limits one and two. Close the source with work outstanding.
  Use `Map::<Checks>` directly in all five modes. Each worker request
  must drain its own jobs before returning.
- **Intake.** Give `Map::<Checks>::stream` a borrowed source directly.
  [Cancel before the first poll](../crates/main/cgp-graph/src/docs/examples.md)
  and verify every revision stays unread. Cancel during a pull and check
  the next unread revision. Cancel an idle read and check its waker.
  With two active requests, require both results after drain. Check
  that an earlier [borrowed error](../crates/tests/cgp-concurrency-tests/tests/dispatch/dag/borrowed_error.rs)
  survives cancellation. Ordinary maps over a handler or a pipe still
  read on the same cancelled context.

```sh
cargo nextest run --locked -p cgp-concurrency-tests --all-features --test dispatch -E 'test(/dag::admission/)'
```

### Declare nodes and edges {#graph-declaration-checks .verification}

The [type assertions](../crates/main/cgp-graph/tests/topology.rs) use
imported CGP providers and two ordinary products. The expected graph names
the exact node and edge types and lists both position pairs in edge order.
It stays the same when the limits change. A single node accepts zero edges.

The [capacity fixture](../crates/main/cgp-graph/tests/fixtures/capacity.rs)
fits 16 nodes and 16 edges. Raise the node limit and check a connection
from node 16 to node 17. Raise the edge limit instead and verify that
edge 17 appends one pair after the original 16. The [macro tests](../crates/main/cgp-graph-macros/src/lib.rs)
reject unknown or repeated options.

The [compile-fail examples](../crates/main/cgp-graph/src/docs/graph.md)
require `E0282` for a duplicate alias even without edges, `E0277` for
a missing source, missing destination or malformed pair, and `E0080`
when only the other limit is raised. Leave the graph aliases unused so a
deferred check cannot pass the test. Run the pinned nightly to check the codes.
These checks need no executor. The [consumer build](#graph-package-checks)
imports the macro from `cgp-graph` alone.

```sh
cargo check --locked -p cgp-graph --test topology
cargo check --locked -p cgp-graph --test topology --features execution
cargo test --locked -p cgp-graph-macros
cargo +nightly-2026-10-17 test --locked -p cgp-graph --doc
```

### Check explicit dependencies {#graph-edge-checks .verification .validation}

The [provider contracts](../crates/main/cgp-graph/tests/dependencies.rs)
check `Primary`, `Backup` and `Compare` with `check_components!`. Both
[ordinary](TRACEABILITY.md#graph-topology) and [indexed](TRACEABILITY.md#graph-generics)
graphs pass `DagHandlers::check` without an executor. The [path assertions](../crates/main/cgp-graph/src/handlers/mod.rs)
reverse the two edges and require the selected producers to swap even
though both return `Score`. A three-input join checks the exact product
type with an edge to another node between two inputs. An indexed chain checks
18 distinct steps and 17 edges without capacity settings.

The [pipe check](../crates/main/cgp-graph/tests/plan.rs) passes a whole
product on one edge. The [downstream build](#graph-package-checks) checks
the publishing graph with both lookup methods, with and without execution.

The [negative examples](../crates/main/cgp-graph/src/docs/handlers.md)
require `E0271` for a wrong final result. An omitted edge or swapped inputs
leave a handler without the required input signature (`E0277`). Empty graphs,
self or forward edges, unsupported commands and repeated moves also require
`E0277`. The ownership cases repeat an edge with both lookup methods and
send one result to two consumers. Pinned nightly checks the error codes.

```sh
cargo check --locked -p cgp-graph --tests
cargo +nightly-2026-10-17 test --locked -p cgp-graph --doc DagHandlers
```

#### Delegate and compose an explicit graph {#explicit-provider-checks .verification .validation}

The [publishing example](../crates/main/cgp-graph/examples/publish.rs)
delegates `HandlerComponent` directly to `Release` with
`delegate_and_check_components!`. The [consumer build](#graph-package-checks)
checks `CanHandle<Publish, Revision, Output = Receipt>`. The
[owned tests](#graph-owned-checks) check the command and attached stream’s
item type for every request lifetime. Without the edge from `Build` to
`Inspect`, [CGP rejects the provider](../crates/main/cgp-graph/src/docs/contracts.md)
with `E0277` even if the caller omits `DagHandlers::check`.

- **Composition.** The [indexed chain](../crates/main/cgp-graph/tests/dependencies.rs)
  and its sibling share a `check_components!` block with both compositions.
  Each step increments a counter. Starting at 7, the delegated chain
  returns 25. A pipe passes 25 to the next graph and returns 26.
  A parallel group returns 25 and 8
  because both graphs start at 7.
  Check the publishing join on Rust 1.89 with the default recursion limit.
- **Identical edges.** [Check two graphs with empty edges](../crates/main/cgp-graph/src/docs/contracts.md)
  and their parallel group in one CGP provider list. Repeat with locally
  indexed products, then with plain aliases and one named graph.
  A named graph with a missing edge must still fail with `E0277`.
  [Import two indexes from a library](../scripts/check-facade-features.sh)
  and check two distinctly named graphs, their pipe and their parallel group in one list.
  A [name that lacks `Send`, `Sync` and `Unpin`](../crates/main/cgp-graph/tests/topology.rs)
  must leave those traits intact on the provider.
  Require the same graph type after replacing a named graph’s index
  with its original product and changing the search limit.
  [Check two indexed products](../crates/main/cgp-graph/tests/dependencies.rs)
  with the same nonempty edge list. Require both providers to implement
  the same named check trait.
- **Order.** The [score test](../crates/tests/cgp-concurrency-tests/tests/dispatch/dag/admission.rs)
  gates two producers of the same type. Each release must wake the reader.
  Reversing the edges changes `(7, 8)` to `(8, 7)` on a delegated call
  and an open feed. Reversing only completion order preserves the pair.
  Indexing the nodes or changing query limits preserves the results and
  peak of two active jobs.
- **Executors.** Repeat the score comparison through a pipe and an open
  feed inline and on Tokio and Smol, locally and on workers. Check the producer
  threads. Run the parallel group in all five modes. Its single-node
  branch echoes the request and its multi-node branch joins the scores.
  Supply `SendHandler` only for the jobs.
- **Ownership and execution.** Join `ReturnInput` with a validated value.
  Count one clone for two roots and none for a single non-cloneable
  request. Repeat the [allocation check](#graph-singleton-checks),
  [one-slot cases](#graph-owned-checks) and [admission checks](#dag-admission-checks)
  for failure recovery, cancellation and drain.

```sh
cargo +1.89.0 check --locked -p cgp-graph --all-features --all-targets
cargo nextest run --locked -p cgp-graph --features execution --test dependencies
```

#### Select handlers by role {#graph-role-checks .verification .validation}

The [indexed graph](../crates/main/cgp-graph/tests/roles.rs) checks two
applications without an executor. Both bind `Original` and `Prepared` to
`Increment`. Only `Prepared` depends on `Prepare`. For input 7, changing
`Prepare` from `ReturnInput` to `Increment` changes the inline result from
`(8, 8)` to `(9, 8)`. Check that a feed keeps both results separate
across requests.

On a single-node graph, check that `DagHandlers<One>` and
`DagHandlers<One, ()>` are the same type. `Prepare` is an alias for `ReturnInput`.
With the same application and input 7, direct execution returns 7 and
`UseContext` selects `Increment` and returns 8. Check both providers and
the indexed graph with `check_components!` as handlers on the application
and as stream stages on a borrowed application. The direct node must
still accept `bool`, which `Increment` cannot handle.

Check the application’s `TypeProviderComponent` for the same `Prepare` key.
`TypeOf<Changed, Prepare>` must remain `bool` while the graph selects
`Increment` through the role binding.

The [downstream build](../scripts/check-facade-features.sh) binds `Scan`
to `Inspect`. [CGP provider checks](../crates/main/cgp-graph/src/docs/contracts.md)
reject a missing role on a single node and an incompatible `Scan` on a
dependent node. [Executor-free checks](../crates/main/cgp-graph/src/docs/handlers.md)
also reject a missing role even when the node implements `Handler`.
Each failure requires `E0277`.

The [score tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/dag/admission/scores/composition.rs)
run single and joined graphs through context bindings in all five modes.
Check the score order and producer threads in a parallel group and on an
open feed. Only the selected jobs implement `SendHandler`.

```sh
cargo check --locked -p cgp-graph --test roles
cargo nextest run --locked -p cgp-graph --features execution --test roles
```

### Check a node index {#graph-index-checks .verification}

The [compile-time checks](../crates/main/cgp-graph/tests/index.rs) use
`check_components!` to verify `TypeProviderComponent` for every key.
They verify the first, middle and last positions with `IndexOf` and
compare its result with CGP’s `TypeOf` for a renamed import. Two imports
share a name. Another provider changes position between products.
`HasFields` and `Nodes<Items>` recover the original product.

Construct a value of that type and check the output of `PipeHandlers`
without execution. Enabling `execution` makes `ParallelHandlers` available
for the corresponding output check. Neither check runs handlers.

The [doctests](../crates/main/cgp-graph/src/index.rs) require `E0119`
for duplicate aliases and `E0277` for a missing key. Looking up `Index<0>`
fails unless that type occurs in the product. When listed second, it
resolves to `Index<1>`. The [macro test](../crates/main/cgp-graph-macros/src/index.rs)
checks diagnostics for an opaque alias and another macro. The
[consumer](../scripts/check-facade-features.sh) renames `cgp-graph` to
a Rust keyword and uses the attribute without a direct macro dependency.

```sh
cargo check --locked -p cgp-graph --test index
cargo check --locked -p cgp-graph --test index --features execution
cargo test --locked -p cgp-graph-macros --lib index
cargo +nightly-2026-10-17 test --locked -p cgp-graph --doc cgp_index
```

### Check automatic index selection {#graph-indexed-edge-checks .verification}

The [topology checks](../crates/main/cgp-graph/tests/topology.rs) share
one indexed product between two graphs. Reversing the edges reverses the
position pairs. Both graph types match their ordinary equivalents.
An empty edge list stays empty. Setting both search limits to zero leaves
an indexed graph unchanged.

Resolve the same edge against two [generated tables](../crates/main/cgp-graph/tests/fixtures/indexed.rs).
Its keys occupy positions 0 and 1 in the first table and 64 and 65 in the
second. Import the larger table under a new name, alias it again and
check both keys with `check_components!`. Assert the exact paths in each
graph. Separately, compare all 17 indexed edges with an ordinary graph
whose edge limit is 17.

The [consumer](../scripts/check-facade-features.sh) checks graph type
equality through a renamed dependency. Its library exports the 66-node
table and its binary resolves the last two nodes through that export.

The [negative doctests](../crates/main/cgp-graph/src/docs/graph.md) require
`E0277` for a missing source, a missing destination on edge 17 and a
malformed pair. Leave the aliases unused to check rejection at declaration.
When changing resolver bounds, check that rustc names the missing endpoint.
An error on the outer `Resolve` bound alone also produces `E0277`.
Run the [ordinary checks](#graph-declaration-checks) in the same targets.

### Check an open graph alias {#graph-generic-checks .verification .validation}

The [generic function](../crates/main/cgp-graph/tests/generic.rs) checks
the [indexed workflow](TRACEABILITY.md#graph-generics) with a format trait
that has no implementations. Its aliases reorder a type and a const length.
Check both CGP keys, the associated value type, the original product and
the borrowed request lifetime. With execution enabled, `check_components!`
must accept the open graph as a handler for every format and input length.

Compare a plain specialization using bare aliases and explicit limits
with an indexed graph. Both a generic edge alias and the application's
associated type `<T as Layout>::Edges` must resolve to the same graph.
Forward a generic node alias through a macro and verify the graph keeps
its type-level name. Unbounded declarations must compile with
`forbid(type_alias_bounds)`.

The [index doctests](../crates/main/cgp-graph/src/index.rs) require
`E0119` when two generic keys could coincide. The [graph doctests](../crates/main/cgp-graph/src/docs/graph.md)
require `E0277` for an unindexed open product and a mismatched producer.
Use both aliases in generic functions so Rust checks the projections.

The [downstream library](../scripts/check-facade-features.sh) renames
`cgp-graph` to a Rust keyword and uses published CGP dependencies without
a patch or a direct macro dependency. Its [consumer](../crates/main/cgp-graph/tests/fixtures/consumer.rs)
compares the exported graphs with ordinary products containing zero and
one edge. Check the index, both application bindings, a pipe and a parallel
group with `check_components!`. For input 7, expect 7 and `(7, 7)` from the
two applications, `(7, 7)` from the pipe and `(7, (7, 7))` from the group.
Removing only the edge from the second graph must restore the result 7.
Run inline because specialization only changes the types. The
[provider checks](#explicit-provider-checks) cover all five execution modes.

```sh
cargo check --locked -p cgp-graph --test generic
cargo check --locked -p cgp-graph --test generic --features execution
cargo +nightly-2026-10-17 test --locked -p cgp-graph --doc
bash scripts/check-facade-features.sh
```

### Parallel checks on a feed {#parallel-stream-checks .verification .validation}

Run [P1](ROADMAP.md#stream-parallel-handlers) and
[P2](ROADMAP.md#pipe-parallel-graphs) in all five modes. Gate each branch
and check its thread. Compare `stream` and `compute().attach()` under the
same command.

| Scenario | Expected result |
| --- | --- |
| [One group](../crates/tests/cgp-concurrency-tests/tests/dispatch/dag/admission/scores/composition.rs) | Interrupt a read and finish branch two first. Spawned work progresses without reads. Inline work resumes on poll. Two failures yield the first listed error. The next success keeps branch order. Dropping mid-group stops both branches and leaves the next item unread. |
| Two map slots | Block both checks on A. Deliver B before A. Admit C only after delivering B. Keep branch order per request. |
| [Plain group](../crates/tests/cgp-concurrency-tests/tests/dispatch/dag/direct.rs) | Attach an ordinary `AttachStream<S>` adapter without reads. Drop releases the owned source. Even an empty group yields cooperatively and returns one result per item. |
| Graph and group | Test both orders and `Graph → Group → Graph`. Pass an ordinary graph error to both branches. Pass a group error to a following group or graph, then a successful product. Run two graph branches into another graph. |
| [Cancellation](../crates/tests/cgp-concurrency-tests/tests/dispatch/dag/cancellation.rs) | Vary maps, filters, queues, groups and generic adapters. Check a graph inside `FilterMap` and a borrowed graph predicate in `Filter`. Compare all three inline queue entry points with groups on either side. Cancel an idle read, either pull into two slots and an active call. Require a wake, zero queued starts, one outcome per admission after release and an unread tail. |
| [Input ownership](../crates/tests/cgp-concurrency-tests/tests/dispatch/dag/admission/scores/composition/lifecycle.rs) | Check pre-cancelled, idle and active maps with owned, immediate and lazy attachment. Leave a ready native tail unread. Compare `DrainResults` with `owned_map.drain_results()` for both producer attachment methods. Repoll pending groups and maps and change wakers with `select_all`. |
| Competing causes | Fail a job or branch on either side of cancellation while a peer drains. Repeat in a map, an identity pipe, a nested group and an owned map. Cancel a group inside a queued map. In the error-first case, wait for the join to observe it. Require the first cause once. Inline, reverse two branches that fail and cancel in the same poll. |
| Queue and [terminal stages](../crates/tests/cgp-concurrency-tests/tests/dispatch/routing.rs) | Put a mapped graph on each side of a queue. Compare `start`, direct and lazy attachment. Preserve accepted errors and leave the tail unread. Route graph results and cancel between partition inputs. |
| Before the first graph | Cancel a running group. Drain both branches and skip the graph. Repeat through a map. With `Fuse` and a map, check idle wakeup and active drain. Cancel inside the input poll. Compare nested results for a map before or between groups. |

[Inline cases](../crates/tests/cgp-concurrency-tests/tests/parallel.rs)
cover an executor-free custom provider, context selection, borrowed input
and delegation without a map limit. Pass a [borrowed error](../crates/tests/cgp-concurrency-tests/tests/dispatch/dag/borrowed_error.rs)
through `Reports` and `Fuse` on both paths. Separately cancel between a
successful graph and the group. Neither starts a branch. Preserve the
error or return one cancellation and leave the next item unread. Attach
a pinned source directly. Before the first graph, retain a failure through
a logger and map. Cancel while filling two slots. Expect two cancellations,
zero starts and the third item unread.

Use [CGP contracts](../crates/main/cgp-graph/src/docs/contracts.md) for the
`Publish` handler, computer and attached item. Check the source and map
bindings in the lifecycle suite. Check zero and one consumer. Expect `E0277`
for a bare branch input, a missing source policy, a typed adapter without
`AttachWithMode` or a group branch or owned map job without a
[lifecycle declaration](../crates/main/cgp-concurrency/src/stream/lifecycle.rs).
[Group doctests](../crates/main/cgp-concurrency/src/parallel.rs) also reject
two consumers of a non-cloneable item. Expect `E0271` for a custom provider
with the wrong output.

```sh
cargo nextest run --locked -p cgp-concurrency-tests --all-features --test parallel --test dispatch -E 'binary(=parallel) | test(dag::admission::scores::) | test(dag::borrowed_error::) | test(dag::cancellation::) | test(dag::direct::) | test(terminal_stages_accept_a_mapped_graph)'
cargo +nightly-2026-10-17 test --locked -p cgp-concurrency --no-default-features --doc -- parallel::ParallelHandlers ExecutesHandlers stream::lifecycle::
cargo +nightly-2026-10-17 test --locked -p cgp-graph --features execution --doc
```

## Checks for planned features {.verification .validation}

These scenarios specify future acceptance criteria. Baselines and prototypes
show what has been measured so far. Use independent counters to detect
lost or duplicate work in every supported mode.

[Graph inputs](#shared-graph-inputs-and-limits) · [Metrics](#capacity-and-metrics) ·
[Worker pools](#worker-pools-and-load-balancing) · [Diagnostics](#task-diagnostics) ·
[Applications](#adapters-and-applications) · [Proxies](#proxy-checks) ·
[Services](#work-across-service-instances)

### Shared graph inputs and limits

#### Borrow a result across handlers {#graph-type-checks .verification .validation}

A Rust 1.89 probe passed a `Box<T>` to `PromoteRef<Read>`. The same
reader rejected a plain `T`. A second move failed as expected. Keep
the [owned path](#graph-owned-checks) as a control.

- **2.1.** Return a plain non-cloneable value. Borrow it across a gated
  await inline and on both local executors. Include `Rc` state. Reject
  an escaping reference and a move competing with a borrow.
- **2.2.** Add a second edge to the [build graph](DESIGN.md#when-a-graph-adds-something).
  With two slots, release `Build` while policy waits. Start `Smoke`, then
  release the policy. Require `Scan` to finish while `Smoke` waits.
  Reverse root completion and verify join input order. Compare addresses
  while both borrows are live. Count one production and one drop on
  success, failure, cancellation and owner drop. Reject an escaping
  join reference. On success, release `Smoke` last and check both receipts.
- **2.3.** Repeat with a single reader and a borrowed join on Tokio and
  Smol workers. Check the execution thread, panic cleanup and cancellation.
  Reject a non-transferable future at submission and run it locally.

Check graph signatures without execution. Exercise the same declarations
on one request and an open feed. Keep the driver on the caller. Pair each
rejection with a passing case and [check the diagnostic](#match-checks).

#### Publish after two independent checks {#graph-branch-checks .verification .validation}

**3.1.** An inline Rust 1.89 probe ran two nested graphs with two roots
each. Four jobs started with a limit of two. To test the
[shared budget](DESIGN.md#graph-product-scopes), gate all four. Require
two starts, then one refill per released slot. At limit one, complete
both branches without deadlock. Repeat with two requests in flight to
check independent limits. Reuse a handler in both branches, swap edges
between equal verdict types and reject empty branches and edges into
or out of private nodes. Check topology with and without execution.

Hold `Security` and let `License` finish. With a free slot, `LogLicense`
must start before `Security` returns. The final result must wait.

**3.2.** Now hold an unrelated job inside `License` after its verdict
is ready. `LogLicense` must still run as soon as a slot is free.
Fail the held job after logging. Check that publication never starts.
Repeat with a failed log and with cancellation during cleanup. Reverse
the order of failure and cancellation. Require the first cause once,
no further starts in either branch and cleanup of every active job.

Run inline and on both runtimes’ local and worker executors. Check direct
calls and open feeds. With two revisions in flight, verify that only the
successful revision publishes, exactly once with its own receipts.

An earlier prototype held the result until the entire branch finished.
Waiting for cleanup at the request boundary let the reader start early.
Repeat that check with the explicit edges used here.

### Capacity and metrics

#### What v0.13 already exposes {#observation-baseline .verification}

An inline caller on the published v0.13.0 crates routed three log
entries to `Archive` through a `MatchHandlers` wildcard. It took
`Invalid` first, then `Archive`. A one-slot output held A with B
waiting. Reading A left the source at two reads until the next owner
poll. Repolling admitted B and blocked C. Closing returned C and
its destination to the owner. The reader still drained B.

The receiver's `Stream::size_hint()` was `(0, None)` when full, after
the take, after close with B buffered and after EOF. A typed queue
with an unread result gave the same hint. These are valid stream
hints. The [HTTP fixture](../crates/tests/cgp-concurrency-tests/examples/http_logs/tests/command.rs)
can already count setup and attachment. Neither supplies a retained
view of queue occupancy. Keep the sequence as a control and assert
the proposed readings separately. Leave the hints unconstrained.

For the first queue, an inline caller held the first handler with a
gate, fed a second item and closed the source. Two source reads and
one handler start were visible both before and after close. Releasing
the gate produced both values and one `Drained` outcome. Cancelling
instead left the second handler unstarted and produced one `Cancelled`
outcome. Use these as independent controls for [capacity](#capacity-checks).
The new check must also distinguish the full queue before and after close.

#### Observation and selection experiments {#observation-experiments}

Isolated Rust 1.89 probes used CGP v0.8.0, the unchanged facade and
`async-channel` 2.5.0. These results guide the planned checks below.

| Experiment | Observed result | Remaining verification |
| --- | --- | --- |
| Composition | Delegating setup preserved the wrapped stage's own getters. All five modes recorded seven setups, a skip, a value, an item error and a successful drain. A new `AttachStream` wrapper worked inline and failed both spawned queue bounds. The recorder rejected a wrong event type. | Check [enclosing queue keys](#observer-bindings) separately and exercise per-run views in the facade. |
| Live readings | [Native channel checks](#concurrent-accounting) reproduced stale rankings and preserved the job on a lost slot. | Verify settled readings and exact terminal counts on the facade. |
| Selection and wake-up | Borrowed `ComputerRef` policies picked A and B respectively, rejected a different group at compile time and survived stale turns, health changes and competing claims in a model. Checking before listening missed an update. Registering and rechecking passed all [nine timing cases](#health-checks). | Integrate the policies with actual pool waiters, cancellation and both submission paths. |

#### Accounting with concurrent channel owners {#concurrent-accounting .verification}

Isolated Rust 1.89 probes used `async-channel` 2.5.0. The findings
below guide [queue](#capacity-checks), [load](#load-checks) and
[selection](#policy-checks) tests. They cover channel operations
and a policy model outside the facade.

| Forced case | Result |
| --- | --- |
| Pause a native wake and let the peer take or refill first | Updating a second depth counter on return produced −1 or 2 at capacity one. Read channel depth directly. |
| Read depth and busy state across one take | The sum was zero or two for one actual job. A stale tie selected busy A over idle B. A still had room. |
| Two senders see the same last slot | One `try_send` succeeded. The other returned the original job on `Full`. A closed queue returned the unsent job too. |
| Change health or turn after selection | The channel alone accepted the stale assignment. A suspended send could also succeed after a failed health check. Pool admission must revalidate both. |
| Free a slot before repolling a pending send | Another sender could take the slot. The pending send had no reservation. |
| Close with buffered work | Channel `WeakReceiver` upgrade failed. A weak reference to the owner-held receiver still allowed a depth read through drain. Explicit cleanup also worked during a read. |

**Earlier cost comparison.** On December 22, 2026 an arm64 macOS 27.2
release build compared stricter live snapshots. Writers used one
mutex, separate admission and removal locks, padded locks or validated
atomic counts. Each used the same external waits around channel
operations. The native channel used its own waits. The stricter
designs are historical controls. These figures do not predict the
cost of reading native depth and a busy flag.

One receiver and each sender ran on separate threads. Sum 4,096 `u64`
items at capacity 1 and 32,768 at 32. Split work evenly, warm up and
rotate variants. The first three numeric columns show median ns/item
over 20 drains by slots / senders. The rest use 32 slots and two
senders. Measure a consumer read per item separately. The p95 is the
median of 12 runs from send attempt to receipt, including waiting for
space. Setup bytes use six separate `mod-alloc` runs.

| Path | 1 / 1 | 32 / 1 | 32 / 2 | With consumer read, ns | CPU ns/item without reads | p95, µs | Extra setup bytes vs stock |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Stock channel | 5,885 | 168 | 211 | — | 400 | 9.17 | 0 |
| Same wait path alone | 6,093 | 190 | 183 | — | 351 | 7.54 | 40 |
| One mutex | 6,254 | 166 | 285 | 298 | 544 | 16.25 | 160 |
| Split | 6,195 | 165 | 172 | 324 | 335 | 7.92 | 176 |
| Split with padding | 6,179 | 161 | 169 | 321 | 334 | 7.75 | 304 |
| Validated atomics | 6,201 | 180 | 223 | 267 | 494 | 6.38 | 160 |

With two senders and no reads, splitting cut time per item by 39%
versus one mutex. A consumer read per item reversed the advantage.
For a separate sender comparison, sample before sending at 32 slots
with two senders. Use 24 drains and 12 separate latency runs per case.

| Accounting | No reads, ns/item | Every 64th send, ns/item | Every send, ns/item | Every send p95, µs |
| --- | ---: | ---: | ---: | ---: |
| One mutex | 289.2 | 290.3 | 300.5 | 16.04 |
| Split | 168.4 | 216.1 | 317.5 | 12.06 |
| Split with padding | 170.0 | 218.2 | 318.5 | 12.00 |
| Validated atomics | 223.3 | 228.4 | 238.3 | 8.40 |

One atomic read needed 165 retries. The live view requires no
cross-field validation. Compare the planned [native observation path](#compare-stream-costs)
with observation disabled on the same revision.

#### Inspect admission capacity {#capacity-checks .verification .validation}

Run the [capacity workflow](TRACEABILITY.md#destination-capacity) on a
[bounded queue](#queue-capacity-and-reads), a named output and a
partition. Start with a directly observed typed queue and keep the
connection owner available for cancellation and drain.
Use controlled polls inline and gates on Tokio and Smol
local and worker stages. The router stays on the caller. Record IDs
independently. Reading a view must leave the source and receiver alone.

**First feature.** Add only the checks for each new reading. Run the
same caller without observation to compare source reads, values,
releases, executor selection and the single shutdown result.

| Task | Smallest check that distinguishes it |
| --- | --- |
| [Space](ROADMAP.md#read-capacity) | In the downstream [queue tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership/connected.rs) gate a prior job in a one-slot consumer. Fill the queue with A. Check open and full, end the producer and check closed and full. Release the job, take A and check closed and empty. Keep a second run idle. |
| [Send wait](ROADMAP.md#queue-wait) | In the owning module poll the real send future. Check zero before poll, one through repeated pending polls and zero after each exit. Use a controlled wake to sample after take and before repoll. No synthetic sleeps or replacement channel. |
| [Final totals](ROADMAP.md#observe-closure) | Gate a take before sender confirmation, then gate a discard during disposal. Compare [final counts](#final-counts) with independent item IDs. Verify an extra poll or recorder callback is unnecessary. |
| [Nested views](ROADMAP.md#record-queue) | Use [CGP binding checks](#observer-bindings) for setup and a downstream acceptance test for lazy drop, ordinary drain and setup lifetime. Check each view against its own capacity. |

Use the native channel as the private depth reference. Keep private
receiver access out of downstream tests. Compare applications,
source and payload drop witnesses after cleanup with only views
retained. A view of a borrowed stream must not impose `'static` on
the borrowed input.

**Shared cases.** Apply these as each boundary becomes observable.

1. With limit one, sample an empty open queue, enqueue A and block B.
   Expect one then zero free slots, depth one and one pending send.
   Keep the peer empty. Repeated samples leave C unread.
2. Take A before repolling B. The free slot and pending send can
   coexist. Refill with B, then repeat with refusal and withdrawal.
   Each settled read shows zero pending sends. Only success fills
   the slot. Check it without a further poll or export.
3. Force an early take and a refill before the initiating call returns.
   During either handoff require depth within bounds and free slots
   plus that depth equal to capacity. Allow closure and pending sends
   to change between field reads. After the handoff the next read must
   agree with the channel.
4. Close with B queued. Observe closed at depth one, then drain B and
   observe closed at zero. Repeat with cancellation and owner drop
   during a read. Keep the view and compare cleanup, end of stream
   and releases with an ordinary run. Let a route finish before its
   outputs drain. After each output drains or is discarded, match
   every accepted ID to one take or one queued discard. Compare all
   three final totals in the view with the independent record. Exclude
   refused and withdrawn IDs.
5. On fresh outputs count one take through `poll_next`, `next`,
   a Rust adapter or a map. Interrupt a pending read and poll to EOF.
   Neither counts. Check two simultaneous runs with the same tag and
   reject views for a different stage or group at compile time.

##### Keep output identity across reader takes {#observed-output-identity .verification .validation}

Repeat the [log caller](#observation-baseline) through a direct route and
a terminal pipe. Look up all three outputs before taking a reader.
Remove the first reader to move the last slot. Read the original
view and look it up again by variant. Both must still identify
`Archive`. Delay selection before the send. Require zero waits until
the first blocked send poll, then one only at `Archive`. Drop a
collection with an untaken receiver and check disposal on its view.

Take partition readers in reverse order. Look up the first and last
IDs of a larger run in a smaller run of the same group. Expect the
smaller run's first output and no view for the out-of-range index.
Pair a valid lookup with a wrong-group `compile_fail,E0308` example.
Drive more article keys than partitions and count labels. Test the
shared send and disposal races once at their owning boundary. Both
public lookup paths must preserve the same per-output counts.

##### Probe final counts during cleanup {#final-count-probe .verification}

Rust 1.89 probes modeled [the proposed read](DESIGN.md#terminal-accounting)
around real channels and CGP stages. The probes supplied the counters
and guards. Public API checks remain planned.

| Forced schedule | Observation |
| --- | --- |
| Take during a native send wake, then close before either side records the handoff | Closed, empty and balanced gave false zero totals in all four cases. Guarding the send poll and checking dispositions worked in both update orders for take and discard. A third reader saw no premature or changing totals in 96 send/close races. |
| Cancel before and after close with one buffered item and one parked send | Counts stayed unavailable during disposal. Both orders gave one acceptance and one discard before withdrawal of the blocked send. |
| Run a value, error and skip through `FilterMap`, then drop a separate pending `Map` on each of five bindings | All 15 filter cases reconciled. On all five drops a weak reference failed to upgrade and totals balanced while the input destructor was still running. |
| Drop a tracked task before first poll or after `Pending`, or dispose of an unread result before or after claiming it from `TaskCompletion` | All four stayed provisional through disposal. With two cleanup guards, only the last release permitted final counts in either order. |

##### Cost of final accounting {#final-count-cost .verification}

On December 22, 2026, Rust 1.89 release probes on arm64 macOS 27.2
modeled [final counts](DESIGN.md#terminal-accounting) around
`async-channel` 2.5.0. All cases kept native waits. Live tracked
pending sends alone. The three final variants added exact counters
and guarded each send poll. The first cloned a separate `Arc` per
poll. The other two borrowed the run state, with adjacent counters
or receiver writes separated using Crossbeam's `CachePadded`.

The table gives median ns/item without reads, one thread per endpoint.
Variants rotated after warm-up. Each of 20 runs drained 32,768 `u64`
items at 32 slots or 65,536 at 1,024. The one-slot case used 2,048
items and 16 runs. Two senders stress shared updates. A connection
or route has one.

| Slots / senders | Native | Live | Separate `Arc` | Adjacent | Separated |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 / 1 | 5,838 | 5,800 | 5,795 | 5,872 | 5,777 |
| 32 / 1 | 169.7 | 181.1 | 181.9 | 180.6 | 182.3 |
| 32 / 2 | 213.2 | 211.6 | 215.2 | 220.4 | 213.2 |
| 1,024 / 1 | 35.8 | 54.2 | 73.7 | 90.5 | 55.5 |
| 1,024 / 2 | 51.7 | 67.8 | 89.7 | 100.9 | 70.8 |

At 1,024 slots and two senders, live, adjacent and separated used
160, 272 and 168 CPU ns/item. Median send-to-receipt p95 including
wait was 7.50, 8.19 and 6.62 µs in 12 separate timestamped runs.
Six allocator runs showed 24, 56 and 512 extra setup bytes per queue
over native. Spacing the two writers 128 bytes apart in a control
gave 70.4 ns/item and 176 extra bytes. The allocation cost depends
on the enclosing layout. Avoid a fixed padding rule.

With one sender and 1,024 slots, the separated variant took 56.9
ns/item without reads, 57.8 with a consumer check every 64th item
and 65.8 on every item. Sender checks on every item took 56.1.
These reads returned `None`. After cleanup, four concurrent readers
averaged about 1 ns/read each in a tight loop over the same cached
record. Prefer checking at shutdown.

The stage probe modeled counters at input, job exit and yield during
a full drain of a real `Map` with 32 slots and trivial jobs. It compared
running counts alone, a separate guard `Arc` and shared job observation
state. Over 40 runs, medians were 36.0, 38.2 and 36.9 ns/item inline
(32,768 items) and 582, 610 and 585 on two Tokio workers (8,192 items).
Replaying the [cleanup probes](#final-count-probe) with borrowed queue guards
and shared job state preserved all outcomes. These are isolated
measurements. [Facade checks](#compare-stream-costs) remain open.

##### Recognize final counts {#final-counts .verification .validation}

Check `final_counts()` on the facade with export disabled. Read twice
at each gate. Expect `None` while open or unsettled, then identical
`Some(counts)` matching independent IDs without another poll.

- **Before attachment.** Retain a view from a lazy queue pipe and
  later repeat with a standalone map and a nested map. Require `None`
  after setup. Drop the pipeline unpolled. Require stable final zeros
  with no attachment, source poll or job start. A queue view reads
  closed and empty. Once [delivery accounting](#delivery-boundaries)
  is available, check that dropping the plan also finishes output
  with zero reads and discards. Poll a second run to prove normal
  attachment still works and leaves the first view unchanged.
- [Queue and routed outputs](TRACEABILITY.md#destination-capacity).
  Close an empty queue and expect final zeros. Repeat with B buffered
  and hold disposal open. Expect `None` until disposal returns.
  Force the [early handoff](#final-count-probe) in both update orders.
  Retain a sender and a live peer. Refusing or withdrawing a parked
  send after the final read must leave the counts unchanged.
- [Processing](TRACEABILITY.md#stream-observation). Interrupt a read
  on an idle stage. Expect `None` until empty EOF or drop gives final
  zeros. Check an unread result after job exit and each [disposition](#stream-observation).
  Keep a delivered value alive. Separately drop the stage before
  first poll of a dispatched job, during execution and with a result
  unclaimed. Gate two cleanups and release them in both orders on
  Tokio and Smol workers. Use one gated cleanup on local executors.
  Inline, check synchronous drop and skip spawned-only states.

#### Compare destination load {#load-checks .verification .validation}

Use three [measured consumers](TRACEABILITY.md#destination-load), each a
queue feeding a map with one job per revision. Reproduce
[the publisher's comparison](ROADMAP.md#publisher-load) without export.
Hold A running, B idle and C running with four queued. Expect estimates
of one, zero and five. Block a sixth submission to C. Its estimate
stays five. Compare a filter and filter-map under the same gates.
After a skip their settled load falls by one even without a yield.
Probe with a single item and an open source to prevent immediate refill.

For a queue without a processing job, start
`Queue<Map<ReturnInput>, ReturnInput>` inline. This identity consumer
drained successfully on v0.13.0. In the observed version, check that
capacity remains readable and only the workload call fails to compile.

**Consumer type.** A compile probe used the existing prepared types
with a private bound for one job per input. `Map`, `Filter` and
`FilterMap` qualified directly and under a fixture wrapper. Identity
and a pipe of two maps failed the workload call with E0599. Repeat
with the public view and with a nested observer once [stage views](#observer-bindings)
are available. Keep capacity readable in the negative cases.

**Reader backpressure.** In 20 Rust 1.89 runs, a real typed queue
and `stream::connect` with `Map::owned` both held B until A was
read. Cancelling instead prevented B's start. The probe used a
one-slot map, one-slot queue and source reads to witness refill
on all five bindings. Two inline controls saw one handler start
on the first wait poll for a typed queue and zero for a directly
attached map. The latter had taken the item.

Repeat on the observed typed queue with only A and B and the same limits.
Check the settled states below. Sample between take and first
poll only where a gate is available. Preserve normal polling.

| State | Queued | Running | Estimated outstanding |
| --- | ---: | ---: | ---: |
| A running, B queued | 1 | 1 | 2 |
| A exited, result unread | 1 | 0 | 1 |
| Read A, B taken before first poll | 0 | 0 | 1 |
| B running | 0 | 1 | 1 |
| B exited or discarded | 0 | 0 | 0 |

During transfer a sample may miss B or count it twice. The next
settled read must agree with the table without another stream event.

Force exit or discard before the sender resumes. Use a directly
attached map stopped in `BeforeAdmission` as a control. Separately
stop a spawned typed queue during its guarded input poll. Expect
one take and zero admissions
for that item. Separately overlap two job exits with a read, finishing
one and cancelling the other. Check the next settled counts and
[terminal dispositions](#stream-observation) against IDs. Late
confirmation cannot recreate work. Use controlled polls inline for
reachable states and gates on all four spawned bindings.

#### Stream observation {.verification .validation}

Validate [stage accounting](TRACEABILITY.md#stream-observation).
Compare each report's counters with independently recorded item IDs and
task exits. Interrupt and resume a read to check admissions.
Distinguish queue and processing limits
by holding the queue full with a job running. On spawned executors also
pause a job before it starts and let it finish while delivery is paused.
Read settled counts at each point without consuming the result. Inline,
poll to advance the job and check the counts before and after delivery.

| Event | Completions | Deliveries | Skips | Discards |
| --- | --- | --- | --- | --- |
| Stage yields a value or item error | 1 | 1 | 0 | 0 |
| A filter finishes and omits the item | 1 | 0 | 1 | 0 |
| Stage yields a spawned panic from before return | 0 | 1 | 0 | 0 |
| Stage yields a cleanup panic after a handler return | 1 | 1 | 0 | 0 |
| Shutdown discards that unread task failure | 1 | 0 | 0 | 1 |
| Shutdown releases a job before start or during execution | 0 | 0 | 0 | 1 |
| Shutdown releases a completed result before delivery | 1 | 0 | 0 | 1 |

Hold a ready result with zero estimated work. The map slot stays
occupied until delivery or discard. After cleanup, check zero waiting
jobs, running jobs and retained results.
Each admitted ID must appear exactly once in deliveries, skips or discards.
A plain map has no skips. Filter four items with one match, one intentional
skip, one delivered error and one interrupted job. Check two deliveries,
one skip and one discard. Exclude records still upstream. Interleave a
second report with the same tag. Check each application's counts
while one finishes and the other waits.

- Repeat the identity pipeline measurement on the plain path with
  observation support available. Require zero allocations. Measure
  views with `IgnoreEvents` separately.
- Compare recording on and off
  for the same reads, starts and outcomes. Compare releases and exits
  after cancellation and after owner drop.

Drive more distinct keys than there are partitions. Check that the
destination label count never exceeds the configured set. Separately
hold two map slots, one full queue slot and one blocked send. Release
one result, then observe the next take and refill. Verify one delivery
even when the spawned reader acknowledges it with a receipt.

##### Resume a stalled HTTP report {#observed-report .verification .validation}

Use the [HTTP example](../crates/tests/cgp-concurrency-tests/examples/http_logs/report.rs)
as a control. Its two maps already propagate decode errors. In a
separate run connect `Map<Decode>` to `Map<ToSample>` with one queue
slot and a consumer limit of one. Use the same input and `Accumulate`
fold, including a malformed record. Check the report totals agree.

Interrupt a wait with A unread. A has left the map and counts as
one stage delivery, zero running jobs and zero reader deliveries.
Check that B has not started processing. Inline, the producer can
still be waiting to refill the slot. A spawned producer can already
have queued B. Resume the reader and include A in the fold exactly
once. Check that B can proceed. Keep the two-slot job test above
separate. A result still occupying a map slot and one already yielded
to the connection must give different readings.

##### Count handler completions with identical caller errors {#completion-origin .verification .validation}

The Rust 1.89 probe crossed a value, an item error and a panic before
return with successful and panicking cleanup. Its 18 runtime cases
covered destruction of the handler future, `TaskResult::finish` and
destruction of the tracked task. A cleanup panic replaced either return.
The first panic survived a second panic. Each value was released once.
Another 24 cases exercised the real spawned `Map` on all four bindings.
When the handler future returned and its destructor panicked, the
probe counted a return and the reader received the raised task error.

In v0.15 run two jobs on each Tokio and Smol local and worker binding.
One returns an item error. The other panics before returning. Have
`CanRaiseError` produce the same caller error for that task failure.
Check [the distinction](DESIGN.md#outcome-origin) with an independent
return counter. Neither error needs to be cloneable.

| Delivered error | Handler completions | Deliveries |
| --- | ---: | ---: |
| Returned by the handler | 1 | 1 |
| Raised from a panic before return | 0 | 1 |
| Raised from cleanup after returning a value or error | 1 | 1 |

Gate the first pair and release in both orders. Separately inject the
late failure with runtime `std` and unwinding. Check one disposal of
the superseded value or error and no second disposition. Keep final
counts provisional through cleanup. Drop the unread failure and expect
one completion, one discard and zero deliveries. Compare the same
caller errors with recording on and off. Inline, check
the returned error and let a panic unwind to the caller.

Reuse these cases for [pool waiters](#job-outcomes) in v0.16 and
[failure reports](#diagnostic-checks) in v0.17.

##### Distinguish stage delivery from a reader take {#delivery-boundaries .verification .validation}

Rust 1.89 ran a real `Map::owned` inside `stream::connect` inline and
on Tokio and Smol local and worker bindings. Each run interrupted a
read and repeated `wait()` with the source open. A value and an item
error arrived in either order. The first was read. The second was
read, cancelled or left to owner drop. In 30 runs, 60 map yields
gave 40 reads and 20 disposals. In 15 nested `stream::Queue` runs,
the last handler saw all 15 intermediate handoffs. Callers read five
results and left ten to cancellation or drop. These probes used
fixture values and drop witnesses.

Repeat with [observed stages](TRACEABILITY.md#stream-observation)
and ordinary items, including with `IgnoreEvents`. Close input after
one take. Hold the result unread and interrupt two waits. Require
stable [input totals](#final-counts), one map delivery, no map discard
and `delivery()` showing one unread, zero reads and zero discards.
The output is still unfinished. Repeat with an item error.

| Next action | Final reader deliveries | Final connection discards |
| --- | ---: | ---: |
| Resume the read and drain | 1 | 0 |
| Cancel and await exit | 0 | 1 |
| Drop the owner and drive cleanup | 0 | 1 |

Read the view during disposal and require `finished` to stay false.
After cleanup require zero unread and stable totals through the
retained view. Pause a sample across the last disposal. Any sample
marked finished must contain the final counts. Repeated waits,
receipts and EOF add nothing. In a nested run, require one
inner delivery in every row. Also skip an input upstream of the slot
and check that the skip creates no reader delivery or discard.

##### Bind an observer per application {#observer-bindings .verification .validation}

A Rust 1.89 probe ran two interleaved nested queues with one tag,
one `FilterMap` and two instances of the same `Map`. Plain, counters
only and `UseField` recording gave 30 successful drains across five
bindings. Each run cloned the application zero times inline and three
times when spawned. Spawned owners drained after setup application
drop. Retained views outlived the recorder. Wrong view types and a
recorder borrow across setup drop failed to compile. The probe passed
a typed view to the recorder at nested setup and carried counters in
fixture items. The facade must supply the state internally.

**Nested keys.** In another Rust 1.89 probe the application implemented
`HasField` only for the original map and queue keys. Leaving `UseContext`
on either changed enclosing queue failed to compile. With
[`UseField<Original>`](DESIGN.md#observation-wiring) at both levels,
three maps and two nested queues each read their setting once. The
plain, wrapped queue and wrapped map cases drained on all five bindings
with queue capacities two and three. A fixture guard
on the prepared pipeline gave [final zeros](#final-counts) on unpolled
drop. A second run attached and processed the input.

**Direct queue.** Compile [the proposed start call](DESIGN.md#observation-wiring)
with `IgnoreEvents` and no recorder field. Pair it with a failing
rustdoc example that passes a different stage's view. Drop the setup
application on each spawned binding and drain. Compare clone counts.

**Recorder and nesting.** Use `#[derive(HasField)]` and
`UseField<Symbol!("metrics")>` to forward an owned event through
`Computer`. Check the recorder’s `CanCompute<Code, Event, Output = ()>`
binding with `check_components!`. Reject a missing event or wrong tag.
Leave plain stages usable without observer fields. Keep the wrapped
stage’s limit getter and original tag in `PipeHandlers`. Repeat with
`UseContext` and `HasField` keyed by the original map and queue types.
Nest an observed queue inside a second queue. Give each a distinct
capacity and count one read of its original key. Exercise borrowed
attachment inline and owned attachment on all four spawned bindings.
Start two runs on one application and tag. Drop the setup application
immediately on spawned bindings. Fill one and drain the other first.
Compare results and shutdown for plain queues, `IgnoreEvents` and a
recorder. Require one setup event per observed stage and run, including
before an unpolled drop. Check attachment, interrupted reads and repeated
waits add no setup events. Require no extra application clones.
After both spawned owners exit, verify recorder release with views
retained. Repeat with routed outputs as they become observable.

**Processing stages.** Repeat the key checks with an observed map
inside both queues. Check `progress()` on a directly started stage
with events disabled. Capture one view per nested observed stage at
setup. Hold the second of two identical maps running after the first
returns. Read both views without another poll. Expect running counts
of zero and one and completions of one and zero. Finish a peer run
without changing either reading. Reject a view for a different stage
type and a raw queue's attempt to read processing progress. Check a
skip, a value, an error and drain. Run the same map, filter, filter-map and
queue inline with a borrow, locally with `Rc` and on workers with
transferable state. Use
the existing [HTTP application](../crates/tests/cgp-concurrency-tests/examples/http_logs/app.rs)
wiring for executor and runtime selection. Reject a non-transferable
recorder only where it crosses a worker boundary. Check the `no_std`
facade on Rust 1.89 with CGP v0.8.0.

Compare the plain map, `IgnoreEvents` and recorder. Extend the existing
[paused executor](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership/connected/paused.rs),
[selection](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/selection.rs)
and [connection cancellation](../crates/tests/cgp-concurrency-tests/tests/dispatch/connection/cancellation.rs)
cases with independent event counts. A source read cancelled in
`BeforeAdmission` starts no job. Gate spawned work before its first
poll and after exit but before delivery. Check isolation across
application instances and runs.

### Worker pools and load balancing

[Feed intake](#balance-checks) · [Worker selection](#policy-checks) ·
[Key affinity](#affinity-progress) · [Shutdown](#worker-pool-shutdown) ·
[Admission races](#pool-admission-races) · [Startup](#pool-startup) ·
[Worker loss](#pool-failure-checks)

#### Balance a live job feed {#balance-checks .verification .validation}

Validate [stream load balancing](TRACEABILITY.md#stream-balance) using
two feeds sharing one fixed pool. Use independent render jobs for the
load comparison and [successive revisions](#worker-pool-shutdown) for
key affinity. Exercise Tokio and Smol local and worker
execution. Pool workers require owned tasks. Inline checks cover
the upstream pipe, selector and load comparison. Reject the wrong pool group
at compile time. Use the same handler for all three policies.

Compile the proposed [feed and policy types](DESIGN.md#load-balancing).
Pass a native stream and then the result of `Prepare::stream` from
a tagged map, filter and queue. [Check preparation errors and positions](#typed-balance)
and [interleave direct jobs](#unified-submission). Vary map limits, queue capacity,
pool capacity and feed limit independently. Reject a worker ID from another group and
a zero limit. Use one submitter for two runs. Keep direct waiters
usable while a feed stops.

1. Feed three jobs at limit two. Hold the first and finish the second.
   The third stays unread until the second outcome leaves the run.
   While it is unread, let a second feed or direct caller use spare
   worker capacity. Check one refill after delivery.
   Drain on EOF. Repeat with the second submission pending. Collect the
   first outcome, refuse the second and verify the third stays unread.
   Repeat with the first outcome delayed until after refusal. Cancel
   and drain accepted feed results. Drop a separate run with work
   pending and accepted. Count the withdrawal, accepted job exit and
   abandoned result independently. A second feed still progresses and
   a [direct waiter](#worker-pool-shutdown) transferred before drop
   still collects its own job's outcome once.
2. Hold the first result to delay collection. Record refusal of the
   second submission before cancellation, then reverse the order.
   Expect one returned job or one withdrawal respectively, with zero
   starts. Repeat after acceptance and check one pool-owned job and
   one outcome. Leave the third input unread in both pre-acceptance runs.
3. [Start graceful close](#closing-intake) with the feed pending on
   an idle source. Require a wake before inbox closure. Repeat with
   a ready item before repolling.
   Leave it unread, drain prior results and report pool closure.
   [Check collection](#balance-api) on all five endings. Repeat with
   a [lent route output](#route-balance-checks) and
   [close inside the read](#intake-boundary).

Count reads at the balancer's immediate input. Lend a pinned upstream
map and resume at C after refusal of B. With an embedded queue, count
prefetched raw inputs separately. Keep a separate connection owner in
another run and observe a producer failure through its wait after EOF.

##### Start from a native stream and collect the end {#balance-api .verification}

Rust 1.89 ran the existing `PipeHandlers`, `Map`, `Filter`, `FilterMap`
and `Queue` via `StreamPipeline::stream` inline and on Tokio and Smol
local and worker bindings. A bounded model inbox and reply waiters
stood in for the pool. All five upstream modes passed lazy intake,
a skip, a value, an item error and reversed replies. Incompatible
job types, a foreign submitter and an optional selector output failed
to compile.

With controlled native inputs, `take_until` before sequential submission
woke an idle feed on inbox closure. The next item stayed unread.
Closure during a held submission preserved that job for refusal.
Earlier accepted work drained in both cases. Empty candidate samples
skipped ranking. Nonempty borrowed samples returned a typed ID,
resolved load ties in sample order and rejected an ID outside the set.
The [graceful close probe](#closing-intake) covers the interval
before the inbox closes.

Through the public pool, call `take_outcome` before polling, while
an outcome waits and after the last result but before stream EOF.
Require `None` with no reads, admissions or discarded results. After
EOF collect exhaustion, closure, refusal, cancellation or position
limit exactly once, then `None`. Compare a refusal with direct
submission of the same job. Only the feed adds a position.

##### Stop intake when graceful close starts {#closing-intake .verification .validation}

A Rust 1.89 model held a worker lock after the final open check.
It compared four guards on `take_until` over seven source and
submission schedules on each of the four spawned bindings. The
competing claim succeeded once and drained in all 112 cases.

| Guard | Result while the inbox was still open |
| --- | --- |
| Inbox `closed()` alone | Missed the start of close. Consumed a newly ready item and returned it as a refusal. |
| Check the closing flag on each poll too | Preserved the item on repoll but left an idle feed asleep. |
| Listen for changes and recheck the flag | Woke on close and also on an unrelated capacity change. |
| [Child token](DESIGN.md#close-worker-pool) | Woke on close, skipped the extra poll and left owner stop unset. Capacity changes caused no wake. |

Repeat through the public feed. Start closing before the first poll
and while idle. Gate a winning claim on the worker lock. Require a
wake for the idle feed and zero further source polls while held.
Make an item ready before repolling. Recover it from the lent source.
Drain earlier results and collect pool closure once. Release the claim
and verify its turn, outcome and worker exit separately.

Start closing [inside the input poll](#intake-boundary) for an item,
EOF and `Pending`. A yielded job retains its position until refusal
with zero policy calls. Separately hold a submission already underway.
Check both sides of the final open check. With [feed cancellation](ROADMAP.md#stop-feed),
withdraw the job before refusal. Verify owner drop also stops intake and worker loss
allows surviving workers to drain. A graceful signal alone never
cancels a job.

##### Recover a routed feed when the pool closes {#route-balance-checks .verification .validation}

A Rust 1.89 model linked a caller-driven CGP selector, bounded
channels, sequential submission and `buffer_unordered(2)`. A real
spawned task gated the first reply. Clearing only the pinned intake
through `get_pin_mut` released the pending call synchronously. All
four cases passed on Tokio and Smol local and worker executors.

Lend a one-slot route reader. Accept A into the pool, suspend B before
enqueue, queue C in the route and block the router on D. Keep E unread.

| Action | Observed outcome |
| --- | --- |
| Close the pool, poll to record B's refusal, then cancel | Drain A. Recover B with position 1 once. |
| Request cancellation twice before closure | B released once before repolling. A drained. No returned B. |
| Drop the feed | B released once. A finished without a reader. |
| Close before reading A | Report pool closure. A stayed queued and the blocked router returned B on receiver close. |

In the first three cases, end the feed's borrow and close the reader
before taking C. Collect D through the router, drain C once and
resume at E. The other route output delivered independently.
Cancellation before first poll left the source untouched. Starting
at `u64::MAX` returned that position and left the next item unread.
Cancelling after `PositionLimit` was recorded preserved that outcome.

Repeat with the public [balancer](TRACEABILITY.md#stream-balance)
and [router](TRACEABILITY.md#stream-routing). Also cancel before
the first poll, during key extraction and after a recorded end.
Check zero extra reads, immediate release without another poll and
one outcome for each accepted job with a retained waiter.

##### Follow a prepared revision to its result {#typed-balance .verification}

Rust 1.89 and CGP v0.8.0 ran three open pipelines inline and on Tokio
and Smol local and worker bindings. Each used the existing stages,
a model submitter with two bounded inboxes and a CGP job handler.
Inline drove the handlers together. The other four modes spawned them.

| Input to the model | Observed outcome |
| --- | --- |
| One `FilterMap`, separate `Map` → `Filter` → `FilterMap`, or that pipe with a `Queue` | All 15 runs stayed lazy. Each skipped one item, reported one preparation error and submitted two revisions with affinity. The error at position 1 arrived before success at 0 while the source stayed open. |
| Unkeyed jobs accepting `Result` | An item error reached the inbox unchanged. Identical values returned at positions 2 then 1. |
| Affinity extraction failed on the second job | The first result drained. The model recorded the original job, position 1 and cause. The lent stream resumed at the third item. |

Both a plain job consumer and a plain key extractor failed to compile
against wrapped inputs. Repeat through the public pool in all four
spawned modes. Reorder upstream delivery, restart at zero on each run
and verify positions against immediate input, including a failed job
and a refused job. Check retained positions on cancellation and drain.

##### Buffer only accepted waiters {#balance-composition .verification}

In the [isolated probes](#route-closure-probe), buffering three
submission futures read C while B waited. A separate
`try_buffer_unordered` probe reported refusal of B, then read C
when polled to drain A. Both violate [feed intake](DESIGN.md#load-balancing).

Sequential submission followed by an adapter that ends intake on
refusal and `buffer_unordered` over waiters passed these checks.
Repeat on all four pool bindings.

- Use limits 1, 2 and 4 with one inbox slot. Count the pending
  submission and undelivered waiters together. A job error releases
  its slot on delivery and permits another submission.
- Block submission while an earlier outcome becomes ready. Return
  it immediately. Refuse B, poll through drain and take the refusal
  once. A borrowed input must still yield C next.
- Cancel before and after recording refusal. Check one release or
  one return. Retain accepted outcomes on cancellation. Drop a run
  and verify a peer can still submit and collect its own result.

Check [when the input is released](#feed-release) independently of
when the final result arrives.

##### Yield after repeated lost claims {#retry-progress .verification .validation}

A Rust 1.89 model forced 4,096 losses using a real capacity-one
channel or a simulated stale turn. With only intake and delivery
budgets, one submission made 4,097 attempts in one poll. At feed
limit two the ready first result waited for the second acceptance.
With [`CooperativeReads` inside submission](DESIGN.md#pool-admission),
the first result arrived after 64 attempts with both locks free.
Direct submission yielded and scheduled a wake 64 times. Resuming
accepted once. Dropping at the first yield released the job once.
The current budget is private.

Repeat on all four pool bindings. Start with one worker and two direct
callers competing for the last slot. Add stale turns with round robin,
then repeat with least loaded. Require a wake before the losses end
and every lock available at each yield. In a feed deliver position 0
while 1 retries. Leave 2 unread. Resume to one acceptance, withdraw or
cancel for one release, or close for one refusal with the original job.
Check the position and no turn spent on a loss. With every queue full
and unchanged, require a parked wait without repeated wakes. For
affinity, force lost slots and check one extraction across retries.

##### Yield during ready delivery {#feed-yield .verification}

An inline collector polled 4,096 ready submissions and waiters.
With only the intake budget, `buffer_unordered` delivered all 4,096
in one poll at limits 2, 4 and 128. Limit one yielded after 64.
Wrapping the buffer in `CooperativeReads` yielded at every limit
but hid `get_pin_mut`, needed for synchronous intake cancellation.

The [separate delivery budget](DESIGN.md#load-balancing) passed
eight resume and cancellation cases across those limits. Repeat with
a counting waker and controlled ready waiters. Require a partial drain
and a wake. Resume and compare all positions. Once [feed cancellation](ROADMAP.md#stop-feed)
lands, cancel at the yield in a fresh run. Hold one submission pending and check immediate drop,
no extra read, every accepted position once and an intact lent tail.
Repeat with the public feed on all four pool bindings.

##### Release intake before draining waiters {#feed-release .verification}

In 24 inline cases a gated waiter stood in for accepted job A.
Compare an owned channel, a lent channel and a real inline
`stream::Queue` on refusal, idle pool closure, EOF and cancellation.
After refusal or closure, `buffer_unordered(2)` alone retained the
owned input even past result EOF until the run dropped. Clearing
the pinned intake on end released the input before A finished.
The lent source kept its unread tail. An inline queue already released
its source on normal exhaustion.

Two limit-one checks filled the only slot with A. Pool closure was
observed on the next refill after delivering A. Explicit cancellation
cleared intake immediately. Both left B unread. Repeat with the public
[feed](DESIGN.md#load-balancing) on all four pool bindings. Count one
input drop or one retained tail, one result for A and one terminal
outcome, including the original refused job if any. For spawned input
distinguish the drop request from eventual task exit.

##### Keep job outcomes distinct {#job-outcomes .verification}

Using real `TaskOutcome` values and two model waiters, position 1
arrived before 0 for success, application error, cancellation, panic
and runtime failure. With `TaskFailure` as the application error,
`into_result()` distinguished `Ok(Err(RuntimeFailure))` from
`Err(RuntimeFailure)`. A caller expecting a single `Result` failed to compile.

Submit the [v0.15 cases](#completion-origin) to the pool. A returned
error stays inside `Completed` after successful cleanup. Fail cleanup
after a value and an error. Expect one `Panicked` outcome after cleanup
and a successful next job on that worker. On each spawned binding, require a
[direct waiter](DESIGN.md#worker-pool-ownership)
to yield `TaskOutcome<Result<Output, App::Error>>` and the
[feed](DESIGN.md#load-balancing) to yield the same type paired with
`u64`. Repeat the five cases through both APIs. Cause cancellation
by owner drop and runtime failure by worker loss. Preserve positions
even without an application ID in the outcome. After a returned error
or isolated panic, finish a third job. A refusal returns the job
without a waiter. Check the feed end and pool exit separately.

##### Share one submission operation {#unified-submission .verification}

In the [typed probe](#typed-balance), `submit::<Policy>` compiled
for direct jobs and inside the feed. `HandlerComponent` delegation
let round robin and estimated load share a ranking adapter over
`ComputerRef`. Affinity used the pool's [assignment](#shared-assignment).
An unmapped affinity call and a foreign feed group failed to compile.

One driver controlled two inboxes. Direct and feed calls alternated
workers on each independent cursor. A suspended affinity extraction
ran once per job across a full inbox. A bad ID, a bad index and a
closed send consumed no turn. A direct affinity job and a rotating
job with the same key reached different workers before either replied.

Repeat with [real admission races](#pool-admission-races) on all four
pool bindings. Keep the pool binding fixed while varying feed limits.
Gate the first affinity job. Queue a second job for that key and
require its start to wait for the first job's exit. Switch the second
call to round robin with the peer next. Require it to start on the
peer before release.

##### Make progress across affinity feeds {#affinity-progress .verification .validation}

A Rust 1.89 model used a CGP `Computer` for assignment, one-slot
channels, sequential `then` and `buffer_unordered` over replies.
All 32 cases passed on Tokio and Smol local and worker bindings.
They varied feed limit, direct or second-feed submission, and
resuming or dropping the blocked feed. The channels modeled space
and replies. The pool must also enforce health, closure and turns.

Repeat on all four pool bindings with [real admission](DESIGN.md#pool-admission).
Hold A's worker busy with a full inbox. Lend a stream of A then B to
`Balance`. Keep B's worker idle. Poll through the wait for A several
times. Check one immediate read, one assignment and no spill. Submit
another job for B from a second feed, then repeat with a direct caller.
Require its result before freeing A's slot.

| First feed | Expected progress |
| --- | --- |
| Limit one | Accept A. Leave B unread until A's result is delivered. |
| Limit two | Accept A and hold its reply. Finish B and deliver positions 1 then 0. |
| Cancel or drop before acceptance | Release A once with no start. Resume the lent input at B. |

Keep both rotating turns unchanged. Check immediate reads independently
of prefetch by earlier stages. A paused rotating claim can hold its
own turn. Test [independent claims](#policy-checks) on a peer with
affinity or a different policy. [Feed workflow](TRACEABILITY.md#stream-balance)

##### Submit from a handler {#nested-submission .verification}

Rust 1.89 and CGP v0.8.0 ran 16 real `stream::Map` calls on Tokio
and Smol local and worker bindings. Each outer handler submitted to
one of two model inboxes and awaited a spawned task's reply. The worker
path used `impl_send_handler!`. Two additional caller-driven submissions
used a suspended borrow of `Cell<u8>` and sent the owned job to a worker.

| Boundary | Observed outcome |
| --- | --- |
| Worker, rotation or immediate key | `Cell<u8>` moved successfully. A fresh tag at dispatch and a choice returned with `ready` kept the borrow and non-`Send` marker out of the future. |
| Worker, suspended key | Borrowing a `String` across a yield worked. The same borrow of `Cell<u8>` failed to compile. |
| Local | A suspended `Rc<Cell<u8>>` borrow and a promoted synchronous choice worked. |

Six negative builds rejected the suspended cell borrow, a captured
tag, a local job on workers, a generic `Handler` offered as a `Send`
future, and two promoted choices retaining the tag (one also retained
the cell borrow). Repeat with the public submitter and the
[field-only borrow](#assignment-transfer). Check the complete outer operation.

On all four bindings a gated `FilterMap` with limit two sent revisions
3 then 1 of one article to the model. At limit one they
arrived 1 then 3. In the pool compare actual starts to acceptance
in both orders. Use one submitter for the source-order case.

##### Keep child work runnable during drain {#pool-dependencies .verification .validation}

A [pool](TRACEABILITY.md#worker-pool) model ran six cases on each of
the four spawned bindings. One worker ran a parent CGP handler with
one inbox slot. Submitting to itself with the slot full waited until
close returned the child unsent. With space, enqueue succeeded but the
child could only start after the parent exited. Closing admission left
the parent waiting. A fixture interrupt broke the cycle and the child
then ran once with no waiter.

Calling `PipeHandlers` directly or submitting to an independent
worker both returned 42 for input 41. Closing the parent inbox before
its handler submitted still worked with the target open. Closing the
target first returned 41 unsent. Repeat with both public owners and
gate the parent's submission to force each order. Check that the
parent can handle refusal and both pools drain. Keep the circular
case as a controlled example of an application dependency.

##### Compare worker choices {#policy-checks .verification .validation}

Run both [rotating policies](DESIGN.md#worker-selection) as `ComputerRef`
providers on nonempty borrowed views inline. Count zero calls on
an empty sample and one after a worker becomes eligible. Reject an
optional return or a different group at compile time. Repeated reads
consume no turns. Repeat through direct and feed submission in all
four pool modes, with no exporter. Verify queue and workload samples
against the [same expectations](#load-checks) used before the pool.
Inject a choice outside the sampled set through a test provider. Return
the job once with a selection error, no start and no cursor movement.

Compare a single worker with the three-worker case below. Measure
candidate reads separately from admission. Count lost claims and
include every attempt in submission time.

1. Reuse [A, B and C](#load-checks) with A next. Round robin chooses
   A, least loaded chooses B and neither chooses full C. Deliver B's
   outcome before A exits or input closes. Rotate ties. Interleave
   direct and feed calls and check one cursor per policy per pool.
   Withdrawal, failed claims and keyed work consume no turns. Give two
   callers the same turn with room for both on A. After A accepts one,
   round robin must offer the next to B. Repeat with different sampled
   destinations on the same turn. Reject the stale choice even after
   the cursor returns to A. Hold A's lock and verify a claimant
   releases the policy lock before waiting. Withdraw it without a turn.
2. Give busy A and idle B equal low estimates and A the next turn.
   `LeastLoaded` must break the tie in A's favor
   even if B has less work by admission. Check one acceptance, one turn
   and one outcome. Repeat with A full or closed before the claim.
   A stale estimate must never authorize the send.
3. Let two callers see one free slot and race to claim it. Either may
   win. Before another slot opens only one can succeed there. Give the
   loser two peers with space and unequal settled loads. Require the
   same job ID to go to the peer with the lower estimate. Repeat with
   all queues full. Expect a wait followed by one acceptance per job
   when space opens and no extra source read. Close before the retry
   and recover the original job once without a start or turn.
4. Pause round robin on A. Admit a least-loaded job on B before A
   resumes. Repeat with a job pinned to B. Race both policies and a
   keyed caller for A's final slot. Count one acceptance and advance
   only the winning policy's turn, or neither turn for a keyed winner.

##### Rank one sample per attempt {#ranking-samples .verification}

An inline `ComputerRef` probe compared a fixed policy and a
`UseField` getter against the minimum of (estimate, distance from
the cursor). For each of three workers vary eligibility (available,
full, unhealthy or closed) and outstanding work (0, 1 or 2). Try all
three starting positions. Of 5,184 cases, 2,187 skipped ranking and
2,997 agreed on the winner even after changing the live values.
With one taken job per busy worker, ranking only queued jobs changed
99 winners. These counts describe the fixture.

Repeat with [both submission paths](#unified-submission). Start at C
with C and A tied below B. Choose C, then A after acceptance with the
tie held. Reset to C, exclude C and choose A. Count one workload sample per
eligible worker per least-loaded attempt and zero for round robin.
Change the live scores after sampling. Keep the choice if admission
succeeds. Force a lost claim and check the retry reads fresh values.
For round robin compare the first eligible candidate with a full
rotation on the same fixed inputs. Count no visits past the winner
and one full pass when none qualifies.

##### Check health and capacity together {#health-checks .verification .validation}

Start with default pool settings and no health field. Opt in through
the pool's worker settings. Reject an invalid position with zero spawns.
Configure all workers to require a first pass. Obtain the owner before
publishing any result. Submit immediately and check zero acceptances.
Change the setup settings and confirm this pool still waits. Publish
one pass and admit there. Repeat with only B configured.

Get a publisher from `owner.health()`. Enumerate the fixed group and
publish opposite results for one worker in both commit orders. Expect
the last committed value. Reject a foreign group at compile time and
an out-of-range position at update. Retain the publisher through
close. An update must fail and leave a new pool of that type unchanged.

For both rotating policies and both submission paths, start with no health check,
then gate a configured check’s first result. Fail B with space available.
Choose A. Fail A too and verify a pending submission stops polling until
woken. Publish capacity and recovery in both orders. Require both before
acceptance. Change health between sampling and claiming, then immediately
after acceptance. Only the former can change that job’s assignment.
Also fill B, start a waiting submission and fail B's health check.
Free B's slot. It must remain unavailable until health recovers, even
if a native channel send would now succeed.
Pause admission on A and publish B's failed check. Require the update
to finish before A resumes. Race the same change with a claim on B
and check both orders. [Interrupt a blocked update](#interrupt-admission)
on owner stop and on closure. Unlock and check the health value stayed
unchanged.

While B is unhealthy, pin a job to B and recover A. Require it to wait
for B’s health and space. Close and recover a waiting job. Separately
cancel without another update or timer. Check all four pool modes.

Force each of three changes (space, passing health check, closure)
at each of three points (after sampling but before registration, after
registration but before the first wait poll, after a pending poll).
Use a counting waker and no further update. Expect one acceptance or
one refusal. A cancelled wait cannot claim a later slot. Repeat with
two waiters and one slot. A wake alone cannot admit both.

#### Worker pool shutdown {.verification .validation}

Validate [the shared pool](TRACEABILITY.md#worker-pool)
with two collectors, two workers and one queue slot per worker. Record
acceptance, starts, exits, releases and outcomes independently by job ID.

1. Hold both workers busy and queue B1 on the second. Have both collectors
   use affinity for key A on the first worker. Call the accepted job A1. Withdraw the waiting
   submission. Expect one release, no returned job
   and zero starts even after space opens.
2. Let the first worker take A1. Hold it running and have the same collector
   queue A2 immediately.
   The other collector's submission A3 waits. Let the second
   worker finish B1 while A3 waits. Check worker assignments
   and verify that the idle worker takes no job for A.
3. Transfer A1's waiter and drop its submitter. Poll `owner.close()`
   while A1 runs. Recover A3 with its refusal. Fail A1 and require A2
   to start only after A1 exits. Keep a submitter clone and wait for
   `Ok(())` from close before reading plain results. Collect one per accepted ID.

Repeat with a panic in A1 under unwinding.
Keep B1 active through the failure and verify it still finishes. In a third
run, let A1 exit and A2 start, then close just after A3 is accepted. Check
that A3 runs after A2 and yields one outcome. Also submit to an already
closed pool and verify the original job returns without starting.
[Count policy invocations](#submission-start) separately from job starts.

Before keyed submission is available, run the capacity, closure and
owner-drop cases on one worker with unkeyed jobs. Transfer a waiter
before its submitter leaves and count one outcome. With queue limit
`N` hold one job running, fill `N` slots and block the next submitter.
Assert no second take until exit, including for different keys on that
worker. After exit, gate the next job in the handler and refill the
freed slot before that job finishes. Check the `N + 1` bound against
accepted IDs and actual exits, including when a stale reading shows
spare capacity. Repeat
the [cost comparison](#compare-stream-costs) with one and two submitters
on one worker. Compare occasional reads with a capacity read before
each submission. Keep the wait path and job fixed. Repeat on Tokio
and Smol local and worker executors. Inline execution cannot host
the pool's owned tasks. Check one shared application clone per pool,
local `Rc` state and worker transfer checks. With keyed submission,
run the full workflow and [compare assignments](#shared-assignment).

For pool owner drop, retain
waiters for a completed job, a running job and an accepted queued job.
Keep a fourth submission waiting. Drop the pool owner. Expect the fourth
job back with a refusal, cancellation and zero starts for the queued job,
and a stop request for the running job. Gate its cleanup and check that
its waiter stays pending until exit. Compare the three accepted IDs with
three outcomes, including the unchanged completed result.

Separately have two callers compete for the last slot
with unkeyed jobs. Count one acceptance before another slot opens. Submit
the same key by [direct and feed affinity](#unified-submission) and
compare starts with acceptance order. Rotate unkeyed work across three
workers. Fill one queue, check turns among the other two, then free
space on the first and verify it participates again. Include the
[close](#pool-close-races) and [admission races](#pool-admission-races)
and the [independent queue comparison](#pool-admission-cost).

##### Start submission on demand {#submission-start .verification}

A Rust 1.89 probe counted calls to a CGP key extractor before
it returned its future. Passing that future to `select` with an
already cancelled token gave **one call and zero polls**. The
[owning future](DESIGN.md#worker-selection) deferred the check and
call together. Dropping it unpolled released the job once. Stopping
during extraction returned the original allocation.

Across 15 `Map` calls inline and on Tokio and Smol local and worker
bindings, a closed channel or prior stop gave zero calls. Open
admission gave one suspended borrow of the string field. Wrapping
the extraction in `async { ... }` over the full job failed the
worker proof on a separate `Cell<u8>` field.

Repeat with the public pool in all four spawned modes. Drop an
unpolled submission. Separately close the pool or drop its owner
between construction and first poll. Check one release or one
refusal respectively, zero policy calls, claims, turns and starts.
Use a key extractor that would fail if called. Repeat with
[closure during a feed read](#intake-boundary). Include an open
control and [interrupt a suspended call](#interrupt-admission).

##### Bind the job before the first submission {#pool-job-type .verification}

A Rust 1.89 signature probe used one CGP handler for two inputs
with different reply types. Later use inferred the job and reply.
An idle binding was ambiguous (E0283). Naming the job explicitly
resolved it. Mixing job types in one binding failed to compile.

Repeat with [pool startup](DESIGN.md#load-balancing) on all four
pool bindings. Start and close an idle pool. In a separate run
infer the job from a direct submission and check the same reply
type through a feed. Reject the handler's other input on that pool.

##### Yield between immediately ready jobs {#worker-yield .verification .validation}

In 24 Rust 1.89 cases a spawned driver polled a model worker before
a controlled peer. A bounded inbox held 4,096 ready jobs. Each CGP
handler returned a value or application error under `TaskCompletion`.
On all four bindings a plain loop drained the inbox in one poll.
Both `CooperativeReads` and `Fold` let the peer run after 64 jobs with
the next ID still queued. Resuming drained in order. Signalling stop
at the yield left all 4,032 remaining jobs unstarted. The fixture
checked pending IDs directly. The polling budget stays private.

With the [public pool](DESIGN.md#worker-pool-ownership), gate a worker
before dequeue and fill the same backlog. Require a partial drain,
a wake and a chance to poll the peer before another take. Resume and
check each ID in order. Repeat during graceful close with individual
job errors. Drop the owner at the yield in another run. Require zero
more starts and one cancelled outcome per remaining job after cleanup.
An empty open inbox must park without repeated wakes.

##### Settle jobs when a worker stops polling {#pool-exit-checks .verification}

A Rust 1.89 model used one bounded inbox, result senders and real
Tokio and Smol task handles in local and worker modes. Dropping a
suspended task skipped the code after its await. Guards moved into
the task before spawn and carried with jobs settled every accepted
ID once on all four bindings.

| Schedule | Observed |
| --- | --- |
| Await consuming close | Finished running and queued jobs. Collected results after join. |
| Drop owner before the worker's first poll or after take before start | Cancelled the unstarted job with zero starts. |
| Drop during work, drop unpolled close or drop close during drain | Preserved the finished result, cancelled active work after cleanup and cancelled queued work. The blocked send returned its job. |
| Abort a worker without signalling pool stop | The model classified stranded jobs as lost before anyone joined the task. The aborted task itself reported cancellation. |

On both worker bindings a barrier held a poll while another thread
dropped the owner. Drop returned with the waiter pending. Returning
ready preserved the result. Returning pending led to cancellation
after destruction. Repeat all cases with public waiters and retained
submitters. Drive the executor through cleanup. Check [loss of one
worker among peers](#pool-failure-checks) separately.

##### Close admission and drain workers {#pool-close-races .verification .validation}

Exercise [consuming close](DESIGN.md#close-worker-pool) on Tokio and
Smol, local and worker modes. Use controlled polls locally and barriers
across threads. Reject a second use of the moved owner at compile time.
Check the [two signals](DESIGN.md#close-worker-pool) in both orders.
Graceful close ends intake while the owner stop wait stays pending.
Abandoning close then signals stop. Dropping the owner first wakes
both waits. Repeat with [idle feeds](#closing-intake) once available.

1. Start closing before the final open check, after it but before
   enqueue, and after enqueue but before turn publication. In the
   first case refuse the job. In the others give it space and require
   one acceptance and one applicable turn before admission closes.
   Pause a new submitter during `Closing`. Withdraw it or wake it with
   its original job on closure. No start, turn or extra source read.
2. Hold both worker locks. Release A's, let close pass A, then hold
   A's lock again before releasing B's. Require admission to close
   without revisiting A. Hold both jobs running and gate worker exit
   separately. Close stays pending through both stages and completes
   with plain outcomes unread. See [resource-owning replies](#proxy-drain)
   for the application dependency. Repeat with two independent policies paused
   inside claims on different workers. Settle both turns before
   admission closes.
3. Drop the close future unpolled, while blocked on a worker lock,
   and after inbox closure with a job still running. In every case
   require [owner-drop outcomes](#worker-pool-shutdown), immediate
   closure to later sends and no reopening. Retain the completed
   result and release the running job only after drop returns.

An isolated probe forced 64 retries when close needed every worker
lock at once. The sequential pass finished with the locks available
in turn. Across 1,200 shutdown races the four coordination strategies
accounted for 2,122,833 accepted IDs and 7,200 refusals. The probe used
a borrowed close operation. The [single-worker probe](#pool-exit-checks)
covered consuming close separately. Combine both with real admission
locks in the public pool tests.

With four 32-slot inboxes, mix two keyed submitters with one per
rotating policy, then double the submitters. Over 60 races per case,
p95 time to close admission was 24.3 and 43.1 µs for the sequential
pass, 37.7 and 70.7 µs for acquiring all locks together, and 22.0 and
50.2 µs for one pool mutex. Adding a shared `RwLock` gave 18.7 and
22.5 µs but required a read lock on every claim. Measure drain and
worker exit separately from admission closure.

##### Interrupt admission while a lock is held {#interrupt-admission .verification}

A plain `async_lock::Mutex` wait stayed pending without a wake after
stop and channel closure. In a separate Rust 1.89 model,
`futures_util::future::select` raced the wait against the runtime
token and `Sender::closed()`. All 30 controlled schedules passed.

- Hold the policy lock, force a worker lock retry, hold a keyed
  worker lock, withhold health or fill the inbox.
- Signal stop or closure before polling, after a pending poll or
  together with availability before repolling. Require interruption,
  no send and zero turns. A health recovery alone allowed one claim.

Four more checks interrupted a blocked health writer and a suspended
key borrow with either signal. The health value was unchanged and
the caller recovered the original string allocation.

Repeat with real submissions on both providers and bindings. Count
wakes and recover the same job while the lock holder remains paused.
Repeat with withdrawal. Release the lock and check for no stale
enqueue or update.
Separately let the final check win and apply the [claim races](#pool-admission-races).
Graceful close may wait for the in-flight claim.

##### Release a cancelled wait before cleanup {#losing-wait .verification}

Rust 1.89 probes registered two callers in order with separate
counting wakers. Race the first wait against `CancellationToken`.
Release the resource just before cancellation or after the race.
In six controls covering a mutex, a bounded send and a semaphore,
dropping the losing `Pin<&mut _>` left the peer unwoken until scope
exit. Ending the [wait block](DESIGN.md#pool-admission) first let
one release wake the peer in all six cases. A suspended `HandlerRef`
also kept its input borrowed after dropping that reference. Returning
the owned input failed to compile until the pinned future went out
of scope.

With `buffer_unordered(2)`, keep A's waiter pending and block B
on the lock ahead of a peer. Retaining intake stalled the peer in
both orders. Replacing only intake through `get_pin_mut` released B
once and woke the peer before A drained. A delivered once. C stayed
unread. Repeat on each pool binding with direct withdrawal and
[feed cancellation](#balance-checks). Keep the cancelled feed unpolled.
One unlock must suffice for the sole remaining eligible submitter
to progress. Require zero starts or turns for B.

##### Race admission with wake-up and owner drop {#pool-admission-races .verification .validation}

Isolated Rust 1.89 tests used real bounded channels, `async_lock::Mutex`,
`event_listener::Event` and the runtime's `CancellationToken`. Barriers
paused a submitter while another thread dropped a two-queue owner.
The model recorded enqueue, turn and cancellation separately.
In a separate case, drop returned with both inboxes closed while
a claimant held the admission guard and a running job remained paused.
On resumption the claimant recovered its job and the running job
reported its outcome after exit.

| Where the submitter paused | Observed outcome for the second queue |
| --- | --- |
| Before the final stop check | Refused with the original job |
| After the check until both queues closed | `Closed` returned the job |
| After the check until only the first queue closed | Enqueue won on the second queue. Cancelled once. |
| After enqueue, before updating the turn | Accepted and cancelled once, even before the sender resumed |
| After unlocking, before worker notification | Accepted and cancelled once. The late notification added no work. |

An empty inbox observed during closure could still receive the racing
send. A parked native receiver's waker ran inside `try_send`. An
explicit notification after unlock let the waker observe the updated
turn. An active receiver took the job and published its result before
the sender recorded the turn. A competing claim waited for the guard
and saw the new turn. Deferring a wake alone cannot order a take.

Repeat on the [planned pool](DESIGN.md#pool-admission) with Tokio and
Smol local and worker bindings. Use controlled polls on one thread and
barriers across threads. Start with one inbox. Add the staggered close
and competing turn when multiple workers are available. Pause all
dequeues. Give direct and feed callers the same [round-robin sample](#ranking-samples)
with one slot left in the pool. Require one acceptance, one turn and
one pending job. Repeat without a recorder or exporter.
Recheck [ordinary queue waits](#queue-capacity-and-reads)
and [route shutdown](#router-shutdown) independently of the pool.

1. Hold a claim at each point above. Also hold a running job and
   pause the claimant inside admission. Require owner drop to return
   before releasing either. Reject later submissions. Match
   every unwithdrawn ID to one refusal with zero turns, or one accepted
   outcome and one applicable turn. Check the last cancellation drain
   reaches closed and empty. Gate after take and before start, then
   reverse the order. Expect zero starts or an outcome only after exit.
2. Park a worker with a waker that attempts to reenter admission.
   Verify notification follows unlock with the turn committed. Let an
   active worker take and finish before sender confirmation. A competing
   claim must see the committed turn. Preserve one outcome and never
   start a job twice.
3. Publish data, space or closure before registration, between registration
   and recheck, and after a pending poll. Require progress without another
   change. Let A and B have keyed waiters and free only B. B must wake
   even when A registered first. Repeat the [health cases](#health-checks).

##### Compare admission across independent queues {#pool-admission-cost .verification}

On December 22, 2026 a Rust 1.89 release probe on arm64 macOS 27.2
used `async-channel` 2.5.0, `async-lock` 3.4.2 and `event-listener`
5.4.2. Each producer thread sent 16,384 IDs to its own worker thread
through a 32-slot queue. Keep destinations fixed to isolate contention.
Use native channel waits for the first row. The others use private
`try_send` and `try_recv` with separate data and space events per
queue. Each guarded send increments a counter on acceptance. Verify
counts and per-queue ID order outside timing.

Warm up and rotate the variants. Report median elapsed ns per item
across all queues over 24 drains. The last three columns use four
queues. Measure p95 from send attempt to receipt, including waits,
in 12 separate runs and report the median run p95.

| Guard and wait path | 1 queue | 2 queues | 4 queues | M items/s | CPU ns/item | p95 µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Native channel | 166.7 | 110.3 | 95.0 | 10.52 | 506.3 | 18.67 |
| Deferred notifications alone | 185.9 | 113.9 | 97.5 | 10.25 | 510.0 | 15.21 |
| Pool mutex on send | 188.6 | 124.4 | 172.3 | 5.80 | 779.2 | 10.35 |
| Worker mutex on send | 190.5 | 116.5 | 101.5 | 9.86 | 537.5 | 16.10 |
| Pool mutex on send and take | 196.3 | 334.8 | 629.1 | 1.59 | 2,995.4 | 136.48 |
| Worker mutex on send and take | 192.7 | 118.2 | 118.8 | 8.42 | 607.2 | 20.94 |

At four queues a shared mutex on both operations took 3.65 times as
long per item as guarding sends alone. Worker-local locks improved
throughput but did not coordinate policy turns. In separate four-queue
trials, a shared `RwLock` reduced elapsed ns/item from 172.8 to 123.4
when all submitters only read state. With two senders reading state
and two updating a turn counter it increased from 194.3 to 247.7.

With rotating policies, worker locks alone lost a turn when two
different workers accepted against the same cursor. In 24 drains of
16,384 jobs split equally between round robin and least loaded,
median elapsed ns/job was 777 with a pool mutex, 633 with policy
first and 786 with worker first. With only round robin, policy first
took 688 versus 617 for the pool mutex. Keep both workloads.

##### Compare queue capacity and feed limits {#pool-limit-cost .verification}

In a separate probe on the same host, four submitters each sent 2,048
jobs to four workers. Two used distinct keys, one used round robin
and one used least loaded. Direct calls measured inbox capacity.
Simulated feeds also collected a receipt per job. Compare rows within
each group. Report medians over 18 rotated runs for elapsed time and
18 separate runs for latency from submission to receipt by the worker,
including the wait for feed capacity.

| Caller and admission | Slots per worker | Limit per feed | Elapsed ns/job | p95 µs | p99 µs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Direct, pool mutex | 32 | — | 365 | 11.7 | 22.2 |
| Direct, policy first | 32 | — | 231 | 25.3 | 36.6 |
| Direct, policy first | 16 | — | 294 | 14.4 | 20.9 |
| Feed, policy first | 32 | 256 | 220 | 45.6 | 54.2 |
| Feed, policy first | 32 | 16 | 294 | 17.1 | 26.3 |
| Feed, policy first | 32 | 8 | 459 | 15.5 | 21.2 |

Reducing either limit cut mixed-workload tail latency at a throughput
cost. With all callers pinned to one worker, halving the inbox to 16
raised direct p95 from 10.3 to 12.3 µs. These are workload examples.
Choose limits from application measurements.

Repeat with real handlers on all four spawned bindings and one, two
and four workers. Compare independent keys, a hot key and mixed traffic.
Hold one limit fixed while varying the other. Report throughput, CPU
time per job and p95/p99 including backpressure. Separate selection,
failed claims, wake-ups and time in the inbox. Verify job IDs, order
and turns outside timing.

##### Isolate a job panic {#job-isolation .verification .validation}

On all four [spawned bindings](#pool-exit-checks), calling
`TaskResult::finish` alone let a handler panic end the worker.
Tracking each call with `TaskCompletion` let the same worker run
the next job after an application error or a panic in construction,
polling, destruction or final cleanup. A poll panic survived a second
panic in destruction. Destroying a pending tracked future before
collecting its outcome also exposed its cleanup panic. A separate
spawn per job isolated the same six completed cases.

| Binding | Direct | Tracked in worker | Spawn and join per job |
| --- | ---: | ---: | ---: |
| Tokio local | 18 | 50 | 438 |
| Tokio worker | 19 | 52 | 386 |
| Smol local | 20 | 46 | 311 |
| Smol worker | 19 | 47 | 298 |

Values are median ns per ready successful handler call, Rust 1.89
release on arm64. Rotate the three paths over two warm-up and 13
measured batches of 2,048 serial calls each. Each executor used one
driver. These numbers exclude admission, contention and panic costs.

Repeat under unwinding through the public pool. Distinguish application
error from task panic. Require one outcome after cleanup, admission
still open and a successful follow-up on that worker. Repeat during
graceful drain with the follow-up already queued. Drop a waiter and
check cleanup still runs.

**Custom providers.** A separate Rust 1.89 host fixture disabled both
bundled providers and delegated local and worker spawning through
`UseRuntime` to custom bindings over `async-executor`. With runtime
`std` off, each passed a value, an application error, abort before
and after first poll via `TaskControl`, and another success. A poll
panic escaped to the fixture. Importing `TaskCompletion` failed with
`E0432`. Enabling only runtime `std` made that import work. Each
binding passed the same five cases plus six isolated panics and
one pending drop without a cleanup panic. The latter returned
`RuntimeFailure` from `finish(None)`.

The fixture selected the two paths itself. In v0.16 compile the
[same job path](DESIGN.md#job-boundary) in two isolated builds so
another dependency cannot enable runtime `std` accidentally. Run
the [public pool](TRACEABILITY.md#worker-pool) with both custom bindings.
Check one spawn per worker, local `Rc`, worker transfer and identical
ordinary outcomes.
Drop the owner and separately lose a worker during a suspended job.
Expect cancellation and runtime failure respectively. With runtime
`std` and unwinding, preserve a cleanup panic in either case.

##### Discard an unclaimed reply {#unclaimed-reply .verification}

After `TaskCompletion::finish`, a one-slot reply channel carried a
success or application error whose destructor panicked. Drop the
waiter before publication or with its reply buffered. Raw drops
unwound in all four controls. Discarding the refused or buffered
outcome through [`TaskOutcome::discard`](DESIGN.md#job-boundary)
contained all four panics and returned the held permit exactly once.

Repeat under unwinding on all four pool bindings. Hold an earlier
job, accept a second and drop its waiter before it starts. Release
the first. Check one start, exit and discard for the second. Repeat
after publication. Require no panic escaping drop, a successful follow-up on
the same worker and a clean close. For a live response, check the
[transfer permit](#response-ownership) through relay cleanup.

##### Start the group or roll it back {#pool-startup .verification .validation}

A Rust 1.89 model ran nine schedules on each Tokio and Smol local
and worker binding. It used real fallible spawns, controlled worker
exits and a gate before draining. All 36 passed. The refused future
also ran its drop guard. Counting drops as admitted workers would
have misreported a refusal as worker loss.

Repeat through the [pool](TRACEABILITY.md#worker-pool). Check the
typed ID and cause. Count attempts, admitted handles and releases
separately. Gate rollback while checking that startup stays pending.

| Schedule | Expected result |
| --- | --- |
| Drop unpolled or supply invalid settings | Zero spawns. Only the invalid start returns an error. |
| Refuse the first or second spawn | Return its ID and `SpawnError` after draining earlier handles. |
| Lose the first worker and refuse the second spawn | Report the first worker's ID and task failure. |
| Lose a worker after both spawns, before opening | Roll back the group. No usable submitter. |
| Drop during rollback after refusal or loss | No admission. Drive cleanup and count each release once. |
| Lose a worker immediately after opening | Follow the [running pool rules](#pool-failure-checks). |

Use a controlled provider for the spawn ordering. Fallible spawn is
synchronous. The fixture's gates do not require new production yields.

##### Race worker loss with a claim {#loss-during-admission .verification .validation}

A two-inbox model forced five claim timings, both closure orders,
both targets and worker abort or panic across four spawned bindings.
Of 160 claims, 80 returned the original job, 40 stranded jobs
reported runtime failure and 40 drained on the peer. The fixture
used real task handles and bounded channels. A hook issued the
overlapping send between closes. Turn publication was modeled.

Repeat with [pool admission](DESIGN.md#pool-admission) before and
after adding rotation. Keep the owner idle. Pause before the last
open check, after it until both inboxes close, between closures,
after enqueue before turn publication and after publication.
Require refusal if the check sees loss or the target has closed.
Otherwise verify a single acceptance and outcome, even when the
worker exits before sender confirmation. Count turns only for
accepted rotating jobs. Confirm the original handle failure on close.

##### Distinguish job failure from worker loss {#pool-failure-checks .verification .validation}

Before [rotation](ROADMAP.md#rotate-workers), exercise the group
with two controlled workers. Hold accepted work on the first and
lose the idle peer. Close waits for the survivor and reports the
peer's ID. Use a single busy worker for stranded jobs. Once rotation
lands, repeat with jobs on both workers through public submission.

A two-worker version of the [lifetime probe](#pool-exit-checks)
aborted one worker, then repeated with a panic outside the job.
On all four bindings its exit guard closed both inboxes. The waiting
submission got its job back. The lost worker's running and queued
jobs each reported loss once. A gated survivor finished its accepted
job. All three results arrived before either handle was polled.

On all four bindings a consuming close model drained an aborted idle
worker and a gated peer. It returned `Err(TaskFailure::Cancelled)`
only after peer exit. This was an explicit task abort. In the pool,
panic a worker outside a job. Require `RuntimeFailure` for stranded
jobs and the worker's own `Panicked` failure on close. Then
lose an idle worker unexpectedly. With no job waiter, check
the handle's failure through close. Fail two workers with distinct
causes in both orders. Report the typed ID and unchanged failure of
the first in pool order after both exit, including with no job waiter.
An isolated job error or caught job panic alone leaves close successful.

After [startup](#pool-startup), lose a worker with one running job,
one queued and one waiting.
Keep the owner unpolled. Require admission to close, the waiting job
to return and each accepted ID to settle once. Preserve completed
results, report task failure for stranded work and drain a surviving worker. Repeat
with an individual job panic and verify the worker can take another
job. Use controlled task providers in both local and worker modes.

Race owner drop and loss in both orders. A two-inbox model retained
one stop decision per exiting worker. In the pool, pause between
recording loss and settling the first job. Drop the owner. Require
task failure for the lost worker's stranded jobs and stop for its
peer. Reverse the order and require cancellation for unresolved work.
Preserve actual results and cleanup panics. Count one outcome per ID.

### Task diagnostics

#### Diagnose a failed HTTP report {#diagnostic-checks .verification .validation}

A Rust 1.89 fixture used the [report's decode pipe](../crates/tests/cgp-concurrency-tests/examples/http_logs/report.rs)
and a CGP `ComputerRef` to distinguish malformed input from a failed
read. An application error and a simulated task failure gave identical
caller errors and distinct records. `UseField` forwarded owned events
to a `Computer` returning `()`. A full sink and a closed sink each
added one local loss. Export failure remains a separate check.

Validate [diagnostics](TRACEABILITY.md#diagnostics) with two reports
using the same tag. Keep raw lines out of default records, verified by
a unique marker. Count `Issue::Malformed` and continue. Fail the next
read with `BrokenPipe`. Inspect the in-memory run, stage, item and cause.
Return `Issue::Read` with the original error kind. The peer finishes.
On spawned bindings, repeat with an unwinding panic and preserve
`TaskFailure` in `Issue::Task`. Inline panics unwind to the caller.
Replay the [first two identical errors](#completion-origin). Require
distinct origins, unchanged caller errors, two deliveries and one
handler completion. Separately report a panic after return as one
task failure with one completion and one delivery. Compare the
[pool outcomes](#job-outcomes) before and after enabling diagnostics.

#### Follow a task through cleanup {#trace-checks .verification .validation}

Link the failure log to the submitting parent on all five bindings.
Interleave two runs across an await and verify their parents after
resumption. Interrupt a read and resume it. Trace one delivery.
Record one trace ending per run on success, error, cancellation or drop.

On the four pool bindings, construct a direct submission under parent
A, first poll under B and retry under C. Require one capture of B.
Drop a second submission unpolled and check zero captures and job
records. Repeat through a feed with its item parent active on first
submission poll. Use a local `Rc` recorder with a worker pool.

Submit two revisions under one tag from different runs to the same
worker. Let it take the first before its submitter resumes. Force
the second to retry with its original parent.
Suspend the first job, then fail it. Repeat with an
unwinding job panic. Check the first parent through cleanup and the
second parent on every poll of the next job. Check no job parent is
active between calls. Inline has no persistent pool worker.

Cancel a connected run, await cleanup and drop its owner. Separately
drop a map with work pending. On spawned bindings gate task exit after
an abort request and observe both events in order. Inline cleanup is
immediate. Late exit records retain the original run ID and never
close its trace twice. With exit gated, the trace can already have
ended while [final counts](#final-counts) are still unavailable.

#### Choose what leaves the application {#export-checks .verification .validation}

Give two instances of one application type different log filters and
opposite sampling settings. Inject the same failure and inspect each
subscriber. Compare logs only, traces only, both and neither using an
in-memory exporter. Have both applications submit through one pool
with a third recorder. Require intake and delivery at the submitting
feed and execution and cleanup at the pool, each under its own
settings. Match the parent across records. Disable each sink in turn
and check that the other applications keep their settings. Submit from
a local feed with an `Rc` recorder to a worker pool.

Repeat [stage accounting](#stream-observation)
on all five bindings and [worker selection](#policy-checks) on all four
pool bindings. Replay fixed inputs, samples and interleavings. Expect
identical counts, choices, results and cleanup, including without any
subscriber. Stall a bounded sink, reject one record while full and
another after close. Fail a separate export after successful enqueue.
Require three local losses and zero in a peer. Complete submission and
shutdown without waiting for export. Keep `Rc` recorders local and
require transfer only when the recording operation crosses threads.

### Adapters and applications

#### Adapt named results {#named-result-checks .verification .validation}

An inline Rust 1.89 caller used a tagging handler after each producer
and an ordered `Struct!` join. Before adding a [general adapter](TRACEABILITY.md#named-results),
reproduce the missing use case outside a graph. Select one field and
reverse two equal-typed fields. Reject missing, repeated and wrong types.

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

### Proxy independent requests {#proxy-checks .verification .validation}

The [proxy workflow](TRACEABILITY.md#proxy-requests) is unscheduled.
The first [local probes](#route-closure-probe) used CGP providers,
bounded inboxes and reply channels standing in for pool submission.
Neither these nor the [body checks](#response-ownership) ran a network
transport or a public pool.

| Probe | Observed outcome |
| --- | --- |
| Forward `PipeHandlers` with `Validate` | Denial skipped the resolver. The allowed target reached it once. [Verify the endpoint after resolution](#forward-checks). |
| Three Blue requests then Green, with Blue's one-slot inbox full | With one route slot, one Blue request waited for admission, one queued and one blocked the router before Green. Four independently polled handlers let Green finish before Blue had room. |
| Direct submission and distinct reply waiters | Reversed completions and an error reached the correct callers. Dropping a waiter left accepted work in the inbox. |
| One transfer permit and one buffered response chunk | Releasing at headers admitted another transfer with the first body still live. Holding through relay blocked a second transfer. Interrupted cleanup released the permit when no reader retained it. A later body error followed the delivered chunks. |

Repeat with an application transport in [both directions](DESIGN.md#proxy-composition).
Gate request and response readers. Distinguish handler exit, relay exit
and consumption of buffered bytes. Exercise actual deadline expiry and
disconnect before admission and during relay. Check one terminal result,
no second response after a partial body, and continued progress for a
peer with independent capacity. [Stall a reader](#independent-bodies),
[reverse identical failures](#reply-correlation),
[drain a later reply first](#response-order),
[interrupt before dispatch](#proxy-dispatch),
[overlap the two directions](#duplex-checks)
and [shut down with an unread reply](#proxy-drain).

#### Keep the reply with its caller {#reply-correlation .verification .validation}

Rust 1.89 and CGP v0.8.0 ran `Map` over a gated two-step
`PipeHandlers` call. B finished while A waited. Inline and on Tokio
and Smol local and worker bindings, numbering results gave B position
0 in all ten controls with identical errors at either step. Keeping a
reply sender around the pipe passed 15 cases across both failures and
success. A `HandlerRef` saw the complete `Result<(Id, Result<T, E>), E>`.
The outer error alone carried no ID.

A native match on the service result moved a non-cloneable writer
into either rejection or body handling. All 30 cases passed with
channel stand-ins across the same five modes. Closing B's reader
before delivery affected only B.

On each spawned binding a panic just before or after B's send produced
the same outer map error. B's receiver closed empty in the first case
and delivered one reply in the second. A still completed. Inline
unwinds on the caller and has no task failure conversion.

Repeat with the [application transport](TRACEABILITY.md#proxy-requests).
Gate A, then reject B and A with identical target denials, pool
refusals and job errors in separate runs. Observe only B's caller
settled before release. Inject both task failures around delivery.
Require an interrupted exchange or the original response respectively,
one terminal observation per caller, no duplicate dispatch and no
leaked transfer permit. Repeat with B disconnected and with a partial body.

#### Keep the reverse proxy's service choice {#service-choice .verification .validation}

An inline CGP probe compared native `match` with the
[tagged pair dispatcher](DESIGN.md#proxy-composition) using one-slot
channels. Both delivered a non-cloneable request once to Blue or
Green. Full Blue waited for space. Closed Blue returned an error.
Neither sent to Green. A selector error invoked neither arm.
The CGP matcher rejected a missing arm and required `HasExtractor`.
All five native cases also passed with just `HasFields` and `FromVariant`.

Repeat with independent service pools. Count one selection even if
the configuration changes while Blue is full. On closure recover the
unsent request from Blue. Confirm zero submissions to Green for it.

#### Connect to the checked endpoint {#forward-checks .verification .validation}

A controlled [forward pipe](DESIGN.md#proxy-composition) used a fake
resolver and recorded the endpoint passed to dispatch. Denying the
name caused zero lookups. Lookup error, endpoint denial and cancellation
after approval each gave one lookup and zero attempts. With dispatch
paused, change the answer from allowed A to denied B. The pipe used A.
A control that resolved again used B. Removing the approval step failed
to compile because dispatch required its output.

Repeat with the application transport. Count actual lookups and inspect
the endpoint used to connect. Check the original request reaches A once.
Require distinct lookup, denial and cancellation outcomes.

#### Cancel a request before dispatch {#proxy-dispatch .verification .validation}

Stop inside a successful target check. A single cancellation race
around `PipeHandlers` still invoked the resolver in that poll.
Adding [the second validation](DESIGN.md#proxy-composition) skipped
the lookup. With real `Map` calls across all five modes, ten forward
cases checked stop during the target check and normal success. Fifteen reverse
cases checked prior stop, stop during selection and success. Only
success reached the lookup or submission counter. Caller-driven
checks also interrupted a suspended target check and service selection.

Repeat with the application policies. Count construction separately
from polling. A prior stop must invoke neither policy. A stop inside
one must leave the next provider uncalled, even when it could start
work before returning a future. Check one request release.

With both operations ready, polling a channel send first accepted
the request. Polling `CancellationToken::cancelled()` first prevented
that send. Four caller checks used `Validate` and `PipeHandlers`.
Denial and a prior stop skipped lookup. Stopping a suspended lookup
or a blocked submission caused zero dispatches, including when space
reopened before the next poll.

Six spawned cases passed on each Tokio and Smol local and worker
binding. Cancelling a queued request, a permit wait or a request
just before the final check produced one application error and zero
attempts. A blocked permit stayed held by its original owner. A stop
after dispatch interrupted one attempt. Dropping only the waiter
allowed the same single dispatch as ordinary success.

A separate `Map` probe paused error reporting after cancelling
the first of two permit waits. Inline and on all four spawned
bindings the peer got no wake on release until reporting finished.
With the [scoped wait](#losing-wait) the peer took the sole permit
while reporting was still paused in all five modes. Repeat with
independent callers, spare call capacity and a blocked error writer.
Count one dispatch for the peer and zero for the cancelled request.

These probes counted attempts in a handler. Repeat the
[proxy workflow](TRACEABILITY.md#proxy-requests) with a real transport,
a deadline and a disconnect. Gate the dispatch check in both orders.
Also stop after completion. Preserve the result and verify no
automatic replay or second outcome.

#### Drain a later response first {#response-order .verification .validation}

A Rust 1.89 probe used two requests, one exchange permit and a
one-chunk channel per reply. B acquired the permit before A. Inline
batch `Map<Serve>` held B's body while waiting for A, which needed
that permit. Repeated polls stayed pending. Dropping the batch
released the permit.

Two alternatives completed inline and on Tokio and Smol local and
worker executors. Streaming `Map` delivered B then A for immediate
consumption. A batch mapping `PipeHandlers<Product![Serve, FinishBody]>`
consumed each body inside its call and returned reports in A, B order.
Both returned the permit. Repeat with the [application transport](DESIGN.md#proxy-composition)
and independent requests. Gate B's final chunk and cleanup. Check A
can start after both settle. Repeat with B discarded.

#### Finish a peer during a stalled read {#independent-bodies .verification .validation}

With two call slots and two permits, start reading A and hold it.
Let B proceed only after A starts reading. An inline loop awaiting
each body before requesting another result stalled B with capacity
available. Mapping the whole pipe and using two maps passed 20
cases across all five modes using gated handlers. B finished
or reported its service error before A resumed. A failed B never
entered body handling. Both permits returned after A finished.

Repeat with [independent transport requests](DESIGN.md#proxy-composition).
Check each caller's reply and no body call on service error. For separate maps give
each stage two slots. A single shared slot can serialize the pair.

#### Own a streaming response {#response-ownership .verification}

Sending two chunks to a one-slot channel before returning its only
reader left the handler pending on the second send. A separate probe
returned headers and a [connection](DESIGN.md#proxy-composition)
together. Six cases passed with `stream::connect_with` inline and
through real task results on Tokio and Smol local and worker bindings.

- Read the first chunk before allowing the second. Read to EOF and
  collect `Drained` once. Waiting first stalled on unread output.
- Pause the reader. A spawned connection held one unread output plus
  one queued chunk at capacity one. The third send waited. In the
  planned transport test, allow one total chunk in each direction.
  Pause before the first read. Require handoff two to wait, then
  release exactly one chunk slot. Keep the transfer permit occupied.
- Releasing the sole permit at headers let a second transfer start
  early. Sharing it across reader and stages blocked reuse through
  final read and cleanup.
- Fail after the first chunk or explicitly cancel. Collect one
  `ProducerFailed` or `Cancelled` outcome. On reader drop, inline
  cleanup released capacity immediately. Spawned cleanup held it
  until the executor drove task destruction.

On all four spawned bindings, dropping an unclaimed task result
also released the permit after cleanup. Repeat with a pool waiter
abandoned before the reply arrives. Check the accepted handler can
finish and its unread body releases capacity without a reader.

#### Serve a response during upload {#duplex-checks .verification .validation}

A [proxy](TRACEABILITY.md#proxy-requests) model ran five cases on
Tokio and Smol local and worker executors. Two spawned relays shared
one exchange permit. Each direction reserved one chunk before
production through take or discard. With a stalled upload, a second
exchange permit and the same chunk slot both polled pending.
Independent chunk slots let the response proceed under the first permit.

| Case | Observed outcome |
| --- | --- |
| Overlap | The second response chunk arrived before the first upload chunk was taken. |
| Early final response | Cancelling the upload's child token preserved both response chunks. |
| Disconnect and deadline | Closing readers first or signalling the parent first stopped both relays. A waiting peer could not enter while either relay held its cleanup gate. |
| Last response unread | Both relays exited. Capacity returned only after the remaining response was consumed and its reader released. |

The model used bounded channels and explicit signals. Repeat with
an application transport, including an actual disconnect and expiry.
Verify both cleanup orders, at most one chunk per direction and one
permit returned per exchange. Inline alone cannot exercise spawned cleanup.

#### Drain replies while closing the pool {#proxy-drain .verification .validation}

First test [intake shutdown](DESIGN.md#proxy-composition) separately.
With two gated handlers in `Map::stream`, applying `take_until` to
the result stream and dropping it on EOF abandoned both calls.
Applying it to the input let A and B finish and left C unread.
Stopping before the first read started nothing. Stopping inside a
read settled its one yielded request and left the next unread.
All four cases passed in each of the five modes with a lent source.

A [proxy](TRACEABILITY.md#proxy-requests) model ran five cases on
each Tokio and Smol local and worker executor. One spawned worker
handled two accepted requests with a CGP `Handler`, a one-slot body
channel per response, spawned relays and one shared transfer permit.
The probe used controlled polls and gates in place of network timing.

- A's unread reply held the permit. B waited for it and close stayed
  pending. Reading A or disconnecting after headers let B proceed
  only after A's relay cleanup.
- A deadline signal stopped A's relay. Even after relay exit, close
  stayed pending until the caller discarded the reply. Abandoning
  the waiter before publication also released capacity after cleanup.
- Cancelling B while it awaited the permit let A finish normally.
  In successful B runs the worker could exit with B's reply unread.

Repeat with the application transport. Stop intake with A and B
accepted and C ready. Require zero starts for C. Separately pause
B before admission and let pool closure win. Return its refusal to
B's caller once. Drive close and consumers concurrently. Gate the
last relay past pool exit. Require one settlement per active request,
no permit leak and no shutdown completion until cleanup finishes.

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

For [planned observation](#stream-observation), compare the ordinary
pipeline, `IgnoreEvents` and an in-memory recorder on one revision.
For queues keep [native waits](#concurrent-accounting). Include a
[large queue](#final-count-cost) where both ends can make progress
without frequent waits. Compare live counters alone as a benchmark
control with full accounting on queues and concurrent maps. Report
setup bytes per output. Check final totals outside the timing window.
Repeat without reads, then sample every 64th item and every item at
each end separately. Report send-to-receipt p95 including the wait
for space. Keep work counts independent of export.
Match inputs, executor, limits and consumer across construction, fold,
map and HTTP workloads. Measure setup, time to first result, drain
throughput, CPU time, allocations and peak and retained heap. Include
recording in the timed operation. Format or export afterward.
Check outputs, fold steps, admissions and deliveries against independent
counts outside the timing window. Dropping before first poll must
record zero attachments. A pending first poll records one. Preserve
the baseline's zero-allocation cases with recording disabled.

## Local checks and CI {.verification}

Run the [CI workflow](../.github/workflows/tests.yml) commands from the
workspace root with its tool versions and environment settings. Rustup
selects the [pinned compiler](../rust-toolchain.toml). Linux CI runs on PRs
and pushes to `main`.

- [Nextest](../.config/nextest.toml) isolates tests. To exclude release
  acceptance cases, use `cargo nextest run --locked --workspace --all-features -E 'not binary(=acceptance)'`.
- Run doctests separately with `cargo test --locked --workspace --all-features --doc`.
  Use `cargo bench` for local measurements.
- For CGP wiring, run `cargo cgp check --locked --workspace --all-features --all-targets`.
  [CGP knowledge base](https://github.com/contextgeneric/cgp-knowledge-base)
- For dependency changes, check the CGP target and minimum Rust version.
  Compare `cargo update --dry-run` with `cargo upgrade --dry-run --incompatible allow`
  from cargo-edit. Verify the dependency chain on any claimed target.

### Composition and executors

For composition changes, run the [composition regressions](../crates/tests/cgp-concurrency-tests/tests/facade/composition.rs)
to check how a batch and a local fork each report a failed item.
In the [validation cases](../crates/tests/cgp-concurrency-tests/tests/facade/composition/validation.rs),
the caller validates before dispatch. Rejection skips both branches and
runtime lookup. Verify the original spelling, parsed value and parse error
inline and on both runtimes with local and worker tasks.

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

The [overlap check](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel/overlap.rs)
lets both handlers start on one thread. An observer wakes one, waits for
it to hold a worker inside its poll, then wakes the other. It verifies
that both polls run on distinct threads away from the caller before
releasing either handler. Timeouts only detect a stall.

Check the executor bounds through `Join` on nightly. A local branch
cannot take a reference to a caller’s stack (`E0521`). A worker branch
requires a `SendHandler` proof even for a `usize` input and output (`E0277`).

```sh
cargo test --locked -p cgp-concurrency-tests --all-features --test dispatch executor::
cargo +nightly-2026-10-17 test --locked -p cgp-concurrency --no-default-features --doc -- executor::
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

### Maps and filters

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

### Fork and rollback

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

### Log and file workflows {.verification .validation}

The [dispatch tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/workflows.rs)
run the [examples](../crates/tests/cgp-concurrency-tests/README.md#run-the-caller-workflows)
inline and repeat [file grouping](#case-grouping) on Tokio and Smol local and worker
executors. [Validation and branch selection](#case-routing) run on the caller.
The [file service](../crates/tests/cgp-concurrency-tests/examples/file_service.rs)
uses a [blocking pool](#case-blocking-work), so only the four runtime modes apply.

Repeat the workflow checks with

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
rg -nF 'req-bound-adjacent-stages-independently' docs/REQUIREMENTS.md docs/TRACEABILITY.md
cargo nextest list --locked --workspace --all-features
cargo test --locked --workspace --all-features --doc -- --list
```

In the PR, link the requirement and the caller’s workflow. Record the command,
configuration, commit and observed outcome. Link the evidence from the
matrix and record a verdict for each applicable mode.
