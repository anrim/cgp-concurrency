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
open. Update [caller coverage](#caller-coverage) and [record the results](#tracing-results-to-requirements) in the PR.

A release is ready when every included feature meets these criteria, the
features work together in the release’s caller workflow and the
[required checks](#local-checks-and-ci) pass on the candidate commit.

## Verification

Verify each [functional or non-functional requirement](REQUIREMENTS.md#user-needs)
against its expected behavior. Link each acceptance scenario to the user need
and each check to the requirement row. Record open checks with the feature in the
[roadmap](../TASKS.md) and link the evidence in [caller coverage](#caller-coverage).
Use the [changelog](../CHANGELOG.md) to find which outcomes changed.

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

## Validation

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

## Caller coverage

Follow a need to its acceptance scenario, a design link to the relevant rule,
or a requirement to its expected behavior. The last two columns link to the
checks and workflows that exercise each need. Check the [remaining gaps](#combined-checks)
before assuming every case passes in every execution mode.

| User need and design | Related requirements | Verification | Validation |
| --- | --- | --- | --- |
| [Pass one handler’s result to the next](REQUIREMENTS.md#need-pipeline "Validates") · [Design](DESIGN.md#one-input-through-a-pipe-or-across-branches) | [Feed typed results into the next handler] · [Individual results][Keep individual results available] · [Stage errors][Stop a pipeline on a stage error] | The join rustdoc feeds the result product to a reporting handler. Validation tests check that a rejected input skips subsequent dispatch. | The inline [report](../crates/main/cgp-concurrency/src/join.rs) preserves the server name when the port is invalid. |
| [Choose a handler or reject an item](REQUIREMENTS.md#need-routing "Validates") · [Design](DESIGN.md#choosing-one-branch) | [Branch selection][Route an item to one handler] · [Rejection][Return a validation error] · [Original input][Keep the original match] · [Routing errors][Propagate a routing error] · [Pending decisions][Abandon a pending decision] · [Accepted input][Pass an accepted item unchanged] · [Check failures][Distinguish a failed check from rejection] | [Branch selection](../crates/main/cgp-handler-extra/tests/branch.rs) and [validation](../crates/main/cgp-handler-extra/tests/validate.rs) run on the caller. [Rejection before dispatch](../crates/tests/cgp-concurrency-tests/tests/facade/composition/validation.rs) is checked in all five. | [Partial validation of rejection and retry](#routing-and-grouping). |
| [Process records as they arrive on an open stream](REQUIREMENTS.md#need-open-stream "Validates") · [Design](DESIGN.md#build-once-and-handle-each-item) | [Native streams][Accept a native stream] · [First poll][Attach the source on first poll] · [Composition][Read and compose a live output stream] · [Adapter allocations][Avoid extra storage when adapting a source] · [Dual sources][Choose how to read a dual source] · [Custom stages][Connect a custom stage] · [Unread input][Release an unread pipeline] · [Borrowed sources][Keep a borrowed source with the caller] · [Wakeups][Wake a waiting stream reader] · [Array storage][Avoid duplicate array storage] | [Source forms](../crates/tests/cgp-concurrency-tests/tests/acceptance/stream_inputs.rs) cover reading a result before closure. [Setup](../crates/tests/cgp-concurrency-tests/tests/facade/handler_streams.rs) checks first-poll attachment. [Composition](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/composition.rs) passes one map’s output through `take(1)` into another. [HTTP placement](../crates/tests/cgp-concurrency-tests/examples/http_logs/tests/executors.rs) checks the source stays with the caller in all five. | [Log preview](../crates/main/cgp-handler-extra/examples/log_preview.rs) reads one warning and resumes for a later arrival. The publisher accepts revision histories in all three source forms inline. |
| [Run independent checks together](REQUIREMENTS.md#need-parallel-checks "Validates") · [Design](DESIGN.md#one-input-per-handler) | [Result order][Join results in branch order] · [First error][Report the first listed branch error] · [Copy limit][Limit copies when starting branches] · [Join size][Bound the size of an inline join] · [Branch overlap][Overlap independent branches] · [Input types][Check branch inputs] · [Empty joins][Complete an empty join] · [Drop][Release a dropped join] · [Application copies][Bound application copies] | Reversed completion and error precedence are gated [for inline joins](../crates/tests/cgp-concurrency-tests/tests/typed_join.rs) and [inline groups](../crates/tests/cgp-concurrency-tests/tests/parallel.rs). Spawned tests cover [local groups](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/local.rs) and [worker results and panics](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs). [Branch failure tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/branch_errors.rs) cover all four spawned configurations. | The [join](../crates/tests/cgp-concurrency-tests/tests/typed_join.rs) starts both checks, finishes the second first and returns both outcomes in the requested order. |
| [Read results as they become ready](REQUIREMENTS.md#need-live-results "Validates") · [Design](DESIGN.md#admission-errors-and-drop) | [Ready results][Deliver ready map results] · [Outstanding items][Bound outstanding map items] · [Matches and errors][Deliver ready matches and errors] · [Resume an interrupted stream read] · [Drain][Drain a mapped stream] · [Stop][Stop a mapped stream] · [Yield after skips][Yield during long runs of skips] · [Single handling][Handle each accepted item once] · [Item errors][Continue after an item error] · [Demand][Wait for demand] · [Fixed limit][Fix the stream limit at setup] · [Filtering][Select or transform matches] · [Capacity after skips][Free capacity on a skip] · [Preview and resume][Keep pending work after a preview] | [Ready delivery](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/stream_map.rs) covers spawned maps. [Ownership](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership.rs) covers all five. [Live selection](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/selection.rs) gates a skip, a match and a predicate error on an open feed across all five. | The [HTTP log workflow](../crates/tests/cgp-concurrency-tests/examples/http_logs/workflow.rs) displays the later sample first, then reports the earlier read error in the [inline acceptance test](../crates/tests/cgp-concurrency-tests/tests/acceptance/http_logs.rs). |
| [Get a report in input order](REQUIREMENTS.md#need-ordered-report "Validates") · [Design](DESIGN.md#shared-execution-for-finite-inputs) | [Input order][Collect results in input order] · [Nested limits][Bound each nested map independently] · [Stop][Stop an ordered batch] · [Ordered selection][Preserve ordered selections] · [End of input][Stop reading at end of input] · [Empty reports][Complete an empty report] · [Interruption][Interrupt an ordered report] | [Ordered collection](../crates/tests/cgp-concurrency-tests/tests/map_collections.rs) and [nested limits](../crates/tests/cgp-concurrency-tests/tests/map_collections/admission.rs) use inline gates. Spawned filter tests retain selected results and errors. The five-mode HTTP placement check uses one record and one slot. [Ordered batch tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/ordered_batches.rs) cover all four spawned configurations. | The [file report](../crates/main/cgp-concurrency/examples/flat_map/tests.rs) keeps the first file’s error in the first position even when it finishes last. |
| [Stop reading once the answer is known](REQUIREMENTS.md#need-search "Validates") · [Design](DESIGN.md#combining-inputs-searching-and-running-effects) | [Decisive item][Stop at the decisive item] · [Empty input][Search empty input] · [Errors][Stop a search on error] · [Pending search][Interrupt a pending search] · [Ready search][Interrupt a ready search] · [Exhausted input][Finish a search with no early decision] | [Search cases](../crates/main/cgp-handler-extra/tests/search.rs) check the decisive item and unread tail. [Composed searches](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/search.rs) use borrowed data inline, local values on both runtimes and whole worker jobs on both. | A [second search](../crates/tests/cgp-concurrency-tests/tests/facade/sequential.rs) resumes at the next unread item on the open feed. |
| [Pair, expand or group items and trace failures](REQUIREMENTS.md#need-grouping "Validates") · [Design](DESIGN.md#combining-inputs-searching-and-running-effects) | [Pairing][Pair equal-length inputs] · [Expansion][Expand log files into lines] · [Original positions][Preserve original positions when grouping items] · [Unequal lengths][Reject unequal input lengths] · [File order][Keep expanded results in file order] · [Notification errors][Trace notification failures] | The inline [zip](../crates/main/cgp-concurrency/examples/zip/tests.rs), [flat-map](../crates/main/cgp-concurrency/examples/flat_map/tests.rs), [partition](../crates/main/cgp-concurrency/examples/partition/tests.rs) and [notification](../crates/main/cgp-concurrency/examples/for_each/tests.rs) cases check these operations separately. | [Partial validation of pairing, expansion and grouping in one file workflow](#routing-and-grouping). |
| [Summarize a stream](REQUIREMENTS.md#need-summary "Validates") · [Design](DESIGN.md#one-pipeline-for-a-live-feed-and-a-report) | [Empty input][Fold or reduce an empty stream] · [Step order][Read one item per fold step] · [Yielding][Yield during long folds] · [First item][Start a summary from the first item] · [Errors as data][Handle errors supplied as data] · [Step failure][Stop on a summary step error] · [Pending work][Release a pending summary] | [Sequential steps and errors](../crates/main/cgp-handler-extra/tests/accumulate.rs) run on the caller. [Facade cases](../crates/tests/cgp-concurrency-tests/tests/facade/accumulate.rs) cover local values and whole worker jobs. The HTTP caller folds dispatched results in all five. | The [HTTP report](../crates/tests/cgp-concurrency-tests/tests/acceptance/http_logs.rs) checks the same counts and latency totals over the same six records. |
| [Recover an item when its receiver closes](REQUIREMENTS.md#need-send-recovery "Validates") · [Design](DESIGN.md#hand-a-completed-batch-to-a-bounded-receiver) | [Unsent item][Recover an unsent item] · [Undelivered items][Release undelivered items] · [Unfinished batches][Release an unfinished batch] | The [publishing tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs) close a full inbox or drop a pending send and check where each document ends up. | The receiver keeps the queued item. The sender recovers the waiting item and resumes at the unread tail. |
| [Build with the runtimes the application uses](REQUIREMENTS.md#need-runtime-choice "Validates") · [Design](DESIGN.md#dependency-direction-and-ownership) | [Runtime combinations][Support the declared Rust and runtime combinations] · [Iterable imports][Preserve iterable imports] · [Renamed dependencies][Allow a renamed dependency] · [Independent handlers][Use handlers independently] | The [consumer build checks](../scripts/check-facade-features.sh) inspect the dependency tree, build the runtime combinations and compile a consumer using a Cargo alias. [CI](../.github/workflows/tests.yml) checks the minimum Rust version. | The handler extensions build alone. Each service can select one runtime without depending on the other. |
| [Choose where work runs](REQUIREMENTS.md#need-execution-placement "Validates") · [Design](DESIGN.md#tasks-and-ownership) | [Inline borrows][Poll borrowed work inline] · [Local ownership][Run owned work on a local executor] · [Worker threads][Run independent work on worker threads] · [Transferable inputs][Require transferable worker inputs] · [Exclusive access][Allow exclusive access on workers] | Borrowing and transfer rules have [type checks](../crates/main/cgp-concurrency/src/executor/mod.rs). Both [local executors](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/local.rs) retain owned local values. Both [worker pools](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs) run two branches simultaneously on distinct threads. | The [same report](../crates/tests/cgp-concurrency-tests/examples/http_logs/tests/executors.rs) keeps its borrowed input on the caller and reports one 40 ms request in all five modes. |
| [Change how an application runs the same pipeline](REQUIREMENTS.md#need-execution-policy "Validates") · [Design](DESIGN.md#choosing-execution-policy) | [Runner selection][Replace a group or graph runner] · [Submission][Choose where to submit a group] · [Shutdown][Choose how to stop a task] · [Code tags][Dispatch a pipeline by its code tag] · [Incompatible choices][Reject an incompatible execution choice] · [Generic results][Use an ordered group result in generic code] · [Local tags][Keep a selection tag local] | [Admission](../crates/tests/cgp-concurrency-tests/tests/fork_handlers/admission.rs) covers refusals on all four spawned configurations. A [custom owner](../crates/tests/cgp-concurrency-tests/tests/task_ownership/native_control.rs) checks cooperative and forced shutdown. [Two tagged-call checks remain local](#tagged-calls-and-group-shutdown). | The [same report](../crates/main/cgp-concurrency/examples/parallel.rs) returns two words with either execution choice. The counting version records one group. |
| [Run blocking work without tying up the executor](REQUIREMENTS.md#need-blocking-work "Validates") · [Design](DESIGN.md#blocking-work) | [Borrowed work][Wait for borrowed async work] · [Offloading][Offload a blocking call] · [Queued cancellation][Cancel queued blocking work] · [Pool limits][Bound blocking pool occupancy] · [File errors][Return the original file error] · [Transfer checks][Check blocking work for transfer] · [Running calls][Await a running blocking call] · [Zero limit][Reject a zero blocking limit] | [Configuration](../crates/tests/cgp-concurrency-tests/tests/blocking/configuration.rs) covers both runtimes’ local and worker adapters. [Pool lifecycle](../crates/tests/cgp-concurrency-tests/tests/blocking/lifecycle.rs) covers slot release and task failure on both runtimes. | [Partial validation of blocking reads](#blocking-file-reads). |
| [Own a task and await its outcome](REQUIREMENTS.md#need-owned-task "Validates") · [Design](DESIGN.md#cancellation-and-outcomes) | [Admission][Start or refuse a task] · [Resuming a wait][Cancel a task and resume a wait] · [Outcomes][Distinguish task outcomes] · [Handler errors][Report a spawned handler failure] · [Cancellation requests][Observe a cancellation request] · [Isolated abort][Abort one task in isolation] · [Completed outcomes][Preserve an outcome after completion] · [Panic identity][Preserve the original panic] | [Owner scenarios](../crates/tests/cgp-concurrency-tests/tests/task_ownership/scenarios.rs) cover cancellation and interrupted drain on all four spawned configurations, with separate [executor-loss cases](../crates/tests/cgp-concurrency-tests/tests/task_ownership/executor_loss.rs). [Inline graph panic cleanup remains open](#concurrent-graph-requests). | The [custom Tokio owner](../crates/tests/cgp-concurrency-tests/tests/task_ownership/native_control.rs) interrupts its wait after signalling cancellation, resumes it and receives the result. The [Smol worker](../crates/main/cgp-concurrency/examples/spawn.rs) acknowledges shutdown. |
| [Account for every job in a group at shutdown](REQUIREMENTS.md#need-job-group "Validates") · [Design](DESIGN.md#fork-owned-tasks) | [Job outcomes][Collect each job outcome] · [Partial admission][Clean up a partially accepted group] · [Group cancellation][Stop a group of jobs] · [Late waits][Wait after the submitter exits] · [Empty groups][Accept an empty group] · [Deferred submission][Defer group submission] · [Independent drop][Drop a group independently] | [Fork](../crates/tests/cgp-concurrency-tests/tests/fork_handlers.rs), [partial admission](../crates/tests/cgp-concurrency-tests/tests/fork_handlers/admission.rs) and [shared cancellation](../crates/tests/cgp-concurrency-tests/tests/fork_handlers/cancellation.rs) exercise all four spawned configurations. The fallible path rejects a prior stop. [Compare both submission choices](#tagged-calls-and-group-shutdown). | One signal [stops two groups](../crates/tests/cgp-concurrency-tests/tests/fork_handlers/cancellation.rs). One finishes while the other waits. The [pipeline example](../crates/main/cgp-concurrency/examples/fork_pipeline.rs) runs on all four spawned configurations. |
| [Catch invalid dependencies before work starts](REQUIREMENTS.md#need-graph-validation "Validates") · [Design](DESIGN.md#validation-and-scheduling) | [Input types][Check graph input types] · [Double moves][Prevent a second move] · [Zero starts][Reject invalid graphs before execution] · [Whole graph][Validate the whole graph] · [Validation order][Validate before cancellation] | The [graph builder doctests](../crates/main/cgp-concurrency/src/graph/mod.rs) reject mismatched inputs and repeated moves. [Direct runs](../crates/tests/cgp-concurrency-tests/tests/dispatch/graph_runs.rs) check validation errors and zero starts in all five, including pre-cancelled runs. [Generated graphs](../crates/tests/cgp-concurrency-tests/tests/graphs/graph/properties.rs) exercise additional shapes inline. | A [cycle in a separate part of the graph](../crates/tests/cgp-concurrency-tests/tests/graphs/graph.rs) prevents even a valid root from starting. |
| [Run steps when their dependencies are ready](REQUIREMENTS.md#need-graph-execution "Validates") · [Design](DESIGN.md#edges-and-ownership) | [Prerequisites][Start steps with satisfied prerequisites] · [Move or share][Move or share graph outputs] · [Output order][Return requested outputs in caller order] · [Ordering edges][Order steps without passing data] · [Step limit][Respect the graph step limit] · [Last reader][Release a shared result after its last read] · [Unrequested steps][Run unrequested steps] | [Direct runs](../crates/tests/cgp-concurrency-tests/tests/dispatch/graph_runs.rs) check ownership, last-reader release and unrequested work in all five. [Graph scheduling](../crates/tests/cgp-concurrency-tests/tests/graphs/graph.rs) and the [executor cases](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor.rs) check prerequisites and requested results. | The endpoint example shares a result. The message graph runs in all five modes. [Partial validation of shared input and result order](#concurrent-graph-requests). |
| [Reuse a graph in a pipeline or another graph](REQUIREMENTS.md#need-graph-reuse "Validates") · [Design](DESIGN.md#use-a-graph-as-a-handler) | [Composition][Reuse a graph as one operation] · [Parent slots][Hold a parent slot for a nested graph] · [Rust and Hypershell][Select graph outputs in Rust and Hypershell] · [Incomplete runs][Reject incomplete graph runs] · [Invalid references][Reject invalid command references] · [Per-run limit][Set one limit per graph run] | [Hypershell and Rust](../crates/tests/cgp-concurrency-tests/tests/graphs/hypershell.rs) agree across all five. Direct runs cover incomplete runners. The [parent and child limit test](../crates/tests/cgp-concurrency-tests/tests/graphs/graph_stage.rs) runs inline. [Request-specific steps remain open](#concurrent-graph-requests). | The [endpoint example](../crates/main/cgp-concurrency/examples/graph_stage.rs) runs inline. A separate graph checks the parent limit on [spawned executors](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/nested_limit.rs). [Partial validation of nested reuse](#concurrent-graph-requests). |
| [Run the same graph for several requests at once](REQUIREMENTS.md#need-concurrent-graphs "Validates") · [Design](DESIGN.md#graphs-on-workers) | [Isolation][Isolate overlapping graph requests] · [Independent limits][Bound graph requests and steps independently] · [Source closure][Drain accepted requests after input closes] · [Scoped cancellation][Cancel overlapping graphs together] · [Owner drop][Drop a stream of active graphs] · [Direct call parity][Match a direct graph call] · [Ready peers][Deliver a ready peer] · [Worker overlap][Run separate graphs on separate workers] · [Resumed reads][Resume a read with active graphs] | [Seven mapped graph cases](../crates/tests/cgp-concurrency-tests/tests/dispatch/mapped_graphs/configurations.rs) exercise all five, including peer failure, resumed reads, independent limits, owner drop and caller-owned cancellation. | The inline [approval workflow](../crates/tests/cgp-concurrency-tests/tests/acceptance/graph_checks.rs) lets B finish while A waits or after A fails. The spawned cases use a separate application context. |
| [Stop a graph and keep the original error](REQUIREMENTS.md#need-graph-shutdown "Validates") · [Design](DESIGN.md#failure-cancellation-and-drop) | [Failure drain][Drain active steps after failure] · [Scope cancellation][Cancel a graph scope] · [Owner drop][Release a dropped graph run] · [Caller control][Keep cancellation under caller control] · [Failure timing][Determine when a parallel step fails] · [Awaiting cleanup][Await a cancelled graph] | [Direct lifecycle](../crates/tests/cgp-concurrency-tests/tests/dispatch/graph_runs/lifecycle.rs) and [nested scopes](../crates/tests/cgp-concurrency-tests/tests/dispatch/graph_runs/nested.rs) exercise all five. Drop releases inline work immediately. Spawned cleanup is observed by awaiting release. Node panic is checked on spawned executors. [Verify inline unwinding and spawned panic cleanup](#concurrent-graph-requests). | The [caller](../crates/main/cgp-concurrency/examples/cancel_graph.rs) asks the waiting step to stop and gets the first failure after cleanup. |
| [Measure the cost of concurrency](REQUIREMENTS.md#need-performance "Validates") · [Design](DESIGN.md#measuring-the-effect-of-a-limit) | [Single request][Measure the cost of a single graph request] · [Throughput and memory][Compare throughput and memory use] · [Concurrency limits][Compare graph concurrency limits] · [Group overhead][Measure group overhead] | The [benchmark report](../crates/tests/cgp-concurrency-tests/benches/README.md) records workload, settings, expected outputs and measurements. Graph approval timings use inline execution. The spawn and fork workloads also exercise runtime configurations. | The HTTP comparison records first delivery, throughput and peak heap for one and two stages in all five modes. A downstream budget needs measurements on that caller’s workload. |

The validation evidence comes from workflows maintained in this repository.
Independent caller feedback is still open.

To repeat the focused verification run, use

```sh
cargo nextest run --locked -p cgp-concurrency-tests -p cgp-handler-extra --all-features
```

### Combined checks

These checks remain open. Extend the linked examples and tests with the feature
that uses them. Replace each gap with the observed evidence when it passes.

#### Concurrent graph requests

| Check | What still needs to pass |
| --- | --- |
| Verify [cleanup after a task failure][Drain a graph after a task failure] | The [lifecycle tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/graph_runs/lifecycle.rs) cover a single panicking step and a separate handler error with an active sibling. On all four spawned configurations, panic one step while another is held open. No queued step starts. The caller receives the converted error only after the sibling exits. |
| Verify [inline panic propagation][Propagate an inline panic] | With unwinding enabled, panic in an inline graph while a sibling is pending. Catch the panic at the caller, drop the interrupted run and check that all owned inputs, retained results and active work are released once. |
| Verify [request-specific steps][Choose steps for each request] | In the [mapped graph cases](../crates/tests/cgp-concurrency-tests/tests/dispatch/mapped_graphs/configurations.rs), overlap two requests in all five modes. Give only B an extra step that supplies its output. Compare the steps that ran and the result for each request. |
| Verify [intake during cancellation][Stop graph intake on an open feed] | Extend the [two active graph cases](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/ownership/mapped_graphs.rs) in all five modes. Keep the source open with C available. Limit the borrowed input to A and B, signal their parent and drain one outcome after each exits. Release the adapter and read C from the original source. Repeat without the cutoff. After a slot opens, poll again and observe that the map can read C even though the scope was cancelled. |
| Validate [shared input and output order](REQUIREMENTS.md#need-graph-execution "Validates") | The [two checks](../crates/tests/cgp-concurrency-tests/tests/dispatch/mapped_graphs.rs) return the same shared value, so swapped results look identical. Parse once, let the counter finish while the alert waits and request the alert first. Check the shared input and the two distinct results in that order. |
| Validate [reuse in a parent graph](REQUIREMENTS.md#need-graph-reuse "Validates") | Extend the [endpoint example](../crates/main/cgp-concurrency/examples/graph_stage.rs) with the [parent slot check](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/nested_limit.rs). Both calls must return `example.org:443`. Hold the final child step open and check that a queued sibling starts only after it exits. |

#### Connected stages

Validate [two feeds through one reader](REQUIREMENTS.md#need-connected-stages "Validates")
in a single run. [Drain the left feed][Drain feeds independently] after it closes
and receive a new record from the right. With A queued on the right, B waiting
to send and C unread, fail the right consumer. [Account for each item][Recover from an abandoned connection].
The queue releases A, the producer recovers B by awaiting the send and C
remains unread. Repeat by dropping the send and check that B is released
once. Hold the producer’s exit open.
The caller’s wait must stay pending until that exit and then return the
consumer’s original error.

Repeat with the right producer failing first. Keep a delivered record and
one already accepted by an external destination. Hold A running and C queued.
On spawned maps also let B finish while delivery is paused. Inline, keep B
pending. Fail the producer immediately after sending C. Check that
[A, B and C are released once][Release pending work after producer failure],
D stays unread and both recipients keep their records. Delay the consumer's
exit and require the original producer error only after that exit.

Use the same gates for these checks inline and on both runtimes' local and
worker executors. Fail the producer during a blocked receive and the consumer
during a blocked send. [Observe each blocked peer wake][Wake the peer after a stage fails]
without a caller signal. Repeat with an [early successful consumer exit][Report early consumer exit]
and require the distinct downstream-closed outcome after both exits.

For [competing shutdown causes][Report the first terminal cause], trigger failure and cancellation in
both orders for each stage. Also race early consumer exit with outstanding
input against producer failure and against cancellation, each in both orders.
Hold the peer in cleanup after the first cause is recorded.
Trigger the second cause, interrupt and resume the wait, then release
cleanup. Expect exactly the first outcome after both exits. Check that
a failed send during cleanup cannot replace downstream closure.

- For a [normal drain][Finish a bounded connection], record the order the
  next stage takes A and B. Hold A and let B finish first. Expect A then B
  at handoff and B then A at the reader.
- With the source closed, [leave the last output unread][Stop waiting for unread output].
  Observe a pending shutdown wait. Read the result once and check success
  after both exits. Repeat by cancelling without another read. Check one
  release of the result, both exits and a cancellation outcome.
- For a [resumable wait][Resume a connection shutdown wait], interrupt the
  pending shutdown wait while a stage is still exiting. Keep the owner.
  Resume and require the wait to stay pending until that exit. Check one
  unchanged outcome and no repeated starts for success, either stage
  failing and explicit cancellation.

| Additional case | What to observe |
| --- | --- |
| [Queue capacity][Bound the queue between stages] | With one slot, hold A in the queue and B waiting to send. C stays unread. Taking A wakes the sender and B enters the queue before the producer reads C. |
| [Independent queue and processing limits][Bound adjacent stages independently] | With one queue slot and two processing slots, hold one call running, one result ready and the queue full. Deliver the result and ask for another. Exactly one queued item starts and one blocked send succeeds. |
| [Producer waiting to send][Pause a producer with a result waiting] | Fill the output queue. Make two results ready. The producer takes only one until a slot opens. |
| [Recoverable item error][Continue past a connected item error] | Retain an error at capacity, receive it and then read a later success. |
| [Interrupted read][Resume a connection read] | Drop the pending read, send one record and receive it once on the next read. |
| [Stop a blocked connection] | Cancel with a full queue, then repeat with an empty queue. The blocked sender or receiver wakes. Intake stops and the wait stays pending until both stages exit. |
| [Cancellation][Account for items after cancellation] | Keep one delivered record and one accepted by an external destination. Cancel with both limits full. Preserve those two records, release all remaining work once and leave the next input unread. |
| [Owner drop][Release a dropped connection] | Drop the owner with both stages waiting. Observe immediate inline releases and drive the spawned executors until both exit guards fire. |

Run the two-feed scenario with a manual channel and the proposed connection.
Record which endpoint closures and waits the caller can remove. Ask a
downstream caller to try both and record their feedback separately from the
[automated shutdown checks](#admission-and-cleanup).

#### Tagged calls and group shutdown

- **Verify [the selected input and result types][Check the types selected by a tag].**
  The [log command](../crates/tests/cgp-concurrency-tests/README.md#dispatch-a-raw-log-command)
  already rejects the wrong tag. Keep the valid `Ingest` call and add two
  `compile_fail` doctests with the correct tag. Pass a number instead of text in
  one and require an integer instead of the summary in the other. Both failed
  with `E0308` in a local check. CI still needs both cases.
- **Verify [submission after cancellation][Submit a group after cancellation].**
  Extend the [admission cases](../crates/tests/cgp-concurrency-tests/tests/fork_handlers/admission.rs)
  on all four spawned configurations. Signal the token before either call.
  With `fork_cancellable_with`, count one start and observe the signal in the job.
  With `try_fork_with`, expect refusal and zero starts.

#### Routing and grouping

- **Validate [routing and retry](REQUIREMENTS.md#need-routing "Validates").**
  Combine [routing](../crates/main/cgp-handler-extra/examples/branch.rs) and
  [validation](../crates/main/cgp-handler-extra/examples/validate.rs) in one
  workflow. Send one error to alerts and one routine entry to storage. Neither
  destination sees an oversized entry. Recover that entry, raise the limit and
  retry. Only its selected destination receives it, exactly once.
- **Validate the [file workflow](REQUIREMENTS.md#need-grouping "Validates").**
  Pair file names with contents, expand files into lines and group the lines by
  severity. Fail the middle file and finish the last one first. Fill the warning
  output, then resume reading. Check the order in both groups and the failed
  file’s original position.

#### Blocking file reads

Validate [file reads alongside other work](REQUIREMENTS.md#need-blocking-work "Validates")
in the [file reader](../crates/main/cgp-concurrency/examples/unblock.rs). Use a
[gate](../crates/tests/cgp-concurrency-tests/tests/blocking/offload.rs) to hold
the read while an independent request finishes. Release it, compare the byte
count with the fixture and read a missing file through the same caller.
Require the original `NotFound` error. Exercise both runtime pools.

### Checks for planned features

Use independent observations to detect missed or duplicate work. Run each
scenario in every supported execution mode and record any exclusions.

#### Router shutdown

Validate [routing an open feed](REQUIREMENTS.md#need-stream-routing "Validates")
by predicate, variant and key. Give the
router the only senders for [two dedicated capacity-one outputs][Give the router dedicated outputs].
Keep a third queue independent and verify it can send and receive after
each router exit. Use a borrowed source. Route one item to the first output and leave
it there. Feed the router A, B and C, all destined for the second output.
Wait until A is queued, B is blocked and C is still unread. Keep both
receivers alive. Track reads, successful sends and releases by item ID.

First [free a slot without stopping][Pause intake at a full output]. Check that
B is accepted once before another input is taken. Interleave two keys that share
an output, pause it and resume. Compare [each key's destination][Keep a key on one output]
and [each output's order][Keep each output in arrival order] with the input.
Start each shutdown case from the original blocked send.

| Action while B waits | Expected result |
| --- | --- |
| [Close the destination to new sends][Report destination closure] | The closure error returns the original B once. Check that B is still live until the caller drops it. |
| [Cancel the router][Account for a router item at shutdown], then repeat by dropping its owner | Observe one release of B without a return or delivery. Freeing space cannot restart the send. |
| [End the input feed with C buffered][Drain routed outputs after input closes] | The send stays pending until A is read. Receive B, then C. Drain the outputs at different rates and observe both end. Compare each ordered list of IDs with the expected assignments and the successful sends. |

In a separate run, [fail the predicate for B][Report a routing check failure]
before dispatch. Check that the caller gets the original B and the predicate
error. Count one decision for B and none for C.

For either error, cancellation and owner drop, [drain both outputs][Drain outputs after the router stops].
Check that each queued item arrives once, B appears on neither output and
both readers reach the end without any caller closing the remaining outputs.
Resume the source at C.

[Race closure with cancellation][Resolve a send during shutdown] using the same blocked send. Gate
the second event on the router recording the first. Delay collection of
the outcome. Closure first returns B once. Cancellation first releases B
once. Drop the owner before collecting a closure error in a separate run
and observe one release of B. In all three cases C remains unread.

For a separate [check just after enqueue][Deliver each item to its selected output],
read A to free a slot. Pause the router after the destination accepts B
and cancel before the caller observes success. Only the destination can
yield B, exactly once.

#### Worker pool shutdown

Validate [the shared pool](REQUIREMENTS.md#need-worker-pool "Validates")
with two collectors, two workers and one queue slot per worker. Record
acceptance, starts, exits, releases and outcomes independently by job ID.

1. Hold both workers busy and queue B1 on the second. Have both collectors
   submit for key A on the first worker. Call the accepted job A1. [Withdraw the waiting
   submission][Withdraw a waiting job]. Expect one release, no returned job
   and zero starts even after space opens.
2. Let the first worker take A1. Hold it running and have the same collector
   [queue A2 immediately][Free a queue slot when a worker takes a job].
   The other collector's submission A3 waits. Let the second
   worker [finish B1 while A3 waits][Keep unrelated jobs moving]. [Check worker assignments][Keep a key on its assigned worker]
   and verify that the idle worker takes no job for A.
3. [Drop A1's submitter][Keep accepted jobs when a submitter leaves] while
   another caller retains the ability to wait. Close the pool and check that
   [A3 comes back with the refusal][Refuse waiting jobs on closure].
   Fail A1 and require [A2 to start only after A1 exits][Serialize jobs for the same key]. Collect
   [one outcome per accepted ID][Account for every accepted pool job].

Repeat with [a panic in A1][Isolate a failed pool job] under unwinding.
Keep B1 active through the failure and verify it still finishes. In a third
run, let A1 exit and A2 start, then close just after A3 is accepted. Check
that A3 runs after A2 and yields one outcome. Also submit to an already
closed pool and verify the original job returns without starting.

For [pool owner drop][Stop work when the pool owner is dropped], retain
waiters for a completed job, a running job and an accepted queued job.
Keep a fourth submission waiting. Drop the pool owner. Expect the fourth
job back with a refusal, cancellation and zero starts for the queued job,
and a stop request for the running job. Gate its cleanup and check that
its waiter stays pending until exit. Compare the three accepted IDs with
three outcomes, including the unchanged completed result.

Separately have two callers [compete for the last slot][Share admission capacity]
with unkeyed jobs. Count one acceptance before another slot opens. Submit
the same key from both callers and compare the order of starts with the
order of acceptance. [Rotate unkeyed work][Choose a worker with room] across three
workers. Fill one queue, check turns among the other two, then reopen
the first and verify it participates again.

#### Stream observation

Validate [diagnosis of a stalled or failed stream](REQUIREMENTS.md#need-diagnostics "Validates").
Compare each report's counters with independently recorded item IDs and
task exits. Interrupt and resume a read to [check admissions][Count each admission once].
Distinguish [queue and processing limits][Identify which limit stopped intake]
by holding the queue full with a job running. On spawned executors also
pause a job before it starts and let it finish while delivery is paused.
Read the counts at each point without consuming the result. Inline, poll
to advance the job and check the counts before and after delivery.

| Event | [Completions][Remove exited jobs from running counts] | [Deliveries][Account for every delivery] | [Skips][Count intentional skips separately] | [Discards][Account for discarded work] |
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
second report with the same tag. [Check each application's counts][Isolate application counts]
while one finishes and the other waits.

- [Measure allocations with recording disabled][Preserve zero-allocation workloads with observation disabled].
  Repeat the [identity pipeline measurement][Avoid extra storage when adapting a source]
  with observation available but turned off. The allocation count must stay at zero.
- [Compare recording on and off][Observe a run without changing its results]
  for the same reads, starts and outcomes. [Compare releases and exits][Preserve cleanup under observation]
  after cancellation and after owner drop.
- [Trace each failure and cancellation][Locate a failure across tasks] to
  its run, stage and item. Give the applications [opposite filters and sampling
  settings][Control diagnostics per application] and compare their output.
  Include a unique marker in a log line and check that [default diagnostics
  omit it][Exclude raw log entries by default].

Check [one trace ending][Close each trace once] on success, failure,
explicit cancellation and owner drop. Cancel a connected run, await
cleanup and drop the owner. Verify that the cancellation still identifies
the correct run, stage and item and the drop adds no second ending.

### Work across service instances

Before scheduling distributed work, run the relevant scenario in separate
processes with a downstream caller and its transport.

- For [queue recovery](REQUIREMENTS.md#need-durable-queue "Validates"), run
  the [restart scenario](#durable-queue-recovery) with persistent storage
  and a destination that recognizes repeated item IDs.
- For [remote retry](REQUIREMENTS.md#need-remote-retry "Validates"),
  distinguish an [unknown route with zero calls][Report where dispatch failed],
  a [known but unreachable destination][Identify an unsent request] and
  [a lost reply after sending][Report an uncertain remote outcome].
  Lose the receipt and check that acceptance is unknown. Keep the receipt
  but lose the result and check that only completion is unknown. In both
  cases verify the request ID and destination. [Retry the same order ID][Retry a remote request safely]
  within the guarantee and count one order. Check a [refusal][Recognize a remote refusal] with zero
  orders, then resubmit a corrected request and count one order. Hold the service after issuing a
  [receipt][Distinguish acceptance from completion], then return a result. Repeat with an application error and
  require a completed request in both runs. Require [zero automatic retries][Avoid an unsafe retry]
  after expiry or without a guarantee.
- For [worker loss](REQUIREMENTS.md#need-remote-workers "Validates"),
  [route around a full worker][Choose an available remote worker]. Have two
  gateways [compete for the last slot][Enforce a shared worker limit] and
  count one acceptance. Disconnect the worker before and after recording
  completion. [Look up the job through the surviving gateway][Account for a job after worker loss]
  twice. Preserve confirmed acceptance and require the recorded success
  or application error if available. Otherwise require unknown completion.
  Check [zero replacement starts][Avoid duplicate work after worker loss] while a different job progresses.
  [Track destinations][Skip a departed worker] from departure through rejoin.
- For [partition handoff](REQUIREMENTS.md#need-partition-handoff "Validates"),
  compare [key assignments][Agree on a key’s owner] across gateways before
  and after restart. Move A while A1 is active. Leave its completion
  unknown and [hold A2 until A1 is settled][Preserve key order during handoff]. [Finish B on another partition][Keep other keys moving].
  Settle A1, then check that A2 can start. Send old-owner
  replies before and after the new result and verify [only the new owner
  can commit it][Protect the new owner’s result].

#### Durable queue recovery

Run this proposed acceptance scenario with separate producer, queue and
consumer processes. Keep storage intact. Record accepted IDs, delivery
attempts, destination writes and confirmations independently.

1. Submit a batch to a queue with one outstanding slot. Suppress the reply
   after durable acceptance. [Recover the receipt by ID][Resolve a lost queue receipt]
   and check that only one item exists. Release the producer’s copy.
2. [Restart the queue][Recover an acknowledged item]. Compare the delivered
   ID and contents with the original batch. Record the batch at the destination
   and stop the consumer before it confirms processing.
3. Expire the claim. [Redeliver the batch][Recognize a redelivered item]
   to another consumer with a new claim. Verify the destination recognizes
   the ID and avoids a second write. Confirm processing, suppress the reply
   and [repeat that confirmation][Retire confirmed work].
4. Restart the queue and consumer again. Submit and read a later marker.
   Require one original acceptance, two deliveries of that batch, one
   destination write, one retirement and one slot returned. Verify no
   outstanding copy remains. Record how the destination prevented duplicates.

Use controlled time for expiry and retry boundaries. Check each case
against the provider's declared limits.

| Boundary | Independent check |
| --- | --- |
| [Refused or unknown][Distinguish refusal from uncertain acceptance] | Refuse before acceptance and recover the original batch. Lose a reply after acceptance and observe an unknown outcome with its ID. Outside the retention window count zero automatic retries. |
| [Conflicting submissions][Reject conflicting queue submissions] | Reuse an ID with different contents. Require a conflict and confirm the original contents are unchanged. |
| [Outstanding work][Share queue capacity across producers] | Race two producers for the last slot. Hold the winner ready, claimed and delayed in turn. Admit no further item until confirmation or a durable move to failed work. Exercise both releases separately. |
| [Active claims][Bound active deliveries] | Leave outstanding capacity above the claim limit. Hold the last claim, then release, expire or confirm it. Observe one new claim in each run. |
| [Item size][Limit the size of a queued item] | Compare the maximum size with one byte over. Reject the larger item with no loss of capacity. |
| [Claim ownership][Claim an item for processing] | Race two consumers, renew the winning claim past its original expiry, then relinquish it. After reassignment [reject stale renewals, releases and confirmations][Reject an expired delivery claim]. |
| [Retries][Bound delivery retries] | Set a limit of two attempts. Restart during the retry delay. Check no early delivery, exactly two attempts for repeated transient failures or expired claims and one for a permanent failure. [Finish B while A waits][Allow independent deliveries to finish out of order]. |
| [Failed work][Preserve failed queue items] | Restart and check the original ID, contents, cause and attempt count. [Request replay][Replay a failed queue item] while full, verify the record survives, then free space and observe one new attempt under the same ID. |
| [Consumer shutdown][Stop a queue consumer safely] | Stop while one claim is active and another item is ready. Confirm the active item or relinquish it. Only the replacement can claim further work. |
| [Backlog][Inspect outstanding queue work] | Hold one item in each state. Compare counts and oldest outstanding age with the acceptance log before and after restart. Reading the counts must cause zero claims. |

## Stream verification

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

### Stream migration coverage

Exercise each public workflow through its native stream entry. Use a singleton
for one request, adapt a finite iterator once at entry, and pass an open feed
directly. A collection can itself be one request. Check ordering, errors,
borrowing and cancellation at the boundary the caller uses.

Share fixtures with direct tests of primitives and finite compatibility adapters.
The publishing and HTTP workflows exercise both entry points. Keep public
snippets and benchmark callers consistent with the examples they demonstrate.

The [v0.10 migration inventory](https://github.com/anrim/cgp-concurrency/blob/v0.10.0/TESTING.md#migration-progress-on-the-integration-candidate) records the examples and suites exercised at `6ce5360` and reconciles the acceptance-test counts.

### Composition and borrowing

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

### Choose the records before comparing reports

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

### Admission and cleanup

Use gates, wake observations, drop guards and counters. Count successful
upstream reads separately from polls returning `Pending`. Keep the source
open until a result reaches the caller.

Compare [live admission][Bound outstanding map items] and [batch refill][Refill an ordered batch on completion]
at limit two. On spawned executors, hold one admitted job before its first
poll while the other runs. Check two source reads and no third admission.
With a live map, check that delivery, a skip or disposal releases each slot
once. For the ordered report, hold A and complete B, C and D in turn.
Track at most two active calls and three retained results before A finishes.
Release A and compare all four results in input order.

For [nested maps][Bound each nested map independently], set both limits to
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
| [Fold](../crates/tests/cgp-concurrency-tests/tests/facade/accumulate/yielding.rs) | [Each poll][Yield during long folds] processes fewer than 8,192 items, including the last. Each pending poll makes progress and wakes the caller. Resume to the expected sum or stop and check the borrowed tail. |
| [Filter](../crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/selection.rs) | Append a match after the skips. [Pause with skips left][Yield during long runs of skips], observe a wake, then resume to one match or drop and read the next untouched input. |
| [Ordered map](../crates/tests/cgp-concurrency-tests/tests/map_collections.rs) | At limits 1 and 16,384, [interrupt the report][Interrupt an ordered report] after a wake and before exhaustion. The next borrowed item follows the last admission. |
| [Search](../crates/tests/cgp-concurrency-tests/tests/facade/sequential.rs) | With no match, [interrupt the search][Interrupt a ready search] after at least one read and before the final read. Resume the source at the first unread item. |

For the proposed connection, run the [connected stage checks](#connected-stages)
through the facade in each supported mode.

### Check stream storage

Measure the size of the owned values separately from heap allocations.
Use 4,096 elements of four bytes each.

- The [pass-through doctest](../crates/tests/cgp-concurrency-tests/README.md#check-native-stream-conversion)
  checks that the [entire output stream][Avoid duplicate array storage] occupies less than 32,768 bytes,
  including the unsigned input array. Check zero extra heap allocations
  through the first read separately.
- The [array fold](../crates/main/cgp-handler-extra/tests/accumulate.rs)
  compares [two pending folds][Bound array storage for a fold] with the same signed array, accumulator
  and step. The direct fold must occupy less than the stream fold’s size
  plus 8,192 bytes.

### Compare stream costs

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

## Local checks and CI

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
exchanges thread IDs inside two simultaneous polls on both runtimes. The timeout
bounds a broken rendezvous. The [node tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs)
exercise `HandlerGraph::run` directly under both worker spawners, check dependency
limits and pause the coordinator after admission to verify an
unrequested result drops before the join is polled again.

```sh
cargo test --locked -p cgp-concurrency-tests --all-features --test dispatch executor::parallel
cargo run --locked -p cgp-concurrency --features tokio,smol --example parallel_graph
```

The [executor wiring tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
run a pipe with parallel branches, a promoted join and a promoted map with the
same handler types on inline and worker applications. Both worker pools must
run two branches on distinct threads before either can return. They also check
task failures and dropping a bounded map with queued input. The context
tests count application clones for a two-branch join and a map with one
slot. Inline calls borrow. Local and worker calls clone once, even when
the map refills its slot.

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

### Mapped graph requests

The [dispatch cases](../crates/tests/cgp-concurrency-tests/tests/dispatch/mapped_graphs/configurations.rs)
run seven caller behaviors inline and on both runtimes’ local and worker
executors. Each test name identifies its configuration and behavior, for example
`mapped_graphs::configurations::spawned::tokio_worker::resume_after_source_closure`.
The request-limit case gives concurrent requests different node limits. The inline
[build approval workflow](../crates/tests/cgp-concurrency-tests/tests/acceptance/graph_checks.rs)
reads B before A’s eventual error and exercises caller-owned shutdown. Closing the
feed and signalling the parent yields two cancellations and zero approvals.
A separate [worker overlap test](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs)
gates one node from each request on different worker threads before either finishes.
The [parallel node failure tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/graph_runs/parallel.rs)
check the original graph error after active parallel work finishes. [Step admission][Start steps with satisfied prerequisites] · [Failure and drain][Drain active steps after failure]

Run the matrix together with the inline workflow using

```sh
cargo nextest run --locked -p cgp-concurrency-tests --all-features -E 'test(mapped_graphs::configurations) | test(graph_checks::)'
```

For direct graph validation and lifecycle checks, run the shared executor cases
using `cargo nextest run --locked -p cgp-concurrency-tests --all-features --test dispatch -E 'test(graph_runs::)'`.

### Handler extension checks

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
runtime crates, even through examples and tests. The facade uses the
extensions for `Keep`. CI builds the publishable archives together so
Cargo verifies the facade against the packaged extensions. It also runs
workspace doctests and warning-free documentation checks.

## Tracing results to requirements

Start with [caller coverage](#caller-coverage). Search for the stable ID to find
the same requirement across the design, tests, roadmap and release history.
List the current test names from the workspace when you need an individual case.

```sh
rg -nF 'req-stream-limit' docs/*.md CHANGELOG.md
cargo nextest list --locked --workspace --all-features
cargo test --locked --workspace --all-features --doc -- --list
```

In the PR, link the requirement and the caller’s workflow. Record the command,
configuration, commit and observed outcome.

[Abandon a pending decision]: REQUIREMENTS.md#req-abandon-a-pending-decision "Verifies"
[Abort one task in isolation]: REQUIREMENTS.md#req-abort-one-task-in-isolation "Verifies"
[Accept a native stream]: REQUIREMENTS.md#req-accept-a-native-stream "Verifies"
[Accept an empty group]: REQUIREMENTS.md#req-accept-an-empty-group "Verifies"
[Account for a job after worker loss]: REQUIREMENTS.md#req-account-for-a-job-after-worker-loss "Verifies"
[Account for a router item at shutdown]: REQUIREMENTS.md#req-account-for-a-router-item-at-shutdown "Verifies"
[Account for discarded work]: REQUIREMENTS.md#req-account-for-discarded-work "Verifies"
[Account for every accepted pool job]: REQUIREMENTS.md#req-account-for-every-accepted-pool-job "Verifies"
[Account for every delivery]: REQUIREMENTS.md#req-account-for-every-delivery "Verifies"
[Account for items after cancellation]: REQUIREMENTS.md#req-account-for-items-after-cancellation "Verifies"
[Agree on a key’s owner]: REQUIREMENTS.md#req-agree-on-a-keys-owner "Verifies"
[Allow a renamed dependency]: REQUIREMENTS.md#req-allow-a-renamed-dependency "Verifies"
[Allow exclusive access on workers]: REQUIREMENTS.md#req-allow-exclusive-access-on-workers "Verifies"
[Allow independent deliveries to finish out of order]: REQUIREMENTS.md#req-allow-independent-deliveries-to-finish-out-of-order "Verifies"
[Attach the source on first poll]: REQUIREMENTS.md#req-attach-the-source-on-first-poll "Verifies"
[Avoid an unsafe retry]: REQUIREMENTS.md#req-avoid-an-unsafe-retry "Verifies"
[Avoid duplicate array storage]: REQUIREMENTS.md#req-avoid-duplicate-array-storage "Verifies"
[Avoid duplicate work after worker loss]: REQUIREMENTS.md#req-avoid-duplicate-work-after-worker-loss "Verifies"
[Avoid extra storage when adapting a source]: REQUIREMENTS.md#req-avoid-extra-storage-when-adapting-a-source "Verifies"
[Await a cancelled graph]: REQUIREMENTS.md#req-await-a-cancelled-graph "Verifies"
[Await a running blocking call]: REQUIREMENTS.md#req-await-a-running-blocking-call "Verifies"
[Bound active deliveries]: REQUIREMENTS.md#req-bound-active-deliveries "Verifies"
[Bound adjacent stages independently]: REQUIREMENTS.md#req-bound-adjacent-stages-independently "Verifies"
[Bound application copies]: REQUIREMENTS.md#req-bound-application-copies "Verifies"
[Bound array storage for a fold]: REQUIREMENTS.md#req-bound-array-storage-for-a-fold "Verifies"
[Bound blocking pool occupancy]: REQUIREMENTS.md#req-bound-blocking-pool-occupancy "Verifies"
[Bound delivery retries]: REQUIREMENTS.md#req-bound-delivery-retries "Verifies"
[Bound each nested map independently]: REQUIREMENTS.md#req-bound-each-nested-map-independently "Verifies"
[Bound graph requests and steps independently]: REQUIREMENTS.md#req-bound-graph-requests-and-steps-independently "Verifies"
[Bound outstanding map items]: REQUIREMENTS.md#req-stream-limit "Verifies"
[Bound the queue between stages]: REQUIREMENTS.md#req-bound-the-queue-between-stages "Verifies"
[Bound the size of an inline join]: REQUIREMENTS.md#req-bound-the-size-of-an-inline-join "Verifies"
[Cancel a graph scope]: REQUIREMENTS.md#req-cancel-a-graph-scope "Verifies"
[Cancel a task and resume a wait]: REQUIREMENTS.md#req-cancel-a-task-and-resume-a-wait "Verifies"
[Cancel overlapping graphs together]: REQUIREMENTS.md#req-cancel-overlapping-graphs-together "Verifies"
[Cancel queued blocking work]: REQUIREMENTS.md#req-cancel-queued-blocking-work "Verifies"
[Check blocking work for transfer]: REQUIREMENTS.md#req-check-blocking-work-for-transfer "Verifies"
[Check branch inputs]: REQUIREMENTS.md#req-check-branch-inputs "Verifies"
[Check graph input types]: REQUIREMENTS.md#req-check-graph-input-types "Verifies"
[Check the types selected by a tag]: REQUIREMENTS.md#req-check-the-types-selected-by-a-tag "Verifies"
[Choose a worker with room]: REQUIREMENTS.md#req-choose-a-worker-with-room "Verifies"
[Choose an available remote worker]: REQUIREMENTS.md#req-choose-an-available-remote-worker "Verifies"
[Choose how to read a dual source]: REQUIREMENTS.md#req-choose-how-to-read-a-dual-source "Verifies"
[Choose how to stop a task]: REQUIREMENTS.md#req-choose-how-to-stop-a-task "Verifies"
[Choose steps for each request]: REQUIREMENTS.md#req-choose-steps-for-each-request "Verifies"
[Choose where to submit a group]: REQUIREMENTS.md#req-choose-where-to-submit-a-group "Verifies"
[Claim an item for processing]: REQUIREMENTS.md#req-claim-an-item-for-processing "Verifies"
[Clean up a partially accepted group]: REQUIREMENTS.md#req-clean-up-a-partially-accepted-group "Verifies"
[Close each trace once]: REQUIREMENTS.md#req-close-each-trace-once "Verifies"
[Collect each job outcome]: REQUIREMENTS.md#req-collect-each-job-outcome "Verifies"
[Collect results in input order]: REQUIREMENTS.md#req-collect-results-in-input-order "Verifies"
[Compare graph concurrency limits]: REQUIREMENTS.md#req-compare-graph-concurrency-limits "Verifies"
[Compare throughput and memory use]: REQUIREMENTS.md#req-compare-throughput-and-memory-use "Verifies"
[Complete an empty join]: REQUIREMENTS.md#req-complete-an-empty-join "Verifies"
[Complete an empty report]: REQUIREMENTS.md#req-complete-an-empty-report "Verifies"
[Connect a custom stage]: REQUIREMENTS.md#req-connect-a-custom-stage "Verifies"
[Continue after an item error]: REQUIREMENTS.md#req-continue-after-an-item-error "Verifies"
[Continue past a connected item error]: REQUIREMENTS.md#req-continue-past-a-connected-item-error "Verifies"
[Control diagnostics per application]: REQUIREMENTS.md#req-control-diagnostics-per-application "Verifies"
[Count each admission once]: REQUIREMENTS.md#req-count-each-admission-once "Verifies"
[Count intentional skips separately]: REQUIREMENTS.md#req-count-intentional-skips-separately "Verifies"
[Defer group submission]: REQUIREMENTS.md#req-defer-group-submission "Verifies"
[Deliver a ready peer]: REQUIREMENTS.md#req-deliver-a-ready-peer "Verifies"
[Deliver each item to its selected output]: REQUIREMENTS.md#req-deliver-each-item-to-its-selected-output "Verifies"
[Deliver ready map results]: REQUIREMENTS.md#req-deliver-ready-map-results "Verifies"
[Deliver ready matches and errors]: REQUIREMENTS.md#req-deliver-ready-matches-and-errors "Verifies"
[Determine when a parallel step fails]: REQUIREMENTS.md#req-determine-when-a-parallel-step-fails "Verifies"
[Dispatch a pipeline by its code tag]: REQUIREMENTS.md#req-dispatch-a-pipeline-by-its-code-tag "Verifies"
[Distinguish a failed check from rejection]: REQUIREMENTS.md#req-distinguish-a-failed-check-from-rejection "Verifies"
[Distinguish acceptance from completion]: REQUIREMENTS.md#req-distinguish-acceptance-from-completion "Verifies"
[Distinguish refusal from uncertain acceptance]: REQUIREMENTS.md#req-distinguish-refusal-from-uncertain-acceptance "Verifies"
[Distinguish task outcomes]: REQUIREMENTS.md#req-distinguish-task-outcomes "Verifies"
[Drain a graph after a task failure]: REQUIREMENTS.md#req-drain-a-graph-after-a-task-failure "Verifies"
[Drain a mapped stream]: REQUIREMENTS.md#req-stream-drain "Verifies"
[Drain accepted requests after input closes]: REQUIREMENTS.md#req-drain-accepted-requests-after-input-closes "Verifies"
[Drain active steps after failure]: REQUIREMENTS.md#req-drain-active-steps-after-failure "Verifies"
[Drain feeds independently]: REQUIREMENTS.md#req-drain-feeds-independently "Verifies"
[Drain outputs after the router stops]: REQUIREMENTS.md#req-drain-outputs-after-the-router-stops "Verifies"
[Drain routed outputs after input closes]: REQUIREMENTS.md#req-drain-routed-outputs-after-input-closes "Verifies"
[Drop a group independently]: REQUIREMENTS.md#req-drop-a-group-independently "Verifies"
[Drop a stream of active graphs]: REQUIREMENTS.md#req-drop-a-stream-of-active-graphs "Verifies"
[Enforce a shared worker limit]: REQUIREMENTS.md#req-enforce-a-shared-worker-limit "Verifies"
[Exclude raw log entries by default]: REQUIREMENTS.md#req-exclude-raw-log-entries-by-default "Verifies"
[Expand log files into lines]: REQUIREMENTS.md#req-expand-log-files-into-lines "Verifies"
[Feed typed results into the next handler]: REQUIREMENTS.md#req-feed-typed-results-into-the-next-handler "Verifies"
[Finish a bounded connection]: REQUIREMENTS.md#req-finish-a-bounded-connection "Verifies"
[Finish a search with no early decision]: REQUIREMENTS.md#req-finish-a-search-with-no-early-decision "Verifies"
[Fix the stream limit at setup]: REQUIREMENTS.md#req-fix-the-stream-limit-at-setup "Verifies"
[Fold or reduce an empty stream]: REQUIREMENTS.md#req-fold-or-reduce-an-empty-stream "Verifies"
[Free a queue slot when a worker takes a job]: REQUIREMENTS.md#req-free-a-queue-slot-when-a-worker-takes-a-job "Verifies"
[Free capacity on a skip]: REQUIREMENTS.md#req-free-capacity-on-a-skip "Verifies"
[Give the router dedicated outputs]: REQUIREMENTS.md#req-give-the-router-dedicated-outputs "Verifies"
[Handle each accepted item once]: REQUIREMENTS.md#req-handle-each-accepted-item-once "Verifies"
[Handle errors supplied as data]: REQUIREMENTS.md#req-handle-errors-supplied-as-data "Verifies"
[Hold a parent slot for a nested graph]: REQUIREMENTS.md#req-hold-a-parent-slot-for-a-nested-graph "Verifies"
[Identify an unsent request]: REQUIREMENTS.md#req-identify-an-unsent-request "Verifies"
[Identify which limit stopped intake]: REQUIREMENTS.md#req-identify-which-limit-stopped-intake "Verifies"
[Inspect outstanding queue work]: REQUIREMENTS.md#req-inspect-outstanding-queue-work "Verifies"
[Interrupt a pending search]: REQUIREMENTS.md#req-interrupt-a-pending-search "Verifies"
[Interrupt a ready search]: REQUIREMENTS.md#req-interrupt-a-ready-search "Verifies"
[Interrupt an ordered report]: REQUIREMENTS.md#req-interrupt-an-ordered-report "Verifies"
[Isolate a failed pool job]: REQUIREMENTS.md#req-isolate-a-failed-pool-job "Verifies"
[Isolate application counts]: REQUIREMENTS.md#req-isolate-application-counts "Verifies"
[Isolate overlapping graph requests]: REQUIREMENTS.md#req-isolate-overlapping-graph-requests "Verifies"
[Join results in branch order]: REQUIREMENTS.md#req-join-results-in-branch-order "Verifies"
[Keep a borrowed source with the caller]: REQUIREMENTS.md#req-keep-a-borrowed-source-with-the-caller "Verifies"
[Keep a key on its assigned worker]: REQUIREMENTS.md#req-keep-a-key-on-its-assigned-worker "Verifies"
[Keep a key on one output]: REQUIREMENTS.md#req-keep-a-key-on-one-output "Verifies"
[Keep a selection tag local]: REQUIREMENTS.md#req-keep-a-selection-tag-local "Verifies"
[Keep accepted jobs when a submitter leaves]: REQUIREMENTS.md#req-keep-accepted-jobs-when-a-submitter-leaves "Verifies"
[Keep cancellation under caller control]: REQUIREMENTS.md#req-keep-cancellation-under-caller-control "Verifies"
[Keep each output in arrival order]: REQUIREMENTS.md#req-keep-each-output-in-arrival-order "Verifies"
[Keep expanded results in file order]: REQUIREMENTS.md#req-keep-expanded-results-in-file-order "Verifies"
[Keep individual results available]: REQUIREMENTS.md#req-keep-individual-results-available "Verifies"
[Keep other keys moving]: REQUIREMENTS.md#req-keep-other-keys-moving "Verifies"
[Keep pending work after a preview]: REQUIREMENTS.md#req-keep-pending-work-after-a-preview "Verifies"
[Keep the original match]: REQUIREMENTS.md#req-keep-the-original-match "Verifies"
[Keep unrelated jobs moving]: REQUIREMENTS.md#req-keep-unrelated-jobs-moving "Verifies"
[Limit copies when starting branches]: REQUIREMENTS.md#req-limit-copies-when-starting-branches "Verifies"
[Limit the size of a queued item]: REQUIREMENTS.md#req-limit-the-size-of-a-queued-item "Verifies"
[Locate a failure across tasks]: REQUIREMENTS.md#req-locate-a-failure-across-tasks "Verifies"
[Match a direct graph call]: REQUIREMENTS.md#req-match-a-direct-graph-call "Verifies"
[Measure group overhead]: REQUIREMENTS.md#req-measure-group-overhead "Verifies"
[Measure the cost of a single graph request]: REQUIREMENTS.md#req-measure-the-cost-of-a-single-graph-request "Verifies"
[Move or share graph outputs]: REQUIREMENTS.md#req-move-or-share-graph-outputs "Verifies"
[Observe a cancellation request]: REQUIREMENTS.md#req-observe-a-cancellation-request "Verifies"
[Observe a run without changing its results]: REQUIREMENTS.md#req-observe-a-run-without-changing-its-results "Verifies"
[Offload a blocking call]: REQUIREMENTS.md#req-offload-a-blocking-call "Verifies"
[Order steps without passing data]: REQUIREMENTS.md#req-order-steps-without-passing-data "Verifies"
[Overlap independent branches]: REQUIREMENTS.md#req-overlap-independent-branches "Verifies"
[Pair equal-length inputs]: REQUIREMENTS.md#req-pair-equal-length-inputs "Verifies"
[Pass an accepted item unchanged]: REQUIREMENTS.md#req-pass-an-accepted-item-unchanged "Verifies"
[Pause a producer with a result waiting]: REQUIREMENTS.md#req-pause-a-producer-with-a-result-waiting "Verifies"
[Pause intake at a full output]: REQUIREMENTS.md#req-pause-intake-at-a-full-output "Verifies"
[Poll borrowed work inline]: REQUIREMENTS.md#req-poll-borrowed-work-inline "Verifies"
[Preserve an outcome after completion]: REQUIREMENTS.md#req-preserve-an-outcome-after-completion "Verifies"
[Preserve cleanup under observation]: REQUIREMENTS.md#req-preserve-cleanup-under-observation "Verifies"
[Preserve failed queue items]: REQUIREMENTS.md#req-preserve-failed-queue-items "Verifies"
[Preserve iterable imports]: REQUIREMENTS.md#req-preserve-iterable-imports "Verifies"
[Preserve key order during handoff]: REQUIREMENTS.md#req-preserve-key-order-during-handoff "Verifies"
[Preserve ordered selections]: REQUIREMENTS.md#req-preserve-ordered-selections "Verifies"
[Preserve original positions when grouping items]: REQUIREMENTS.md#req-preserve-original-positions-when-grouping-items "Verifies"
[Preserve the original panic]: REQUIREMENTS.md#req-preserve-the-original-panic "Verifies"
[Preserve zero-allocation workloads with observation disabled]: REQUIREMENTS.md#req-preserve-zero-allocation-workloads-with-observation-disabled "Verifies"
[Prevent a second move]: REQUIREMENTS.md#req-prevent-a-second-move "Verifies"
[Propagate a routing error]: REQUIREMENTS.md#req-propagate-a-routing-error "Verifies"
[Propagate an inline panic]: REQUIREMENTS.md#req-propagate-an-inline-panic "Verifies"
[Protect the new owner’s result]: REQUIREMENTS.md#req-protect-the-new-owners-result "Verifies"
[Read and compose a live output stream]: REQUIREMENTS.md#req-read-and-compose-a-live-output-stream "Verifies"
[Read one item per fold step]: REQUIREMENTS.md#req-read-one-item-per-fold-step "Verifies"
[Recognize a redelivered item]: REQUIREMENTS.md#req-recognize-a-redelivered-item "Verifies"
[Recognize a remote refusal]: REQUIREMENTS.md#req-recognize-a-remote-refusal "Verifies"
[Recover an acknowledged item]: REQUIREMENTS.md#req-recover-an-acknowledged-item "Verifies"
[Recover an unsent item]: REQUIREMENTS.md#req-recover-an-unsent-item "Verifies"
[Recover from an abandoned connection]: REQUIREMENTS.md#req-recover-from-an-abandoned-connection "Verifies"
[Refill an ordered batch on completion]: REQUIREMENTS.md#req-refill-an-ordered-batch-on-completion "Verifies"
[Refuse waiting jobs on closure]: REQUIREMENTS.md#req-refuse-waiting-jobs-on-closure "Verifies"
[Reject a zero blocking limit]: REQUIREMENTS.md#req-reject-a-zero-blocking-limit "Verifies"
[Reject an expired delivery claim]: REQUIREMENTS.md#req-reject-an-expired-delivery-claim "Verifies"
[Reject an incompatible execution choice]: REQUIREMENTS.md#req-reject-an-incompatible-execution-choice "Verifies"
[Reject conflicting queue submissions]: REQUIREMENTS.md#req-reject-conflicting-queue-submissions "Verifies"
[Reject incomplete graph runs]: REQUIREMENTS.md#req-reject-incomplete-graph-runs "Verifies"
[Reject invalid command references]: REQUIREMENTS.md#req-reject-invalid-command-references "Verifies"
[Reject invalid graphs before execution]: REQUIREMENTS.md#req-reject-invalid-graphs-before-execution "Verifies"
[Reject unequal input lengths]: REQUIREMENTS.md#req-reject-unequal-input-lengths "Verifies"
[Release a dropped connection]: REQUIREMENTS.md#req-release-a-dropped-connection "Verifies"
[Release a dropped graph run]: REQUIREMENTS.md#req-release-a-dropped-graph-run "Verifies"
[Release a dropped join]: REQUIREMENTS.md#req-release-a-dropped-join "Verifies"
[Release a pending summary]: REQUIREMENTS.md#req-release-a-pending-summary "Verifies"
[Release a shared result after its last read]: REQUIREMENTS.md#req-release-a-shared-result-after-its-last-read "Verifies"
[Release an unfinished batch]: REQUIREMENTS.md#req-release-an-unfinished-batch "Verifies"
[Release an unread pipeline]: REQUIREMENTS.md#req-release-an-unread-pipeline "Verifies"
[Release pending work after producer failure]: REQUIREMENTS.md#req-release-pending-work-after-producer-failure "Verifies"
[Release undelivered items]: REQUIREMENTS.md#req-release-undelivered-items "Verifies"
[Remove exited jobs from running counts]: REQUIREMENTS.md#req-remove-exited-jobs-from-running-counts "Verifies"
[Replace a group or graph runner]: REQUIREMENTS.md#req-replace-a-group-or-graph-runner "Verifies"
[Replay a failed queue item]: REQUIREMENTS.md#req-replay-a-failed-queue-item "Verifies"
[Report a routing check failure]: REQUIREMENTS.md#req-report-a-routing-check-failure "Verifies"
[Report a spawned handler failure]: REQUIREMENTS.md#req-report-a-spawned-handler-failure "Verifies"
[Report an uncertain remote outcome]: REQUIREMENTS.md#req-report-an-uncertain-remote-outcome "Verifies"
[Report destination closure]: REQUIREMENTS.md#req-report-destination-closure "Verifies"
[Report early consumer exit]: REQUIREMENTS.md#req-report-early-consumer-exit "Verifies"
[Report the first listed branch error]: REQUIREMENTS.md#req-report-the-first-listed-branch-error "Verifies"
[Report the first terminal cause]: REQUIREMENTS.md#req-report-the-first-terminal-cause "Verifies"
[Report where dispatch failed]: REQUIREMENTS.md#req-report-where-dispatch-failed "Verifies"
[Require transferable worker inputs]: REQUIREMENTS.md#req-require-transferable-worker-inputs "Verifies"
[Resolve a lost queue receipt]: REQUIREMENTS.md#req-resolve-a-lost-queue-receipt "Verifies"
[Resolve a send during shutdown]: REQUIREMENTS.md#req-resolve-a-send-during-shutdown "Verifies"
[Respect the graph step limit]: REQUIREMENTS.md#req-respect-the-graph-step-limit "Verifies"
[Resume a connection read]: REQUIREMENTS.md#req-resume-a-connection-read "Verifies"
[Resume a connection shutdown wait]: REQUIREMENTS.md#req-resume-a-connection-shutdown-wait "Verifies"
[Resume a read with active graphs]: REQUIREMENTS.md#req-resume-a-read-with-active-graphs "Verifies"
[Resume an interrupted stream read]: REQUIREMENTS.md#req-stream-resume "Verifies"
[Retire confirmed work]: REQUIREMENTS.md#req-retire-confirmed-work "Verifies"
[Retry a remote request safely]: REQUIREMENTS.md#req-retry-a-remote-request-safely "Verifies"
[Return a validation error]: REQUIREMENTS.md#req-return-a-validation-error "Verifies"
[Return requested outputs in caller order]: REQUIREMENTS.md#req-return-requested-outputs-in-caller-order "Verifies"
[Return the original file error]: REQUIREMENTS.md#req-return-the-original-file-error "Verifies"
[Reuse a graph as one operation]: REQUIREMENTS.md#req-reuse-a-graph-as-one-operation "Verifies"
[Route an item to one handler]: REQUIREMENTS.md#req-route-an-item-to-one-handler "Verifies"
[Run independent work on worker threads]: REQUIREMENTS.md#req-run-independent-work-on-worker-threads "Verifies"
[Run owned work on a local executor]: REQUIREMENTS.md#req-run-owned-work-on-a-local-executor "Verifies"
[Run separate graphs on separate workers]: REQUIREMENTS.md#req-run-separate-graphs-on-separate-workers "Verifies"
[Run unrequested steps]: REQUIREMENTS.md#req-run-unrequested-steps "Verifies"
[Search empty input]: REQUIREMENTS.md#req-search-empty-input "Verifies"
[Select graph outputs in Rust and Hypershell]: REQUIREMENTS.md#req-select-graph-outputs-in-rust-and-hypershell "Verifies"
[Select or transform matches]: REQUIREMENTS.md#req-select-or-transform-matches "Verifies"
[Serialize jobs for the same key]: REQUIREMENTS.md#req-serialize-jobs-for-the-same-key "Verifies"
[Set one limit per graph run]: REQUIREMENTS.md#req-set-one-limit-per-graph-run "Verifies"
[Share admission capacity]: REQUIREMENTS.md#req-share-admission-capacity "Verifies"
[Share queue capacity across producers]: REQUIREMENTS.md#req-share-queue-capacity-across-producers "Verifies"
[Skip a departed worker]: REQUIREMENTS.md#req-skip-a-departed-worker "Verifies"
[Start a summary from the first item]: REQUIREMENTS.md#req-start-a-summary-from-the-first-item "Verifies"
[Start or refuse a task]: REQUIREMENTS.md#req-start-or-refuse-a-task "Verifies"
[Start steps with satisfied prerequisites]: REQUIREMENTS.md#req-start-steps-with-satisfied-prerequisites "Verifies"
[Stop a blocked connection]: REQUIREMENTS.md#req-stop-a-blocked-connection "Verifies"
[Stop a group of jobs]: REQUIREMENTS.md#req-stop-a-group-of-jobs "Verifies"
[Stop a mapped stream]: REQUIREMENTS.md#req-stop-a-mapped-stream "Verifies"
[Stop a pipeline on a stage error]: REQUIREMENTS.md#req-stop-a-pipeline-on-a-stage-error "Verifies"
[Stop a queue consumer safely]: REQUIREMENTS.md#req-stop-a-queue-consumer-safely "Verifies"
[Stop a search on error]: REQUIREMENTS.md#req-stop-a-search-on-error "Verifies"
[Stop an ordered batch]: REQUIREMENTS.md#req-stop-an-ordered-batch "Verifies"
[Stop at the decisive item]: REQUIREMENTS.md#req-stop-at-the-decisive-item "Verifies"
[Stop graph intake on an open feed]: REQUIREMENTS.md#req-stop-graph-intake-on-an-open-feed "Verifies"
[Stop on a summary step error]: REQUIREMENTS.md#req-stop-on-a-summary-step-error "Verifies"
[Stop reading at end of input]: REQUIREMENTS.md#req-stop-reading-at-end-of-input "Verifies"
[Stop waiting for unread output]: REQUIREMENTS.md#req-stop-waiting-for-unread-output "Verifies"
[Stop work when the pool owner is dropped]: REQUIREMENTS.md#req-stop-work-when-the-pool-owner-is-dropped "Verifies"
[Submit a group after cancellation]: REQUIREMENTS.md#req-submit-a-group-after-cancellation "Verifies"
[Support the declared Rust and runtime combinations]: REQUIREMENTS.md#req-support-the-declared-rust-and-runtime-combinations "Verifies"
[Trace notification failures]: REQUIREMENTS.md#req-trace-notification-failures "Verifies"
[Use an ordered group result in generic code]: REQUIREMENTS.md#req-use-an-ordered-group-result-in-generic-code "Verifies"
[Use handlers independently]: REQUIREMENTS.md#req-use-handlers-independently "Verifies"
[Validate before cancellation]: REQUIREMENTS.md#req-validate-before-cancellation "Verifies"
[Validate the whole graph]: REQUIREMENTS.md#req-validate-the-whole-graph "Verifies"
[Wait after the submitter exits]: REQUIREMENTS.md#req-wait-after-the-submitter-exits "Verifies"
[Wait for borrowed async work]: REQUIREMENTS.md#req-wait-for-borrowed-async-work "Verifies"
[Wait for demand]: REQUIREMENTS.md#req-wait-for-demand "Verifies"
[Wake a waiting stream reader]: REQUIREMENTS.md#req-wake-a-waiting-stream-reader "Verifies"
[Wake the peer after a stage fails]: REQUIREMENTS.md#req-wake-the-peer-after-a-stage-fails "Verifies"
[Withdraw a waiting job]: REQUIREMENTS.md#req-withdraw-a-waiting-job "Verifies"
[Yield during long folds]: REQUIREMENTS.md#req-yield-during-long-folds "Verifies"
[Yield during long runs of skips]: REQUIREMENTS.md#req-yield-during-long-runs-of-skips "Verifies"
