# Testing

## Verification

Check each requirement at the smallest boundary that can expose a regression. For behavior,
name the event and expected outcome. For a resource budget, specify the workload, executor,
metric, and limit. Record the observed result beside the task in [TASKS.md](TASKS.md).

For a judgment call, record what the reviewer examined. To check test sensitivity, try the
suspected fault in a temporary checkout. Control event order with futures, channels, or barriers. To test a wakeup, observe `Pending`,
release the gate, and require a wake before polling again.

| Test | Where and how |
| --- | --- |
| Unit | Use Rust `#[test]` in the owning module. Drive portable futures with `futures-lite` and keep executor-specific regressions in the adapter crate. |
| Facade integration | Exercise public wiring, types, and lifecycle behavior in the feature’s integration target in `cgp-concurrency-tests`. Use `async-channel` gates to control progress. |
| Release acceptance | Put caller-visible release scenarios in the downstream crate’s `tests/acceptance/` directory and register them in its `main.rs`. [Acceptance suite](crates/tests/cgp-concurrency-tests/tests/acceptance) |
| Provider contract | Run shared assertions on the supported Tokio and Smol executors. Exercise a replacement provider when the requirement promises custom wiring. [Shared scenarios](crates/tests/cgp-concurrency-tests/tests/task_ownership/scenarios.rs) |
| Property | Compare outcomes with an independent rule. Enumerate small case sets. The downstream test crate uses [Proptest](https://github.com/proptest-rs/proptest) to generate graphs and shrink failures. |
| Doctest | Use rustdoc to compile and run public examples. Pair a `compile_fail` example with a supported use to check a type restriction. |
| Benchmark | Use Criterion for elapsed time and throughput, `cpu-time` for process CPU, and `mod-alloc` for allocations. Compare revisions on the same workload and executor, measuring time and heap use separately. [Benchmark guide](crates/tests/cgp-concurrency-tests/benches/README.md) |

## Validation

Put the caller’s workflow and its expected outcome in one runnable facade example. Embed
the file with `include_str!` in a rustdoc example so CI tests what callers run.
[Map doctest](crates/main/cgp-concurrency/src/batch/map.rs) · [Example commands](README.md#run-the-examples)

For finite `Map`, the admission regression proves a failed job frees a slot. The example borrows
a local log and checks that an error keeps its input position. The
[facade test](crates/tests/cgp-concurrency-tests/tests/facade/main.rs) varies the context
limit and holds a tagged call pending while a direct call fills its own slots.

Record local results and downstream feedback separately. For performance targets, validate the budget
against the caller’s workload. [Admission regression](crates/tests/cgp-concurrency-tests/tests/map_collections/admission.rs) · [Caller example](crates/main/cgp-concurrency/examples/map.rs)

For a supported CLI, exercise the command as a user, then check its exit status and output
with `assert_cmd`. [CLI testing](https://docs.rs/assert_cmd/latest/assert_cmd/)

## Stream verification

Run the three-source caller and HTTP acceptance cases without runtime features.
The [sequential](crates/tests/cgp-concurrency-tests/tests/facade/sequential.rs) and [selection](crates/tests/cgp-concurrency-tests/tests/dispatch/stream_map/selection.rs) regressions exercise the direct combinators.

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
paused consumption. [Benchmark commands](crates/tests/cgp-concurrency-tests/benches/README.md)

### Stream migration coverage

Migrate every example and each workflow exercised by a unit, integration,
regression or documentation test to a native stream entry. Use a singleton
for one request, adapt iterators once at entry, and pass live sources directly.
A request can itself be a collection. Keep the original assertions for
ordering, errors, borrowing and cancellation on the migrated path.

Keep direct tests of individual primitives and finite compatibility adapters.
Where they verify behavior a pipeline depends on, also exercise that behavior
through a stream-driven caller. Share fixtures across both paths. Apply this
to the publishing workflows as well as the `http_logs` demonstration. Update public
snippets and benchmark callers alongside their examples and suites.

#### Migration progress on the integration candidate

The table records the inventory and executed workflows of the earlier migration
candidate at `6ce5360`, based on `8201741`. Its counts come from Cargo metadata
and the source. The eight embedded suites are included in the 33 binaries.

| Inventory | Verified | Evidence |
| --- | ---: | --- |
| Runnable examples | 33/33 | All 24 facade, five handler-extra and four downstream binaries ran. The [example catalogue](README.md#run-the-examples) links each entry and its command. The [release example](crates/main/cgp-concurrency/examples/build/README.md) built, signed and verified an image in a disposable loopback registry. |
| Examples with embedded tests | 8/8 | `zip`, `flat_map`, `partition` and `for_each` checked lengths, borrowed output, order and errors. `build` passed the approval and Docker preview cases. `stream_fold`, `publish_site` and [HTTP logs](crates/tests/cgp-concurrency-tests/examples/http_logs/tests.rs) passed. The HTTP example has 13 regressions alongside its two release scenarios. |
| Integration-test targets | 15/15 | All five handler-extra and ten downstream suites passed. The table below maps them to caller outcomes. |
| Crates with in-source unit tests | 5/5 | The facade exercises [batch dispatch](crates/main/cgp-concurrency/src/batch/mod.rs). The [Tokio](crates/rtes/cgp-concurrency-tokio/src/task.rs) and [Smol](crates/rtes/cgp-concurrency-smol/src/task.rs) suites exercise task ownership. Portable runtime tests directly probe token wakeups, offload and outcomes, paired with [stream-driven task ownership](crates/tests/cgp-concurrency-tests/tests/task_ownership/scenarios.rs) and [blocking](crates/tests/cgp-concurrency-tests/tests/blocking/configuration.rs). Macro parser and diagnostic tests are paired with [generated graphs run from requests](crates/tests/cgp-concurrency-tests/tests/graphs/hypershell.rs). |
| Benchmark targets | 6/6 | `finite` and `map_results` share finite baselines and migrated example callers. `streams` and `stream_reports` measure first delivery, drain and memory. `spawn_join` ran eight executor cases. `task_batches` ran 240 timing samples across submission, join, cancellation and drop. [Workloads and measured results](crates/tests/cgp-concurrency-tests/benches/README.md) |
| Caller and verification guides | 12/12 | Reviewed the root, facade, handler-extra, runtime, Tokio, Smol, downstream, benchmark, build and site READMEs, plus DESIGN.md and this guide. Workspace doctests and warning-denying rustdoc passed. [Stream contract](DESIGN.md#stream-inputs) · [Article workflow](crates/tests/cgp-concurrency-tests/examples/publish_site/README.md) |

| Caller outcome | Passing integration suites |
| --- | --- |
| Construct and fold one stream, including a borrowed source and an open feed | Handler-extra [stream](crates/main/cgp-handler-extra/tests/stream.rs) and [accumulate](crates/main/cgp-handler-extra/tests/accumulate.rs). The [acceptance target](crates/tests/cgp-concurrency-tests/tests/acceptance/main.rs) runs the three-source caller and the HTTP workflows. The [facade](crates/tests/cgp-concurrency-tests/tests/facade/main.rs) checks first-poll attachment and cooperative fold. |
| Route, validate or search a request and preserve early exit | Handler-extra [branch](crates/main/cgp-handler-extra/tests/branch.rs), [validate](crates/main/cgp-handler-extra/tests/validate.rs) and [search](crates/main/cgp-handler-extra/tests/search.rs). The [publication regression](crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs) exercises delivery and cancellation. |
| Collect in input order and limit outstanding work | Downstream [facade](crates/tests/cgp-concurrency-tests/tests/facade/main.rs) checks tagged dispatch and finite compatibility. [map_collections](crates/tests/cgp-concurrency-tests/tests/map_collections.rs) covers a live source, EOF, errors, borrowing and release on drop. |
| Admit bounded work and isolate graph runs | [dispatch](crates/tests/cgp-concurrency-tests/tests/dispatch/main.rs) covers admission, selection and executor placement. [graphs](crates/tests/cgp-concurrency-tests/tests/graphs/main.rs) covers validation, scheduling, per-request state and cleanup. |
| Run a typed group and recover each outcome | Downstream [typed_join](crates/tests/cgp-concurrency-tests/tests/typed_join.rs), [parallel](crates/tests/cgp-concurrency-tests/tests/parallel.rs) and [fork_handlers](crates/tests/cgp-concurrency-tests/tests/fork_handlers.rs) cover borrowed and owned requests, placement and cancellation. |
| Retain ownership of submitted or offloaded work | Downstream [task_ownership](crates/tests/cgp-concurrency-tests/tests/task_ownership/main.rs) and [blocking](crates/tests/cgp-concurrency-tests/tests/blocking.rs) cover join, abort and resource release on both providers. |

On the three-commit series, Rust 1.89 passed 301 unit, integration and example
tests plus 87 doctests. All 33 example binaries built. The 32 in-memory and
runtime examples ran, including both site preview modes. The opt-in Docker Buildx preview passed in a separate run.
The four acceptance cases and eleven ordered-collection regressions also
passed without runtime features. The original inventory’s Docker run and
full historical benchmark sweep are recorded above. [Current stream measurements](crates/tests/cgp-concurrency-tests/benches/README.md#release-series-measurements)

At `824dcf9` the acceptance binary held 143 cases. One three-source test
stayed. Of the other 142, 140 remain as feature regressions. Two overlapping
checks were consolidated. Two HTTP caller scenarios moved from the example
into acceptance. [Audit and count reconciliation](docs/acceptance-audit.md)

### Composition and borrowing

- Start with two local test stages over a stack-pinned, borrowed source.
  Count one build per stage at construction. On first poll, check one attachment
  per stage before any item call. Drop an unpolled preview and observe both
  the stage destructor and source closure. A pass-through iterator supports
  calling `.next().await` directly.
  Poll after the temporary constructor borrow ends. Hand the result to a
  generic stream consumer. Use `UseContext` to dispatch the adapted result
  to the [wired fold report](crates/tests/cgp-concurrency-tests/examples/stream_fold/main.rs)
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
6. Give the fold a long, finite, always-ready source and an immediately
   ready step. Use a counting waker. Require a pending poll with a wake
   before exhaustion. Resume to the expected total. Separately cancel there
   and check the borrowed tail starts just after the last processed item.
   Avoid tying public tests to a particular yield interval. For the v0.10 stream
   filter, repeat with a long run of skipped items followed by one match. Verify
   wake, exact resumption and the unread tail after cancellation. A
   sequential polling model alone cannot establish concurrent cleanup.

For [bounded connections](TASKS.md#connect-handler-stages), extend the same
trace with queued values and blocked sends. Verify peer wakeups, ownership on
closure and the outcome of awaited shutdown separately from dropping the owner.

### Compare stream costs

Use the [benchmark guide](crates/tests/cgp-concurrency-tests/benches/README.md).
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

For composition changes, run the [composition regressions](crates/tests/cgp-concurrency-tests/tests/facade/composition.rs)
to check how a batch, graph and local fork each report a failed item.
In the [validation cases](crates/tests/cgp-concurrency-tests/tests/facade/composition/validation.rs),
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

The [parallel tests](crates/tests/cgp-concurrency-tests/tests/parallel.rs) hold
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
The facade doctests run the [graph examples](README.md#run-the-examples) and
check rejected types and repeated moves. The [two-root example](crates/main/cgp-concurrency/examples/graph_checks.rs)
checks that each branch starts when its own inputs are ready and approval waits for both.

```sh
cargo nextest run --locked -p cgp-concurrency-tests --no-default-features --test graphs
cargo test --locked -p cgp-concurrency --no-default-features --doc
```

The [parallel graph example](crates/main/cgp-concurrency/examples/parallel_graph.rs)
exchanges thread IDs inside two simultaneous polls on both runtimes. The timeout
bounds a broken rendezvous. The [node tests](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs)
exercise `HandlerGraph::run` directly under both worker spawners, check dependency
limits and pause the coordinator after admission to verify an
unrequested result drops before the join is polled again.

```sh
cargo test --locked -p cgp-concurrency-tests --all-features --test dispatch executor::parallel
cargo run --locked -p cgp-concurrency --features tokio,smol --example parallel_graph
```

The [executor wiring tests](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
run a pipe with parallel branches, a promoted join and a promoted map with the
same handler types on inline and worker applications. Both worker pools must
run two branches on distinct threads before either can return. They also check
task failures and dropping a bounded map with queued input. The context
tests count application clones for a two-branch join and a map with one
slot. Inline calls borrow. Local and worker calls clone once, even when
the map refills its slot.

The [local task tests](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/local.rs)
use `Rc` on Tokio and Smol. After one poll admits the branches, the test waits
for them on the same thread without polling the owner. It checks cancellation,
abort on drop, task errors and shared outputs.

The [graph tests](crates/tests/cgp-concurrency-tests/tests/dispatch/executor.rs)
compare readiness, limits, requested order and validation with the same inline
pipe. All three providers invoke the configured runner. The
[example](crates/main/cgp-concurrency/examples/graph_registration.rs) exercises
each binding, checks the complete worker future with `impl_send_handler!` and
runs as a facade doctest.

The same command exercises [worker graph cancellation](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/lifecycle.rs).
Gated nodes hold the outer and inner graphs open. Channel closure shows when each
graph releases an owned or shared payload while spare handles survive. The tests
also drop a group during an error drain and a pending join during cancellation.

```sh
cargo test --locked -p cgp-concurrency-tests --all-features --test dispatch executor
cargo run --locked -p cgp-concurrency --features tokio,smol --example graph_registration
```

The [Hypershell tests](crates/tests/cgp-concurrency-tests/tests/graphs/hypershell.rs)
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

The [graph property tests](crates/tests/cgp-concurrency-tests/tests/graphs/graph/properties.rs)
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
The [nested map test](crates/tests/cgp-concurrency-tests/tests/map_collections/admission.rs)
checks independent stage limits and counts lookups across refills. The [predicate pipe](crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators.rs)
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

The `Map` doctests also run [Zip](crates/main/cgp-concurrency/examples/zip/main.rs)
and [FlatMap](crates/main/cgp-concurrency/examples/flat_map/main.rs). Run their
focused tests to check length mismatches before either iterator advances and
to verify the output when successful and failed reads finish in reverse order.

```sh
cargo test --locked -p cgp-concurrency --no-default-features --example zip --example flat_map
```

The [Partition test](crates/main/cgp-concurrency/examples/partition/tests.rs)
counts predicate calls and checks both groups when later decisions finish first. The
[ForEach tests](crates/main/cgp-concurrency/examples/for_each/tests.rs) hold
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

The [single-item handoff](crates/main/cgp-concurrency/src/executor/tests.rs)
checks that a completed call can release its context while a full queue
holds up delivery. Dropping the send releases only the undelivered item.

```sh
cargo test --locked -p cgp-concurrency --no-default-features --lib executor::tests
```

For `Fork`, check empty admission and fresh tokens without a runtime. On both
adapters, the [admission tests](crates/tests/cgp-concurrency-tests/tests/fork_handlers/admission.rs)
exercise partial refusal and interrupted rollback. The
[cancellation tests](crates/tests/cgp-concurrency-tests/tests/fork_handlers/cancellation.rs)
hold one group pending while another drains after a shared request. The facade doctests
exercise the [application example](crates/main/cgp-concurrency/examples/fork.rs) and the
[explicit executor example](crates/main/cgp-concurrency/README.md#bind-a-spawner-directly).

```sh
cargo test --locked -p cgp-concurrency --no-default-features --lib fork::
cargo nextest run --locked -p cgp-concurrency-tests --all-features --test fork_handlers
cargo test --locked -p cgp-concurrency --all-features --doc
cargo run --locked -p cgp-concurrency --features smol --example fork
```

Nextest runs unit and integration tests in isolated processes. Its timeout bounds a stalled
concurrency test. To run the remaining workspace tests separately, use
`cargo nextest run --locked --workspace --all-features -E 'not binary(=acceptance)'`.
Run doctests with `cargo test --doc` and benchmarks locally with `cargo bench`. [Nextest configuration](.config/nextest.toml)

Before review, run the workflow’s checks from the workspace root with its tool versions and
environment settings. Rustup selects the development compiler from the pinned toolchain.
Linux CI runs on PRs and pushes to `main`. [CI workflow](.github/workflows/tests.yml) · [Rust toolchain](rust-toolchain.toml)

For CGP changes, also check provider wiring locally with
`cargo cgp check --locked --workspace --all-features --all-targets`. [CGP knowledge base](https://github.com/contextgeneric/cgp-knowledge-base)

For dependency updates, check compatibility with the CGP target and minimum Rust version.
`cargo update --dry-run` shows updates within manifest requirements. Cargo-edit’s
`cargo upgrade --dry-run --incompatible allow` shows possible requirement changes.
Verify any cross-target support claim by checking the dependency chain on that target.

### Mapped graph requests

The [dispatch cases](crates/tests/cgp-concurrency-tests/tests/dispatch/mapped_graphs/configurations.rs)
run seven caller behaviors inline and on both runtimes’ local and worker
executors. Each test name identifies its configuration and behavior, for example
`mapped_graphs::configurations::spawned::tokio_worker::resume_after_source_closure`.
The request-limit case gives concurrent requests different node limits. The inline
[build approval workflow](crates/tests/cgp-concurrency-tests/tests/acceptance/graph_checks.rs)
reads B before A’s eventual error and exercises caller-owned shutdown. Closing the
feed and signalling the parent yields two cancellations and zero approvals.
Run the matrix together with that workflow using

```sh
cargo nextest run --locked -p cgp-concurrency-tests --all-features -E 'test(mapped_graphs::configurations) | test(graph_checks::)'
```

For direct graph validation and lifecycle checks, run the shared executor cases
using `cargo nextest run --locked -p cgp-concurrency-tests --all-features --test dispatch -E 'test(graph_runs::)'`.

### Handler extension checks

The [Keep doctest](crates/main/cgp-handler-extra/README.md#keep-one-item)
selects one owned item using only CGP. The [worker tests](crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
register `cgp_handler_extra::Keep` and submit items through the facade's
`Filter` on Tokio and Smol. This requires both crates to use the same type.

The [branch tests](crates/main/cgp-handler-extra/tests/branch.rs) record
each call before its future is polled. They check both choices, predicate
errors and failures from either branch. Separate cancellation tests drop
the singleton stream while the predicate borrows the input and while the selected
branch owns it. The fixture requires a `Send` stream with a non-`Send` tag.
The [example](crates/main/cgp-handler-extra/examples/branch.rs) adapts an
iterator once and checks one routing result per document.

The [validation test](crates/main/cgp-handler-extra/tests/validate.rs) records
the calls in a tagged pipe on an open feed. Only acceptance starts processing.
Only rejection builds a source error. After a predicate error, the next request
succeeds, and closing the source ends the output. The
[article example](crates/main/cgp-handler-extra/examples/validate.rs) retries
the original rejected article through a singleton stream and checks the missing-limit error.

The [accumulation tests](crates/main/cgp-handler-extra/tests/accumulate.rs)
cover the seed, first item, order, pending steps and unread input after failure.
The [downstream tests](crates/tests/cgp-concurrency-tests/tests/facade/accumulate.rs)
check borrowed names, release of owned inputs on drop, local `Rc` values and
whole worker jobs on Tokio and Smol.
The `stream_fold` example type-checks one report for vector and stream inputs.
Its tests run the demo and check the input cutoff, borrowed tail and save counts
on each failure path. [Report tests](crates/tests/cgp-concurrency-tests/examples/stream_fold/tests.rs)
The [publishing pipe](crates/tests/cgp-concurrency-tests/examples/publish_summary.rs)
must report two matches and one error. A draft contributes neither.

The [site tests](crates/tests/cgp-concurrency-tests/examples/publish_site/tests.rs)
hold six article calls open across two sections and check that releasing
each gate wakes the pipeline. The first body load fails last. Its revision
ID must still appear before later pages. The tests compare the formatted
reports with the [documented preview](crates/tests/cgp-concurrency-tests/examples/publish_site/README.md#expected-output)
and check that an all-draft section keeps its name.
An unread revision and a body that fails if polled detect searches past a
decision and attempts to render invalid input. Dropping a pending render
must close its body receiver.

The [delivery tests](crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs)
drain the review queue while publication waits for space. Closing the full
destination returns the unsent document. Dropping the pending call releases
it. Both leave the queued document available.

The [search tests](crates/main/cgp-handler-extra/tests/search.rs) inspect the
remaining iterator after a decision, an error or drop during a pending predicate.
The [downstream searches](crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/search.rs)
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

For each release acceptance scenario, record its nextest target and link its module-qualified
test name to the source under the relevant requirement in `TASKS.md`. For a build check or
benchmark, link the command or report and record the configuration, expected result, and
observed result. Link the validation workflow and its outcome where applicable. Keep the
references current when the evidence moves.

Find a requirement by its nextest name.

```sh
rg -nF 'admission::refills_after_error_and_success_while_first_item_is_pending' TASKS.md
```
