# Composing concurrent handlers {.design}

A CGP `Handler<App, Code, Input>` takes a context, a code tag and an input. Awaiting it yields
`Result<Output, App::Error>`. A whole pipe, parallel group or graph can be
one handler. Start by drawing who needs each value. Then decide which errors
the next stage must see and who owns unfinished work.

- Start with the [design goals](#design-goals) and the application’s executor binding.
- [Choose an operation](#choosing-concurrency) and [set execution policy](#choosing-execution-policy).
- [Compare a pipe with a graph](#when-a-graph-adds-something) and check [graph failure rules](#failure-cancellation-and-drop).
- [Fork owned jobs](#fork-owned-tasks), [request cancellation](#cancellation-and-outcomes) or [offload blocking work](#blocking-work).
- [Find the owning crate](#where-each-operation-belongs) and review [planned adapters](#general-handler-adapters) and [combinators](#combinators).
- Read about [graphs on workers](#graphs-on-workers), [composable streams](#stream-inputs), [bounded connections](#admit-individual-stream-items), [worker pools](#worker-pool-ownership), [stream diagnostics](#observing-stream-progress) and [durable queues](#durable-queue-recovery).

[Requirements and intended use](REQUIREMENTS.md#intended-use)

## Rebuilding the current behavior {.design}

The steps below build on one another. Each ends with a result a caller can check.
Use the [traceability matrix](TRACEABILITY.md#requirements-traceability) to find the rule and checks for each requirement.

| Build in this order | What a caller should be able to demonstrate |
| --- | --- |
| Define a handler and its inputs | Route one value, compose typed steps, or fold and search a stream. Try the same item handler with one request, a finite source and an open feed. A batch can itself be one request. [Stream inputs](#stream-inputs) |
| Give concurrent work an owner | Join independent checks. Run owned tasks locally or on workers, refuse a submission, cancel a group and wait for cleanup. For blocking work, distinguish cancellation before and after the call starts. [Execution choices](#choosing-execution-policy) · [Task ownership](#tasks-and-ownership) · [Blocking work](#blocking-work) |
| Add bounded processing | Hold the first input pending and let the second fail. A live map can deliver the second error immediately. An ordered collector can admit another input and still return the error in second position. Keep the input open to test the live path. [Live delivery](#admission-errors-and-drop) · [Ordered collection](#shared-execution-for-finite-inputs) |
| Compose graphs with those operations | Reject an invalid dependency before any step starts. Run a valid graph, then put the same graph handler in the bounded map. Hold one request, finish or fail its peer, and account for both at shutdown. [Graph scheduling](#validation-and-scheduling) · [Mapped requests](TESTING.md#mapped-graph-requests) |

## Design goals {.design}

CGP Concurrency extends CGP’s inline handler composition with structured
concurrency and parallel execution. Define the data flow once. Keep each
group responsible for the work it starts, including cancellation and cleanup.

**Use one [model for bounded processing](#bounded-processing).** For each
limit, specify what admission counts, who owns the item, what constitutes
delivery and which event releases capacity.

**Execution is selected through CGP wiring.** The application chooses where
independent work runs. Tokio and Smol implement the task operations behind
that choice. Three decisions determine how a pipeline runs.

1. **Sequence the stages.** Upstream CGP's `ComposeHandlers<A, B>` awaits
   `A` in the calling task. On success it passes the output to `B` and awaits
   it in that same task. An error skips the remaining stages. `PipeHandlers`
   chains these pairs. Composition itself adds no task and needs no executor
   binding. Inline execution here simply means awaiting the next stage directly.
2. **Run independent branches.** Bind `AsyncExecutorComponent` on the
   application for joins, default parallel groups, bounded batches, connected
   stages and graph nodes.
3. **Place the whole pipeline.** Await it directly in the current task or
   submit it as one owned job through `Fork`. The child context supplies the
   branch binding inside that job.

Consider the [port report](../crates/main/cgp-concurrency/examples/fork_pipeline.rs).

```text
                  ┌──► Validate ──┐
input ──► Parse ──┤               ├──► Report
                  └──► Analyze ───┘
```

`Parse` and `Report` always run in the task executing the pipe. The default
`ParallelHandlers` group waits for both checks. Only their execution changes with the
binding below. A failed parse skips both checks. A failed check skips the report.

| Provider | Who polls a branch? | What the branch can use |
| --- | --- | --- |
| `InlineExecution` | The calling task | Borrowed inputs, borrowed context and non-`Send` futures |
| `LocalExecution` | A separate task on the local executor thread | Owned `'static` inputs and non-`Send` state such as `Rc` |
| `WorkerExecution` | A separate task that can move between worker threads | Owned `Send + 'static` inputs, results and errors, with a checked `Send` future |

**Wire the branch provider and the runtime separately.** Inline branches
follow the caller, even if the caller moves between threads. They need no
spawner. With the supplied adapters, expose the runtime through
`HasRuntime` and delegate the corresponding spawner to `UseRuntime`.
That provider forwards the operation to the runtime’s implementation of
`CanSpawnLocalTask` or `CanSpawnTask`. Another runtime can implement those
same contracts without changing the handlers or the graph scheduler.

| Application binding | [Tokio adapter](../crates/rtes/cgp-concurrency-tokio/README.md) | [Smol adapter](../crates/rtes/cgp-concurrency-smol/README.md) |
| --- | --- | --- |
| `LocalTaskSpawnerComponent: UseRuntime` | `SpawnOnTokio` submits to a `LocalSet` | `SpawnOnSmol` submits to a Smol `LocalExecutor` |
| `TaskSpawnerComponent: UseRuntime` | `SpawnOnTokio` submits through a runtime `Handle` | `SpawnOnSmol` submits to a Smol `Executor` |

For example, wire `AsyncExecutorComponent: LocalExecution` and expose the
adapter’s `LocalExecutor` on the context. Each check gets a separate local task
that can progress while the pipe waits. For workers, wire `WorkerExecution`,
forward the worker spawner and expose the adapter’s `Executor`. The checks
can overlap on different threads with a multithreaded Tokio runtime or
multiple threads driving the same Smol executor. The
[parallel example](../crates/main/cgp-concurrency/examples/parallel_graph.rs)
demonstrates both. Cargo features make the adapters available. The application
bindings select which one handles each operation.

| Operation | What the application selects | What stays fixed |
| --- | --- | --- |
| `PipeHandlers` | The providers for its stages and where the enclosing operation runs | Stages run in sequence. A stage can start concurrent work. |
| `Join<Jobs>` | The async executor for each branch | One input and one result per job, in declaration order |
| `ParallelHandlers<Jobs>` | The default `Join` uses the async executor. A custom group provider controls its own execution. | Distribute one input, await all branches and report the first declared error |
| `Map<H>` | The async executor for each item and the limit provider | Refill free slots and return all results in input order |
| Rust and Hypershell graphs | The runner admits ready nodes. The async executor starts each admitted node. | Edges, validation, admission limits, requested order and failure precedence |
| `Fork<Jobs>` | `HasForkConfig<Jobs>` selects a local or worker spawner and child context | Submit owned tasks and return a group handle |

**Fork the whole pipe independently of its branches.** Put the pipe in
`type Jobs = Product![Pipeline]`. Select `SpawnLocalTasks<Jobs>` or
`SpawnWorkerTasks<Jobs>` through the parent's `HasForkConfig<Jobs>`. Call
`Fork::<Jobs>::fork(&parent, product![input])` and await the returned group.
Both spawners need owned `'static` work. A local job may hold an `Rc`.
For a worker job, check the complete pipe with `impl_send_handler!`.

With `InlineExecution` on the child, the fork creates one task for the entire
example. With `WorkerExecution` and a worker spawner on the child, the group
submits two additional tasks after parsing. The original task resumes the
pipe with their results. The [caller guide](../crates/main/cgp-concurrency/README.md#run-a-whole-pipeline-as-one-task)
shows both submission paths. The caller owns the fork group. Each join, map
or graph owns the branches it starts.

**Require `Send` at the operation that crosses threads.** A CGP `Handler`
promises a future with the right result. That promise allows a local handler
to hold an `Rc` across an await. An executor that moves work between threads
needs the stronger `SendHandler` contract. Use `impl_send_handler!` to have Rust
check the actual future for a particular provider, context, tag and input.
The macro forwards the operation. It cannot make a non-`Send` future safe to move.

On stable Rust 1.89, our minimum version, a generic caller cannot require
the future returned by `Handler::handle` to be `Send`. Checking the concrete
operation closes that gap. [Return type notation](https://github.com/rust-lang/rust/issues/109417)
would let us write `H::handle(..): Send` directly. Once our minimum stable
compiler supports it, revisit which forwarding implementations we can remove.
Keep checking providers such as `ReturnInput` separately. Its worker path
constructs a different future that carries only the result.

A code tag selects an implementation by type. `Join`, `Map`, `FilterMap`, `Filter` and
`ParallelHandlers` construct `PhantomData<Code>` when dispatching, so the tag
alone imposes no `Send` bound, even when a worker runs the entire group
with inline branches. Check the complete composition when moving it. A wrapper
or handler that retains the marker across an await can still require `Code: Send`.

For a borrowed application, both spawning providers share one clone per
group, map or graph. [An owned map](#admission-errors-and-drop) shares the
application moved into it. Local tasks use `Rc`. Their inputs, results and
errors must be `'static`. Workers share the context through `Arc`, so it must
also be `Send + Sync`. A result moved between workers can be `Send` without
`Sync`, such as `Cell<usize>`. Sharing it across threads requires `Sync`.
Both providers translate task failures through `CanRaiseError<TaskFailure>`.
Explicit forks retain `TaskOutcome`.

CGP resolves the provider **before graph registration erases each concrete
handler type**. Rust can then check each worker future and retain its `Send`
guarantee in storage. All three applications can bind
`HandlerComponent: GraphHandlers<Report>`. Nested graphs use the same wiring.
Running a caller on a worker cannot make a future that holds an `Rc` movable.

[Branch dispatch](../crates/main/cgp-concurrency/src/executor/mod.rs)
· [Inline and worker combinators](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
· [Local task tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/local.rs)

**Keep scheduling independent of branch execution.** With any executor,
wire `HandlerGraphRunnerComponent` to the same scheduler. The facade validates
the graph before invoking it. The default scheduler admits ready nodes up to
the limit and joins the next completion.
A successful branch immediately releases its own dependents. A fixed `Join`
product waits for all its branches, so the graph reuses the individual branch
operations and keeps its own set of pending completions. It owns every admitted
branch through completion, cooperative drain or drop. Dropping the run drops
inline futures and requests abort for spawned tasks. Drive the spawner to let
those tasks release their resources.

[One definition and three application bindings](../crates/main/cgp-concurrency/examples/graph_registration.rs)
· [Worker execution and ownership](#graphs-on-workers)

## Choosing concurrency {.design}

### Provider contracts {.design}

| Operation | Input | What happens on a handler error |
| --- | --- | --- |
| `PipeHandlers<Stages>` | One value passed from stage to stage | Stop at the failing stage. |
| `ParallelHandlers<Jobs>` | One value distributed to every branch | Wait for all. Return the first error in declaration order. |
| `GraphHandlers<Definition>` | One request split into dependent nodes | The default runner stops admission on the first observed failure and drains active nodes. |
| `Join<Jobs>` | One value per job in a typed product | Keep every result in declaration order. |
| `Map<H>::stream` | A stream of requests for one handler | Deliver every result as it becomes ready. |
| `FilterMap<H>::stream` | A stream of requests for a selecting handler | Deliver selected values and errors. Skip `Ok(None)`. |
| `Filter<P>::stream` | A stream and a predicate that borrows each item | Deliver original matches and predicate errors. |
| `CollectMap<H>` | A stream to drain | Return all results in input order after EOF and drain. |
| `Fork<Jobs>` | One owned input per submitted task | Await the group for one task outcome per job, including completed handler errors. |

Pipes, parallel groups and graphs implement `Handler` and describe **data flow**.
`Join` collects a fixed list of results. `Map`, `FilterMap` and `Filter` admit items
up to their limits. The stream stages bind the application’s executor when attached. Use
`Promote<CollectMap<H>>` to pass an ordered report to a handler. A fork gives the caller
a task owner. The application can replace a group or graph runner through its provider bindings.

For example, a failed check has a different effect at each level of this pipe.

```text
PipeHandlers<Product![Promote<CollectMap<ParallelHandlers<Checks>>>, Report]>

document A --> checks --> Ok(receipts) --+
                                        +--> [Ok(receipts), Err(e)] --> Report
document B --> checks --> Err(e) --------+
```

With `InlineExecution`, the calling future polls both documents and their checks.
With either spawner, each admitted document gets a task and each check in the
default parallel group gets a task of its own. The map limit counts documents.
`Report` runs in the enclosing pipe after the map finishes.

The group chooses one error for B. The map keeps it alongside A's receipts.
`Promote` passes the whole vector as a success, so `Report` still runs. To stop
the pipe on a batch error, add a handler that collects the ordered results into
one `Result<Vec<_>, _>`. By then all checks have finished.

### Data flow {.design}

#### One input through a pipe or across branches {.design}

The [pipeline requirements](TRACEABILITY.md#pipeline) cover the handoff
between stages. For [parallel checks](TRACEABILITY.md#parallel-checks),
each additional branch needs a copy of the input.

A **pipe** feeds each success into the next stage. A stage error stops the pipe.
A successful stage can instead return individual results for the next
handler to inspect, including errors.

```text
PipeHandlers<Product![Read, Check, Save]>

input ──► Read ──► Check ──► Save ──► result
```

A **parallel group** gives each branch the same input. This distribution is called
*fan-out*. The group waits for every branch. On success it collects the outputs
into a typed product in declaration order. A downstream handler can combine those
values into one decision (*fan-in*). If branches fail, the first error in declaration
order wins and the next stage is skipped.

```text
PipeHandlers<Product![ParallelHandlers<Product![Smoke, Integration]>, Approve]>

         ┌──► Smoke ────────► smoke receipt ─┐
image ───┤                                   ├──► Approve ──► approved image
         └──► Integration ──► test receipt ──┘
```

Fan-out and fan-in describe how values flow. Neither requires spawning tasks.
Inside [`ParallelHandlers`](../crates/main/cgp-concurrency/src/parallel.rs),
`Distribute` clones once per extra branch and moves the original into the last
branch. A single branch can consume a non-cloneable input. The selected provider
returns a product of results. `Collect` turns it into one result containing a
product of successes, or propagates the first declared error.
Use a reference, `Rc` or `Arc` when every branch needs the same allocation.

Both helpers are private. The application supplies an ordinary handler for
fan-in. Here `Approve` checks that both receipts identify the same image.

When approval needs to inspect failures too, use `Promote<Join<Jobs>>`
with one input per job and pass the product of results to a reporting handler.

The [container example](../crates/main/cgp-concurrency/examples/build/README.md)
also stages the image in a third branch.

#### When a graph adds something {.design}

A single root followed by independent branches that meet at one stage is easy
to express as a pipe containing a parallel group. Build once, run both checks,
then approve. Use that composition when both checks need only the image.

```text
PipeHandlers<Product![Build, ParallelHandlers<Product![Smoke, Scan]>, Approve]>

                 ┌──► Smoke ──┐
input ──► Build ─┤            ├──► Approve
                 └──► Scan ───┘
```

Now suppose `Scan` needs a policy fetched independently of the build. We want
the fetch to overlap the build. A slow fetch should leave `Smoke` free to start
as soon as there is a slot. This graph has two roots.

```text
source ──► Build ──────┬──► Smoke ──────────────────┐
                       │                            ├──► Approve
                       └────────────────┐           │
                                        ├──► Scan ──┘
policy ─────► FetchPolicy ──────────────┘
```

| When this finishes | What becomes eligible to run |
| --- | --- |
| `Build` | `Smoke` immediately. Also `Scan` if the policy is ready. |
| `FetchPolicy` | `Scan` once the image is ready, even if `Smoke` is still running. |
| Both checks | `Approve` with the two receipts. |

Putting `Build` and `FetchPolicy` in one parallel group makes the next stage
wait for both. Putting the fetch after `Build` loses their overlap. Duplicating
`Build` would risk checking different images. Explicit edges let both checks
read the same build with `share()` and wait only for their own prerequisites.
The default runner starts eligible nodes as slots become available.

The [two-root example](../crates/main/cgp-concurrency/examples/graph_checks.rs)
sets the limit to two. It releases the policy once smoke starts and holds the
smoke result until the scan passes. Approval checks that both receipts refer
to the same image before the pipe publishes it.

The smoke node runs a parallel group so it can pass the image along with the
test result. The release pipe takes the graph's approval and publishes the image.

```rust
type Smoke = ParallelHandlers<Product![ReturnInput, SmokeTest]>;
type Release = PipeHandlers<Product![GraphHandlers<Checks>, Publish]>;
```

Each handler registered as a node occupies one slot until it returns. Its internal
checks can overlap. Register those checks as separate nodes if the graph's
limit must count each one. See the [runnable graph stage](#use-a-graph-as-a-handler).

### Combinators {.design}

A handler describes one operation. A combinator takes an operation and builds
a new one from it. Multi-item pipelines accept a native stream of requests.
For example, `Check` reads one document and returns a report or an error.
`Map<Check>::stream` delivers those outcomes as they become ready.
`CollectMap<Check>` returns them in input order after the source closes.
Wrap that collector in `Promote` to pass the ordered vector into a pipe or graph.

The context supplies a [stage limit](#choosing-a-map-limit), defaulting to `map_limit`.
With two slots, an ordered collector can admit the next input when either call finishes.
A live map holds that slot until delivery, skip or disposal. In an ordered report, every
result keeps its input position, including errors.

```text
CollectMap<Check> with two slots

         time ──────────────────────────────────────────────►
slot A   Check(document 0) ───────────────────► Ok(report 0)
slot B   Check(document 1) ──► Err(e)
                                Check(document 2) ──► Ok(report 2)

result   [Ok(report 0), Err(e), Ok(report 2)]
```

Document 2 can start while document 0 is still pending. The error stays at index 1.

The [provider selection example](../crates/main/cgp-concurrency/examples/provider_selection.rs)
maps a whole parallel group over each document. The application supplies `map_limit`
when it constructs the context.

```rust
type Checks = ParallelHandlers<Product![CheckBytes, CheckLines]>;
type Review = CollectMap<Checks>;
```

With two slots, up to four checks can be active. A document holds its slot until
both checks finish.
With a limit of one, documents run in sequence and the two checks on each
document can still overlap. Each map invocation has its own slots.

#### Map finite collections {.design}

For iterable compatibility, call `Map::<H>::map(&app, inputs)` for the unit code tag or bind `Map<H>` to
`AsyncComputerComponent` to supply a tag. On first poll, the map reads the
positive limit once, even for empty input. It pulls items only into free slots
and retains results for the whole batch. Dropping it also drops its iterator
and any unread inputs it owns. [Map example](../crates/main/cgp-concurrency/examples/map.rs)

### Execution {.design}

#### One input per handler {.design}

`Join` and `Fork` both pair handlers with inputs by position.
The input and result types can differ across positions. Choose based on who
drives the work and how long it can live.
A join can overlap independent branches. The empty join finishes
immediately. Dropping the join releases its retained results and
inline work and requests abort of outstanding spawned branches.

```text
Join::<Product![ReadHost, ParsePort]>::join

name ──► ReadHost ───► Result<Host, Error> ─┐
                                            ├──► caller receives both results
text ──► ParsePort ──► Result<Port, Error> ─┘

Fork::<Product![ReadHost, ParsePort]>::fork

caller ──► submit owned jobs ──► HandlerTasks ──► await later
             │                                       │
             ├──► ReadHost(name)  ──► task outcome ──┤
             └──► ParsePort(text) ──► task outcome ──┘
```

The caller awaits a [join](../crates/main/cgp-concurrency/examples/join.rs). Local
branches may borrow caller data. Worker branches own their inputs. Once all finish,
the caller gets a typed product with one `Result` per handler in declaration order. The inline future retains unfinished branches and completed results. The join size check guards against duplicating storage for the remaining branches.

A [fork](../crates/main/cgp-concurrency/examples/fork.rs) submits owned tasks to the
application's executor and returns a group owner. Another caller can
await the group after the submitter exits. Awaiting it preserves both task
failures and handler errors. For example, `TaskOutcome::Completed(Err(e))` means
the task finished and its handler reported `e`. Use `tasks.await` or
`tasks.join().await` to collect a fork. Calling `Join::join` creates a
separate computation.

Both operations can run the same handlers when their inputs meet the ownership
requirements. A context can select a local or worker spawner for a fork. Switching
a join to a fork also changes lifetimes, cancellation and the result type. Keep
that choice visible to the caller.

#### Choosing execution policy {.design}

Choose [execution providers](TRACEABILITY.md#execution-policy) by type when wiring the application. Read limits and build
child contexts per call. The code tag travels to the handlers independently
of the policy key.

| Family | Where the application chooses | What can change per call |
| --- | --- | --- |
| `ParallelHandlers<Jobs, Select>` | A `TypeProvider` keyed by the full stage selects an `AsyncComputer`. Defaults to `Join<Jobs>`. | The provider can vary admission and polling order. |
| `Join<Jobs>` | `AsyncExecutorComponent` starts each branch. | One input per job. |
| `Map<H, Limit>` | `AsyncExecutorComponent` starts each item. A `FieldGetter` keyed by the stage defaults to the `map_limit` field. | The positive item limit. |
| [`stream::Queue`](#stream-queue) | `AsyncExecutorComponent` runs both stages on the same application. | Queue capacity and the limits of the two stages. |
| `stream::connect` and `stream::connect_with` | `AsyncExecutorComponent` on the context passed to `start` runs both stages. | Queue capacity and the context of any nested map. |
| `GraphHandlers<Definition>` | Bind `AsyncExecutorComponent` and `HandlerGraphRunnerComponent` independently. | The definition registers nodes, edges, requested outputs and a node limit. |
| `Fork<Jobs>` | `HasForkConfig<Jobs>` selects a spawner per job list. | The child context and the runtime's admission decision. |

Two aliases of the same type share a binding. For different map budgets on
the same handler, use distinct field selectors. For different fork spawners
on the same application, the job lists must differ. Changing the code tag
alone leaves both lookups unchanged.

The default parallel join starts every branch. To cap a fixed group, select a
provider that controls admission and preserves the result product, or register
the branches as graph nodes under one node limit. The graph has its own failure
rules. Several graph definitions can choose different limits and share a runner.

A map of submissions only bounds pending submissions if each call returns its
task owner immediately. To count running tasks, hold the slot until the owner finishes.

#### Selecting execution for a parallel group {.design}

A parallel stage owns [input distribution and result collection](#one-input-through-a-pipe-or-across-branches).
The application can replace the provider between those steps.
The compiler checks the job list and result types against the selected
provider. Generic callers can name the ordered group outcome separately
from the tasks that produce it.

```text
ParallelHandlers<Product![A, B], Select>

input
  | Distribute
  v
(input, input)
  | selected provider (Join by default)
  v
(Result<AOut, E>, Result<BOut, E>)
  | Collect
  v
Result<(AOut, BOut), E>
```

Parentheses stand for typed products. If B fails first and A fails later,
the provider returns `(Err(a), Err(b))` and the stage returns `Err(a)`.

The selector uses CGP's `TypeProvider`. Its default, `UseType<Join<Jobs>>`,
selects the join directly. The join still reads the application’s executor binding.
Set `Select` to `UseContext` to look up the group provider on the application. The [parallel example](../crates/main/cgp-concurrency/examples/parallel.rs)
uses the same pipe on two editors.

```rust
type Summary = ParallelHandlers<Jobs, UseContext>;
type Pipeline = PipeHandlers<Product![Summary, DisplaySummary]>;

delegate_components! { Editor { AsyncExecutorComponent: InlineExecution } }
delegate_components! { MeteredEditor { AsyncExecutorComponent: InlineExecution } }

impl HasType<Summary> for Editor {
    type Type = Join<Jobs>;
}

impl HasType<Summary> for MeteredEditor {
    type Type = CountSummaries;
}

impl ExecutesHandlers<Jobs> for CountSummaries {}
```

The full stage type lets one application [select different providers](../crates/tests/cgp-concurrency-tests/tests/parallel.rs)
for groups with identical code tags, inputs and outputs. Both editors borrow the
draft and can use non-`Send` futures.

`ParallelHandlers` and `HasForkConfig` require `ExecutesHandlers<Jobs>` for the
exact ordered product. A stage declaring A then B rejects `Join<Product![B, A]>`
even if both jobs have the same signature. Rust checks the ordered result types
for parallel stages and the corresponding task outcomes for every fork submission.
The marker declares intent. Test a custom provider with same-typed
jobs that finish in reverse order. It must run the declared jobs, forward the
tag and return every result in its declared position. Document who owns any
work left when the caller drops the future.

#### Scope of concurrency limits {.design}

| Policy | What occupies one slot | Who shares the limit |
| --- | --- | --- |
| Finite map limit | One active item, including all its nested checks | One map call |
| Graph definition | One active node, including a nested graph | One graph run |
| Blocking pool | One queued or running closure | All submissions using the same pool |
| Inline connection capacity | One queued item, until the consumer takes it | One connection |
| Stream map limit | One admitted item, including time before start, until delivery, skip or disposal | One stream map invocation |

For `Map<GraphHandlers<Definition>>`, a request limit of two admits A and B.
If each graph returns a node limit of one from `DefineGraph::register`, one
ready root can start in each. Raising the node limit to two lets both graphs
start two ready roots. C stays in the source while A and B are waiting.
[Mapped graph regression](../crates/tests/cgp-concurrency-tests/tests/dispatch/mapped_graphs.rs)

#### Measuring the effect of a limit {.design}

For one graph request, compare direct execution with a one-item stream
using the same input and requested output. For overlapping requests, fix
the request count and response schedule. Check results and release rounds
before timing. Record executor settings and memory use for batches and
streams. Measure group overhead from submission through completion with
the same jobs and executor. [Benchmark workloads](../crates/tests/cgp-concurrency-tests/benches/README.md) · [Performance requirements](TRACEABILITY.md#performance)

#### Choosing a map limit {.design}

`Map<H>`, `FilterMap<H>` and `Filter<P>` read `map_limit` by default. For independent budgets on the same
application, select fields by name. The application supplies both numbers as
`NonZeroUsize` and can change them without changing the pipeline type.

```rust
use cgp_core::field::impls::UseField;

type Fetches = Map<Fetch, UseField<Symbol!("fetch_limit")>>;
type Resizes = Map<Resize, UseField<Symbol!("resize_limit")>>;
```

For a reusable stage, use `type Fetches = Map<Fetch, UseContext>`. Each application
implements `HasField<Fetches, Value = NonZeroUsize>` and chooses the field to
return. Direct and delegated calls use the same lookup.

The [nested example](../crates/main/cgp-concurrency/examples/map_limits.rs) groups
sensor readings by batch. The [admission test](../crates/tests/cgp-concurrency-tests/tests/map_collections/admission.rs)
holds every reader pending and observes six starts before releasing them.
It also checks that refilling slots never reads the limit a second time.

```text
outer map       two active batches
                ├── batch A ──► three readers active, one waiting
                ├── batch B ──► three readers active, one waiting
                └── batch C     waiting for an outer slot
```

A limit controls admission within one invocation. Concurrent invocations have
independent counters even when they read the same field. For a service-wide
quota, share a permit pool and acquire at the point of resource use. Holding a
permit while waiting for nested work that needs the same pool can deadlock.
Queue capacity and retained output memory need their own bounds.

### Adapting a computation to a handler {.design}

Reuse CGP for the transitions between stages.

| Need | Use |
| --- | --- |
| Pass a value through unchanged | `ReturnInput`, also useful for retaining the original in a fan-out group |
| Feed one success into another handler | `ComposeHandlers<A, B>` for a pair or `PipeHandlers<Stages>` for a list |
| Pass every map or join result to an application handler | `Promote<Map<H>>` or `Promote<Join<Jobs>>` |
| Propagate an async computer's single `Result<T, E>` as the handler result | `TryPromote` when `E` is the context error |
| Use a synchronous `Computer` that returns `Result<T, Context::Error>` as a handler | `TryPromote<PromoteAsync<C>>` from `cgp-handler` |
| Translate a synchronous computer's distinct source error into the context error | Proposed `RaiseResult<C>` using `CanRaiseError<SourceError>` |
| Choose one branch, validate or convert a value | See the [planned handler adapters](#general-handler-adapters) |

The [composition tests](../crates/tests/cgp-concurrency-tests/tests/facade/composition.rs)
reuse one fallible pipe in a batch, a graph and an owned fork.

## Dependency graphs {.design}

Each registration gets a distinct graph-scoped ID, even when two nodes use the
same handler. See [when to choose a graph](#when-a-graph-adds-something) and
[where a graph can run](#tasks-and-ownership).

### Composition and execution {.design}

| API | Responsibility |
| --- | --- |
| `HandlerGraph` | Register nodes, validate dependencies and run a graph directly. |
| `DefineGraph::register` | Build a fresh graph from each input and select its limit and outputs. |
| `GraphHandlers<Definition>` | Expose that definition as an ordinary CGP handler. |
| `AsyncExecutorComponent` | Choose inline polling, local tasks or worker tasks for every graph on this context. |
| `HandlerGraphRunnerComponent` | Bind the scheduling provider for any executor. Consumers require `CanRunHandlerGraph`. |
| `HandlerGraphRunner` | Implement scheduling for a validated graph. The default is `RunDependencyGraph`. |

For a direct run on any executor bind `HandlerGraphRunnerComponent` to `RunDependencyGraph`.
For `GraphHandlers`, use `WithGraphScope<RunDependencyGraph>` or choose a custom
`NestedGraphScope` binding. The scoped binding supports both entry
points and carries cancellation through nested calls. See the
[custom runner](../crates/main/cgp-concurrency/README.md#write-a-custom-graph-runner).

### Use a graph as a handler {.design}

The [endpoint example](../crates/main/cgp-concurrency/examples/graph_stage.rs)
[uses a graph as one step](TRACEABILITY.md#graph-reuse) in a pipe. The graph
registers two independent roots, one for the host and one for the port. It
requests both values in that order.

```mermaid
flowchart LR
    input["Hostname"] --> host
    subgraph graph["GraphHandlers · Endpoint"]
        host["Resolve host"]
        port["Supply port"]
    end
    host --> pair["Host and port"]
    port --> pair
    pair --> format["FormatEndpoint"]
```

```rust
type RenderEndpoint<Host> = PipeHandlers<Product![
    GraphHandlers<Endpoint<Host>>,
    FormatEndpoint,
]>;
```

**At compile time**, Rust checks that the chosen host provider accepts the input,
that the requested product matches the formatter's input and that the application
supplies the required capabilities. A pipe forwards each successful output directly.
A conversion is another handler in the pipe.

**At runtime**, each call to `GraphHandlers<Endpoint<Host>>` builds a fresh graph from the input.
`DefineGraph::register` returns the concurrency limit and output handles. After both
roots succeed, the pipe passes their values to `FormatEndpoint`. Changing the host
provider lets the same pipe render a supplied hostname or a loopback address.

[Mapping a single request](TRACEABILITY.md#concurrent-graphs) preserves its direct result. With two requests
in flight, the map can deliver either result first. Independent graph
steps can run simultaneously on different workers. The map delivers each graph’s
result or error independently.
A caller can resume an interrupted read. Closing the input lets the caller drain admitted requests.
To cancel the graphs and await cleanup,
the caller first stops intake, signals
the shared parent token and keeps reading outcomes. A scope controls graph
steps. The map can still pull C when a slot opens if its input stays live.
For a two-request run, lend the map a source limited to two items, leaving
the underlying feed open. After draining A and B, release the adapter and
resume the feed at C. Dropping the map owner
stops intake and abandons the remaining outcomes.

### Edges and ownership {.design}

- `root` supplies an initial input. `then` consumes one output handle or a product
  of handles. A consumer receives the values in the specified edge order.
- Rust rejects a type mismatch or a second move. To give multiple readers the same
  allocation, consume the handle with `share()` and clone the resulting handle.
  Each registered reader receives an `Arc<T>`. The graph releases its copy after
  the last registered read, including any requested result.
- `order(before, after)` adds a prerequisite by ID and leaves both values available.
  Registration starts no work. [Graph builder](../crates/main/cgp-concurrency/examples/validate_graph.rs)

### Validation and scheduling {.design}

`HandlerGraph::run` [checks the entire graph](TRACEABILITY.md#graph-validation) and requested outputs before invoking the
configured `HandlerGraphRunnerComponent`. A zero limit, cycle, unknown ID or foreign handle
rejects the run before even an independent root starts. This includes
disconnected nodes and empty output lists.

`RunDependencyGraph` [fills free slots with ready nodes](TRACEABILITY.md#graph-execution). Each active step holds
one slot within the graph limit. Success releases dependents
whose final prerequisite has completed. Every registered node runs once on success,
including disconnected nodes. Requested results follow caller order. A custom runner
receives a `ValidatedGraph` and can choose when to admit ready work. The facade reports
incomplete execution if a runner returns success early on a healthy graph.
To preserve an observed failure through cleanup, call `drain_after_error`.
Returning a provider error alone can drop active siblings. Keep admitted work
in the graph so the facade can drain it if cancellation interrupts the runner.
[Runner example](../crates/main/cgp-concurrency/examples/run_graph.rs)

### Failure, cancellation and drop {.design}

A parallel node [reports failure](TRACEABILITY.md#graph-shutdown) only when its whole group returns. While a branch is pending, another ready step can use a separate slot and supply the first observed node error.

- **Failure.** The default runner stops admission on the first observed error, releases
  skipped work and drains admitted handlers. A spawned task failure follows
  the same drain path after conversion to an application error. Failure leaves the cancellation token
  unchanged. A sibling waiting only on that token needs an explicit cancellation request.
  An error recorded by `drain_after_error` survives provider cleanup and cancellation.
  [Cancel during an error drain](../crates/main/cgp-concurrency/examples/cancel_graph.rs)
- **Cancellation.** `run.cancel()` signals immediately. Await the run to drain admitted
  handlers. With the default runner, validation errors take precedence, then
  an already recorded failure, then cancellation. Errors seen only while
  draining a cancelled run do not replace cancellation. Give cooperating
  handlers a clone of `graph.cancellation_token()`. A run cancelled before
  its first poll still validates, then exits before binding the context or
  starting work.
- **Drop.** Dropping the run releases queued inputs, inline futures and retained
  outputs, including during a drain. For separately spawned nodes it requests
  abort. The executor must run to finish cleanup. A running [blocking closure](#blocking-work) retains its slot.
- **Composition.** `GraphHandlers` forwards handler errors. The application's
  `CanRaiseError<GraphRunError<Infallible>>` translates invalid, cancelled and incomplete runs.

A nested graph holds one outer slot and has its own limit. For the usual
`WithGraphScope` binding on any executor, derive `Clone` and `HasField` on the application and
initialize `graph_scope: GraphScope` with `GraphScope::default()`. Registration
sees the incoming context. The runner and nodes use a per-run clone with the
new token. Share mutable services across clones when updates must be visible
to the caller. The scope passes through ordinary pipes. Parent cancellation
signals descendants. Cancelling a child signals only its subtree. If that child returns
an error, the parent applies its ordinary failure policy. Top-level runs start
independently with the default empty scope. A supplied scope gives them a common
cancellation parent.

Cancellation closes **graph admission**. An admitted node can still be a pipe
or map that starts more work. Pass the token to operations that must stop too.
Likewise, a parallel node reports an error only after all its branches return.
The graph observes the node's result at that point.

### Hypershell graph definitions {.design}

The facade re-exports `#[graph]` and `hypershell!` from `cgp_concurrency::hypershell`.
Use them for a fixed graph of application commands with unit input and
`'static` command outputs. Use `DefineGraph` for input borrowed per invocation.

```rust
#[graph(limit = 2)]
type Endpoint = hypershell! {
    Graph[
        Shared<ReadHost>,
        Apply<KeepHost, Inputs[ReadHost]>,
        Apply<FormatUrl, Inputs[ReadHost]>,
    ]
};
```

Choose one source for the maximum number of active nodes in each invocation.

| Attribute | Limit |
| --- | --- |
| `#[graph(limit = 2)]` | A `usize` expression evaluated once per call. Zero fails validation before any node starts. |
| `#[graph(limit_from = UseField<Symbol!("endpoint_limit")>)]` | A `NonZeroUsize` field on the application. |
| `#[graph(limit_from = UseContext)]` | The application implements `HasField<Endpoint, Value = NonZeroUsize>` for this graph. |

`limit_from` accepts any CGP `FieldGetter` keyed by the public graph type. The
definition reads it once during registration. Concurrent invocations have separate
budgets. Both forms use the same validation and runner as a hand-written graph.

The macro generates one `DefineGraph` implementation. Bind `Endpoint: Endpoint`
on each application. The alias, the command tags and the `limit_from` key stay
the same when the executor changes.

Each node dispatches its own command tag through the application, even when
the enclosing graph runs under another tag. For worker commands,
`impl_send_handler!` on `UseContext` checks the concrete dispatch future for
each command and input, including nested graphs. The caller can also submit
the enclosing graph through `Fork`. [Runnable registration example](../crates/main/cgp-concurrency/examples/hypershell.rs)

Here both readers receive the same `Arc`. Terminal outputs form a product in declaration order. A single terminal returns its value directly. Names must identify one earlier registration. Use `At<N>` for the
zero-based position of a repeated command. Rust checks inputs and owned moves. All providers validate the limit
before starting work. [Comparison with hand-written edges](../crates/tests/cgp-concurrency-tests/tests/graphs/hypershell.rs)

## How handlers run {.design}

### Tasks and ownership {.design}

| Where work runs | What can cross the boundary | What drop does |
| --- | --- | --- |
| Caller polls inline join, map or graph branches | Local borrows and non-`Send` futures | Releases pending futures and retained results. |
| Local executor polls an owned task | Owned `'static` state, including `Rc` | The owner requests abort. The executor must run to reclaim the task. |
| Worker executor polls an owned task | Child context, input, future, output and error must also be `Send` | Same abort and cleanup rules. |

A handler panic unwinds through its polling task when unwinding is enabled.
The supplied executors report a spawned task panic to its owner. A spawned map item or graph node raises that failure through the application’s error conversion.

Check the complete worker operation with `SendHandler` or `impl_send_handler!`.
A pipe can satisfy `Handler` and still return a non-`Send` future. The graph checks
each registered handler against the [application binding](#design-goals).

### Graphs on workers {.design}

Wire `AsyncExecutorComponent: WorkerExecution` to run independent nodes of
one invocation simultaneously. A multithreaded Tokio runtime or multiple
threads driving the same Smol executor can poll separate node tasks in parallel.
In the [example](../crates/main/cgp-concurrency/examples/parallel_graph.rs),
both siblings register asynchronously. An observer checks their thread IDs
while both final polls are active.

```text
                     graph coordinator (limit 2)
                              |
                     A finishes and releases B and C
                              |
worker 1              B --------> D (needs only B)
worker 2              C ------------------------->
                              |
                     collect requested outputs
```

The [worker registration](../crates/main/cgp-concurrency/src/graph/worker.rs)
takes the ready inputs and submits the handler through the application's
`CanSpawnTask` binding at admission. Each task owns its input and an `Arc`
to the same scoped context. Its join occupies one slot until the scheduler
observes completion. A producer writes to its own graph-owned slot before
returning success. Its join carries only status. If there are no readers or
the graph has discarded the slot, the producer releases its result immediately.
Only the coordinator releases edges, after observing success.
A dependent can use the next free slot immediately. Output order still follows
the requests. Nested graphs each have their own budget.

The context, dispatched values and errors must satisfy
`Send + 'static`. Shared access to the context requires `Sync`. A task that
terminates without a handler result goes through `CanRaiseError<TaskFailure>`.
The scheduler applies the same failure precedence and cooperative drain to
these errors. Dropping the coordinator drops pending joins and requests abort.
The executor must keep running for cleanup. No node task is detached.

[Parallel execution tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/parallel.rs)
check simultaneous polls, dependency readiness, ordering and failure handling
on both runtimes. [Caller guide](../crates/main/cgp-concurrency/README.md#run-independent-nodes-on-worker-threads)

#### Submit the whole graph {.design}

An application can submit a graph or its enclosing pipe as one owned `Fork`
job on Tokio or Smol. In the [runnable example](../crates/main/cgp-concurrency/examples/graph_registration.rs),
the inline call borrows text, the local tasks own an `Rc` and the workers own a `String`. All use
the same graph through `UseContext` and pass the same requested values to the formatter.

Submitting a node checks that node’s future. Submitting a graph also checks
the coordinator, including the application’s runner. Apply `impl_send_handler!`
to the concrete graph or pipe at that boundary. A custom runner can retain
local state when only its nodes cross threads.

The caller can await the worker stage directly. Using `Fork` gives the coordinator
and formatter their own task and returns a group handle. In either case the
coordinator submits each admitted node to the worker context's spawner.
The [worker tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor.rs)
check execution off the submitting thread on both runtimes.

Moving the graph preserves dependency order, node limits, requested
output order, failure precedence and nested cancellation. The outer task
reports termination through `TaskOutcome`. A graph error remains a handler
result. The submitting context can drop before the caller awaits the group.
Keep the runtime driving the task through completion or abort.

#### Cancel the group and drain the graph {.design}

Pass the token from `Fork::fork_cancellable` or `fork_cancellable_with` to
`GraphScope::from_token` on the child context. Each graph invocation derives a
child token. The same one-way link carries a request through a pipe and down
nested graphs, including a graph entered after the request. Direct
`HandlerGraph::run` uses the builder's own token.

Each graph applies [failure precedence](#failure-cancellation-and-drop) to the
errors it has observed. If the outer graph records a failure and starts draining
a nested node, a later group request stops nested admission and preserves the
outer failure. Await the group to finish that drain. Dropping the group or join
requests abort, which can interrupt admitted work.

The graph releases its stored value on the last registered read. Entering a
drain discards unread values with the job factory. Admitted jobs own their
inputs until they finish or drop. The [worker lifecycle tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/lifecycle.rs)
retain spare handles and observe release on success, failure, cancellation
and abort on both runtimes.

#### Register against the application’s executor {.design}

[`DefineGraph`](../crates/main/cgp-concurrency/src/graph/composite.rs), `HandlerGraph`
and `GraphHandlers` use the same types across applications. For a definition
generic over the context, use `HasAsyncExecutor`, `OutputOf<App, T>` and
`SharedOf<App, T>`. Each `RegisterNode` bound checks one concrete handler
before erasure. Worker registrations and pending joins retain `Send`, so the
complete graph can itself serve as a worker branch.
[Registration guide](../crates/main/cgp-concurrency/README.md#one-graph-with-three-executors)

Worker output handles hold weak references. An owned slot stores `T` and the read
count. Only `graph.share(output)` adds a graph-owned slot for `Arc<T>`, so only
shared reads require `Sync`. The first reader creates the allocation and the last
registered reader takes the graph's copy. Discarding the job factory releases both
kinds of slots, even if a spare handle survives.
[Worker storage](../crates/main/cgp-concurrency/src/graph/worker.rs)

`PipeHandlers<Product![UseContext, FormatReport]>` delegates its first stage to
the application's `HandlerComponent` for the incoming code tag and input.
Bind that slot to `GraphHandlers<Report>` on each application. If the enclosing
pipe already occupies that slot, name the stage provider explicitly or use
a distinct dispatch key to avoid calling the pipe recursively.

Check the complete pipe with `impl_send_handler!` on the concrete worker context,
code tag and input. `SpawnWorkerTasks` receives one job for the pipe. The graph
still counts admitted nodes against its own limit, including a nested run as one
outer node. [Parity tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor.rs)
drive inline, local and worker nodes through the same dependencies, limits and failures.

#### Compatibility with the next releases {.design}

**Combinators.** A publisher can use `Filter<Ready>` to select documents,
then run a report graph for each match. The predicate borrows one document
across an await. That borrow ends before the document moves into the result.
Keep predicate errors alongside the reports and forward the publish tag.
A graph can itself supply the item operation, as in `Map<GraphHandlers<Report>>`.
The batch limit counts documents and each graph has its own node limit.
A caller using borrowed views must produce owned inputs before worker
submission. See the [predicate example](#borrowing-errors-and-worker-boundaries).

**Bounded stages.** A publisher can await the graph and send its requested
outputs in order. The graph limit counts admitted nodes until the runner
observes completion. Each nested graph has its own limit. Once the graph
returns, the publisher owns all requested values and the connection has a
separate capacity. A full queue can pause the publisher while it still holds
the rest of the results. It cannot limit how many results the graph collected.

In the [two-worker example](../crates/main/cgp-concurrency/examples/parallel_graph.rs)
the graph returns two thread IDs. We checked the following handoff in an async
block on Tokio and Smol. The first value filled the queue. Closing the receiver
returned the unsent second value to the publisher.

```rust
let (tx, rx) = async_channel::bounded(1);
tx.send(left).await.unwrap();
let mut next = std::pin::pin!(tx.send(right));
assert!(futures_lite::future::poll_once(next.as_mut()).await.is_none());
drop(rx);
assert_eq!(next.await.unwrap_err().0, right);
```

A caller needing backpressure during graph execution would need incremental
delivery or smaller runs. If a node itself waits on a send, it holds a graph
slot. Cooperative cancellation must wake that send so the graph can drain.
See [connection shutdown](#shutdown-of-a-bounded-connection) and
[cancellation and owner drop](#cancellation-and-owner-drop). The graph API
returns its requested outputs together.

### Fork owned tasks {.design}

Call `Fork::<Jobs>::fork(&app, inputs)` to choose the [job group](TRACEABILITY.md#job-group) at the call site.
Wire `ForkConfigProviderComponent` once across job lists to select a group spawner and
build the child context. The selected spawner declares `ExecutesHandlers<Jobs>`,
sharing the [job list check](#selecting-execution-for-a-parallel-group) with
parallel stages. The default call uses the unit code tag. Pass an explicit tag
and child to `fork_with` to skip the default child constructor. To bind an
executor directly, use
`SpawnLocalTasks::<Jobs>::on(runtime)` or `SpawnWorkerTasks::<Jobs>::on(runtime)`.

Each child owns its input and a clone of the child context. It can outlive the
parent. The built-in spawners provide three submission paths.

| Operation | Admission | Cancellation |
| --- | --- | --- |
| `fork`, `fork_with`, `spawn` | Submit immediately. | Drop the group to request abort. |
| `try_fork`, `try_fork_with`, `try_spawn` | First poll checks admission per child in declaration order. | A signalled token rejects further submissions. Give handlers a clone to observe it after admission. |
| `fork_cancellable`, `fork_cancellable_with`, `spawn_cancellable` | Submit immediately, even with a signalled token. | Only these groups expose `tasks.cancel()`. It signals immediately and returns the join. |

`try_fork` constructs the default child immediately. Dropping the unpolled
submission starts no jobs. An empty group succeeds even after cancellation.
On refusal the spawner stops, aborts accepted children and drains them before
returning the admission error. Dropping the pending submission during
this drain releases the remaining handles. Only awaiting the refusal
confirms all accepted children have exited. Effects may already have happened.

Cancellable groups use a fresh token unless the caller supplies one to
`fork_cancellable_with`. Share a token to signal several groups and await
each separately. Dropping a group or its join requests abort for that group's
unfinished children and leaves the token unchanged. Await the group for one outcome per job.
[Fork API and examples](../crates/main/cgp-concurrency/README.md#fork-handlers)

## Cancellation and outcomes {.design}

Successful submission returns a [`TaskHandle`](TRACEABILITY.md#owned-task). Its owner chooses how to stop or await the task.

| Call | Effect |
| --- | --- |
| `request_cancel()` | Signal the cooperative token. Current waiters wake and later waiters observe the same request. The task can clean up or finish normally. |
| `abort()` | Request a stop at a poll boundary. A completed task keeps its outcome. A running blocking closure runs to exit. |
| `drain().await` | Borrow the owner until termination. An interrupted wait can be retried. Consume the terminal outcome once. |
| `cancel().await` | Signal cooperative cancellation and drain. |

A handler error is a completed result, `TaskOutcome::Completed(Err(error))`. The other task
outcomes are `Cancelled`, `Panicked` with an optional message, and `RuntimeFailure` if the
executor discards accepted work. Cancellation and abort have separate CGP components, so an
owner can combine a cooperative token with a native abort handle.
Aborting one task leaves peers on the shared token alone. With unwinding,
an execution panic takes precedence over a second panic during cleanup.
An inline panic unwinds to the caller without a task boundary.
[Runtime contract and panic handling](../crates/rtes/cgp-concurrency-runtime/README.md#cancellation-and-outcomes)

## Blocking work {.design}

For [blocking work](TRACEABILITY.md#blocking-work), call `executor.with_blocking(slots)?` on either adapter's `Executor` or `LocalExecutor`.
Zero slots return `io::ErrorKind::InvalidInput`. The configured executor drives and spawns
on the same runtime. Its `blocking_pool()` handle shares the offload limit with the executor.
To use a native runtime directly, wrap it with the adapter’s `Blocking::new(runtime, slots)`.
Custom CGP contexts can wire either component to `BlockingProvider`.
The caller can offload the call while the executor handles other requests.

`BlockOnComponent` drives a future on the calling thread. The future may hold non-`Send`
values across an await, and its output may borrow from the caller.

`UnblockComponent` returns a task owner immediately.
The closure and result must be `Send + 'static`.
For example, draining `app.unblock(move || std::fs::read(path))`
yields `TaskOutcome<std::io::Result<Vec<u8>>>`.

- **Admission.** Clones share a positive limit. Each submission waits asynchronously for
  a slot and holds it from native submission through closure exit, including time in the queue.
- **Cancellation.** Stopping a queued closure by cancellation, abort or owner drop prevents user code from running.
  A worker also checks for cancellation immediately before calling user code. In either
  case, cancellation drops the closure and yields `Cancelled`, or `Panicked` if its destructor
  unwinds. Once user code starts, it can finish normally or unwind.
- **Drain.** The worker releases its slot before publishing the outcome, even if the owner
  has been dropped. Normal return yields `Completed(T)`, including a typed application error.
  If the runtime discards the job before startup, drain yields `RuntimeFailure`. An unwind
  during execution or cleanup yields `Panicked`. Dropping a pending `drain()` leaves the
  owner available to await the terminal outcome once.

## Package boundaries {.design}

### Current concurrency workspace {.design}

The facade works without either [optional runtime adapter](TRACEABILITY.md#runtime-choice). Dashed arrows mark
those optional dependencies. Applications can use handler extensions alone.
Graph and worker macros resolve the dependency name the caller uses.

```mermaid
flowchart TB
    app["Application<br/>Domain handlers and provider selection"]
    app --> handlers["cgp-handler<br/>Handler and sequential composition"]
    app --> extra["cgp-handler-extra<br/>General CGP handler extensions"]
    extra --> handlers
    app --> facade["cgp-concurrency<br/>Groups, bounded batches and graphs"]
    facade -->|uses and re-exports Keep| extra
    facade --> handlers
    facade --> macros["cgp-concurrency-macros<br/>Graph syntax"]
    facade --> runtime["cgp-concurrency-runtime<br/>Portable task lifecycle"]
    facade -.-> tokio["cgp-concurrency-tokio"]
    facade -.-> smol["cgp-concurrency-smol"]
    tokio --> runtime
    smol --> runtime
    runtime --> selection["cgp-runtime<br/>Runtime selection"]
```

### Dependency direction and ownership {.design}

The [crate map](#where-each-operation-belongs) separates group policy from native
task submission. The facade’s runtime features select which adapters it re-exports. The adapters
implement the portable task contracts and have no dependency on the facade.

The [fork example](../crates/main/cgp-concurrency/examples/fork.rs) selects `SpawnWorkerTasks<Jobs>`
for each job list. This provider borrows the application's runtime through `HasRuntime`
and submits each child through `CanSpawnTask`. Replace the runtime's spawn provider to
change admission.

Both adapters expose an `Executor` for owned `Send` tasks and a `LocalExecutor` for
owned tasks that can hold thread-local state. Their `block_on` drives the selected
executor and accepts a borrowed future. Tokio's local executor drives its own `LocalSet`.
Inside an entered Tokio runtime, the facade's `tokio::spawn` uses the current handle
and returns the same abort-on-drop task owner.

### Inside the concurrency facade {.design}

Applications import from the [crate root](../crates/main/cgp-concurrency/src/lib.rs)
or [prelude](../crates/main/cgp-concurrency/src/prelude.rs).

| Module | Responsibility |
| --- | --- |
| [executor](../crates/main/cgp-concurrency/src/executor/mod.rs) | Bind the context and start calls inline, locally or on workers. |
| [send_handler](../crates/main/cgp-concurrency/src/send_handler.rs) | Check that a worker can move the handler future between threads. |
| [group](../crates/main/cgp-concurrency/src/group/mod.rs) | Check fixed handler lists and collect results in declaration order. |
| [join](../crates/main/cgp-concurrency/src/join.rs) and [parallel](../crates/main/cgp-concurrency/src/parallel.rs) | Pass separate inputs to branches or distribute one input across them. |
| [fork](../crates/main/cgp-concurrency/src/fork/mod.rs) | Spawn owned tasks and manage their handles, cancellation and cleanup. |
| [batch](../crates/main/cgp-concurrency/src/batch/mod.rs) | Limit active calls and return a finite, ordered vector. |
| [stream](../crates/main/cgp-concurrency/src/stream.rs) | Attach a native source and limit admitted work through delivery. |
| [graph](../crates/main/cgp-concurrency/src/graph/mod.rs) | Register dependencies, schedule ready nodes and store outputs. |
| [hypershell](../crates/main/cgp-concurrency/src/hypershell.rs) | Declare graphs and dispatch commands. |

`HasAsyncExecutor` guarantees `BranchExecutor` so generic graph callers can
name `OutputOf` and `SharedOf`. Only the graph needs the underlying
[storage](../crates/main/cgp-concurrency/src/graph/storage.rs). Other operations
can bind a context with `BindBranches` and start each call with `StartBranch`.

Put concurrent [stream mapping](#stream-inputs) in a facade `stream`
module alongside `batch`. Both can reuse private executor code. Keep source
conversion, consumer composition and folding usable without the facade.

### Planned packages {.design}

Use upstream `cgp-handler` first. If a reusable provider only needs CGP
contracts and makes sense without a scheduler, put it in `cgp-handler-extra`.
Exercise it with real callers before proposing it to upstream `cgp-handler`.

The dependency runs from `cgp-concurrency` to `cgp-handler-extra`.
Keep task submission, limits, cancellation and worker checks in the facade
and its runtime crates. Applications can use the extensions without pulling
in the facade. When submitting a general handler to a worker, check the
concrete future at submission.

For example, [`Keep<P>`](../crates/main/cgp-handler-extra/src/keep.rs) can make a
decision on one owned item anywhere a handler is accepted. The facade
re-exports it and uses it inside [`Filter<P>`](../crates/main/cgp-concurrency/src/batch/filter.rs).
The bounded stage needs an executor binding and a limit. An ordered batch also retains result storage.
This distinction also applies to inline batches, which poll several calls
in the calling task.

The facade executes graphs and `cgp-concurrency-macros` generates registration
code. Applications choose which effects are safe to repeat and where progress persists.

The [publishing example](../crates/tests/cgp-concurrency-tests/examples/publish_summary.rs)
streams matching documents and predicate errors into `Fold<Count>` through
the facade. Each arriving result updates the summary. Closing the source and
draining admitted work finishes the report.

### Where each operation belongs {.design}

| Responsibility | Current or planned home | Operations |
| --- | --- | --- |
| Sequential composition | `cgp-handler` (upstream) | `PipeHandlers`, `ComposeHandlers`, `ReturnInput`, `Promote`, `TryPromote` |
| Variant dispatch | `cgp-dispatch` (upstream) | Match by payload or by tagged field |
| General adapters | `cgp-handler-extra` | `Keep`, `BranchHandlers` and `Validate`. Conversion and error lifting remain proposals. |
| Group execution | `cgp-concurrency` | `Join`, `Fork`, `HandlerTasks`, local and worker group spawners |
| Concurrent composition | `cgp-concurrency` | `ParallelHandlers`, `HandlerGraph`, graph runners and `GraphHandlers` |
| Concurrent combinators | `cgp-concurrency` | `Map`, `FilterMap` and `Filter` |
| Sequential combinators | `cgp-handler-extra` | `Fold`, `Reduce`, `Find`, `Any` and `All`. Their `stream` bindings accept a native Rust stream in a tagged pipe. |
| Stream construction | `cgp-handler-extra` | `StreamPipeline` builds a pipeline and attaches its prepared output to a native source on first poll. |
| Stream scheduling | `cgp-concurrency` | Apply the executor, limit admission through delivery and clean up pending calls. Re-export shared adapters. |
| Orchestration | `cgp-workflow` (planned) | Run history, progress, retries and checkpoint recovery |
| Graph syntax | `cgp-concurrency-macros` | Expand graph declarations into facade registrations |
| Task lifecycle | `cgp-concurrency-runtime` | Portable spawn, blocking, cancellation, abort and outcome contracts |
| Native execution | `cgp-concurrency-tokio`, `cgp-concurrency-smol` | Executor integration, native submission and task handles |

Applications own domain handlers such as `Approve`, graph definitions, provider
bindings and limit values. Share services through the context and pass per-run
artifacts through handler outputs. A graph describes dependencies within one
run. Replaying or resuming that graph belongs to workflow policy.

**Why keep `ParallelHandlers` in the facade?** Its [implementation](../crates/main/cgp-concurrency/src/parallel.rs)
distributes an input and collects an ordered product. Those two operations
could be useful upstream. The public stage also defaults to `Join<Jobs>`
and checks the exact job list through `ExecutesHandlers<Jobs>` and the
facade's handler list. Even a [custom execution provider](../crates/tests/cgp-concurrency-tests/tests/parallel.rs)
must preserve that list. Matching output types alone cannot detect swapped
jobs with the same signature.

Keep distribution and collection private for now. A future general adapter
would need a caller outside the join API and a way to preserve job identity
using CGP contracts alone. The facade would still own the default join,
branch execution and cleanup.

### General handler adapters {.design}

[`BranchHandlers`](../crates/main/cgp-handler-extra/src/branch.rs) and
[`Validate`](../crates/main/cgp-handler-extra/src/validate.rs) apply to a single
value and share the borrowed predicate contract with the [collection combinators](#finite-collection-combinators).

#### Publishing a site {.design}

The [site publisher](../crates/tests/cgp-concurrency-tests/examples/publish_site/main.rs)
passes `Publish` through two nested limits. `CollectMap` admits two sections.
Each section collects its bounded article stream in input order. The live
preview uses `FilterMap` with the same article handler and three slots.
Up to six article calls can overlap inline. Each call searches its history
sequentially. A review error stops `Find`. If nothing matches, the article is skipped.
For a match, `ComposeHandlers` runs `Validate` before `BranchHandlers`
chooses the renderer. The application wraps a successful page in `Some`.
Only that renderer loads the body. Both renderers attach the selected
revision ID to a load error. The search never falls back to an older revision.

Each section folds its ordered results into a named report. The step records
article errors as entries so later pages still appear. The
[smaller example](../crates/tests/cgp-concurrency-tests/examples/publish_summary.rs)
starts with empty counters. Here the section name must survive filtering,
even when every article is skipped. Upstream `cgp-handler` supplies composition
and predicate promotion. Neither caller needs a shared seed provider. Keep
the seed and the conversion from an optional revision to an optional page
with the application.

#### Choosing one branch {.design}

Reuse the [borrowed predicate](#borrowing-errors-and-worker-boundaries). The
borrow ends before a branch takes ownership. Forward the original code tag.
Filtering can use the same borrowed check to [keep the original match](TRACEABILITY.md#routing).

```text
BranchHandlers<P, Yes, No>                 Validate<P, MakeError>

          +-- true  --> Yes(input)                   +-- true  --> Ok(input)
P(&input) +-- false --> No(input)          P(&input) +-- false --> raise(MakeError(input))
          +-- error --> Err(e)                       +-- error --> Err(e)
```

In the [document example](../crates/main/cgp-handler-extra/examples/branch.rs),
`Ready` borrows the document once. Only `Publish` or `Review` takes ownership.
Both handle the same input and return the same output type under the original
tag. A predicate error skips both. The selected branch's result passes through
unchanged, including an error. There is no fallback or executor binding.

A stream map can select a handler per item and
count the call until it delivers the result. The proposed router would
pause intake at a full output by awaiting the chosen send. The caller owns admission
and cancellation. Dropping a call during the predicate releases the input.
After dispatch, recovery depends on the selected handler. The
[publishing review](#publish-into-a-stream-or-router) traces a blocked send.

Check `Send` on the complete future. The [branch tests](../crates/main/cgp-handler-extra/tests/branch.rs)
use a non-`Send` tag that selects providers without entering their futures.

Adapt a handler over `&T` with `PromoteRef<H>`. For a pure `Computer` over
`&T` returning `bool`, use `PromoteRef<Promote<PromoteAsync<C>>>`. Both
forms work with the same predicate bound.

#### Validating before a pipe continues {.design}

`Validate<P, MakeError>` uses `BranchHandlers` with upstream `ReturnInput`
on success to pass the input unchanged. On rejection, a private handler passes the original tag and
owned input to the synchronous `MakeError` computer. The context converts
its output through `CanRaiseError`. A predicate error skips both branches.
The [pipe test](../crates/main/cgp-handler-extra/tests/validate.rs) shows that
either error stops the next handler.

The [downstream port checks](../crates/tests/cgp-concurrency-tests/tests/facade/composition/validation.rs)
use the same validation stage before a parallel group and a graph. Import
`Validate` from `cgp_handler_extra`, the pipes and promotion adapters from
`cgp_handler`, and the execution providers from `cgp_concurrency::prelude`.
Here `Present` is a synchronous boolean computer over a reference.

```rust
type Check = Validate<PromoteRef<Promote<PromoteAsync<Present>>>, RejectEmpty>;
type Parallel = PipeHandlers<Product![Check, ParallelHandlers<Product![Spelling, Parse]>]>;
type Graph = PipeHandlers<Product![Check, GraphHandlers<PortGraph>]>;
```

An empty port stops both pipes before any job starts or the graph registers.
For `0443`, both parallel branches see the same string under the `Configure`
tag. The graph passes the spelling to the parser over an edge. A parse error
reaches the caller unchanged. A zero graph limit fails after registration
and reaches the caller through `CanRaiseError<GraphRunError<Infallible>>`.

The caller awaits validation in all three configurations. For the graph,
derive `Clone` and `HasField` on the context, give it a `graph_scope: GraphScope`
field and bind `HandlerGraphRunnerComponent` to `WithGraphScope<RunDependencyGraph>`.
For spawned jobs, bind `RuntimeTypeProviderComponent` to `UseType<R>` and
implement `HasRuntime` to borrow the executor from its shared owner.

| `AsyncExecutorComponent` | Shared input | Additional bindings |
| --- | --- | --- |
| `InlineExecution` | Borrowed `&str` | None |
| `LocalExecution` | Owned `Rc<str>` | Bind `LocalTaskSpawnerComponent` to `UseRuntime` and raise `TaskFailure` |
| `WorkerExecution` | Owned `Arc<str>` | Bind `TaskSpawnerComponent` to `UseRuntime`, raise `TaskFailure` and use `impl_send_handler!` for both jobs |

The [size check](../crates/main/cgp-handler-extra/examples/validate.rs) keeps the
article in a rejection for retry. A retained error can therefore hold the
whole article. The [site publisher](#publish-into-a-stream-or-router) keeps
only its identifier and the reason. For worker submission, check `Send` on
the complete future, including the tag captured by `ReturnInput`.

#### Dispatch by variant {.design}

The [build sketch](../crates/main/cgp-concurrency/examples/build/README.md#proposed-application-extensions)
routes Debug and Release requests to different pipes. CGP already supplies
both matchers. These are **application aliases** using `cgp-dispatch`,
`cgp-handler` and `UseContext`.

```rust
use cgp_core::component::UseContext;
use cgp_dispatch::{MatchWithFieldHandlers, MatchWithValueHandlers};
use cgp_handler::TryPromote;

type ByPayload = TryPromote<MatchWithValueHandlers<TryPromote<UseContext>>>;
type ByVariant = TryPromote<MatchWithFieldHandlers<TryPromote<UseContext>>>;
```

| Context receives | Choose when |
| --- | --- |
| `ByPayload` passes the bare payload | Distinct types such as `DebugRequest` and `ReleaseRequest` identify the routes. |
| `ByVariant` passes `Field<Variant, Payload>` | Two variants carry the same type and need different behavior. |

For example, `Debug(String)` and `Release(String)` both reach the same
`String` handler with `ByPayload`. With `ByVariant` the first handler receives
`Field<Symbol!("Debug"), String>` and the second receives
`Field<Symbol!("Release"), String>`.

The variant name and the caller's code tag are independent. Wire a handler
for each input under the original code tag, with one common output type.
The inner `TryPromote` exposes each handler as an async computer returning a
`Result`. The outer one propagates that result as a handler. A selected error
stops the pipe. Start with these aliases before introducing a public matcher.

#### Conversion and error lifting {.design}

The planned [conversion step](TRACEABILITY.md#conversion) belongs in
`cgp-handler-extra` and needs no executor. Only a successful conversion
passes its value to the next handler. A raised error stops the pipe.
`ConvertTo<T>` would use `Into<T>`. `TryConvertTo<T>` would use `TryInto<T>`
and propagate conversion failure as an application error. `RaiseResult<C>`
would adapt a synchronous computer returning `Result<T, SourceError>` by
raising the cause through `CanRaiseError<SourceError>`. Use [CGP promotion](#adapting-a-computation-to-a-handler)
directly when the error already matches.

## Finite collection combinators {.design}

[`FilterMap`](../crates/main/cgp-concurrency/examples/filter_map.rs) and
[`Filter`](../crates/main/cgp-concurrency/examples/filter.rs) share admission
and ordering with `Map`.
Accumulation and search consume inputs sequentially. All use the application
error `E`.

| Operation | Handler supplied by the caller | Result and example |
| --- | --- | --- |
| `Map<H>` | Transform each `T` into a `U` | `Vec<Result<U, E>>`. Keep a report or error for every document. |
| `FilterMap<H>` | Consume each `T` and return `Option<U>` | `Vec<Result<U, E>>`. Emit selected reports and all errors. Omit only successful `None` values. |
| `Filter<P>` | Borrow each `T` and decide whether to keep it | `Vec<Result<T, E>>`. Move matching documents through unchanged. Keep predicate errors. |

On successful inputs the shapes look like this. The [fold](#combining-inputs-searching-and-running-effects) adds its
items to a running total starting at zero.

```text
[1, 2, 3] ──► Map(double)            ──► [2, 4, 6]
[1, 2, 3] ──► Filter(odd)            ──► [1, 3]
[1, 2, 3] ──► FilterMap(double odd)  ──► [2, 6]
[1, 2, 3] ──► Fold(add, seed 0)      ──► 6   (0 → 1 → 3 → 6)
```

The sketch omits `Ok` wrappers. A predicate error remains visible in the output.

```text
input       a          b           c          d
decision    Ok(true)   Ok(false)   Err(e)     Ok(true)
output      [Ok(a),                Err(e),    Ok(d)]
```

Filtering preserves relative order. Carry an input ID in the value or error when
the caller needs the original position. Use `Map` for a result at every position.

Call `FilterMap::<H>::filter_map(&app, items)` with the unit code tag.
`Filter::<P>::filter(&app, items)` follows the same convention.
Bind either provider to `AsyncComputerComponent` to let the application select it
and forward a custom tag. Use `Promote` to pass the result vector to the next
handler in a pipe.

### Shared execution for finite inputs {.design}

In an [ordered report](TRACEABILITY.md#ordered-report), a completion frees a slot for another call.
With two slots and a slow first call, the second slot can process every
remaining input. The collector retains those results for the final report,
so storage can grow with the entire batch.

Finite inputs are adapted once to a stream. All three stages share the
[bounded dispatcher](../crates/main/cgp-concurrency/src/stream.rs) with live maps.
The [batch collector](../crates/main/cgp-concurrency/src/batch/mod.rs) keeps each
result at its input position and returns the ordered vector after the source drains.
The collector stops polling the source at its first end signal.
An empty source completes on that poll. Ordered selection
removes only skips, keeping errors and selected empty values in place.
Each public combinator reads its limit once using its own stage type as the key.
It passes the resolved limit and inputs to the shared implementation. The executor
carries the code tag as a type parameter and constructs its marker at dispatch. This keeps
the batch future transferable when the tag alone is non-`Send`. A handler
or wrapper that retains the marker can still require `Code: Send`. For example,
CGP’s `Promote` captures the marker in its handler future. The
[worker test](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
calls `compute_async` directly inside the job for a non-`Send` tag.

For `Filter<P, UseContext>`, one binding to
`HasField<Filter<P, UseContext>, Value = NonZeroUsize>` supplies the limit.
The private loop needs no additional binding.

```text
Public stage       Item operation              Shared execution

Map<H>             run H, keep every result ---+
FilterMap<H>       run H, omit Ok(None) -------+--> admit up to the limit
Filter<P>          borrow for P, keep matches -+    refill on every completion
                                                   emit in input order
```

Use the same [executor binding](#design-goals) for all three operations.
`InlineExecution` polls each admitted item in the caller, so inputs can borrow local
data. `LocalExecution` submits owned items to local tasks that may hold `Rc`.
`WorkerExecution` submits owned items to transferable tasks. For
`Filter<P>`, that operation owns the item, lends it to `P` and moves it into
the result on a match. Check `Send` on the operation that crosses threads.
The batch iterator stays with the caller.

A skip or error frees a slot just like a success. Keep errors in order.
Dropping the batch stops admission and releases the iterator and retained
results. It drops inline futures or requests abort for outstanding local
or worker tasks. Cleanup can finish after drop. Keep the shared loop private.

`FilterMap` keeps `Ok(Some(value))` as `Ok(value)` and passes errors through.
`Filter` drops rejected items and those that failed their predicate, even
while earlier calls are pending. Neither operation needs to clone an item.
The limit bounds active calls. Ordered storage can still grow with the input
count, even when few items survive. After the batch drains, compact and shrink
the slots only if an item was skipped. Collecting the remaining slots with an
exact length lets Rust reuse the buffer for compatible result layouts. See the
[heap measurements](../crates/tests/cgp-concurrency-tests/benches/README.md#ordered-map-results).

### Borrowing, errors and worker boundaries {.design}

For `Filter`, `Find`, `Any` and `All`, supply a predicate implementing
`HandlerRef<App, Code, T, Output = bool>`. It can borrow an item across an
await. Once it returns, the combinator can move that item, even if the item
itself contains local references. Forward the original code tag.

The facade re-exports `cgp_handler_extra::Keep` as the item handler for `Filter<P>`.
It owns one `T`, lends it to `P`, then returns `Result<Option<T>, E>`.
This gives downstream applications a public type for the worker check.
For example, a worker context can declare
`impl_send_handler!((App, Publish, Document) for Keep<PromoteRef<Ready>>);`
when `Ready` handles `&Document`. The compiler checks the complete future,
including the borrow across an await. A shared reference held across an await
can require `T: Sync`. Leave that check to the concrete operation.

The [executor tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
check `Keep<P>` on Tokio and Smol. A worker can own a `Cell<u8>` when the
predicate copies the byte before constructing its future. Only the byte
enters the predicate future. A predicate holding an `Rc` across an await
works inline and in local tasks. The [worker check](../crates/main/cgp-concurrency/src/batch/filter.rs)
rejects that future. For a non-`Send` command tag, implement `HandlerRef` directly
and construct a future that leaves the marker behind. CGP’s `PromoteRef` captures it.

Accumulation and ordered search run in the calling task. A local caller
can hold an `Rc` across an await. A worker can run the same sequence when
the enclosing job meets its submission bounds.

The [predicate pipe](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators.rs)
runs `Filter<PromoteRef<Publishable>>` and passes the ordered results to
a title extractor. It checks borrowing, tag forwarding and worker compatibility.

```text
documents       first       draft      invalid       last
predicate       true        false      error         true
pipe receives   Ok(first)              Err(error)    Ok(last)
```

The same pipe runs with borrowed documents in the caller and owned documents
on both worker adapters. Here the worker owns the entire pipe and `InlineExecution`
polls the items inside that task. The [combinator tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
wire `WorkerExecution` to submit each item separately. The pipe’s
`impl_send_handler!` checks the complete pipe for
the concrete child, tag and input. The outer outcome reports task termination,
the handler result reports pipeline failure and the vector retains item errors.

### Combining inputs, searching and running effects {.design}

[`Fold` and `Reduce`](../crates/main/cgp-handler-extra/examples/accumulate.rs)
implement `Handler` in `cgp-handler-extra`. Each [summary](TRACEABILITY.md#summary) awaits one step before reading
the next item and constructs the original command marker at dispatch. A tag
can be non-`Send` when the step future leaves the marker behind. The
[downstream job tests](../crates/tests/cgp-concurrency-tests/tests/facade/accumulate.rs)
check transfer of the whole operation.

For a stream `S` of items `T`, the `stream` module’s wired handlers take `I = S`.
The crate-root compatibility bindings accept iterables and `StreamInput<S>`. The seed and
step arguments are ordinary Rust pairs.

| Provider | Call input | Operation per step | Call result |
| --- | --- | --- | --- |
| `Fold<H>` | `(A, I)` | Combine `(A, T)` into the next `A` | `Result<A, E>`. Return the seed on empty input. |
| `Reduce<H>` | `I` | Start with the first item and combine each `(T, T)` into the next `T` | `Result<Option<T>, E>`. Return `None` on empty input. |
| `Find<P>` | `I` | Borrow each item until a match | `Result<Option<T>, E>`. Move out the first match or return `None`. |
| `Any<P>`, `All<P>` | `I` | Borrow each item until the answer is known | `Result<bool, E>`. On empty input return false for `Any` and true for `All`. |

Each provider stops reading at the first step error. A borrowed source
keeps its unread tail. Dropping the fold releases its accumulator, the current step
and any unread items it owns.
For example, the publication summary passes the filter stream and its seed
directly to `Fold<Count>`. The fold calls `Count` on
`(Summary, Result<Document, E>)`. An item error can increment the summary.
An error returned by `Count` itself stops the fold before the next read.

The [ordered searches](../crates/main/cgp-handler-extra/examples/search.rs) share
one loop. `Find` moves out the first match, `Any` tests whether a match exists
and `All` looks for a rejection. Each call passes the original tag, awaits
one borrowed predicate at a time and [stops on the first decisive
answer](TRACEABILITY.md#search) or a predicate error. At end of input,
the absence of a decision means no match for `Find`, false for `Any` and true for `All`. The [publishing tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/search.rs)
reuse the predicate from `Filter` inline and run whole searches as local or
worker jobs. Mapping first would visit items the caller expects to leave unread.
Any future concurrent search needs an explicit rule for speculative work,
error precedence and cleanup.

The examples compose existing operations to process log files.

| Operation | Composition |
| --- | --- |
| `Zip` | [Pair streams by position](TRACEABILITY.md#grouping) until the shorter one ends. For exact-size inputs the caller can reject a length mismatch before reading either side. |
| `FlatMap` | Expand each ready log into a stream of lines. Use the ordered collector before expansion for an input-ordered report. |
| `Partition` | Map each item to its decision, then collect two ordered groups and report failures by input position. |
| `ForEach` | Map a unit-returning handler and report failures by input position. |

## Stream inputs {.design}

A multi-item pipeline consumes a native `Stream<Item = Input>`. Each item is
one invocation under the stage’s code tag. An array, batch or graph request
can be a single item. Use `stream::once(batch)` for one batch and
`stream::iter(batches)` to supply several. A live source can stay open
between requests. The caller owns polling and may pass a pinned borrow.
New input wakes the waiting reader. For a source with both interfaces,
use the stream entry point to select streaming over default iteration.

Keep one copy of the array when adapting owned input. Count the input in
the pass-through stream’s total size. For a fold, compare the
extra space with an equivalent fold over a stream that owns the same array.

The [source adapters](../crates/main/cgp-handler-extra/src/stream.rs) and
`AttachStream` are available through `cgp_concurrency::stream`. A prepared
stage attaches once to a native stream. Existing CGP computers, async
computers and handlers retain their single-invocation signatures. A fold
finishes one step before requesting another item. A bounded map can admit
several calls and deliver ready results while its source stays open. An
ordered batch additionally retains completed results by input position. Use
`CollectMap<H>::compute_async(&app, tag, source)` for that batch. It reads the
same limit as `Map<H>` and returns its ordered vector on source closure and drain.
Only operations submitted to workers require transfer.

Use `Pipeline::stream(&app, tag, source)` with a native stream. A
`Computer<&App, Code, ()>` builds the stages immediately. On the first poll
the resulting plan attaches the source, even if that poll must wait for an
item. Dropping before that poll drops the source and plan without attaching.
Call a named source’s `IntoStream::into_stream` once at entry. In #27,
custom computers received the input during construction and converted their
output with `IntoStream`. Port these stages to prepare from `()` or the
preceding stage and implement `AttachStream<S>` for the prepared output.
Map stages accept `S: Stream` under the same contract.

A [live `Map`](TRACEABILITY.md#live-results) reads its limit at construction, binds the executor on first
poll and holds each slot from admission until delivery, skip or disposal.
Errors are items. Closing the source drains admitted calls. Pausing the
consumer pauses admission. Dropping
a borrowed `next()` leaves the map resumable. Dropping the map releases its
input and inline futures and requests abort of outstanding spawned tasks.
Each map in a pipe has its own limit. With `UseContext`, the prelude’s ready and
ordered forms look up the same `HasField<Stage>` the application implements.
The crate-root collector uses the corresponding crate-root map key.
Ordered batch collection enumerates at
entry and stores ready results by position while continuing to admit work.

### One pipeline for a live feed and a report {.design}

The [HTTP report](../crates/tests/cgp-concurrency-tests/examples/http_logs/main.rs)
uses the same tagged item handlers for a finite window and for a live feed.
The [command](../crates/tests/cgp-concurrency-tests/examples/http_logs/command.rs)
opens its source once, maps records under the measurement tag, then folds the
delivered outcomes with the caller's seed.

### Where to compose {.design}

Start with one map around an ordinary per-item pipe. Use two maps when the
stages need independent limits or an intermediate result matters. A caller
can also put a Rust adapter between maps without naming its type.

```rust
type Decode = ComposeHandlers<ReadLine, Parse>;
let requests = Map::<Decode>::stream(&app, tag, lines);
let samples = Map::<ToSample>::stream(&app, tag, requests.take(1000));
```

Here `ToSample` receives each `Result<Request, Issue>` and decides how to
handle a decode failure. Without the cutoff the one-map and two-map versions
produced the same report on the fixture. Admission, order, task count and
side effects can differ. Use `PipeHandlers` for direct handoff or a
[type-level queue](#stream-queue) when results should wait between maps.

For finite iterables, `Samples::compute_async` still collects an ordered
vector. Pass `stream::iter(items)` to `stream` for incremental output.

### Build once and handle each item {.design}

The identity stage lets us measure source setup directly. Its first item needs no heap allocation for the owned native source exercised by the test.

The caller can prepare a pipeline before input arrives. The first read attaches the source, even if that read must wait. [Live log use case](TRACEABILITY.md#open-stream)

1. **Build.** `Pipeline::stream(&app, tag, source)` runs the first computer
   with `()` and passes its prepared output to the next. Stages can borrow the
   application and read configuration, such as a map's limit. The returned
   stream holds the source separately.
2. **Attach.** The first poll calls [`AttachStream::attach`](../crates/main/cgp-handler-extra/src/stream.rs)
   once, even when the source is pending. A composed stage attaches its
   predecessor before applying its Rust adapter. Dropping the output before its
   first poll releases the stages and source without attaching them.
3. **Hand off a native stream.** Callers can pass the stream directly to a
   consumer, apply Rust adapters or return it within the application borrow.
   A generic provider may need a bound such as
   `for<'a> Samples: Computer<&'a App, Measure, (),
   Output: AttachStream<S, Item = Result<Sample, Issue>>>` for the log example.
   A concrete application can let Rust infer the types.
4. **Fold.** Pass a native stream to `Fold::<Step>::fold_stream`. Wire
   `stream::Fold<Step>` for `(seed, source)`. A finite handler call adapts
   its iterator on first poll. All three paths use the same ordered loop.
   The fold pins the stream locally and reads one item at a time. Each step finishes before the next read.
   Empty input returns the seed. An item error is data for the step.
   A step error ends the fold and drops its input. Already admitted work
   follows the map's ownership and drop contract.

5. **Reduce or search.** `Reduce::reduce_stream` uses the first item as
   the seed for the fold. `find_stream`, `any_stream` and `all_stream` await
   one borrowing predicate at a time. A decision or error finishes the search
   while the source remains open. Wire the corresponding `stream` binding and pass the source to the pipe.
6. **Select concurrently.** `FilterMap<H>::stream` delivers successful
   selections and errors in readiness order. `Filter<P>::stream` uses `Keep<P>`
   to borrow the input during the predicate and move it out on success.
   Wire either stage from the `stream` module as an `AsyncComputer` to collect
   selected results and errors in source order after close and drain.

### What the Rust 1.89 experiments changed {.design}

A separate downstream test crate exercised these alternatives in a temporary
workspace. Repeat the [checks](TESTING.md#stream-verification) in the repository
before stabilizing the API.

[**Select the input explicitly.**]{#source-compatibility .design} Rust rejected overlapping iterable and
stream implementations of `Fold` with E0119. Use the single-field wrapper
`pub struct StreamInput<S>(pub S)` and leave `IntoIterator` unimplemented on
it. In the test, one type supported both protocols with different values.
The crate-root compatibility binding selects iteration for plain input and polling for wrapped input.
The `stream` module fixes the input mode on the provider, so the same dual-protocol type selects polling without a wrapper.

**Keep the native path small.** A plain stream, a context-bound stream and
a marked stream all worked with native consumers. Applying `take` produced a
new type in every case. Returning the plain stream avoids forwarding polls
and carrying an extra binding through Rust adapters. A `.seeded(seed)`
extension saved the explicit wrapper but added a trait import for a single
pair construction. Start with the explicit pair.

**Keep named stages and ordinary consumers.** A map-only prototype lost
the ability to name several maps with `PipeHandlers`. Keeping construction
through `Computer` preserved that composition, including items borrowing
application fields. The experimental `WithStreamInput` saved a short handler
body but passed an unconverted stage to the consumer. That forced the fold
to understand stage construction and excluded some native consumers.
The application handler kept the same fold across all five execution modes.
[Report across executors](TRACEABILITY.md#execution-placement)

**Reuse application wiring.** Item and terminal handlers run on `App`.
Construction uses `Computer<&App, ...>`, which does not inherit
`Computer<App, ...>` wiring. A wired source computer can run once before
either entry point, for example `let lines = app.compute(tag, lines);`.
The test skipped the first line this way. A dereferencing provider also
worked inside a named pipe. Defer a public forwarder until callers need it.

**Public imports.** The facade and its prelude re-export `Fold` and
`StreamInput` alongside the `StreamPipeline` extension trait.
Keep `IntoStream`, `AttachStream` and named associated output types
in documented provider modules. Importing both `IntoStream` and `TryStreamExt`
made `.into_stream()` ambiguous on result streams. Qualified calls worked.
Keep executor binding, branch submission and cooperative polling private.

### Bind a value to its context {.design}

An application can select a command by tag and use another tag for its stages.
The compiler checks the selected command’s inputs and results.

The prototype's `Bound<'a, App, Code, Value>` borrowed the application and
retained the tag while `through` changed the value. It also supported
`handle`, `map_value` and `into_inner`. This let a caller reuse the binding across a sequence of ad hoc calls.
Stream construction and named reports use the application’s existing handler wiring.

### Bounded asynchronous processing {#bounded-processing .design}

Count capacity separately at each stage. **Demand** comes from the
immediate consumer. An owned stage can request work while the final
reader pauses. **Admission** takes one available slot. **Completion**
means processing has finished, even if the stage still holds the result.
**Delivery** transfers it to the next owner. **Disposal** releases work
that will never be delivered. Each slot is released exactly once.

| What the limit counts | When a slot becomes occupied | When the slot becomes available again |
| --- | --- | --- |
| [Live map calls](#admission-errors-and-drop) | The map admits an item, even before its first poll. | The map yields the result or item error, observes a skip or discards the work. A finished result still waiting in the map counts. |
| [Connection queue entries](#admit-individual-stream-items) | A send succeeds and the queue takes the item. | The consumer takes the item or shutdown discards it. |
| [Unread connection output](#connection-admission-and-delivery) | The consumer yields a result for the reader. | The reader takes it or shutdown discards it. Interrupting a wait leaves the result in place. |
| [Router output entries](#publish-into-a-stream-or-router) (planned) | The selected destination accepts the item. | Its reader takes the item. Stopping the router leaves accepted items available to drain. |
| [Worker queue entries](#worker-pool-ownership) (planned) | A worker’s queue accepts a job from any submitter. | The worker takes the job or shutdown removes it. Running jobs count separately. |

A pending send still belongs to the sender and uses no queue slot.
For example, when a map yields B to a forwarding producer, B leaves the
map limit. If the destination is full, the producer holds B and stops
reading. Once the send succeeds, the queue owns B. Count B once at each
step, including the interval between map delivery and queue admission.

#### How the bounded stages compose {#bounded-composition .design}

The application wires `AsyncExecutorComponent` and selects a
`Handler<App, Code, Item>`. Each map reads its positive limit once through
its `FieldGetter`. Queue capacity is a separate setting.

#### Direct pipe or bounded queue? {#stream-queue .design}

The [log reader](../crates/main/cgp-concurrency/examples/queue.rs) uses
`Decode` and `Report` as per-item handlers. Each `Map` turns its handler
into a stream stage. The two forms differ in how results change hands.

```rust
type Direct = PipeHandlers<Product![Map<Decode>, Map<Report>]>;
type Logs = stream::Queue<Map<Decode>, Map<Report>>;
```

In `Direct`, the second map pulls a result when it has a free slot.
In `Logs`, the first map can send A while the second map is busy.
With a one-slot queue the sender can then hold B, but it takes no further
result until the second map takes A. The queue delivers in send order.
Concurrent calls in either map can still finish out of order.

The [`Queue` provider](../crates/main/cgp-concurrency/src/stream/queue.rs)
implements `Computer`. It prepares both stages under the same code tag.
In the example, `Report` receives `Result<u16, &'static str>`.
`TryPromote<ReturnInput>` passes an error through and calls the formatter
only for a valid status. The next line can still produce a report.

Either side can use `Map`, `Filter` or `FilterMap`. The receiving stage
sees the complete result from the sender. For example, a downstream
`Filter` can keep only errors. A match produces `Ok(Err(e))` because
the predicate succeeded and kept the original error as data.

`Logs::stream(&app, tag, lines)` prepares the stages and reads the
configured capacity once. The default field is `queue_capacity: NonZeroUsize`.
The first poll attaches the source and starts the [bounded connection](#shutdown-of-a-bounded-connection).
The caller reads the downstream results as a stream.

`AsyncExecutorComponent` selects execution for both stages. Inline stages
can borrow the source and application. Local and worker stages own their
input and clone the application once per map, filter or filter-map.
Worker stages require transferable streams and items and a `SendHandler`
for each call. For separate applications or custom owned streams, use
`stream::connect`. To recover a rejected send or report a stage failure,
use [`stream::connect_with`](#stage-failure-and-early-exit).

The v0.12 queue has one sender and one consumer. A future [router](#publish-into-a-stream-or-router)
can reuse the send to a selected destination, but the destination keeps its
accepted records when routing stops. A [pool](#worker-pool-ownership)
also needs to decide which waiting submitter gets the next free slot.
[Requirements and evidence](TRACEABILITY.md#stream-queue)

##### Configure queue capacity {.design}

The third type parameter chooses a `FieldGetter` keyed by the full queue
type. It defaults to `UseField<Symbol!("queue_capacity")>`. To give logs
a separate limit, select a different field on the same application.

```rust
type Logs = stream::Queue<Map<Decode>, Map<Report>, UseField<Symbol!("log_capacity")>>;
```

For a lookup specific to this stage pair, pass `UseContext` and implement
`HasField` for that queue type. Setup reads the value once. The getter
changes how many results can wait, leaving the map limits, FIFO storage
and [backpressure rules](#connection-admission-and-delivery) unchanged.

##### Keep the connection owner {.design}

`Logs::start(&app, tag, lines)` attaches both stages immediately and
returns the existing `Connection`. Pin it to read results, wait for
both exits or cancel. A pending wait borrows the owner. Drop that wait
to read another result and resume waiting for the single outcome.

Reads and waits drive inline work. Local and worker stages can progress
without an owner poll. After `start` returns, their owner can outlive
the application used for setup while the executor keeps running.
Each spawned map call has its own task. If that handler panics, the map
uses the application’s `CanRaiseError<TaskFailure>` to return an item
error. The stage can continue and the queue can still drain normally.
If the stage task itself fails, both entry points reach the end of the stream.
Only the owner reports `TaskFailed` through `wait()`. Check for `Drained`
when the caller must distinguish complete output from a partial feed.
An inline source or handler panic unwinds on the caller.
The [shutdown rules](#shutdown-of-a-bounded-connection) apply to both
entry points, including cleanup when the caller drops the stream or owner.

##### Compose a queue in a pipe {.design}

Suppose a feed produces `Result<Option<Line>, Error>`. Skip empty entries
before the queue and pass errors through so the caller can keep reading.

```rust
type SelectLines = FilterMap<TryPromote<ReturnInput>>;
type DecodeLine = PipeHandlers<Product![TryPromote<ReturnInput>, Decode]>;
type SelectedLogs = stream::Queue<Map<DecodeLine>, Map<Report>>;
type Pipeline = PipeHandlers<Product![SelectLines, SelectedLogs, Map<PublishReport>]>;
```

`Queue` passes the preceding stage to its upstream `Computer`.
`DecodeLine` receives the result of `SelectLines` and calls `Decode`
only for a successful selection. The downstream stage reads from the
queue receiver. `PublishReport` receives each complete result from
`Report`, including item errors. All stages keep the caller’s tag.

`Pipeline::stream` prepares the whole pipe once and attaches it on the
first poll. The enclosing stream owns the connection. On local and worker
executors the producer owns the source and runs both `SelectLines` and
`DecodeLine`. The consumer runs `Report`. The caller must poll the pipe
to move each result into the final map. To wait for the queue’s own
shutdown outcome, pass the selected input to `SelectedLogs::start` and
keep its owner.

Two compatible queues can also follow each other in
`PipeHandlers<Product![First, Second]>`. Each reads its own capacity.
Closing the source lets both queues drain. Dropping the pipe stops
intake at the original source, even during a map refill. The pipe
returns items only.

To keep one outcome, nest the queues and call `start` on the outer
queue. For example, `Queue<Logs, Map<Publish>>` puts a second queue
between `Logs` and `Publish`. Inline, each read drives the nested stages.
On local and worker executors the next stage takes only the preceding
queue’s reader. Each queue keeps its own delivery receipts. The owner
retains all stage handles and shares one intake stop and one terminal
cause across the pipeline. A failed inner task therefore reaches the
outer wait as `TaskFailed`. The wait completes after every stage exits.
Cleanup of cancelled map calls can continue as the executor runs.

#### Shared bounded processing {.design}

[Maps and forwarding](ROADMAP.md#bounded-processing-plan) share the private
[`Calls` adapter](../crates/main/cgp-concurrency/src/stream.rs). It implements
`AttachStream` and binds a source to a prepared context. Each request
reads one item through [`CooperativeReads`](../crates/main/cgp-handler-extra/src/stream.rs)
and prepares one call. A full buffer or a pending send stops further reads.
Custom stages can use `stream::CooperativeReads.attach(source)` through
the [facade](../crates/main/cgp-concurrency/src/stream.rs). A polling yield
wakes the caller and leaves the next item unread.

| Path | Who requests the next call | When capacity returns |
| --- | --- | --- |
| Live map or ordered batch | `buffer_unordered(limit)` requests calls from `Calls`. The executor's `StartBranch` starts each handler with the application tag. | A ready result leaves the buffer or the call is discarded. An ordered report can retain that result while another call starts. |
| `StageSender::forward` | `then(identity)` awaits one `Enqueue` call at a time, even with multiple queue slots. | `async_channel::bounded` releases a slot when the consumer takes the item or shutdown discards it. A blocked send still owns its item outside the queue. |

[Ordered batches](../crates/main/cgp-concurrency/src/batch/mod.rs) and
[owned consumers](#connection-admission-and-delivery) share
[`Fold`](../crates/main/cgp-handler-extra/src/accumulate.rs). Each step accepts
one result before polling for the next. `StoreAtIndex` keeps item errors in
their input positions. The collector removes skipped entries at the end.
`Publish` waits for the reader's receipt. Live maps yield in ready order.

Intake and delivery each have their own cooperative polling budget. `Fold`
provides the delivery budget for its consumers. Live maps apply
`CooperativeReads` directly to the ready results. Yielding to the executor
does not release capacity. The [comparison checks](TESTING.md#bounded-processing-comparison)
cover independent refill, allocation cost and reading an `Unpin` map.

### Admission, errors and drop {.design}

[Map construction](../crates/main/cgp-concurrency/src/stream.rs) reads the
[positive map limit](#choosing-a-map-limit) once. On first poll,
`Map::stream` attaches its predecessor and [binds the application](../crates/main/cgp-concurrency/src/executor/context.rs).
Inline calls borrow it. Local and worker calls share one clone per run.
`Map::owned` takes the application by value and shares it on attachment
without requiring `Clone`. Each admission passes a reference or shared handle to
[`StartBranch`](../crates/main/cgp-concurrency/src/executor/mod.rs) for the
application's existing `Handler<App, Code, Item>` wiring.
The source stays with the coordinator. It can borrow when only the calls
move to workers. Local submissions own their inputs. Require `SendHandler` and transferable
data at worker submission. The downstream log pipe ran inline and on Tokio
and Smol local and worker executors. It kept the source and fold in the
calling task, including when parsing happened on workers.

**Worker setup.** Reuse the [existing executor wiring](#how-handlers-run).
Select `WorkerExecution` for `AsyncExecutorComponent`. The test bound
`RuntimeTypeProviderComponent` to `UseType<R>`, exposed the executor through
`HasRuntime`, bound `TaskSpawnerComponent` to `UseRuntime` and raised
`TaskFailure` into the application error. The worker application must be
`Send + Sync + 'static`. Binding a borrowed application also requires
`Clone`. Submitted items, outputs and errors must be
`Send + 'static`. For a concrete `WorkerApp`, check the submitted pipe once.

```rust
impl_send_handler!((WorkerApp, Measure, Line) for ParseSample);
```

Removing that declaration failed the `SendHandler` bound for the composed
pipe. The macro checks the whole handler future. The individual parsing steps, source,
fold, validation and save need no separate forwarding declarations. With
two maps, check each submitted provider. Moving the entire report to a
worker would impose additional requirements on that operation.

Check transfer of the coordinator separately. A concrete transferable stream
can cross a generic `S: Stream + Send` boundary. A generic
`S: IntoStream + Send` alone gives no guarantee about the converted stream.
Convert before that boundary when possible. Preserve local and borrowed use.

Follow the [finite fold](../crates/main/cgp-handler-extra/src/accumulate.rs)
when the tag only selects code. Discard the incoming marker before building
the future and construct `PhantomData::<Code>` at each dispatch. Capturing
the marker in an `async fn` made an otherwise transferable streaming fold
fail with an `Rc` tag. A step that itself retains a non-transferable value
can still prevent transfer.

The [batch collector](../crates/main/cgp-concurrency/src/batch/mod.rs), live maps
and filters share [call preparation](#shared-bounded-processing) and
`buffer_unordered` with one future per admitted item. The batch
collector restores input order. Live maps yield results in observed
completion order. Filters pass on matches and errors. Ties have no specified order.

| Event | Stream map contract |
| --- | --- |
| Input admitted | Reserve one slot immediately. Jobs waiting to start, running calls and results waiting for delivery share the limit. A skip, delivery or disposal frees the slot. |
| Handler finishes | Yield one `Result`. Include raised task failures as item errors. Continue after an error. Completed but unconsumed results still count. |
| Consumer pauses | Stop reading when full. Inline calls need polling to progress. Submitted tasks can finish while the consumer waits. |
| Source closes | Drain admitted calls and deliver remaining results before ending. |
| A limiting adapter returns `None` | Its owner can still hold the underlying map, inputs, results and tasks. |
| Caller drops a pending borrowed `next()` | Keep the stream resumable, including work already admitted. |
| Caller drops the stream | Stop intake, release owned input and retained results, drop inline futures and request abort of outstanding tasks. Spawned cleanup can finish later. Delivered values stay with the caller. |

On both runtimes, a retained `take(1)` kept a blocked worker task alive
even after `next()` returned `None`. Dropping the owning adapter released
the map and requested abort. If the adapter borrows a pinned map, the caller
can resume the map or drop its owner. For a stack-pinned map, end the scope
of the storage to release it. Dropping a temporary pin handle leaves it alive.

An inline call only progresses when polled. A consumer waiting for another
inline item's side effect before polling again can stall. Use a separate
producer when work must progress independently of demand.

A stream fold yields during long runs by counting completed steps against a private budget. When it
exhausts the budget, it wakes the caller and returns `Pending` before the
next read. Dropping the fold at that point leaves a borrowed stream at its
first unread item. The [yield tests](../crates/tests/cgp-concurrency-tests/tests/facade/accumulate/yielding.rs)
exercise resumption and cancellation on 16,384 always-ready items, which the
original loop consumed in one poll. The [verification plan](TESTING.md#stream-verification)
calls for measuring the cost of these yields.

The bounded dispatcher budgets source reads and result delivery so long runs of skips yield. A long
ready ordered collection or a filter scanning skips wakes the caller and
returns `Pending`. Dropping it releases admitted work. A borrowed source
remains positioned after the last admission. A decisive sequential search
leaves it immediately after the deciding item. An interrupted search
leaves it after the last item checked.

Each nested map owns its limit. This bounds item counts within a stage.
Account separately for source buffers, downstream storage and item sizes.
A report over an open feed needs a policy for retiring old buckets. Explicit
cancellation with an awaitable shutdown belongs to the connection design.
See the [stream checks](TESTING.md#stream-verification).

## Extending beyond finite batches {.design}

Keep the finite filter APIs unchanged. The [publishing checks](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs)
use both public filters with the same `Publish` tag. The predicate borrows a
document across an await. A match moves the document into the ordered vector,
a rejection contributes nothing and a failure contributes its error. Each
completion frees a `map_limit` slot even if the vector still holds the result.

### Hand a completed batch to a bounded receiver {.design}

The publisher awaits `Filter<PromoteRef<Publishable>>` and sends each
`Result<Document, E>` in order. In the capacity-one check, the queue owns
the first match, the blocked send owns the second and the publisher's iterator
owns an error and a final match. Closing the `async_channel` receiver wakes
the send and [returns the unsent match](TRACEABILITY.md#send-recovery) to the publisher. The receiver can
still drain the first match. The publisher can recover or drop the unsent
match and the untouched tail.

This recovery path depends on awaiting the failed send. Dropping the send
future releases the item. With [connected stages](#stage-failure-and-early-exit),
the producer can also recover the unsent item. The connection discards
queued items when its consumer exits.
Queue capacity cannot limit a vector the publisher already built. To pause
intake earlier, feed smaller batches or hand off individual results.

### Stop consuming a stream of batches {.design}

A caller can take finite batches from an open input, run
`FilterMap<Keep<PromoteRef<Publishable>>>` on each and iterate its results.
In the check, the consumer receives a match and an error. The rejected and
failed documents have already dropped. While the consumer pauses, the
iterator still owns the last match. Dropping the stream releases that match
and closes the sole input receiver. The delivered document stays with the
caller. No predicate is running at this point. For drop during a batch, the
[executor checks](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
cover retained results, a pending call and unread input.

Both callers choose inline execution. The stream check uses local `Rc`
titles. Moving work to a worker requires checking the owned item operation
at the [worker boundary](#borrowing-errors-and-worker-boundaries). Sending a
result across threads separately requires a transferable payload.

### Publish into a stream or router {.design}

A stream map and a router can reuse the article handlers from the
[site publisher](#publishing-a-site) under the same `Publish` tag.
The application passes the first approved revision from `Find` to `Validate`.
The validation predicate borrows the revision. Rejection consumes it and
keeps only the revision ID and reason. A predicate error bypasses rejection
and drops the revision. Dropping the inline call during validation also
releases the revision. Acceptance moves it intact to `BranchHandlers`.

The caller chooses execution. Worker dispatch requires `Send` on the
complete submitted future and on values transferred across threads.

**Live preview.** `FilterMap<PublishArticle>` delivers each page or issue
as it becomes ready and releases each skip. The finite section report uses
the same article handler and retains input order. A page or issue waiting
for delivery still occupies its slot.

**Later handoff.** If the map sends directly to a full queue, the pending send keeps
that slot until enqueue or disposal. If a separate producer takes the
result first, count its pending send separately. That producer waits for
the send before taking another result.
After enqueue, the queue owns the result.

Dropping the inline call during rendering releases the pending body,
as the [site test](../crates/tests/cgp-concurrency-tests/examples/publish_site/tests.rs)
checks. Dropping an undelivered result releases it. The consumer keeps any
result already handed over.

To restore input order, number histories before selection. A consumer
cannot distinguish a skipped position from a slow article by looking at
pages and errors alone. Either restore order before removing skips or
tell the consumer which positions to skip. Bound the pending positions
and keep errors as report entries. Finish each report at a section
boundary or another finite cutoff.

**Router.** The [proposed router](TRACEABILITY.md#stream-routing) uses dedicated queues
for Markdown and plain text. The caller keeps the receivers and gives the
router the only sending endpoints. Releasing them lets both readers reach
the end without closing any unrelated writer's queue. A receiver can
still refuse new sends. A [sequential handoff](#connection-admission-and-delivery)
can select once and await that send before reading again. Readers retain
accepted revisions when routing stops. A full Markdown queue leaves one
revision waiting while the plain-text consumer can drain its queue.
For keyed routing, keep the same destination for each key. One send
at a time preserves arrival order within each output, even across keys.

The router owns the revision during selection and until the selected queue accepts it.
Successful enqueue transfers ownership to the destination.
Even if the router stops before the caller observes success, the receiver
can still read that revision exactly once.

| What happens before acceptance | What the router does |
| --- | --- |
| The predicate fails | Stop before dispatch. Return the original revision with the predicate error and leave the next input unread. |
| The destination closes | Return the original revision with the closure error. Leave the next input unread. |
| The caller cancels or drops the router owner | Release the waiting revision once without returning or sending it. Leave the next input unread. |
| The input producer finishes normally | Wait for space, finish the send and route any buffered input before stopping. |

Settle a pending send once. An accepted item stays in the output.
Before acceptance, record either closure or cancellation first. Closure
reserves the item for the caller even if cancellation arrives before the
caller collects it. Cancellation releases the item and a later close cannot
return it. Dropping the owner releases an uncollected return.

On every exit the router closes its outputs to new sends. Each reader can
drain accepted revisions in order and observe the end.
This lets readers finish even when the caller abandons the router.

The [delivery tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs)
show recovery and release for a single send. The site's `Issue` carries
only an ID and a reason. Both predicate and destination errors must also
carry the unsent revision so the caller can decide whether to retry.

### Admit individual stream items {.design}

A stream can run `Keep<P>` or the handler inside `FilterMap<H>` under the
original tag. The [handoff test](../crates/main/cgp-concurrency/src/executor/tests.rs)
shows why delivery matters. Selection finishes and releases its context,
but a blocked send still owns the match.

A map delivers `Ok(None)` as an item. The stream filter releases a
skip when it observes it. A match or error waiting for delivery still
occupies one slot. Attach positions before filtering when the caller needs
source indices or wants to restore input order after completion-order delivery.

Use [`Map::owned(app, tag)`](../crates/main/cgp-concurrency/examples/connect_map.rs)
to move the application into a stage. `attach` shares that application
across calls and uses the same bounded dispatcher as `Map::stream`.
The coordinator keeps the source. A caller driving it inline can borrow
the source even when each call runs on a worker.

Set a positive limit for each map and for the queue. Apply the
[capacity rules](#bounded-processing) at each handoff.

```text
producer             queue (capacity 1)       stream map (limit 2)
D waiting to send -> C queued            ->   A running
                                              B finished, waiting for delivery
```

When the map yields B, one map slot opens. An owned consumer can now
hold B as unread output. Until the reader takes B, C stays queued and D
stays with the producer. The next map poll admits C and frees queue space
for D. The same sequence applies if B is an item error.

The example holds at most four items. Include prefetch and intermediate
buffers in the count. With several producers, bound pending sends or
reserve space before reading. A byte limit would also require bounds on
individual payloads.

### Shutdown of a bounded connection {.design}

The [type-level queue](#stream-queue),
[`stream::connect`](../crates/main/cgp-concurrency/src/stream/connection/execution.rs)
and `stream::connect_with` all use `App::Executor`.
The application selects `InlineExecution`, `LocalExecution`
or `WorkerExecution` once through `AsyncExecutorComponent`. A [nested map](../crates/main/cgp-concurrency/examples/connect_map.rs)
uses its own context for each handler call. The two contexts can share a
policy or run inline handlers inside a local consumer task.

A generic caller can accept the builder so Rust infers the producer future.
The [`StartConnection` bound](../crates/main/cgp-concurrency/src/stream/connection/execution.rs)
on `App::Executor` uses `ConnectionItems<C>` for `connect` and the fallible
consumer stream `C` for `connect_with`. The builder runs the factories on
the caller, so they can borrow local configuration even for worker stages.

[Connected stage requirements and checks](TRACEABILITY.md#connected-stages)

#### Progress while the reader pauses {#owned-stage-progress .design}

A read or borrowed wait polls the inline producer before the consumer.
Both stages can borrow data. The [owned implementations](../crates/main/cgp-concurrency/src/stream/connection/owned.rs)
start two tasks through the [portable task bindings](#tasks-and-ownership).
Local stages can own non-`Send` values. Worker stages and values crossing
threads must be `Send`. Both use `'static` stages. The consumer factory
can borrow configuration because it runs once on the caller.

While the executor runs, receiving an item wakes a blocked producer even
if the reader is idle. The consumer can yield one output ahead of the reader.

#### Admission and delivery {#connection-admission-and-delivery .design}

The forwarder drives [`Calls`](#shared-bounded-processing) one send at a
time. The owned consumer uses `Fold<Publish>` to deliver one result at a
time. Both use private CGP handlers with the unit tag.
The [map handler](#admission-errors-and-drop) keeps its application tag,
executor and [capacity limit](#bounded-processing).

| Step | When the next read can start | What stops the stage |
| --- | --- | --- |
| [`Enqueue`](../crates/main/cgp-concurrency/src/stream/connection.rs) in `StageSender::forward` | The input queue accepts the item. | A rejected send returns the original item. An idle source stops on closure. |
| [`Publish`](../crates/main/cgp-concurrency/src/stream/connection/owned.rs) in the owned consumer | The reader takes the result. | A terminal error records the cause. Shutdown interrupts a blocked handler or receipt. |

`Enqueue` also handles a single send. Its private context uses
`SendError<T>` so a caller can recover an item without implementing
`Debug` on it. `Publish` passes the exclusive publisher borrow from one
step to the next. The owner retains the original error across interrupted
waits, so this fold only needs to know when to stop.

Inline and owned stages use a queue and a separate channel for the first cause.
An error sent through a full data queue could wait forever. A shared
delivery check discards a result if shutdown won during a handler poll.

Inline, the caller controls the next poll. An owned consumer runs
independently, so [delivery](../crates/main/cgp-concurrency/src/stream/connection/owned/delivery.rs)
uses an output channel and a receipt channel. Enqueue completes before
the reader takes the item. Omitting the receipt would let the consumer
compute another result. Only a read that returns the item sends a receipt.

A consumer can combine several inputs or produce several outputs per
input. Count any prefetch by a custom producer separately.

#### Reading and waiting {.design}

On normal closure the consumer takes accepted items once in enqueue order.
A concurrent consumer can deliver B before A. Pass a pinned borrow of each
owner to [`futures_util::stream::select`](../crates/main/cgp-concurrency/examples/drain_feeds.rs).
It preserves each feed's emitted order and ends when both drain. Drop the
merged reader to release the borrows before waiting on the owners.

`owner.as_mut().wait()` borrows the pinned owner exclusively and drives
both inline stages. If it encounters an output, the owner holds that one
item and stops polling both stages. Drop the pending wait to read the
item, then resume waiting. Neither stage restarts. A producer endpoint
can still report failure while the item is held. That signal wakes the
wait, which releases the item and resumes producer cleanup.

At consumer EOF the inline owner closes the queue and keeps driving any
producer cleanup. A read reaches EOF once both stages exit, even if the
caller never polls `wait()`. Normal drain requires the producer to close
the queue first and the consumer to take every queued item. Otherwise
successful consumer exit reports `ConsumerEndedEarly`, even if the consumer
drops its input during a send and the queue is empty. Dropping the input
closes intake and immediately discards unread queue entries. Remember
whether the consumer closed the queue or discarded any entries after
the producer closed it. Decide early exit at consumer EOF so a final
consumer error can still reach the caller. A wait takes the outcome once.
Later waits return `None`.

An owned connection keeps both task handles across interrupted reads and
waits. Only a read acknowledges delivery. On normal shutdown a wait stays
pending while output is unread. If the owner observes a task panic or
runtime failure, it requests abort of the peer, closes the output channel
and discards any unread result. Both tasks must exit before the reader
sees EOF or the wait returns its outcome, including `TaskFailed`.
An error carried as a stream item remains data.

#### Stage failure and early exit {.design}

[`stream::connect_with`](../crates/main/cgp-concurrency/examples/recover_send.rs)
gives the producer exclusive access to a `StageSender`. Awaiting a failed
send returns the original item. Dropping the send releases it.
`forward` stops before reading another item and watches for closure while
the source is idle. A custom producer waiting on other work can watch
`closed()`. Queue closure can precede the consumer’s final result. The
owner waits for both exits. The builder guards queued input until `start`
hands it to the consumer, so a closure listener cannot keep abandoned
items alive.

The consumer's outer `Err` ends the stage. An inner item error in
`Ok(Err(item_error))` stays visible to the reader. `stream::Queue`
uses `stream::connect`, which wraps every item in `Ok`. Consumer failure or early success
closes intake, wakes blocked sends and discards queued items. A rejected
cleanup send cannot change the outcome.

[`output.fail(error)`](../crates/main/cgp-concurrency/examples/producer_failure.rs)
consumes the sender. Both stages share one error type. A separate slot
holds the first cause, even when the output slot is full. A failure wakes
the inline owner or the owned consumer even if a handler is waiting on
something other than the input queue. A normal close lets the consumer
drain buffered items. Producer failure and cancellation both stop intake
through the first-cause channel. Its sender sets the shared stop flag before
waking stages waiting for shutdown. Each input read checks that flag,
including a filter’s next read within the same poll. A typed queue checks
it on each owned map input, before polling and again before admitting
the returned item. This stops a map from filling more slots after a
source read requests cancellation.

With `connect(capacity, map.attach(source))`, the caller has already
attached the owned map before the connection creates its stop flag.
The map holds the new item in one slot and returns control before
starting its handler. Delivering an earlier result already returns
control. If no result is ready, the map requests a poll to start the
held call. An idle feed with no held call waits for the source.
The connection can stop forwarding without admitting the held item
or reading another. A typed queue checks the flag
directly and needs no extra yield. Custom sources control their own
internal reads. Both execution paths check for shutdown before delivery.
Shutdown releases queued input, unfinished calls and undelivered results.
Records already read or accepted by an external destination stay with
the recipient.

The producer can finish cleanup after reporting failure. An interrupted
wait leaves the cause with the owner. Only a wait after both exits takes
the outcome, including the original `ProducerFailed` or `ConsumerFailed`
error. Publishing the cause can wake the owner before the reporting
thread closes the channel. The owner also closes it before taking the
outcome so a later cancellation or drain cannot fill the slot again.

#### Cancellation and owner drop {.design}

[`owner.as_mut().request_cancel()`](../crates/main/cgp-concurrency/examples/cancel_connection.rs)
records `Cancelled` immediately if the terminal slot is free. Only the
first cause starts shutdown. A later cancellation leaves earlier cleanup
running. Use `owner.cancel().await` to request cancellation and wait for
both stages to exit. To interrupt that wait, use `owner.as_mut().cancel()`
and drop the returned future. Resume with `owner.wait().await` to collect
the original outcome once.

Cancellation and owner drop release the queue, pending send and unread
output. Dropping the owner also discards an uncollected outcome, even
when a producer endpoint outlives it. Readers and external destinations
keep accepted records. In the [map example](#admit-individual-stream-items),
A through D are released and E stays unread. Inline, the caller drops both stages immediately.

For owned stages, cancellation and owner drop request abort through both
[task handles](../crates/rtes/cgp-concurrency-runtime/src/spawn.rs).
Observing an aborted task during the wait leaves the other task's
original abort request in effect.
Drive the executor to reclaim their work. The connection uses
[borrowed task waits](../crates/rtes/cgp-concurrency-runtime/src/control.rs)
to observe both exits. Calls aborted by a dropped nested map can finish
cleanup later as the executor runs.

### Worker pool ownership {.design}

A worker pool needs one admission decision shared by all submitters.
Separate folds per submitter cannot enforce a shared limit.

All submitters [share each worker’s queue limit](TRACEABILITY.md#worker-pool). Taking a job frees
one slot, so another job can
queue while that worker runs. Track running work separately. For unkeyed
jobs, rotate among queues with space. A keyed submission
waits for its assigned worker even when a peer has space.

| When submission ends | Who owns the job |
| --- | --- |
| The caller withdraws before acceptance | Release the pending job once. It never starts. |
| The pool refuses the job | Return the original job with the refusal. It never starts. |
| The queue accepts the job | The pool owns it, even if the caller has yet to observe acceptance. Graceful closure drains queued and running jobs with one outcome each. |

Submission and waiting for an outcome have separate lifetimes. A submitter
can leave while another caller
waits for the result. An error or an unwinding panic
ends only that job. Once it exits, the next job for its key can start in
acceptance order. Other workers continue
independently throughout.

Dropping the pool owner stops
admission and wakes waiting submitters with their jobs. Cancel accepted
jobs still in queues without starting them and request a stop for running
jobs. Retained waiters can collect one outcome per accepted job. Keep
published results intact. A running job may finish before it stops, so
publish its actual outcome after exit. Dropping the owner cannot wait
for that cleanup.

### Observing stream progress {.design}

The [proposed monitor](TRACEABILITY.md#diagnostics) separates queue depth and blocked sends
from map slots. An admitted job can be waiting to start, running or holding a
result for delivery. Each occupies one slot. This explains why intake can
pause even with no jobs running.

Count completion when a handler
returns a value or item error. A panic can yield a delivered task error
without a completion. A completed result can be discarded before delivery.
Count admissions at the stage boundary. Record
one delivery for a value or error handed on,
one skip when selection intentionally
omits an item, or one discard when shutdown
releases an item still owned by the stage. After cleanup these three counts
sum to admissions. A plain map has zero skips. A blocked upstream send has
yet to enter this stage.

For connected maps, count the source reads, map yields, successful sends,
queue takes and reader deliveries separately. A receipt can confirm a
delivery. Counting both as deliveries would count an item twice.

Keep counts and trace filters local to the application. Observe
existing admission and delivery decisions without advancing the source
or taking ownership of results. Leave shutdown and cleanup with the
same owners. Disabled observation must preserve zero-allocation paths.
Carry run, stage and item identity across task boundaries. Default HTTP
events omit the raw log line. End the run
trace once on success, failure, explicit cancellation
or owner drop. A later drop or cleanup event cannot end the same trace again.

### Work across service instances {.design}

These proposed contracts leave the transport, membership service and
partition authority open. Each service must expose enough information
for a caller to decide whether another attempt would be safe.

**[Remote requests](TRACEABILITY.md#remote-retry).** Distinguish an unknown route from failure
before sending to a known destination. After sending, correlate replies
by request ID and destination.

| Reply | What the caller knows |
| --- | --- |
| Refusal | The service neither accepted nor performed the work. |
| Receipt | The service accepted the request. A completion reply establishes the result, which can include an application error. |
| Missing reply | With neither receipt nor result, acceptance is unknown. With a receipt, only completion is unknown. |

Repeat the same request by ID only within the destination’s stated
guarantee. Otherwise return the uncertainty without automatic retry.

**[Worker loss](TRACEABILITY.md#remote-workers).** Gateways select workers with space and skip a
departed worker until it rejoins. A shared admission decision prevents
two gateways from claiming the last slot. Keep the job ID usable through a
surviving gateway. Lookup preserves confirmed acceptance and returns
the recorded result or an explicit indication that completion is unknown.
Neither lookup nor worker loss automatically resubmits a job.

**[Moving a key](TRACEABILITY.md#partition-handoff).** Use the same assignment across gateways. During
handoff, hold the next job until the earlier outcome is settled.
If completion is unknown, the job keeps waiting. Only the new owner
can commit the next result. Unaffected partitions can keep running.

### Durable queue recovery {.design}

The [proposed queue](TRACEABILITY.md#durable-queue) hands a work item to one consumer at a time. The
application selects a queue provider through its CGP context and supplies
the destination that records the effect. The provider owns persistence,
claim coordination and recovery with storage intact. The portable operations
need no embedded broker or storage engine.

An item ID, a receipt and a claim answer different questions.

| What the caller holds | What it establishes |
| --- | --- |
| Item ID chosen before submission | Which logical item to look up after a lost reply and which effect the destination should recognize on redelivery. |
| Acceptance receipt | The queue has stored the item durably and taken responsibility for it. The producer can release its copy. |
| Delivery claim | Which consumer attempt can renew, release or confirm the item until expiry. Redelivery issues a fresh claim. |

Refusal returns the item. A lost reply leaves acceptance uncertain.
Keep the ID and contents until the producer can recover the receipt.
During the provider's stated retention window, the same submission resolves
to the original receipt, even after confirmation. Different contents under
that ID conflict. Outside the window
leave unresolved work with the caller for reconciliation.

**Capacity.** A worker's local queue frees a slot on take. A durable queue
still owes the item while a consumer holds it. Count ready, delayed and
claimed items against one shared limit.
Bound active claims and item size
separately. Renewing a claim or changing delivery attempts consumes no
extra outstanding slot. Confirmation or a durable move to failed work
releases it once.

**Processing.** Delivery is at least once. A consumer records the effect
before confirming processing. If it crashes in
between, the next attempt can receive the same ID.
Use an idempotent destination or atomically record the ID with the effect.
Only the current claim can change the item. Reject stale attempts
and treat a repeated confirmation of the successful attempt as the same
confirmation. Claims protect queue state. They cannot undo external writes.

**Recovery.** Stop taking claims before
draining or giving up active work. Expiry frees the claim. Each delivery
counts toward the attempt limit, including an attempt that expires.
Delay retries within an attempt limit and let
independent work proceed.
Preserve failed items and their causes
separately. Deliberate replay needs space,
starts a new attempt budget and keeps the logical ID. Retain the failed
record until the queue accepts the replay. Queue counts and age
let the caller see the backlog without claiming work.

## Proposed application workflows {#application-workflows .design}

### Building and approving an image {#build-ownership .design}

The [build application](../crates/main/cgp-concurrency/examples/build/README.md#proposed-application-extensions)
owns these [approval rules](TRACEABILITY.md#build-approval). Runs may share
clients and a blocking pool. Each run owns its workspace, candidate name and
temporary signing keys. Give every running tool call a share of that ownership.
Dropping the caller then leaves those files available until the last call exits.

#### Image providers and approval {#image-approval .design}

Bind the same pipeline to local tools or in-memory providers. Build once
and pass the image to both checks. Keep the original digest with
`ReturnInput`. Compare each check and any required staging receipt against
that digest before constructing the approval required by signing. A mismatch
names the check and both digests. Wrap a service error with the operation
and any known digest while retaining the original cause.

#### Build profiles {.design}

For a [typed build request](TRACEABILITY.md#build-requests), validate the
source before dispatch. [Match the variant](#dispatch-by-variant) under
the original tag. Both profiles expose the same image view for the CLI
smoke test. Debug keeps symbols and tools. Release strips the binary.
Only a successful result reaches the common reporting step.

#### Release destination {#build-destinations .design}

A local release uses the local format and transfers the artifact and
signature to the caller before temporary storage is released. For a registry
release, intersect supported formats in builder preference order. An empty
intersection returns both sets before building. Otherwise stage alongside
the checks, sign after approval, then verify the published tag and signature.
Run cleanup owns temporary files. A staged candidate or a tag already
written can survive a later failure, as in the [local release example](../crates/main/cgp-concurrency/examples/build/README.md).

#### Build admission {.design}

Use the [ordered collector](#shared-execution-for-finite-inputs) for a
batch of typed requests. Each admitted request occupies one batch slot
until it completes. Its checks use a separate limit. Keep the result or
error at the request’s original position while earlier requests finish.

### Run history and retry decisions {#workflow-history .design}

The proposed [workflow layer](TRACEABILITY.md#workflow-recovery) groups
progress by run. Attempts belong to the same run. Only the final outcome
ends its history. Consult the application’s failure classifier and count
the first call against its attempt limit. Check cancellation before
starting another attempt. A permanent error ends retries immediately.

#### Recovery after interruption {#checkpoint-replay .design}

The application supplies storage and the policy for replaying an unfinished
step. Resume with the last saved output. A missing checkpoint does not
establish whether an external effect happened. Before repeating it, the
caller can look up the effect or reuse a stable operation ID at a destination
that recognizes duplicates. Document which action the caller takes.

## Extending the design {.design}

The facade and portable runtime are `no_std`. Adapters may use `std`. The facade builds with
neither, either, or both runtime features. All crates forbid unsafe code. Bare-metal support
requires a compatible dependency chain and a successful target build.

Add a portable operation when a public feature needs it and both adapters can honor its
contract. Leave storage to the provider. When a contract changes,
update the public guide and verify the behavior through the facade. Exercise a replaceable
component with a second representation. [Verification](TESTING.md#verification)
