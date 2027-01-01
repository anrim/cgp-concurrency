# Composing concurrent handlers {.design}

A CGP `Handler<App, Code, Input>` takes a context, a code tag and an input. Awaiting it yields
`Result<Output, App::Error>`. A whole pipe or parallel group can be
one handler. Start by drawing who needs each value. Then decide which errors
the next stage must see and who owns unfinished work.

- Start with the [design goals](#design-goals) and the application’s executor binding.
- [Choose an operation](#choosing-concurrency) and [set execution policy](#choosing-execution-policy).
- [Compare pipes and graphs](#when-a-graph-adds-something) and [declare dependencies between handlers](#graph-topology-plan).
- [Fork owned jobs](#fork-owned-tasks), [request cancellation](#cancellation-and-outcomes) or [offload blocking work](#blocking-work).
- [Find the owning crate](#where-each-operation-belongs) and review [planned adapters](#general-handler-adapters) and [combinators](#combinators).
- Read about [composable streams](#stream-inputs), [bounded connections](#admit-individual-stream-items), [worker pools](#worker-pool-ownership), [capacity and load](#observing-stream-progress), [diagnostics](#stream-diagnostics) and [durable queues](#durable-queue-recovery).

[Requirements and intended use](REQUIREMENTS.md#intended-use)

## Rebuilding the current behavior {.design}

The steps below build on one another. Each ends with a result a caller can check.
Use the [traceability matrix](TRACEABILITY.md#requirements-traceability) to find the rule and checks for each requirement.

| Build in this order | What a caller should be able to demonstrate |
| --- | --- |
| Define a handler and its inputs | Route one value, compose typed steps, or fold and search a stream. Try the same item handler with one request, a finite source and an open feed. A batch can itself be one request. [Stream inputs](#stream-inputs) |
| Give concurrent work an owner | Join independent checks. Run owned tasks locally or on workers, refuse a submission, cancel a group and wait for cleanup. For blocking work, distinguish cancellation before and after the call starts. [Execution choices](#choosing-execution-policy) · [Task ownership](#tasks-and-ownership) · [Blocking work](#blocking-work) |
| Add bounded processing | Hold the first input pending and let the second fail. A live map can deliver the second error immediately. An ordered collector can admit another input and still return the error in second position. Keep the input open to test the live path. [Live delivery](#admission-errors-and-drop) · [Ordered collection](#shared-execution-for-finite-inputs) |

## Design goals {.design}

CGP Concurrency extends CGP’s inline handler composition with structured
concurrency and parallel execution. Define the data flow once. Keep each
group responsible for the work it starts, including cancellation and cleanup.

**Use one [model for bounded processing](#bounded-processing).** For each
limit, specify what admission counts, who owns the item, what constitutes
delivery and which event releases capacity.

**Separate routing from scheduling.** A [route](#typed-route) chooses one
logical destination. A [partitioner](#typed-partitions) pins a key to one
output. A [load balancer](#load-balancing) chooses a worker within a pool.
Share the rules for bounded handoff and keep each choice testable on its own.
The application supplies configuration and execution policy. Each run owns
its pending work. A shared pool owns its scheduling state. [Observation](#observing-stream-progress)
reports those transitions without controlling them.

**Execution is selected through CGP wiring.** The application chooses where
independent work runs. Tokio and Smol implement the task operations behind
that choice. Three decisions determine how a pipeline runs.

1. **Sequence the stages.** Upstream CGP's `ComposeHandlers<A, B>` awaits
   `A` in the calling task. On success it passes the output to `B` and awaits
   it in that same task. An error skips the remaining stages. `PipeHandlers`
   chains these pairs. Composition itself adds no task and needs no executor
   binding. Inline execution here simply means awaiting the next stage directly.
2. **Run independent branches.** Bind `AsyncExecutorComponent` on the
   application for joins, default parallel groups, bounded batches and connected stages.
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
same contracts without changing handlers or dependency wiring.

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
[worker overlap tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
demonstrate both. Cargo features make the adapters available. The application
bindings select which one handles each operation.

| Operation | What the application selects | What stays fixed |
| --- | --- | --- |
| `PipeHandlers` | The providers for its stages and where the enclosing operation runs | Stages run in sequence. A stage can start concurrent work. |
| `Join<Jobs>` | The async executor for each branch | One input and one result per job, in declaration order |
| `ParallelHandlers<Jobs>` | The default `Join` uses the async executor. A custom group provider controls its own execution. | Distribute one input, await all branches and report the first declared error |
| `Map<H>` | The async executor for each item and the limit provider | Refill free slots and return all results in input order |
| [Dependency graph](#graph-topology-plan) | The application selects the job limit and executor. | Each edge names a prerequisite. Stream polling drives ready jobs. |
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
shows both submission paths. The caller owns the fork group. Each join
or map owns the branches it starts.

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
group or map. [An owned map](#admission-errors-and-drop) shares the
application moved into it. Local tasks use `Rc`. Their inputs, results and
errors must be `'static`. Workers share the context through `Arc`, so it must
also be `Send + Sync`. A result moved between workers can be `Send` without
`Sync`, such as `Cell<usize>`. Sharing it across threads requires `Sync`.
Both providers translate task failures through `CanRaiseError<TaskFailure>`.
Explicit forks retain `TaskOutcome`.

[Branch dispatch](../crates/main/cgp-concurrency/src/executor/mod.rs)
· [Inline and worker combinators](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
· [Local task tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/local.rs)

[Stream polling](#dag-stream-wiring) determines when a job is ready.
The executor determines where it runs. The caller owns the request
through [cleanup](#tasks-and-ownership).

## Choosing concurrency {.design}

### Provider contracts {.design}

| Operation | Input | What happens on a handler error |
| --- | --- | --- |
| `PipeHandlers<Stages>` | One value passed from stage to stage | Stop at the failing stage. |
| `ParallelHandlers<Jobs>` | One value distributed to every branch | Wait for all. Return the first error in declaration order. |
| `Join<Jobs>` | One value per job in a typed product | Keep every result in declaration order. |
| `Map<H>::stream` | A stream of requests for one handler | Deliver every result as it becomes ready. |
| `FilterMap<H>::stream` | A stream of requests for a selecting handler | Deliver selected values and errors. Skip `Ok(None)`. |
| `Filter<P>::stream` | A stream and a predicate that borrows each item | Deliver original matches and predicate errors. |
| `CollectMap<H>` | A stream to drain | Return all results in input order after EOF and drain. |
| `Fork<Jobs>` | One owned input per submitted task | Await the group for one task outcome per job, including completed handler errors. |

Pipes and parallel groups implement `Handler` and describe **data flow**.
`Join` collects a fixed list of results. `Map`, `FilterMap` and `Filter` admit items
up to their limits. The stream stages bind the application’s executor when attached. Use
`Promote<CollectMap<H>>` to pass an ordered report to a handler. A fork gives the caller
a task owner. The application can replace a group provider through its provider bindings.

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

A **handler pipe** feeds each success into the next stage. A stage error stops the pipe.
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
order wins and a handler pipe skips the next stage.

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

#### Parallel branches and concurrent requests {#parallel-stream-design .design}

Each stream item is one request. `Checks::stream` runs the same parallel group
for each item. It waits for the caller to ask again before pulling another
item. An upstream stage may buffer its own inputs.

```text
Checks = ParallelHandlers<Product![Bytes, Lines]>

Checks::stream                 A → [Bytes, Lines] → result A, then B
Map::<Checks>::stream          A → [Bytes, Lines] → result A
with two slots                 B → [Bytes, Lines] → result B (can arrive first)
```

The stream [prepares the group](../crates/main/cgp-concurrency/src/stream/parallel.rs)
as a CGP `Computer`. `AttachStream` connects the preceding stage, budgets
reads and calls the existing handler with the same tag for each item.
The stream owns the pending group. Dropping a read leaves it resumable.
Dropping the stream drops the group and releases the source.

A stream pipe passes each whole `Result` downstream, including errors.
Graphs used as branches run once per item. Each graph, including a nested
graph, has its own job limit. The group waits for one result per branch.
[Sharing a limit across nested graphs](ROADMAP.md#scoped-graph) is planned.

In `PipeHandlers<Product![Read, Checks, Save]>`, the parallel group `Checks`
keeps the [cancellation mode](#graph-stream-driver) of the `Read` graph.
Cancel while `Read` is running and the pipe skips both checks, reporting
the graph's first error or cancellation once. If the checks have started,
`Save` waits for them to finish. The default join remembers the first failing
branch it observes before cancellation, even when the next branch
cancels during the same poll. On cancellation it
returns that error, or cancellation if no failure was observed yet. Without
cancellation, the first listed error still wins.

In `Checks → Save`, the graph's stop signal reaches the input of `Checks`.
An idle read ends immediately. A group already running drains and preserves
the first cause in the same way. `GroupMode<E, Previous>` carries the stop
signal and the conversion to the application's error type. An ordinary
feed needs no token.

#### When a graph adds something {.design}

Choose by **what each handler waits for**.

| Combinator | When the next handler can start |
| --- | --- |
| `PipeHandlers` | After the previous handler succeeds. |
| `ParallelHandlers` | Branches receive the same input. A following handler waits for the whole group. |
| `DagHandlers` | As soon as that handler’s inputs and a job slot are available. |

For example, grouping `Build` and `LoadPolicy` makes the next stage wait
for both. In the [publishing graph](#graph-topology-plan), `Inspect` can
start as soon as `Build` finishes. You could also put the pipe
`Build → Inspect` alongside `LoadPolicy`. Explicit edges let you describe
the same work by naming each handler’s inputs.

Fan-out and fan-in describe who gets a value and how results come
together. [`Join` and `Fork`](#one-input-per-handler) control execution.
`Join` waits for a group. `Fork` returns a handle to await later.
A [stream](#graph-stream-driver) supplies requests to any of these workflows.

**Planned shared inputs.** Today each owned result has at most one
consumer. The [shared input feature](ROADMAP.md#typed-graph) lets two checks borrow
one image. Only `Scan` needs the policy.

```text
            ┌─► Build ──────┬─► Smoke ──────────┐
request ────┤               │                   ├─► Approve
            │               └──────┐            │
            └─► FetchPolicy ───────┴─► Scan ────┘
```

Grouping the build with the fetch delays `Smoke`. Grouping the build with
`Smoke` delays `Scan`. The [required order](TESTING.md#graph-type-checks)
lets either check start as soon as its own inputs arrive.

### Combinators {.design}

A handler describes one operation. A combinator takes an operation and builds
a new one from it. Multi-item pipelines accept a native stream of requests.
For example, `Check` reads one document and returns a report or an error.
`Map<Check>::stream` delivers those outcomes as they become ready.
`CollectMap<Check>` returns them in input order after the source closes.
Wrap that collector in `Promote` to pass the ordered vector into a pipe.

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
| `Fork<Jobs>` | `HasForkConfig<Jobs>` selects a spawner per job list. | The child context and the runtime's admission decision. |

Two aliases of the same type share a binding. For different map budgets on
the same handler, use distinct field selectors. For different fork spawners
on the same application, the job lists must differ. Changing the code tag
alone leaves both lookups unchanged.

The default parallel join starts every branch. To cap a fixed group, select a
provider that controls admission and preserves the result product.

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

The selector uses CGP's `TypeProvider`. The default runs `Join<Jobs>`
and can observe each branch during cancellation. An explicitly selected
provider exposes its final product and controls its own executor requirements.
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
| [`DagHandlers`](#dag-stream-wiring) | One handler until it finishes | All jobs in one request |
| Blocking pool | One queued or running closure | All submissions using the same pool |
| Inline connection capacity | One queued item, until the consumer takes it | One connection |
| Stream map limit | One admitted item, including time before start, until delivery, skip or disposal | One stream map invocation |

#### Measuring the effect of a limit {.design}

For `DagHandlers`, compare direct execution with a one-item stream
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
reuse one fallible pipe in a batch and an owned fork.

## Dependency graphs {.design}

A directed acyclic graph (DAG) lists nodes and the dependencies between
them. [`Graph!`](#graph-topology-plan) records the connections.
[`DagHandlers`](#dag-handler-plan) checks the handlers at compile time.
Enable `execution` to run the graph on [one request or a feed](#graph-stream-driver).

**Why name the producer?** Suppose `Primary` and `Backup` both return
`Score`. The type `Product![Score, Score]` alone cannot tell `Compare`
which score comes first. The edges can.

```rust
type Edges = Product![(Backup, Compare), (Primary, Compare)];
```

`Compare` gets the backup score first, even if `Primary` finishes first.
Swap the edges to reverse the inputs without changing either handler.

### Declare the nodes and edges {#graph-topology-plan .design}

`Nodes` lists handler types or roles, with each producer before its consumers.
Each `(From, To)` pair in `Edges` sends a result from one node to another.
Independent nodes can run in either order.

```rust
use cgp_graph::Graph;

type Nodes = Product![Build, LoadPolicy, Inspect, Approve];
type Edges = Product![
    (Build, Inspect),
    (Inspect, Approve),
    (LoadPolicy, Approve),
];
type ReleaseGraph = Graph![Nodes, Edges];
```

```text
            ┌─ Build ──► Inspect ──┐
Revision ───┤                      ├──► Approve ──► Receipt
            └─ LoadPolicy ─────────┘
```

`Build` and `LoadPolicy` receive the request because they have no incoming
edges. `Inspect` can start as soon as the image and a slot are available.
`Approve` takes `Product![Report, Policy]` in incoming edge order, even when
the policy finishes first. The last node supplies the result after drain.

**How Rust finds a node.** Each node’s Rust type is its key. Imported
providers work directly. Two aliases for the same provider count as a
duplicate. Rust rejects duplicate nodes and unknown endpoints.

`Graph!` sees the alias names before Rust resolves the products.
For ordinary products the [macro](../crates/main/cgp-graph-macros/src/lib.rs)
generates enough lookups for **16 nodes and 16 edges** by default.
Raise either limit with `Graph![Nodes, Edges; nodes = 24, edges = 32]`.
Larger limits cost compile time. They leave the job limit unchanged.

The [lookup](../crates/main/cgp-graph/src/topology/search.rs) checks every node,
including isolated ones. For each edge, Rust infers two positions.
CGP’s `HasType` and `Index` turn each position into a private path
(`Here` or `There`) one hexadecimal digit at a time. Only actual edges
appear in the graph type. [Indexed nodes](#graph-index-plan) give the
same type without search limits.

### Run a graph as a handler {#dag-handler-plan .design}

Use [`DagHandlers::check`](../crates/main/cgp-graph/src/handlers/mod.rs)
to check the command, request and result types without an executor.

```rust
use cgp_graph::DagHandlers;

type Release = DagHandlers<ReleaseGraph>;
const _: () = Release::check::<App, Publish, Revision, Receipt>();
```

The [dependency check](../crates/main/cgp-graph/src/handlers/dependencies.rs) groups
incoming edges by destination and preserves their order.
Each producer must precede its consumers, which rules out cycles.
The [input checks](../crates/main/cgp-graph/src/handlers/inputs.rs) reject
a second move of a result.

With `execution` enabled, choose an executor and bind the graph to
`CanHandle<Publish, Revision>`. The [publishing example](../crates/main/cgp-graph/examples/publish.rs)
supplies the cancellation token and per-request job limit on `App`.

```rust
delegate_and_check_components! {
    App {
        AsyncExecutorComponent: InlineExecution,
        #[check_params((Publish, Revision))]
        HandlerComponent: Release,
    }
}

type Prepared = PipeHandlers<Product![Prepare, Release]>;
type Audited = ParallelHandlers<Product![Release, Audit]>;
```

The pipe gives `Release` the output of `Prepare`. The parallel group gives
`Release` and `Audit` the same input. Both work inline, locally and on workers.

In a worker group or map, the graph itself crosses threads.
Its [worker implementation](../crates/main/cgp-graph/src/execution/worker.rs)
uses the same one-item stream, job limit and handoffs.
`Join<Product![Job]>` lets Rust check that each
pending call is `Send`. The worker constructs the command tag locally.

**Checking graphs with identical edges.** CGP’s
[`check_components!`](../crates/main/cgp-graph/src/docs/contracts.md) generates
one implementation per provider. Rust can distinguish literal products
and local indexes. For plain aliases or imported indexes it may report
overlap (`E0119`). Give one graph a distinct type with
`Graph![Nodes, Edges; name = Symbol!("release")]`. The name defaults to
`()` and has no effect on execution.

**Select handlers by role.** By default, each node is its own handler.
With [`DagHandlers<ReleaseGraph, UseContext>`](../crates/main/cgp-graph/README.md#select-handlers-by-role),
the application binds each role in `delegate_components!`. Two roles can use
the same handler and keep separate results.

With [`delegate_and_check_components!`](../crates/main/cgp-graph/src/docs/contracts.md),
use `#[skip_check]` on role entries. A role is a lookup key. Check
`HandlerComponent` with the graph’s command and input to verify all bindings.

CGP’s `MapType` selects `UseType<Node>` for a direct handler or `UseContext`
for a role. The latter reads the binding through `UseDelegatedType<App>`
and leaves the application’s `TypeProviderComponent` free. Only the
selected handlers need worker bindings.

### Index a node product {#graph-index-plan .design}

`#[cgp_index]` creates a compile-time table from each node type to its
zero-based position. Declare it once and reuse it across graphs.

```rust
use cgp::field::types::Index;
use cgp::prelude::*;
use cgp_graph::{Graph, IndexOf, Items, cgp_index};

#[cgp_index]
type Nodes = Product![Load, Check, Save];
type Edges = Product![(Load, Check), (Check, Save)];
type Pipeline = Graph![Nodes, Edges];

const _: PhantomData<Index<1>> = PhantomData::<IndexOf<Nodes, Check>>;
type Plain = Nodes<Items>;
const _: PhantomData<Pipeline> = PhantomData::<Graph![Plain, Edges]>;
```

The [attribute](../crates/main/cgp-graph-macros/src/index.rs) parses the
product with CGP and generates a local `DelegateComponent` table.
The same type can have different positions in different tables.
`IndexOf<Nodes, Key>` is CGP’s `TypeOf<Nodes, Key>` with
`TypeProviderComponent` bound to `UseDelegatedType`. `HasFields` and
`Nodes<Items>` expose the original ordered product.

The [resolver](../crates/main/cgp-graph/src/topology/indexed.rs) detects the index
by type, even through imports, renames and macro expansion. It skips
bounded searches and looks up each edge in order. It checks each position
against the original product. Each path extends the previous one by one
step. Compiler resources and recursion depth still limit practical size.

### Resolve open graph aliases {#graph-generic-plan .design}

An open alias lets the caller supply a type, lifetime or constant later.
Index the nodes and leave the search limits unset.

```rust
#[cgp_index]
type Jobs<F: Format> = Product![Load<F>, Validate, Publish];
type Links<F> = Product![(Load<F>, Validate), (Validate, Publish)];
type Pipeline<F> = DagHandlers<Graph![Jobs<F>, Links<F>]>;
```

The [index](../crates/main/cgp-graph-macros/src/index.rs) keeps the alias
parameters and bounds, so a key can use `F::Value`. Keys must be distinct
for every choice of arguments. For example, `Load<T>` and `Load<U>` could
coincide. Use separate roles if you need both. `Jobs<F, Items>` recovers
the original product.

With explicit arguments or a qualified associated type on either product,
[`Graph!`](../crates/main/cgp-graph-macros/src/lib.rs) uses `IndexedEdges`
to resolve the caller’s actual edges. This keeps generic parameters out of
constant expressions on stable Rust. Rust can defer checks until use, even
for `Jobs<Json>`. Call `DagHandlers::check` to verify the chosen types.
For a concrete unindexed product, pass two bare aliases or set a limit.

Use `check_components!` for a concrete index. If `F` appears only inside
`Jobs<F>`, Rust treats it as unconstrained in the generated implementation
(`E0207`). In a generic function, check
[`CanUseComponent<TypeProviderComponent, Key>`](../crates/main/cgp-graph/tests/generic.rs)
instead.

### One graph stage for one request or a feed {#graph-stream-driver .design}

A direct call sends a one-item stream through the same stage as a live feed.

```text
handle(input)   → stream::once(input) ─┐
batch           → stream::iter(items) ─┼→ attached graph → one Result per request
live source     → native stream ───────┘
```

[`StreamPipeline::stream`](../crates/main/cgp-handler-extra/src/stream.rs)
prepares the stage immediately. The first poll attaches the source and
binds the jobs once. Each request gets fresh values and error state.
A following stream stage receives the whole `Result`.

The [stage](../crates/main/cgp-graph/src/execution/stream.rs) uses
[`BindHandler`](../crates/main/cgp-concurrency/src/executor/mod.rs) for each job.
It keeps the pinned source, bindings and channels across requests.
`CooperativeReads` yields periodically when input is always ready.
The [single-job example](../crates/main/cgp-graph/examples/revisions.rs)
uses one slot automatically and needs no channel or limit field.
[Allocation checks](TESTING.md#graph-singleton-checks) cover the direct call.

#### How ready inputs drive work {#dag-stream-wiring .design}

Stream polling and executor wakeups drive the graph without a separate
scheduler. `future::join` polls
[independent jobs](../crates/main/cgp-graph/src/execution/jobs.rs) together.

1. Give each [consumed result](../crates/main/cgp-graph/src/execution/values.rs)
   a one-slot channel. A skipped or failed producer sends `None`.
   Unused results need no channel.
2. Poll a job’s inputs together. Read every input even after a failure
   so the next request starts with empty channels.
3. Once the inputs arrive, acquire a slot from the
   [request’s semaphore](../crates/main/cgp-graph/src/execution/request.rs).
   Check for failure or cancellation before starting the job. Release
   the slot when it finishes. A nested `ParallelHandlers` counts as one job.
4. Hold the final result until all active jobs finish. Release each
   intermediate value after its last use.

The application sets `max_parallelism: NonZeroUsize` per request.
With one slot, `Build` and `LoadPolicy` take turns.
With two slots they can overlap. If the policy lookup fails, the graph
skips `Approve` and waits for active jobs before returning the error.
[Admission tests](TESTING.md#dag-admission-checks) cover all five execution modes.

#### Request boundaries and cancellation {#dag-stream-lifecycle .design}

A direct graph returns one result before pulling the next request.
Upstream stages may buffer input. To overlap requests, use `Map<Release>`
inline, locally or on workers. Each worker job needs `SendHandler`.
With `map_limit` and `max_parallelism` both set to two, four jobs can run.
Either request can finish first. A join never mixes requests.

[StreamLifecycleComponent](../crates/main/cgp-concurrency/src/stream/lifecycle.rs)
selects the policy at setup. A graph selects `WatchCancellation`.
`Map`, `FilterMap`, groups and nested handler lists carry that choice to
the input. Ordinary jobs select `Inherit` and need no token. An adapter selects
`FromStage<P>` to keep the policy of its prepared predecessor `P`.

The [input owner](../crates/main/cgp-concurrency/src/stream/cancellation.rs)
stops before the next pull. A raw source may discard a pending read.
For a separately attached producer, `DrainResults` tells the consumer
to keep polling until the producer finishes. The producer must use the
same token and stop its own input. A native adapter can change wakers
or switch sources in one poll, so a waker cannot establish ownership.

The same [dispatch policy](../crates/main/cgp-concurrency/src/stream/dispatch.rs)
applies to borrowed, owned and queued maps. In a cancellable map, the
default group holds its join in the map slot. Each branch runs on the
selected executor. The join records the first failure it observes before
cancellation and waits for every started branch. A custom provider exposes
only its final product.

Each stage reads `cancel: CancellationToken` at setup and uses
`CanRaiseError<Cancelled>` to report cancellation. The first error or
cancellation the graph observes stops new jobs for that request.
It waits for active jobs before reporting that cause.

In a pipe of graphs, only the [first graph](../crates/main/cgp-graph/src/execution/stream.rs)
interrupts an idle read. On cancellation, later graphs wait for the active
graph to finish and forward its first cause without starting their own jobs.

CGP's `Computer` and `PipeHandlers` prepare the stages.
[`AttachStream<S, OnCancel = (), Via = ()>`](../crates/main/cgp-handler-extra/src/stream.rs)
in `cgp-handler-extra` connects them to a Rust stream. A prepared input before a graph or group selects a
[cancellation provider](../crates/main/cgp-concurrency/src/stream/cancellation.rs)
through `StreamCancellationComponent`. Only `Interruptible` can stop a
pending read at that boundary. Maps, filters and queues of these stages select `Propagate`.
Only the source stops reading. Queues drain items already accepted.
They pass the signal to the preceding input before filling their own
slots, then check it again on the first poll of each call. A graph uses `Drain<E, Previous>` to preserve the
preceding mode and identify its error with CGP's `ErrorOnly<E>`.
Rust infers the modes and checks that piped graphs agree on the error.
Inline errors may borrow. During normal processing the next graph
receives the whole `Result`.

In `PipeHandlers<Product![First, Fuse, Map<Inspect>, Fuse, Second]>`, both
`Fuse` stages can keep `Previous: AttachStream<S>` and forward `Previous::Item`.
A [private tag](../crates/main/cgp-handler-extra/src/stream/forward.rs)
identifies results that must drain. It preserves `Clone` and `Copy` when
the result supports them. The map passes the whole `Result`
to its handler and tags the new output. The caller receives a plain
`Result`. The stage must forward errors and end with its input.

CGP’s `Computer` prepares the same pipe for both entry points.
`Feed::compute(&&app, tag, ()).attach(source)` attaches immediately.
`Feed::stream` attaches on first poll. The [attachment component](../crates/main/cgp-handler-extra/src/stream/pipe.rs)
forwards a group’s signal upstream. Maps, filters and groups restore the
result tag automatically, including between two generic adapters.

In `Checks, Fuse, Map<Inspect>, First`, the first graph passes its stop
signal back through the map and the source that `Fuse` forwards. The
group interrupts the idle read at its input. Cutting off the map's
output would drop the group before its active branches could finish.
The map checks the same signal before starting each queued call.
A later graph uses the signal already present in the pipe.

In `Map<Inspect>, Checks, First`, stopping at the map's output could
discard a running call or let it pull another request. The map uses the
same admission check in both positions. A custom stage that owns work
implements `ForwardStop` and keeps its output open for the drain.
A typed adapter that carries the group's signal must implement
`AttachWithMode`. Its ordinary attachment alone cannot satisfy that bound.

If a result-only logger `Log` feeds `Fuse` after a graph, use
`Forwarded<Log>, Fuse` with either method. The logger sees a plain result
and `Fuse` forwards the tagged item. In reverse order, `Fuse, Log` works directly.

Filling a second map slot can cancel the first request before its handler starts.
[Check cancellation](../crates/main/cgp-concurrency/src/stream/admission.rs)
when dispatching each call. A queued item keeps its error or returns cancellation.
Calls already running finish normally.

| Event | What the caller sees |
| --- | --- |
| Source closes | Admitted work finishes. An empty source starts no jobs. |
| A job fails | The request fails once. The next request can succeed. |
| Cancellation before a pull | An idle read wakes and the feed ends. The item stays with the caller. A direct call returns cancellation. |
| The source cancels while yielding an item | That item gets one cancellation error. No job starts for it. |
| The caller drops a read | The next read resumes the same request. |
| The caller drops the stage | Inline work and held values drop. Spawned jobs receive an abort request. Keep driving the executor for cleanup. |

A job that ignores cancellation can delay completion.

Each edge carries one value per successful request. Windows, retractions
and joins across requests would need rules for matching and retaining values.

### Select inputs before running a graph {#graph-signature-plan .design}

The [checker](#dag-handler-plan) selects each input from the incoming edges.
No edges means the original request. One edge passes the entire result,
even a product. Several edges form a product in edge order.

To include the request in a join, add CGP’s `ReturnInput` as a root.
Here `Sign` receives the original revision followed by the validation result.

```rust
type Nodes = Product![ReturnInput, Validate, Sign];
type Edges = Product![(ReturnInput, Sign), (Validate, Sign)];
type Signing = DagHandlers<Graph![Nodes, Edges]>;
```

`ReturnInput` uses a job slot. One root takes the request by move.
Each extra root needs one clone at execution. Checking signatures alone
requires no `Clone` bound.

The checker stores each handler, input type, ordered paths and result usage
in one CGP product. A second move fails even for a `Copy` result.
[Execution](#graph-stream-driver) uses these same paths for direct calls,
feeds and [composed graphs](TESTING.md#explicit-provider-checks).

#### Borrow plain results {#borrow-plain-results .design}

CGP’s `PromoteRef<Read>` can already lend the contents of a `Box<T>` to
a `HandlerRef` across an await. The [new capability](ROADMAP.md#typed-graph)
is to keep `Build` returning a plain `T`. Keep the existing edge pairs.
A reader borrows the value for its call. A move consumes it once.
Reject competing moves and borrows, and results that outlive a borrow.

Count readers from the edges at compile time. Let each reader borrow
the same value. Release it once after the last use. In the
[build graph](#when-a-graph-adds-something), `Smoke` borrows the image
immediately. `Scan` receives references to the image and policy in edge
order once both are ready. Neither waits for the other to finish.

Spawned tasks own their storage and borrow inside the call. Reuse
`PromoteRef` for a shared handle. Keep a single owner for one reader.
Allow `Rc` locally. Check the context, future, captures, result and
error at worker submission. Sharing `Arc<T>` across workers requires
`T: Send + Sync`.

### Share a request budget across nested graphs {#graph-product-scopes .design}

A `DagHandlers` provider can already serve as a node. Its inner nodes
are private and its parent receives the final result after the child
drains. Each invocation gets its own limit. With two nested graphs and
`max_parallelism = 2`, four leaf jobs can start.

The [nested graph feature](ROADMAP.md#scoped-graph) gives directly nested
graphs one budget per request. Count the running leaf jobs. A parent
waiting for its child holds no slot. Preserve the private node lists and
the order of incoming edges. Independent requests admitted by `Map`
keep separate budgets.

**Early results.** `Security` and `License` borrow the same image. Both
return `Verdict`. The edge from `License` to `LogLicense` selects the
right verdict. A free slot can run that reader while an unrelated job
inside `License` is pending. A late failure still fails the request.

An early result cannot guarantee success. Keep irreversible publication
after the graph returns success, including the log receipt and all
required checks. A failure stops new jobs across scopes. Drain started
jobs and preserve the first cause for that request.

### Graph package boundary {#graph-extraction .design}

`cgp-graph` can declare and check a graph without an executor.
Only the `execution` feature depends on `cgp-concurrency`.

| Module | Responsibility |
| --- | --- |
| [`topology`](../crates/main/cgp-graph/src/topology/mod.rs) | `Graph!` finds each endpoint by [searching a product](../crates/main/cgp-graph/src/topology/search.rs) or [using its index](../crates/main/cgp-graph/src/topology/indexed.rs). |
| [`index`](../crates/main/cgp-graph/src/index.rs) | `#[cgp_index]` maps types to positions. `IndexOf` looks up a position and `Items` recovers the original product. |
| [`handlers`](../crates/main/cgp-graph/src/handlers/mod.rs) | `DagHandlers` groups [incoming edges](../crates/main/cgp-graph/src/handlers/dependencies.rs) and checks each job’s [inputs and ownership](../crates/main/cgp-graph/src/handlers/inputs.rs). |
| [`execution`](../crates/main/cgp-graph/src/execution/mod.rs) | Runs the checked [jobs](../crates/main/cgp-graph/src/execution/jobs.rs) on a [stream](../crates/main/cgp-graph/src/execution/stream.rs), passes [values](../crates/main/cgp-graph/src/execution/values.rs) between jobs and limits active work [per request](../crates/main/cgp-graph/src/execution/request.rs). |

`cgp-graph` uses `cgp-core` and `cgp-handler` types. Import `Graph!` and
`#[cgp_index]` from `cgp-graph`. The [macro helper](../crates/main/cgp-graph-macros/src/lib.rs)
handles renamed dependencies.

Execution uses `futures-util` for streams and joins, `async-channel` for
intermediate values and `async-lock` for job slots. `cgp-concurrency`
dispatches jobs and owns their task handles. Inline execution needs no
runtime adapter. Local and worker jobs use the Tokio or Smol adapter.
The facade has no graph dependency.

**Breaking change.** The facade no longer supports dynamic registration,
custom runners, the graph scheduler or `#[graph]`. The standard
`hypershell!` macro remains available. The [v0.13 controls](TESTING.md#graph-retirement-checks)
record the baseline for readiness, mapped requests and direct calls.

**Forward compatibility.** A graph can already be a branch of
`ParallelHandlers`. Use `Map<Group>` to overlap requests on a feed.
[Direct parallel streams](#parallel-stream-design), [shared results](#borrow-plain-results)
and [one budget across nested graphs](#graph-product-scopes) are separate
features. A [named consumer](#named-result-adapter) can use ordinary CGP fields.

A stream caller can lend a pinned source without requiring
`Unpin` on it or `Send` on a local command. Changing the executor must
preserve the topology. Later queue and route observers can
count one request at admission and one outcome at delivery regardless
of internal fan-out.

## How handlers run {.design}

### Tasks and ownership {.design}

| Where work runs | What can cross the boundary | What drop does |
| --- | --- | --- |
| Caller polls inline join or map branches | Local borrows and non-`Send` futures | Releases pending futures and retained results. |
| Local executor polls an owned task | Owned `'static` state, including `Rc` | The owner requests abort. The executor must run to reclaim the task. |
| Worker executor polls an owned task | Child context, input, future, output and error must also be `Send` | Same abort and cleanup rules. |

A handler panic unwinds through its polling task when unwinding is enabled.
The supplied executors report a spawned task panic to its owner. A spawned branch raises that failure through the application’s error conversion.

Check the complete worker operation with `SendHandler` or `impl_send_handler!`.
A pipe can satisfy `Handler` and still return a non-`Send` future.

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
The worker forwarding macro resolves paths through the facade even when a caller renames it.

```mermaid
flowchart TB
    app["Application<br/>Domain handlers and provider selection"]
    app --> handlers["cgp-handler<br/>Handler and sequential composition"]
    app --> extra["cgp-handler-extra<br/>General CGP handler extensions"]
    extra --> handlers
    app --> graph["cgp-graph<br/>Topology and handler checks"]
    graph --> macros["cgp-graph-macros<br/>Graph declarations and node indexes"]
    graph --> handlers
    graph -.->|execution| facade
    app --> facade["cgp-concurrency<br/>Groups, bounded batches and streams"]
    facade -->|re-exports handler and stream adapters| extra
    facade --> handlers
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

The executor binds a context with `BindBranches` and starts each call with `StartBranch`.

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

Applications choose which effects are safe to repeat and where progress persists.

The [publishing example](../crates/tests/cgp-concurrency-tests/examples/publish_summary.rs)
streams matching documents and predicate errors into `Fold<Count>` through
the facade. Each arriving result updates the summary. Closing the source and
draining admitted work finishes the report.

### Where each operation belongs {.design}

| Responsibility | Current or planned home | Operations |
| --- | --- | --- |
| Sequential composition | `cgp-handler` (upstream) | `PipeHandlers`, `ComposeHandlers`, `ReturnInput`, `Promote`, `TryPromote` |
| Variant dispatch | `cgp-dispatch` (upstream) | Match by payload or by tagged field |
| General adapters | `cgp-handler-extra` | `Keep`, `BranchHandlers`, `Validate`, [borrowed promotions](#borrowed-promotions) and [`MatchHandlers`](#ordered-match). Conversion and error lifting remain proposals. |
| Group execution | `cgp-concurrency` | `Join`, `Fork`, `HandlerTasks`, local and worker group spawners |
| Concurrent composition | `cgp-concurrency` | `ParallelHandlers` |
| Concurrent combinators | `cgp-concurrency` | `Map`, `FilterMap` and `Filter` |
| Sequential combinators | `cgp-handler-extra` | `Fold`, `Reduce`, `Find`, `Any` and `All`. Their `stream` bindings accept a native Rust stream in a tagged pipe. |
| Stream construction | `cgp-handler-extra` | `StreamPipeline` builds a pipeline and attaches its prepared output to a native source on first poll. |
| Stream scheduling | `cgp-concurrency` | Apply the executor, limit admission through delivery and clean up pending calls. Re-export shared adapters. |
| Orchestration | `cgp-workflow` (planned) | Run history, progress, retries and checkpoint recovery |
| Dependency graphs | `cgp-graph` | Check connections and run jobs on one request or a stream |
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

#### Promote a borrowed computation {#borrowed-promotions .design}

The [gateway](../crates/main/cgp-handler-extra/examples/borrowed.rs) adapts
a `TryComputerRef` to an async, fallible `HandlerRef` without changing the
check or moving the request.

```rust
use cgp_handler::{HandlerRef, TryComputerRef};
use cgp_handler_extra::borrowed;

type Policy = borrowed::PromoteAsync<CheckDeployment>;
let direct = CheckDeployment::try_compute_ref(&app, tag, &request);
let promoted = Policy::handle_ref(&app, tag, &request).await;
```

Choose the target interface by wrapping `P` in a provider from `borrowed`.

| Source `P` | `Promote<P>` | `PromoteAsync<P>` | `TryPromote<P>` |
| --- | --- | --- | --- |
| `ComputerRef` | `TryComputerRef` | `AsyncComputerRef` | `TryComputerRef` |
| `TryComputerRef` | — | `HandlerRef` | `ComputerRef` |
| `AsyncComputerRef` | `HandlerRef` | — | `HandlerRef` |
| `HandlerRef` | — | — | `AsyncComputerRef` |
| `Producer` | `ComputerRef` | — | — |

`PromoteAsync` makes a call awaitable. `Promote` lets a producer
ignore the input or wraps an infallible output in `Ok`. For a computer
returning `Err(e)`, `Promote` gives `Ok(Err(e))` and `TryPromote`
propagates `Err(e)`. In reverse, `TryPromote` exposes the entire
result as data. The error type must match `App::Error`. The caller
decides whether to recover. Only fallible interfaces require `HasErrorType`.

The [three local types](../crates/main/cgp-handler-extra/src/borrowed.rs)
use `delegate_components!`. Rust's orphan rules
prevent adding generic implementations to upstream wrappers here.
Each target delegates to `PromoteRef<A<PromoteRef<P>>>` using the
corresponding upstream adapter `A` over `&Item`. The inner `PromoteRef`
selects the borrowed source even when `P` also handles `&Item` by value.
A producer needs only `PromoteRef<cgp_handler::Promote<P>>`.
[Caller checks](TESTING.md#promotion-compatibility) cover explicit
delegation and macro-generated interfaces. Before replacing local
types with upstream re-exports, check type identity and downstream wiring.

#### Choose the first matching handler {#ordered-match .design}

Use [native Rust `match`](#typed-route) for one
decision or assemble reusable rules with `Case` and `MatchHandlers`.
The [gateway](../crates/main/cgp-handler-extra/examples/match_handlers.rs)
supplies guards and arms that already implement
`HandlerRef`. Rollback takes priority even on a preview request.

```rust
use cgp_core::prelude::Product;
use cgp_handler::HandlerRef;
use cgp_handler_extra::{Case, MatchHandlers, Wildcard};

type OrderedRollout = MatchHandlers<Product![
    Case<Rollback, SelectRollback>,
    Case<Preview, SelectGreen>,
    Wildcard<DefaultBlue>,
]>;

let destination = OrderedRollout::handle_ref(&app, tag, &request).await?;
```

`MatchHandlers<Arms>` implements `HandlerRef<App, Code, Item>`.
Each `Case<P, H>` pairs a boolean guard with its handler. The final
`Wildcard<H>` corresponds to Rust’s `_ => ...` arm. All arms return
the same output type. For a provider that
needs adaptation, use a [borrowed promotion](#borrowed-promotions)
or `cgp_handler::PromoteRef` for a `Handler` over `&Item`.

Choose `MatchHandlers` when predicates on a borrowed input can overlap.
Each predicate is a `HandlerRef` returning `bool`. For [dispatch by
variant](#dispatch-by-variant), `cgp_dispatch::MatchWithHandlers` checks
that the handlers cover the enum's variants at compile time.

The [publisher](../crates/main/cgp-concurrency/examples/publish_revisions.rs)
uses the same policy directly and in `Route<Policy>`. HyperShell already
converts string literals to symbols. For its bracket syntax, define
`Publish` and `Review` as aliases for the two `SendTo` types outside
`hypershell!` so the macro sees only their names.

```rust
type Policy = MatchHandlers<Product![
    Case<Approved, SendTo<Symbol!("Publish")>>,
    Wildcard<SendTo<Symbol!("Review")>>,
]>;
```

A [boolean match](../crates/tests/cgp-concurrency-tests/examples/eligible.rs)
such as `Eligible` can guard another match. Reuse it
in `Keep<Eligible>` and [`BranchHandlers<Eligible, Publish, Review>`](#choosing-one-branch).
The policy borrows the item. The [consumer](TESTING.md#match-consumers)
decides what happens to it after the decision.

Each invocation starts independently at the first arm on its first
poll. Construct each provider future only when its turn arrives.
Await one guard at a time. On true, return its arm's result.
On false, visit the next arm. With `Product![Wildcard<H>]`, call `H`
immediately on first poll. Return any error unchanged. Dropping the
future drops the active call and releases the borrow. Earlier effects remain.

##### Execution of borrowed calls {#borrowed-execution .design}

Promotions and matching forward the original context, tag and borrow.
Async promotions start on first poll and drop the inner future on
cancellation. Both operations run on the caller, allocate no extra
heap memory, spawn no tasks and add no `Clone`, `Send`, `Sync` or
`'static` bounds.

The [matching provider](../crates/main/cgp-handler-extra/src/match_handlers.rs)
recurses on the tail of `Cons<Case<P, H>, Tail>` only after a false
guard. The sole base case is `Cons<Wildcard<H>, Nil>`. An empty product,
a missing wildcard or any arm after a wildcard fails the `HandlerRef`
bound at compile time. Both implementations construct the tag at dispatch as in
[`BranchHandlers`](../crates/main/cgp-handler-extra/src/branch.rs).
This [preserves `Send`](TESTING.md#match-transfer) when the tag is
the only non-`Send` value and the providers leave it behind.
Upstream `PromoteRef` can retain the tag. Check the complete future
at a [worker boundary](#borrowing-errors-and-worker-boundaries).
For an output borrowing the input, use the [key extractor form](#typed-partitions).

#### Validating before a pipe continues {.design}

`Validate<P, MakeError>` uses `BranchHandlers` with upstream `ReturnInput`
on success to pass the input unchanged. On rejection, a private handler passes the original tag and
owned input to the synchronous `MakeError` computer. The context converts
its output through `CanRaiseError`. A predicate error skips both branches.
The [pipe test](../crates/main/cgp-handler-extra/tests/validate.rs) shows that
either error stops the next handler.

The [downstream port checks](../crates/tests/cgp-concurrency-tests/tests/facade/composition/validation.rs)
use a validation stage before a parallel group. Import
`Validate` from `cgp_handler_extra`, the pipes and promotion adapters from
`cgp_handler`, and the execution providers from `cgp_concurrency::prelude`.
Here `Present` is a synchronous boolean computer over a reference.

```rust
type Check = Validate<PromoteRef<Promote<PromoteAsync<Present>>>, RejectEmpty>;
type Parallel = PipeHandlers<Product![Check, ParallelHandlers<Product![Spelling, Parse]>]>;
```

An empty port stops the pipe before any branch starts. For `0443`, both
branches see the same string under the `Configure` tag. A parse error
reaches the caller unchanged. The caller awaits validation in all three
execution modes.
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

#### Adapt named results {#named-result-adapter .design}

A pipe can already wrap each result in `Field<Tag, T>`. Edges in the
consumer’s order then supply a `Struct!` product. This works with plain
handlers and with graphs. Keep [automatic field selection](ROADMAP.md#name-graph-results)
unscheduled until another consumer needs it. Check upstream CGP support
before adding a general handler adapter.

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
| [Router output entries](#publish-into-a-stream-or-router) | The selected destination accepts the item. | Its reader takes the item. Stopping the router leaves accepted items available to drain. |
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

The queue has one sender and one consumer. The [router](#publish-into-a-stream-or-router)
uses a bounded send to one selected destination. Its reader keeps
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

[Maps and forwarding](TESTING.md#bounded-processing-comparison) share the private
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

**Router.** The [router](TRACEABILITY.md#stream-routing) creates dedicated queues
for Markdown and plain text. The caller takes the receivers. The router
owns the only sending endpoints. Releasing them lets both readers reach
the end without closing any unrelated writer's queue. A receiver can
still refuse new sends. The [sequential handoff](#connection-admission-and-delivery)
selects once and awaits that send before reading again. Readers retain
accepted revisions when routing stops. A full Markdown queue leaves one
revision waiting while the plain-text consumer can drain its queue.
For keyed routing, keep the same destination for each key. One send
at a time preserves arrival order within each output, even across keys.

The router owns the revision during selection and until the selected queue accepts it.
Successful enqueue transfers ownership to the destination.
Even if the router stops before the caller observes success, the receiver
can still read that revision exactly once. In the
[file example](../crates/main/cgp-concurrency/examples/route_files.rs),
the owner reports `Exhausted` with the last file still in each queue.

| What happens before acceptance | What the router does |
| --- | --- |
| A guard, selector or key lookup fails | Stop before dispatch. Return the original revision with the error and leave the next input unread. |
| The selected destination is closed or closes during the send | Return the original revision and the destination selected for it. Leave the next input unread. |
| The caller cancels or drops the router owner | Release the waiting revision once without returning or sending it. Leave the next input unread. |
| The input producer finishes normally | Wait for space, finish the send and route any buffered input before stopping. |

Settle a pending send once. An accepted item stays in the output.
Before acceptance, a recorded refusal reserves the item for the caller.
Closing a receiver is only a signal until the router observes the refusal.
[Cancellation](#route-outcome) can still win in that interval.
Dropping the owner releases an uncollected return.

On every exit the router closes its outputs to new sends. Each reader can
drain accepted revisions in order and observe the end.
This lets readers finish even when the caller abandons the router.

The [delivery tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs)
show recovery and release for a single send. The site's `Issue` carries
only an ID and a reason. Both selection and destination errors must also
carry the unsent revision so the caller can decide whether to retry.

#### Match a borrowed item and route the original {#typed-route .design}

A `ComputerRef` can use ordinary Rust `match`
to return a destination immediately. It borrows the request so the
router keeps the original.

```rust
#[derive(HasFields, FromVariant)]
enum Deployment { Blue, Green }

#[cgp_impl(new PickDeployment)]
impl ComputerRef<Serve, Request> for App {
    type Output = Deployment;

    fn compute_ref(&self, _: PhantomData<Serve>, request: &Request) -> Deployment {
        match request.path.as_str() {
            "/preview" => Deployment::Green,
            _ => Deployment::Blue,
        }
    }
}
```

Call `PickDeployment::compute_ref(&app, tag, &request)` for a single
decision. A predicate answers yes or no. This computer returns the
destination itself, so there is no separate predicate to define.

If an empty path is a selection error, use `TryComputerRef`. The match
can live in a plain Rust function that knows nothing about the context.
The CGP provider still receives `&self` and the code tag. It can ignore
both. Here `App::Error` is `&'static str`.

```rust
fn choose(request: &Request) -> Result<Deployment, &'static str> {
    match request.path.as_str() {
        "" => Err("missing path"),
        "/preview" => Ok(Deployment::Green),
        _ => Ok(Deployment::Blue),
    }
}

#[cgp_impl(new CheckDeployment)]
impl TryComputerRef<Serve, Request> for App {
    type Output = Deployment;

    fn try_compute_ref(
        &self, _: PhantomData<Serve>, request: &Request,
    ) -> Result<Deployment, &'static str> {
        choose(request)
    }
}
```

Call `CheckDeployment::try_compute_ref(&app, tag, &request)` to get
the `Result` immediately. The [borrowed promotion](#borrowed-promotions)
makes that same decision awaitable on the caller.

The router accepts one interface for both immediate decisions and
decisions that wait for a lookup. It calls
`Policy::handle_ref(&app, tag, &request).await` through
`HandlerRef<App, Serve, Request, Output = Deployment>`. The `Ref`
refers to the request. Both operations receive the same context and
tag and return the same `Result<Deployment, App::Error>`. Once the
borrow ends, the router can send the request or return it with the error.

| How the application decides on `&Request` | Provider supplied to `Route` |
| --- | --- |
| `ComputerRef` returns a destination immediately | `borrowed::PromoteAsync<borrowed::Promote<C>>` |
| `TryComputerRef` can fail immediately | `borrowed::PromoteAsync<C>` |
| `AsyncComputerRef` waits for a destination | `borrowed::Promote<C>` |
| `HandlerRef` can wait and fail | Use the provider directly, including [`MatchHandlers`](#ordered-match). |

For an existing `Computer`, `TryComputer` or `AsyncComputer` over
`&Request`, first use `cgp_handler::PromoteRef<C>` to obtain the
matching borrowed interface. Keep the existing provider unchanged.

A native guard that needs to wait can use
`r if Preview::compute_async_ref(self, tag, r).await => Deployment::Green`
inside a fallible async policy.

**Routing an enum.** Start with native `match`. To reuse per-variant
providers, adapt [CGP dispatch](#dispatch-by-variant) in the application.
For a `CgpData` event, each arm takes a tagged borrow such as
`Field<Symbol!("Build"), &Payload>`. A value-only arm loses the
distinction between `Build` and `Test` carrying the same type.

```rust
use cgp_dispatch::MatchWithFieldHandlersRef;
use cgp_handler::{PromoteRef, TryPromote};

type BorrowedVariant<C> = PromoteRef<MatchWithFieldHandlersRef<C>>;
type CheckedVariant<H> =
    PromoteRef<TryPromote<MatchWithFieldHandlersRef<TryPromote<H>>>>;
```

With `Computer` arms, `BorrowedVariant<C>` is a `ComputerRef` on the event.
The [release events example](../crates/main/cgp-concurrency/examples/route_events.rs)
uses `Route<PromoteAsync<Promote<BorrowedVariant<Pick>>>>` with the
[borrowed adapters](#borrowed-promotions). The `Release` code tag stays the
same while the field tag selects the builder, tester or registry.
With fallible async `Handler` arms, `CheckedVariant<H>` is already a
`HandlerRef` for `Route`. The two `TryPromote` adapters carry the result
through dispatch. The outer `PromoteRef` adapts the call over `&Event`.
Keep these [aliases](TESTING.md#variant-checks) in the application.

Guard order belongs to the policy. The router calls the supplied
selector once per item and retains its decision until handoff or stop.
An error stops the run with the original request. Multiple arms can
target Green. For a canary, add a guard using a stable tenant cohort and the
application's rollout threshold. For a blue-green switch, let the final
arm read the active deployment. Configuration changes affect later
decisions. A full or closed output never causes another evaluation.

The [facade](../crates/main/cgp-concurrency/src/stream/route.rs) reuses
that policy on an open feed. The [file example](../crates/main/cgp-concurrency/examples/route_files.rs)
drives the owner alongside both readers. It pins the feed outside the
owner's scope and lends it with `files.as_mut()`. After the third file
fails selection, the next run reads the fourth file on that same feed.
The [recovery checks](TESTING.md#extend-the-file-workflow) exercise both
guard and arm errors and an explicit retry after validation fails.

```rust
use cgp_concurrency::stream::{self, StartRoute};
use cgp_handler_extra::borrowed::{Promote, PromoteAsync};

type Gateway = stream::Route<PromoteAsync<Promote<PickDeployment>>>;
type CheckedGateway = stream::Route<PromoteAsync<CheckDeployment>>;
type OrderedGateway = stream::Route<OrderedRollout>;
let (owner, mut outputs) = Gateway::start(&app, PhantomData::<Serve>, requests);
let blue = outputs.take(Deployment::Blue).unwrap();
let green = outputs.take(Deployment::Green).unwrap();
let mut owner = pin!(owner);
let (outcome, _) = zip(owner.as_mut().wait(), zip(serve(blue), serve(green))).await;
```

The destination enum needs only `HasFields` and `FromVariant`.
`CgpData` also supplies both. Require an initial `Either` in the
`HasFields` sum. Allow `Void` only as the end of the recursive walk.
Each tagged variant must have CGP payload `Nil`. This includes unit
variants and explicit `Nil` payloads. Build one pair of endpoints per
variant. For both dispatch and receiver lookup, compare
`core::mem::discriminant` with the variant constructed by `FromVariant`.
User-defined equality can group distinct variants. No `Eq` bound or
numeric representation of the discriminant is needed.

Taking a receiver empties just that slot. A repeat take returns `None`.
Expose a non-cloneable `RouteReceiver<T>` implementing `Stream<Item = T>`
with `close` to refuse further sends. Keep the underlying channel private.
All reads, including `next()` and downstream maps, pass through
`poll_next`. A successful read releases one queue slot. This gives
[observation](#load-measurement) one place to count deliveries.
An untaken slot still owns a live receiver. Its queue can fill and
pause the entire feed. Take and drain it to resume. Dropping `outputs`
drops only untaken receivers.

**Close preserves buffered items for the reader.** The router closes
its senders on exit. A receiver can also close its own queue and drain
it. **Dropping the reader disposes of unread items.** For both named
and indexed outputs, close first, then reuse the
[connection discard loop](../crates/main/cgp-concurrency/src/stream/connection.rs)
to remove and release each item separately. A [live sender can otherwise
retain them](TESTING.md#route-disposal). A refused send keeps its own
item. Other receivers keep their queues.

Keep the slot representation private. Read one positive capacity per
run through a `FieldGetter` keyed by the route type, defaulting to
`UseField<Symbol!("route_capacity")>`. Apply it independently to each queue.

#### Reuse the stream stages {#route-reuse .design}

`PickDeployment` is a `ComputerRef` on **one request**. A pipeline also
uses `Computer` for **one setup call** that prepares a stage.
Keep the existing boundaries for both named routes and partitions.

| Boundary | Reuse | Responsibility of the new stage |
| --- | --- | --- |
| Input | [Native `Stream`, `AttachStream` and the identity stage](../crates/main/cgp-handler-extra/src/stream.rs) | Attach the prepared predecessor once. Accept a borrowed stream, a Rust adapter or another receiver. |
| Setup | [`PipeHandlers` and queue preparation](#compose-a-queue-in-a-pipe) | Carry the same application and tag. Use `StartRoute` for an owner with multiple outputs. `StreamPipeline::stream` still produces one stream. |
| Processing | [`Map`, `Filter` and `FilterMap`](../crates/main/cgp-concurrency/src/stream.rs) | Use these stages before selection or on any receiver. Their executor, call limits and ready order stay independent. |
| Intake | [`Calls` and `CooperativeReads`](#shared-bounded-processing) | As in [`StageSender::forward`](#connection-admission-and-delivery), use `then(identity)` to finish one select-and-send call before another read. |
| Handoff | Existing bounded channels and first-cause handling | Retain accepted output for readers. Connection cleanup can discard its own buffered data. |

Resolve an enum variant or a checked partition ID to a private slot.
`Route` and `Partition` share one sequential driver, receiver type
and shutdown path. Keep the original destination for a refused send.
A concurrent map could read C while B waits. Use it before the route
or on an output when ready-order processing is appropriate.

#### Start and finish a routed pipeline {#route-composition .design}

`Route` and `Partition` implement `Computer<&App, Code, Previous>` and
return `PreparedRoute` and `PreparedPartition` respectively. The
[`StartRoute` implementation](../crates/main/cgp-concurrency/src/stream/route.rs)
also accepts a `PipeHandlers` chain that produces either plan and whose
predecessor can attach the supplied stream. Each plan opens its queues
and supplies selection and lookup operations to the driver. Standalone
and piped calls to `start` prepare once under the original tag and return an owner and
receivers. They defer attachment until the first input poll using the same
`lazy(...).flatten_stream()` pattern as
[`StreamPipeline::stream`](../crates/main/cgp-handler-extra/src/stream.rs).

The [publisher](../crates/main/cgp-concurrency/examples/publish_revisions.rs)
lends the publishing receiver to a second `StartRoute` call. Poll both
owners and the final readers together. The named route can accept a
revision into the publishing queue while the partitioner waits for a slot.
On refusal, collect the returned revision from the partition owner and
restart on the same pinned receiver. The named owner retains its own
outcome. [Publishing checks](TESTING.md#routed-pipes)

The [closure check](TESTING.md#named-closure) runs **outside** that lazy
stream. If all readers have closed before the first poll, the owner
returns `OutputsClosed` without attaching the predecessor or starting
upstream work. [Cancelling or dropping the owner](TESTING.md#cancel-route-checks)
before polling also skips attachment.
A tagged selector after `Map`, `Filter`, `FilterMap` or `Queue` sees
the entire yielded item, including `Result<T, E>`. It can route an
`Err` as data. If selection fails on that error, `SelectionFailed`
returns the `Err` and the selector error separately. The raw input
may already be gone. Here `ClassifyResult` borrows the result from
`Normalize`.

```rust
type Parse = stream::Queue<Map<Decode>, Map<Normalize>>;
type Ingest = PipeHandlers<Product![Parse, stream::Route<ClassifyResult>]>;
let (owner, outputs) = Ingest::start(&app, tag, records);
```

For a file report, save the source index before the concurrent read.
Have the application handler return `Ok((index, read_result))` on
both success and read error. A spawned task can fail before returning
that pair. The [map executor](../crates/main/cgp-concurrency/src/executor/mod.rs)
raises this failure as an outer `Err` with no guaranteed index.
[Check both layers](TESTING.md#routed-pipes).

Drive the coordinator and borrowed selector on the caller by polling
the owner's wait alongside the readers. The application's
`AsyncExecutorComponent` places independent upstream work. Keep
`SendHandler` and transfer bounds at worker submission. Respect the
[owned queue's source requirements](#stream-queue). Share one driver
across typed and convenience calls. Reuse cooperative intake and the
[sequential send](#connection-admission-and-delivery) under the facade.
Connection cleanup discards buffered data. Router cleanup must leave
accepted items with their readers.

Count at most one item between a router read and acceptance, including
time spent deciding. Order and unread input refer to the immediate
input stream. Earlier maps can reorder and prefetch within their own
limits. For exact resumption, keep that stream alive, lend it pinned to
the route and release the stopped run before restarting. If an embedded
map already read C, dropping the pipe can discard C. Restarting on the
raw source cannot replay it. Retrying a returned item is explicit.

**Long runs of skipped items.** Closure is checked between polls of
the immediate input. A native filter can scan an entire ready prefix
in one poll. Use [`FilterMap`](#compose-a-queue-in-a-pipe) or put
`CooperativeReads.attach(raw)` before a custom skipping adapter.
A budget after the filter cannot interrupt that scan.
[Closure during a scan](TESTING.md#intake-boundary)

**Stopping a reader early.** Lend a pinned receiver to
[`Find::find_stream`](../crates/main/cgp-handler-extra/src/search.rs).
A match or predicate error ends the search. The router can still
fill that output and block the feed. Keep driving the owner alongside
the readers. Resume reading or close the receiver and drain it.
Moving the receiver into the search gives up any unread tail on
drop. [Reader checks](TESTING.md#route-search)

#### Settle a routing run {#route-outcome .design}

The [named route](TESTING.md#named-closure) reports exhaustion, final
output closure, selection failure, send refusal and
[explicit cancellation](TESTING.md#cancel-route-checks).

```rust
pub enum RouteOutcome<Item, Destination, Error> {
    Exhausted,
    OutputsClosed,
    SelectionFailed { item: Item, error: Error },
    DestinationClosed { item: Item, destination: Destination },
    Cancelled,
}
```

`wait` returns `Some(outcome)` once, then `None`. For named routing
the error is the application's error. A refused send carries the
original decision, even if the policy has since changed. For partitions
use `PartitionId<Group>` as destination and distinguish extraction errors
from an invalid index with its attempted value and configured count.

The driver awaits each sender's `closed()` in sequence.
Closure is permanent, so a later check immediately sees a receiver
that closed out of order. This needs one active closure listener
and no receiver counter. The driver applies `take_until` to the input
**before** the sequential calls. Its `take_result()` distinguishes
`OutputsClosed` from input exhaustion. Closure is checked before each
immediate input poll.
If the last output closes inside a poll, honor its return. A yielded
item still needs one decision to recover its selection error or the
refused destination. A [pool refusal](#worker-selection) can return
the job without choosing a worker. EOF means `Exhausted`. After `Pending`, the
closure wake ends intake before repolling the source. Retained readers
can drain. [Input poll checks](TESTING.md#intake-boundary)
[Closure checks](TESTING.md#route-closure-probe)

Closing every receiver during selection does not interrupt the
selector. It can still fail or select a closed destination. If it
never resumes, cancelling or dropping the owner releases the item.
[Suspended selection](TESTING.md#suspended-selection)

Pin the owner. Its `wait` exclusively borrows it. Drop a pending wait
to release that borrow, then resume waiting or call `request_cancel`.
The owner records cancellation immediately unless another
cause already won. A receiver closing between polls is only a signal
until the driver observes the failed send. Cancellation in that interval
wins. A recorded failure survives a later cancellation. No separate
cancellation handle is required. When cancellation wins, release the
pending local future and item and close all senders before
`request_cancel` returns. Readers can drain without another owner poll.

The [owner](../crates/main/cgp-concurrency/src/stream/route.rs) stores
the driver in a pinned `MaybeDone`. Cancellation replaces a running
future with `Done(Cancelled)` in place. This drops the driver and its
senders synchronously. A completed driver already holds its outcome.
`wait` takes that outcome once, leaving `Gone`. Neither state accepts
another cancellation. The public wait records and collects in the same
poll. An [internal check](TESTING.md#cancel-route-checks) separates those
steps to verify that an uncollected refusal survives cancellation.
Spawned upstream cleanup follows its own [cancellation rules](#cancellation-and-owner-drop).

A selector panic unwinds on the caller. Dropping the owner on unwind
releases the held item and senders. A caller catching a panic around
just the wait must drop the owner. There is no recovered item or typed
outcome for an unwinding call.

An attached [queue in a pipe](#compose-a-queue-in-a-pipe) exposes only
items. Input exhaustion alone cannot prove upstream success. When that
matters, start the queue separately, lend its pinned stream to the router,
cancel upstream on early exit and check the queue's own wait as well.

#### Keep a key on a fixed partition {#typed-partitions .design}

[`Partition`](../crates/main/cgp-concurrency/src/stream/partition.rs)
uses the same [bounded handoff](#route-reuse), refusal
and [receiver disposal](#typed-route) as named routes. In v0.16,
[affinity](#worker-selection) reuses the assignment and index checks
before entering [pool admission](#pool-admission).

```rust
type Assignment = ByKey<ArticleId, StableHash>;
type Revisions = stream::Partition<Articles, Assignment>;
let (owner, mut partitions) = Revisions::start(&app, tag, revisions);
for id in partitions.ids() {
    let reader = partitions.take(id).unwrap();
    readers.push((id, reader));
}
```

`PartitionOutputs::ids()` returns the fixed range of `PartitionId<Articles>`
by value so the caller can take readers during iteration. As for
[named outputs](#typed-route), `take` yields a `RouteReceiver<Item>`
once. A taken or out-of-range slot returns `None`. Drive readers and
the owner together.

`ByKey<Extract, MapKey>` is a CGP
`Handler<App, Code, (&'a Item, Layout), Output = usize>`.
Copy one `Layout` containing a positive count and a `u64` seed at setup.
The stage-keyed getters default to `UseField<Symbol!("layout")>`
and `UseField<Symbol!("route_capacity")>`.
Reading count and seed separately can mix two configurations. A partitioner
and a mapped pool that must agree can both read the same immutable
layout. Each start takes its own snapshot. Queue capacity stays
independent. Pass the snapshot by value and forward the original tag
to both calls. [Setup checks](TESTING.md#layout-setup)

1. Extract with `Handler<App, Code, &'a Item>`. In the example
   `ArticleId` returns `&'a str`. Adapt a synchronous `Computer` over
   `&'a Item` with upstream `PromoteAsync<Promote<C>>`. For an owned
   key from `HandlerRef`, use upstream `PromoteRef<H>`.
2. Before moving the item, call
   `Computer<Layout, Code, Key, Output = usize>` on that key.
   Use [the same byte mapping](TESTING.md#shared-assignment) for
   partitions and affinity.
   A custom mapping must give equal keys the same index for a fixed
   layout. Resolve once per item, including across admission retries.
3. Check the index against `0..count` before constructing
   `PartitionId<Articles>` or `WorkerId<Rendering>`. On failure return
   the original item. For partitions, `RouteOutcome::SelectionFailed`
   carries `PartitionError::Extraction(error)` or
   `PartitionError::InvalidIndex { index, count }`.

**Built-in mapping.** `StableHash` is a `Computer` over
`Key: AsRef<[u8]>`. Run 64-bit FNV-1a over the eight little-endian
bytes of the `u64` seed followed by the key bytes. Reduce modulo
the positive count before converting to `usize`. Text uses its
UTF-8 bytes unchanged. For another encoding or mapping, supply a
different `Computer` to `ByKey`. Routing and affinity share that
provider without a new hashing interface.

Group tags prevent cross-group use. IDs denote positions. Use
`PartitionId` with partitions and a distinct `WorkerId` with pools.
For both types, use the [stream stage marker](../crates/main/cgp-concurrency/src/stream.rs)
pattern `PhantomData<fn() -> Group>`. Copy and compare the index
without requiring traits on the group. [ID checks](TESTING.md#group-id-checks)

Recheck the range on lookup because a second run of the same type
can be smaller. A full partition pauses this feed. Order includes colliding
keys. Stability across restarts or resizing is outside this contract.
[Assignment checks](TESTING.md#shared-assignment)

**Keep the borrow narrow.** At dispatch, construct the extractor
future before entering `ByKey`'s `async move` block. Carry that future
and the layout. Reconstruct `PhantomData::<Code>` for the mapper.
Apply the same forwarding pattern in `Affinity`. A custom extractor
can borrow just a string field before suspension. This keeps the same
assignment usable on a [worker](TESTING.md#assignment-transfer) even
when another field prevents sharing the whole item.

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

### Observing stream progress {.design}

Proposed for v0.15. A caller can [inspect capacity](TRACEABILITY.md#destination-capacity),
[compare load](TRACEABILITY.md#destination-load) and
[explain stalled intake](TRACEABILITY.md#stream-observation) before
choosing any scheduling policy. Live readings estimate current load.
The admitting stage decides who owns an item. After cleanup,
[terminal counts](#terminal-accounting) must reconcile exactly.

#### Observe existing stages {#observation-wiring .design}

Keep stage configuration in the application and live state in the run.
Start with a [direct queue](ROADMAP.md#read-capacity). The proposed
caller can keep the connection pinned for a pending read and inspect
the view independently. `Decode` and `PublishRevision` retain their
existing application, tag and limits.

```rust
type Publish = stream::Queue<stream::Map<Decode>, stream::Map<PublishRevision>>;
type Watched = stream::Observed<Publish, IgnoreEvents>;

let (connection, view) = Watched::start(&app, tag, revisions);
let queue = view.capacity();
```

The [recorder](ROADMAP.md#record-queue) adds access to nested views.
Two later callers exercise the same interface. A publisher can read
a named output after handing its receiver to a reader. A consumer
can add [workload](#load-measurement) without changing the queue's
item or owner type contract. The following calls are proposed.

```rust
type Record = UseField<Symbol!("metrics")>;
type Routed = stream::Observed<stream::Route<ChooseDesk>, Record>;
type Monitored = stream::Observed<Publish, Record>;
type Reports = stream::Observed<stream::Map<ParseSample>, Record>;

let ((owner, mut outputs), route) = Routed::start(&app, tag, articles);
let reader = outputs.take(Desk::Review);
let review = route.output(Desk::Review);

let (connection, view) = Monitored::start(&app, tag, revisions);
let queue = view.capacity();
let jobs = view.workload();
let totals: Option<QueueCounts> = view.final_counts();
let output = view.delivery();

let (samples, stage) = Reports::start(&app, tag, reads);
let progress = stage.progress();
```

Here `PublishRevision` accepts the full result of `Decode`. The proposed
`Observed::start` pairs the usual result with a read-only view. For a
map that result is a stream, for a queue a connection, and for a route
the owner and outputs. A view belongs to one run. Index route views
by the existing destination enum or partition ID. Only a queue with
a measured consumer exposes `workload()`.

On a connection, `final_counts()` covers the input queue. The proposed
`delivery()` reads the [output slot](#explain-occupied-map-slots)
without driving the run. It reports `unread` (zero or one), `delivered`,
`discarded` and `finished`. Live readings can span a transition.
Once finished, the totals are exact and stable. A nested connection's
reader is the next stage. Only the outer reader counts caller reads.

For a map, filter or filter-map, `progress()` estimates jobs waiting
to start, running jobs and ready results held for delivery. It also
reports admissions, handler completions, deliveries, skips and discards.
Individual fields can span a transition. Use `final_counts()` for
stable processing totals, including completions.

Return the directly started boundary's view. At preparation, send one
typed setup event to the configured recorder for each explicitly
observed stage. Give it a handle to the same run state, even in a
lazy pipe. Attachment, repeated polls and resumed waits never repeat
that event. The read path works independently of event recording.
Use separate recorder fields to distinguish repeated stages if needed.
Each start creates fresh state, even with the same tag. This keeps
views out of the item type and avoids a registry or a tree of handles.

Delegate `Computer<&App, Code, Previous>` to the original stage. Wrapping
a whole queue preserves its capacity key. Wrapping a child changes the
[enclosing queue type](../crates/main/cgp-concurrency/src/stream/queue.rs).
For a capacity keyed by `UseContext`, select the original key explicitly
at each changed level. Named field selectors already have stable keys.

```rust
type Original = stream::Queue<DecodeStage, PublishStage, UseContext>;
type Measured = stream::Queue<
    stream::Observed<DecodeStage, Record>, PublishStage, UseField<Original>,
>;
```

Both use the same `HasField<Original>` on the application. Keep the
original tag, limit getters and `HasAsyncExecutor` binding. Carry state
through prepared stages and both attachment paths. Preserve the normal
output to `PipeHandlers` and the queue owner's shutdown result. Reuse
each spawned stage's application binding for events. While the executor
runs, the spawned owner and views can outlive setup. Retaining a view
keeps no recorder, task or endpoint alive. [Ownership checks](TESTING.md#observer-bindings)

[`StreamPipeline::stream`](../crates/main/cgp-handler-extra/src/stream.rs)
prepares immediately and attaches on first poll. Let the prepared
stage own the open observation until attachment transfers it to the
live stage. Dropping an unattached plan seals [zero totals](#terminal-accounting)
without starting work. A directly started queue can already be running
before its first read. [Unpolled checks](TESTING.md#final-counts)

The [composition experiment](TESTING.md#observation-experiments) showed
why the first queue needs both `AttachStream` and the [private owned
attachment path](../crates/main/cgp-concurrency/src/stream/queue.rs).
A generic wrapper alone failed the spawned queue bounds. Check both
paths before extending the view to jobs.

For optional events, use `Computer<App, Code, Event, Output = ()>`.
CGP's `UseField` delegates to the field's `CanCompute<Code, Event>`.
The recorder consumes a small owned event synchronously. Keep the
item and original error with their existing owners. Wire the recorder’s
`ComputerComponent` with `delegate_components!` and check the event
and tag with `check_components!`.
A simple context can derive `HasField`. Use `IgnoreEvents` when no
events are needed. An ordinary stage requires no recorder.

**Reuse and gaps identified in the existing implementation**

| Existing boundary | Where to observe it |
| --- | --- |
| [`StreamPipeline` and `AttachStream`](../crates/main/cgp-handler-extra/src/stream.rs) | Keep native streams, `PipeHandlers`, demand and cooperative polling. An outer stream adapter alone sees only yielded items. |
| [`Map`, `Filter` and `FilterMap`](../crates/main/cgp-concurrency/src/stream.rs) | Count admission at dispatch. A take can still be abandoned [before dispatch](#load-measurement). Record a skip where `PreparedSelection` removes `Ok(None)`. |
| [`StartBranch`](../crates/main/cgp-concurrency/src/executor/mod.rs) | Count first poll and exit inside the actual job. A spawned job can exit before the map yields its result. |
| [`Queue`](../crates/main/cgp-concurrency/src/stream/queue.rs) and [connections](../crates/main/cgp-concurrency/src/stream/connection.rs) | Follow the existing send, `StageInput` take and discard paths, including owned attachment. A [receipt](../crates/main/cgp-concurrency/src/stream/connection/owned/delivery.rs) acknowledges one delivery. |
| [v0.13 route](#route-reuse) | Count acceptance, reads and [receiver disposal](#typed-route) separately. Closing a queue alone counts no discard. |

These boundaries need internal observation points. Preserve the existing
drivers, channel ownership and task handles. Keep inline borrows and
local `Rc` values. Require transfer only for state crossing a worker
boundary. Disabled observation preserves allocation-free paths.

#### Read queue capacity {#capacity-observation .design}

Use the existing bounded channel for connections, routed outputs and
worker queues. Read `capacity()`, `len()` and `is_closed()`. Derive
free slots from the same depth reading. A closed queue can have free
slots and buffered items. Keep labels bounded by the destinations.

Track a send from its first pending poll until it completes or is
dropped. It reserves no space. A slot can reopen before the sender
runs again. The existing `StageSender` allows one pending send.
Track the native send future across polls. Leave a suspended selector
outside the count. Reuse this rule in the route's separate send path.
Even a keyed pool submission must recheck [worker eligibility](#worker-selection).

Live fields can reflect different instants. Once the updates settle,
the next read must reflect the current state without driving the stream.
Avoid duplicate depth counters, shared observation locks and retries
to align fields. The [channel experiments](TESTING.md#concurrent-accounting)
show how read frequency affects cost. The channel's own `len()` can
retry internally under contention.

A view must survive close and drain without keeping an endpoint alive.
A channel `WeakReceiver` cannot upgrade after close. One option is a
weak reference to the receiver held by the existing `QueueGuard`.
The owner still closes and discards explicitly. Verify that a read
racing with owner drop preserves cleanup. Retain the final counts and
closed, empty state independently once cleanup finishes. A routed
receiver owns its own discard path. Preserve that path even when
the caller never takes the receiver from its collection.

##### Keep destination identity through drain {#observed-output-identity .design}

Use the [routing plan](../crates/main/cgp-concurrency/src/stream/route.rs)
to assign view state when each channel is created. Named output
lookup uses the same discriminant as selection. `RouteOutputs::take`
uses `swap_remove`, so its current positions cannot identify a retained
view. Keep lookup independent of the shrinking reader collection.
For a [partition](../crates/main/cgp-concurrency/src/stream/partition.rs),
check the original index against this run's layout, including for
an ID from a different run of the same group. Keep one entry per
configured output. Never store an article key to identify a counter.

The route owns selection and sends. The receiver owns takes and
disposal. Preserve the existing failure and cancellation outcomes.
An output can settle before another closes, or after the owner has
returned. Apply [terminal accounting](#terminal-accounting) separately
to each output. [Lookup checks](TESTING.md#observed-output-identity)

#### Measure load without requiring an exporter {#load-measurement .design}

Expose `workload()` when the queue feeds a single `Map`, `Filter`
or `FilterMap` directly. Each dispatches one job per admitted item,
even when it skips the result. Check the prepared consumer type
privately. A `PreparedMap` over `()` qualifies. `PreparedSelection`
and observation wrappers preserve that capability. Raw receivers
and multi-stage consumers keep their queue counts. Observe individual
stages for their own progress. [Type checks](TESTING.md#load-checks)

Use the same definitions for pool jobs.

| Quantity | What it covers |
| --- | --- |
| Queued | Current channel depth |
| Taken and unfinished | From dequeue through exit or cancellation before start |
| Running | From first poll through exit, a subset of taken work |
| Estimated outstanding | Queued plus taken and unfinished |

A worker takes one job at a time, so one busy flag suffices for its
taken work. A concurrent map can hold several jobs. Follow each take
through dispatch or abandonment. A directly attached [`Map::owned`](../crates/main/cgp-concurrency/src/stream.rs)
can pause in `BeforeAdmission`. A [typed queue](../crates/main/cgp-concurrency/src/stream/queue.rs)
can dispatch in the same poll. Spawned queues check `IntakeStop`
around the read. Keep these paths and count map admission only at
dispatch. A take abandoned earlier adds zero map admissions.

Pending sends and unread results contribute zero estimated work.
With a one-slot map, a finished result can still hold up the next
take until [reader delivery](#connection-admission-and-delivery).
Measure the queued job before reading, then the next take after reading.

A read across the transfer of one job can see zero or two. With the
job held after dequeue and before first poll, the next settled read
shows one outstanding and zero running. Use these estimates to compare
similar workloads. Admission and shutdown follow ownership transitions.

#### Reconcile each stage after cleanup {#terminal-accounting .design}

The proposed `view.final_counts()` returns an owned count record for
one observed boundary. It reads without waiting, polling or exporting.
Return `None` until **both** conditions in the row hold. From then on,
every read returns the same `Some(counts)`.

| View and result | Intake and cleanup | Exact totals |
| --- | --- | --- |
| Queue or individual routed output, `Option<QueueCounts>` | Closed, with all possible acceptances recorded | Accepted = taken + discarded while queued |
| Map, filter or filter-map, `Option<StageCounts>` | Intake ended and stage-owned work finished cleanup | Admitted = delivered + intentionally skipped + discarded |

Use the existing [send, take and discard paths](../crates/main/cgp-concurrency/src/stream/connection.rs).
Borrow the queue's observation state for one native send poll.
Release the guard after recording success, on failure or on `Pending`.
After closure a parked send can only fail or be withdrawn. Neither
changes the totals. Count a take at transfer and
a queued discard after disposal. The next stage, a retained sender
and sibling outputs can all stay live.

Processing intake ends at source EOF, permanent stop or stage drop.
Interrupting a read leaves intake open. Track [task ownership](../crates/main/cgp-concurrency/src/executor/task.rs)
from dispatch through cleanup, including cancellation before first
poll and disposal of an [unclaimed result](../crates/rtes/cgp-concurrency-runtime/src/completion.rs).
Use the same per-run state the job carries for workload observation.
Delivery ends stage ownership even if a reader keeps the value.

Keep the [open bit and active guard count](TESTING.md#final-count-probe)
in one atomic word alongside the counters. Seal it against new guards
once admission closes. After the last guard releases, compare the
independently recorded totals. Deriving discards by subtraction would
hide unfinished handoffs. This needs no separate `Arc` for the guard,
item ledger or extra join.

The input queue can finish while the connection still holds a result.
Set `delivery().finished` independently, once the consumer can yield
no more and every yielded item has been read or disposed of. At that
point `unread` is zero and consumer yields equal deliveries plus
discards. Read the finish flag before the counters so a live sample
cannot be labeled final. A filter may take many inputs for one yield.
Keep these totals separate even for a one-to-one map.

Group frequent queue writes by owner. The sender updates the accepted
count and guard word. The receiver records takes and discards. [Contention tests](TESTING.md#final-count-cost)
favor separating these writes on busy queues. Check the memory cost
per output before adding padding. Keep layout private and use the same
read on every executor. Pool jobs retain their [waiter and close outcomes](#worker-pool-ownership).

#### Distinguish handler returns from task failures {#outcome-origin .design}

In v0.15, count one completion when the handler returns `Poll::Ready`
with a value or item error, before destroying its future. A panic or
abort before return counts as zero. [Task cleanup](../crates/rtes/cgp-concurrency-runtime/src/outcome.rs)
can replace either return with a panic. The final task outcome alone
cannot tell whether the handler returned.

Keep that completion even when cleanup fails. Count one disposition
for the admission, a delivery if the stage yields the raised error
or a discard if shutdown releases it unread. Releasing the superseded
value adds no disposition. Keep exit and cleanup separate from return.

Inside [`branch_result`](../crates/main/cgp-concurrency/src/executor/mod.rs),
inspect the spawned `TaskOutcome<Result<Output, App::Error>>` before
`CanRaiseError` converts a task failure. Classify by reference and keep
the existing map result. Identical caller errors can then yield different
[completion counts](TESTING.md#completion-origin). Inline handlers
return directly and panics unwind to the caller.

Carry the same distinction through [pool job cleanup](#job-boundary)
in v0.16. [Diagnostics](#stream-diagnostics) add run, stage and item
identity in v0.17. Neither counting nor admission depends on tracing.

#### Explain occupied map slots {.design}

Each [map slot](#admission-errors-and-drop) stays occupied from admission
through delivery, skip or discard. A ready result can block intake after
its job exits. A spawned panic before return can yield a task error
without a [handler completion](#outcome-origin).

Count a map delivery when the map yields to its immediate consumer.
Count a [connection delivery](#connection-admission-and-delivery)
only on `Ready(Some(item))` to that connection's reader.

- [Inline](../crates/main/cgp-concurrency/src/stream/connection.rs),
  `wait()` can retain a result. Both that wait and a resumed read
  can pass through `Report::deliver` for the same item. Count at
  `InlineConnection::poll_next`.
- [Spawned](../crates/main/cgp-concurrency/src/stream/connection/owned/delivery.rs),
  count the successful `Delivery::poll_take` shared by intermediate
  and outer readers. The receipt only allows the next consumer poll.

On rejection, cancellation or drop, count one discard where the
connection disposes of the yielded item. The map's delivery stands.
Reuse the existing unread slot and disposal paths. [Handoff checks](TESTING.md#delivery-boundaries)

### Worker pool ownership {.design}

The v0.16 pool adds shared admission and job ownership to
[v0.15 observations](#observing-stream-progress). Reuse the
[application executor](#choosing-execution-policy), `Handler` jobs,
task handles and [cancellation rules](#cancellation-and-outcomes).
Local and worker bindings use `CanSpawnLocalTask` and `CanSpawnTask`
through the existing runtime providers. Check `SendHandler` only on
the worker path. As for an owned map, [bind the application](../crates/main/cgp-concurrency/src/executor/context.rs)
once with `BindBranches`. Share that clone through `Rc` locally or
`Arc` across workers. Only the jobs and state crossing the task
boundary need the corresponding ownership and transfer bounds.

Use `FieldGetter` providers keyed by the pool type for queue capacity
and worker settings. An unmapped pool reads a positive worker count
and needs no seed. A mapped pool uses its frozen [layout](#typed-partitions)
count for both worker creation and assignment. Validate the group and
exercise rollback, peer drain and failure reporting with two workers
before adding [rotation](ROADMAP.md#rotate-workers). These lifecycle
rules are independent of selection.

Each worker waits for its current job to exit before taking another.
Wrap the [private inbox reads](#pool-admission) in
[`CooperativeReads`](../crates/main/cgp-handler-extra/src/stream.rs)
once, as [`Fold`](../crates/main/cgp-handler-extra/src/accumulate.rs) does.
When the budget runs out, yield before the next dequeue. Check stop
again before starting a taken job. Settle each result locally so an
application error leaves the loop running. [Ready backlog checks](TESTING.md#worker-yield)

With positive queue capacity `N`,
at most `N + 1` accepted jobs per worker can be unfinished. Taking a
job frees queue space immediately. A per-map limit cannot enforce this
[shared bound](TRACEABILITY.md#worker-pool) across submitters.
Direct and feed submissions use the [same estimates](#load-measurement)
and [admission path](#worker-selection). Check the bound against
accepted jobs and actual exits. A low estimate grants no extra space.

The proposed pool owner holds worker handles, queue senders, health and turns.
Its cloneable submitter can outlive it but cannot keep admission open.
Two pools of one type have separate state. Start on first poll.
Validate settings before spawning. Use the [intake token](#close-worker-pool)
for [fallible spawn](../crates/rtes/cgp-concurrency-runtime/src/spawn.rs)
and the separate owner stop signal for running workers. After every
spawn succeeds, the final check of the intake token opens admission.
Only then expose the submitter. Loss recorded after that check
follows the [running pool rules](#close-worker-pool).

**Proposed `PoolStartError<Group>`.** Return `InvalidSettings` before any
spawn, `SpawnRefused(WorkerId<Group>, SpawnError)` for a refused
attempt or `WorkerFailed(WorkerId<Group>, TaskFailure)` for an
admitted worker lost before opening. [`TaskControl::prepare`](../crates/rtes/cgp-concurrency-runtime/src/control.rs)
drops a refused future too. Only a returned handle establishes
admission. If an earlier exit cancelled the next spawn, report
the original worker failure. For multiple failures use pool order.

Close inboxes, abort and drain admitted handles before returning
an error. Keep the original cause through rollback. Dropping startup
during rollback requests cleanup through the same owner guards.
[Startup checks](TESTING.md#pool-startup)

| When submission ends | Who owns the job |
| --- | --- |
| The caller withdraws before acceptance | Release the pending job once. It never starts. |
| The pool refuses the job | Return the original job with the refusal. It never starts. |
| The queue accepts the job | The pool owns it, even if the caller has yet to observe acceptance. Graceful closure drains queued and running jobs with one outcome each. |

The future from `submitter.submit::<Policy>(job)` owns the job.
Before its first poll, dropping it releases the job without calling
the policy or claiming capacity. Awaiting it returns one
waiter on acceptance or `Refusal { job, cause }`. Reuse this refusal
in a feed. A caller can move the waiter to another caller within
the binding's transfer bounds. Awaiting it yields the existing
[`TaskOutcome<Result<Output, App::Error>>`](#cancellation-and-outcomes).
The feed pairs that same outcome with its `u64` position.
`into_result()` gives `Ok(Ok(reply))`, `Ok(Err(application_error))`
or `Err(task_failure)`. Preserve both layers even when the application
error type is `TaskFailure`. [Outcome checks](TESTING.md#job-outcomes)

Each worker starts jobs in acceptance order after the previous job
exits. [Affinity](#worker-selection) uses this order for a key.

**Submitting from a handler.** A map task can await a pool job.
A pool job awaiting work that needs its own occupied worker can
block forever, even with a free queue slot. Closing admission cannot
release an accepted child. Compose dependent steps directly with
`PipeHandlers` inside the current job. For independently scheduled
work use a pool that can progress without the parent. Keep dependencies
acyclic and drain callers before closing pools they still need.
An earlier downstream close can refuse a child submission. Handle
that refusal in the parent. [Progress checks](TESTING.md#pool-dependencies)

#### Isolate one job inside a worker {#job-boundary .design}

Drive the existing [handler task](../crates/main/cgp-concurrency/src/executor/task.rs)
directly inside the worker. Use the same local or worker binding for
every job. Preserve [both outcome layers](#outcome-origin) through
cleanup and return them to the waiter without the map's error conversion.
On clean exit an application error stays an application error.
With runtime `std` and unwinding,
`into_result()` maps a panic to that job's `TaskFailure::Panicked`,
including a cleanup panic after a return. Publish only the settled
outcome. Both errors leave the worker available for the next job.

`TaskResult::finish` resumes a captured panic. Track **each** handler
task from construction through destruction. Keep the completion handle
in the job guard. Destroy the tracked future before collecting its
outcome, including on abort. Absent a result or cleanup panic,
`finish(None)` reports runtime failure. Apply the [pool stop reason](#close-worker-pool)
only to unresolved jobs.

**Portable boundary for v0.16.** [`TaskCompletion` and its output](../crates/rtes/cgp-concurrency-runtime/src/lib.rs)
currently require runtime `std`. Make the same `track` and `finish`
interface available in both configurations. Keep panic capture and
cleanup storage inside the [runtime](../crates/rtes/cgp-concurrency-runtime/src/completion.rs).
Without `std`, pass outcomes through with no panic recovery. The facade
uses one path with the existing local and worker handler tasks.
No per-job spawn, new executor component or provider feature check
is needed. [Provider checks](TESTING.md#job-isolation)

**Abandoning a reply.** Dropping the waiter alone leaves an accepted
job queued or running. The pool still settles it once. Reuse the
[connection discard path](../crates/main/cgp-concurrency/src/stream/connection.rs)
for the single reply slot. If publication fails, the worker discards
the returned outcome. On abandonment, the waiter closes its receiver
and discards any buffered outcome. Use `TaskOutcome::discard` on
whichever side owns it, outside admission locks. With runtime `std`
and unwinding this contains destructor panics after `TaskCompletion::finish`.
Once delivered, the caller owns the value. [Abandonment checks](TESTING.md#unclaimed-reply)

#### Coordinate pool admission {#pool-admission .design}

Introduce coordination only for v0.16 pool inboxes. [Live samples](#load-measurement)
guide selection. Ordinary queues and fixed route outputs keep native
bounded sends, including when observed. A direct submission and a
feed submission compete through the same pool operation.

Use **policy-first admission**. Each pool owns one private
`async_lock::Mutex`
per worker and one per rotating policy. The CGP selector ranks
borrowed samples outside them.

1. For round robin or least loaded, acquire the policy lock, then
   `try_lock` the selected worker. If busy, release the policy lock,
   wait for that worker lock, release it and resample with the same
   job. Keyed submissions and health updates take only the worker lock.
2. Under the worker lock recheck open admission, stop, withdrawal,
   health and any sampled turn. Compare the turn generation as well
   as the worker index. Retry a stale choice even if the cursor has
   returned to the same worker. Only a successful `try_send`
   transfers ownership and advances the applicable turn. Publish that
   turn before releasing either lock.
3. Release all guards before waiting, notifying, retrying or disposing
   of a job. Workers take and execute jobs without admission locks.

Worker locks alone let two callers spend one turn on different workers.
Policy-first admission also keeps health updates local to the worker.
Retain the pool mutex as a [measurement baseline](TESTING.md#pool-admission-cost).

**Yield during repeated lost claims.** Intake and delivery budgets
cannot interrupt one submission. Attach [`CooperativeReads`](../crates/main/cgp-handler-extra/src/stream.rs)
to `futures_util::stream::repeat(())` once per submission. Advance
it before each attempt, outside all locks. After a yield, recheck
stop and closure before resampling. Retain the job, feed position
and any fixed assignment. A retry spends no turn. With no candidate,
register, recheck and sleep until a change. This bounds work per poll
without promising turn order among callers. [Retry checks](TESTING.md#retry-progress)

**Interrupt every admission wait.** Use `futures_util::future::select`
to race a lock, suspended key extraction or eligibility wait against
the owner's `CancellationToken::cancelled()` and inbox `Sender::closed()`.
Include health writers waiting for a worker lock. On stop or closure,
release the pending lock future and refuse an unaccepted job. Caller
withdrawal drops the whole submission. Recheck under the guard even
when the lock wins. The final check and `try_send` have no intervening
await. The graceful closer still visits each worker lock to settle
earlier claims. [Interruption checks](TESTING.md#interrupt-admission)

**Drop the interrupted future before awaiting cleanup.**
Pin both futures inside a block and return only the outcome of
the race. This ends a key extractor's borrow before returning the
job. It also removes a cancelled lock waiter before draining results.
Otherwise the cancelled waiter can receive the only wake a peer
needs. [Wake checks](TESTING.md#losing-wait)

**Worker notification.** Prepare the waiter and its single result
sender before enqueue. On refusal or withdrawal, disarm the sender
without recording an accepted job. On success it travels with the job.
An active worker can take and even finish a job as soon as the
channel accepts it. A competing claim on that policy still has to wait
for the turn update. A parked worker's waker could run inside `try_send`.
For pool inboxes use private `try_send` and `try_recv` operations
and notify the worker after unlocking.

Reuse the [runtime's register-and-recheck pattern](../crates/rtes/cgp-concurrency-runtime/src/cancellation.rs)
with `event_listener::Event`. Add the direct facade dependency with
the [first pool](ROADMAP.md#pool-capacity). A worker listens for data
and rechecks its inbox before sleeping. Submitters use events for
repeated capacity and health changes. On a
take or eligibility change, wake all affected submitters. A single
arbitrary waiter can be pinned to the wrong worker. [Race checks](TESTING.md#pool-admission-races)

#### Close a worker pool {#close-worker-pool .design}

The proposed `owner.close().await` consumes the sole owner. Calling
`close(self)` moves it into the future. The first poll starts graceful
shutdown. Admission moves once through `Open → Closing → Closed`.

Use one [`CancellationToken`](../crates/rtes/cgp-concurrency-runtime/src/cancellation.rs)
for owner stop. Its `child_token()` marks the end of new intake.
Create the child once per pool. Graceful close and worker loss signal
only the child. Owner drop signals the parent, which also closes intake.
Keep the inboxes' own closure for settling pending submissions.
[Signal checks](TESTING.md#closing-intake)

1. Publish `Closing` by signalling the child. Check that signal before
   new claims and health updates. A claim already past its final open
   check can finish its send and turn
   update. Other submissions wait for closure or withdraw.
2. Acquire and release each worker lock once in pool order. Every send
   and turn update finishes under that worker's lock. Once visited,
   the worker cannot accept a later claim. No policy lock or simultaneous
   access to all workers is needed.
3. Publish `Closed`, close all inboxes and wake workers and submitters.
   Return each pending, unwithdrawn job with its refusal. Drain queued
   and running jobs and await every worker exit. Publishing an outcome
   requires no reader acknowledgement. Retained waiters remain usable.

Return `Result<(), (WorkerId<Group>, TaskFailure)>`. Drain every handle
with `drain().await.into_result()` even after a failure. Report the ID
and failure of the first failed handle in pool order, including an idle worker.
An isolated job error or panic travels only through its waiter.
If a result owns a resource another job needs, drive its consumer
alongside close. See [proxy shutdown](#proxy-composition).

**Owner drop.** Dropping an unfinished close future drops the owner,
even before its first poll or during the drain. Never reopen admission.
Keep cancellation separate from `Closed` so abandoning a drain can
still stop work. Publish a pool-wide stop using `CancellationToken`,
close every inbox synchronously and wake workers and submitters.
Keep the senders accessible without acquiring any admission lock.
Apply the following rules independently to each overlapping claim.

| Race with owner drop | Outcome |
| --- | --- |
| The final check sees stop, or inbox closure wins the send | Refuse the still-pending job once. No start or turn. |
| A claim passed its final check and enqueue wins before its inbox closes | The pool owns the job, even while other inboxes close. Commit its applicable turn once. |
| Stop wins before the worker commits to starting the job | Cancel the accepted job once, including a job already taken. |
| The worker already committed to starting | Request a stop. Publish the actual outcome after exit. Preserve completed results. |

Check stop after take and before start. Close every inbox before
releasing the worker handles. No enqueue can succeed after drop
returns. A caller can still receive a waiter for an earlier acceptance.
Keep driving the executor for cleanup. A poll already in
progress can finish the job. A suspended job can be destroyed without
another poll. [Worker lifetime checks](TESTING.md#pool-exit-checks)

Use the existing [guard pattern](../crates/main/cgp-concurrency/src/executor/task.rs)
at two ownership boundaries. A final async cleanup loop can be skipped.

- Give each worker its inbox guard **before** spawning. Disarm failure
  reporting on normal exit. Unexpected loss closes admission and all
  inboxes and wakes waiters even with the owner idle. Keep the owner
  stop token separate so peers can drain. On exit close the worker's
  inbox and settle queued jobs until empty. An open, empty inbox can
  still accept a racing claim.
- Keep each accepted job's result sender guarded from enqueue through
  take and execution. Release job state before settling it once. Preserve
  a result or [cleanup panic](#job-boundary). Otherwise return
  `TaskOutcome::Cancelled` on owner stop or `TaskOutcome::RuntimeFailure`
  on worker loss. After startup, close reports the worker handle's
  actual failure. Discard an unclaimed result after recording its outcome.

**Loss during admission.** Reuse the final open check and channel
handoff above. Closure winning the send returns the job without a turn.
A send that wins consumes its applicable turn once, even if the worker
exits before the submitter resumes. Fail stranded jobs after cleanup
and let surviving workers drain theirs. Never resubmit an accepted job.
[Claim checks](TESTING.md#loss-during-admission)

**Loss racing stop.** At the first abnormal exit of a worker, read
the owner stop flag once, before settling its active or queued jobs.
If set, cancel unresolved work. Otherwise record worker loss for
that worker. Keep this decision through cleanup even if the owner
then drops. A later stop still applies to surviving workers. Graceful
closure alone never signals cancellation. [Race checks](TESTING.md#pool-failure-checks)

#### Balance a stream across a worker pool {#load-balancing .design}

Proposed for v0.16. A feed submits to a fixed group of interchangeable
workers. Keep the pool handle and `WorkerId<Rendering>` specific to
that group. The application chooses executor bindings independently
of the scheduling policy. This example serializes direct and streamed
updates in pool acceptance order using one [assignment](#typed-partitions).

```rust
use core::pin::pin;
use futures_util::StreamExt;

type Assignment = ByKey<ArticleId, StableHash>;
type RenderPool = WorkerPool<Rendering, RenderArticle, Assignment>;
type Prepare = FilterMap<PrepareEligibleArticle>;
type Updates = stream::Balance<Rendering, Affinity>;

let owner = RenderPool::start(&app, tag).await?;
let submitter = owner.submitter();
match submitter.submit::<Affinity>(first_revision).await {
    Ok(waiter) => report_direct(waiter.await.into_result()),
    Err(refusal) => report_unsent(refusal),
}

let jobs = Prepare::stream(&app, tag, revisions).filter_map(|item| {
    core::future::ready(item.inspect_err(report_invalid).ok())
});
let mut run = pin!(Updates::start(&app, tag, jobs, &submitter));
while let Some((position, outcome)) = run.next().await {
    report(position, outcome.into_result());
}
report_feed_end(run.as_mut().take_outcome().unwrap());
report_pool_exit(owner.close().await);
```

**One job type per pool instance.** In this example the first submission
fixes `Job` to `Revision`. The worker handler's `Output` determines the
reply type. If the handler accepts several inputs and the pool starts
idle, use `RenderPool::start::<Revision, _, _>(&app, tag).await?`.
The proposed parameter order is `Job, App, Code`. Both submission paths
use that same binding. [Inference checks](TESTING.md#pool-job-type)

Here one `FilterMap` decodes, checks eligibility and prepares a revision
under one limit. It yields `Result<Revision, Error>`. The application
reports invalid inputs and continues with valid revisions. To process
errors as jobs, pass the stream directly and accept the full `Result`
in the job handler and any key extractor. `Balance` never unwraps it.

Use [`StreamPipeline::stream`](../crates/main/cgp-handler-extra/src/stream.rs)
with `PipeHandlers` for separate `Map`, `Filter` and `FilterMap` stages
when their limits or lifetimes differ. Account for each stage's
`Result` layer. Keep a separate [queue owner](#route-composition)
when its terminal result matters. [Typed checks](TESTING.md#typed-balance)

`Balance::start` takes a native stream and a live submitter. Use
the feed's application and tag for its settings. The submitter
keeps the pool's application binding, tag and assignment for all jobs.
Read the positive feed limit once through a `FieldGetter` keyed by
the balancing stage, independently of map limits and queue capacity.
Smaller inboxes bound queueing for all callers. A smaller feed limit
can reduce one feed's backlog while leaving spare slots available to
peers. Tune both against [handoff latency and throughput](TESTING.md#pool-limit-cost).

Keep the job `Handler` and the pool's [direct submission](#worker-selection)
path. **Submit sequentially and buffer accepted waiters.**

1. Apply `take_until(intake.cancelled())` outside the [lazy input](#route-composition)
   and before submission. [Closing](#close-worker-pool) wakes an idle
   feed even while a claim delays inbox closure. If observed before
   a read, end intake without consuming or refusing another job.
   Honor the [current poll](#route-outcome). EOF wins as exhaustion,
   `Pending` ends without another read and a yielded item goes to
   submission. If already closing, skip selection and await closure
   for its refusal. A claim already past its final check can still win.
   The feed reports when intake stops. Await `owner.close()` to
   confirm worker exit. [Race checks](TESTING.md#closing-intake)
2. As in [batch collection](../crates/main/cgp-concurrency/src/batch/mod.rs),
   number the immediate input from zero and attach positions to waiters.
   For an open feed use a checked `u64` counter. After acceptance at
   `u64::MAX`, report `PositionLimit` on the next intake poll without
   reading the source, unless another end wins first.
   Use [`Calls`](#shared-bounded-processing) and `then(identity)` to
   submit the item alone. On refusal, record `Refused { position, refusal }`
   and end intake permanently.
3. Apply `buffer_unordered(feed_limit)` to those waiters. Each returns
   `(position, outcome)`, including on job error. Accepted waiters
   can deliver while the next submission waits. They keep their slot
   until delivery. Intake can only start a submission with a free slot,
   so pending, accepted and unread items together stay within the limit.

Each feed has **at most one pending submission**, even with spare
slots. If A waits for its assigned worker, B behind it stays
unread on the immediate input. Another feed or direct caller can use
B's worker. Once A is accepted, limit two lets B finish first. Limit
one waits for delivery of A. Reuse the same stream adapters for
[affinity](#worker-selection). [Progress checks](TESTING.md#affinity-progress)

**Give delivery its own polling budget**, as in [live maps](#shared-bounded-processing).
Ready waiters can mask an intake yield. Keep the buffer accessible
for cancellation. The [probe](TESTING.md#feed-yield) polled a private
`CooperativeReads.attach(futures_util::stream::repeat(()))` before
each buffer poll. A yield wakes the caller and takes no item or
slot. The budget stays independent of the configured feed limit.

**Release intake when its end is recorded.** Store the end, including
any refusal, outside the pinned intake. Clear the same pinned option
used for cancellation. `buffer_unordered` can otherwise retain an
owned source even after result EOF. Drop the owned reader or pipeline
while accepted waiters drain. A lent reader stays with its caller.
When all slots hold accepted waiters, intake checks for `Closing`
on the first refill poll. Explicit cancellation still clears intake
immediately.
[Release checks](TESTING.md#feed-release)

Positions follow upstream filtering and reordering and restart at zero.
An ID stored only inside a job can disappear on task failure. For
cross-run correlation, retain the ID alongside a direct waiter or
record it against the run and position at the immediate feed input.
Release that association on delivery, refusal or abandonment.

**Cancel intake.** Call `run.as_mut().request_cancel()` even before
first poll. If a `next()` is pending, drop it first to release its
borrow. The first recorded end wins, including input exhaustion,
idle pool closure, refusal or the position limit.
If cancellation wins, synchronously drop the pending submission and
stop reading. Keep accepted waiters. The [probe](TESTING.md#route-balance-checks)
used `BufferUnordered::get_pin_mut` to clear the pinned intake alone.
This [releases the admission wait](TESTING.md#losing-wait) so a peer
can claim a slot while this feed drains earlier jobs.
Repeated requests do nothing. Drain accepted outcomes to stream EOF.
`take_outcome` is synchronous and returns the end once
after EOF. Earlier or repeated calls return `None` without polling or
consuming anything. If the pool closes while a submission waits, a
refusal still returns its job. Dropping the run abandons unread
results and withdraws pending work. Neither cancellation nor drop
stops accepted jobs or closes the pool. Retain a direct waiter for an
independent result.
[Composition checks](TESTING.md#balance-composition) · [API checks](TESTING.md#balance-api)

**From a route to a pool.** A router send transfers ownership to a
receiver. Only pool enqueue transfers it to a worker. For recovery,
keep the receiver and lend it pinned to `Balance`. On early feed exit,
drain accepted outcomes, collect any refusal and end the run's borrow.
Close the receiver before freeing a queued slot. Drain its buffered
items and drive the router alongside the other readers. A blocked
send to that destination returns separately through `DestinationClosed`.
Dropping the reader instead discards its queue. Cancelling the router
releases its pending item. Neither operation retries a job.

#### Select and admit a worker {#worker-selection .design}

Use `submitter.submit::<Policy>(job)` for direct jobs and inside
`stream::Balance<Group, Policy>`. Both accept `RoundRobin`,
`LeastLoaded` and, on a mapped pool, `Affinity`.
Keep one admission loop. Internally use a CGP `Handler` on the
submitter with input `&Job` to prepare a choice. Rotating policies
delegate to a shared ranking adapter. Affinity resolves
its assignment once and bypasses ranking on every retry.
[Submission checks](TESTING.md#unified-submission)

**Check admission before invoking the policy.** A CGP provider can
do work while constructing its future. On the first submission poll,
refuse immediately on stop or closure. During [graceful shutdown](#close-worker-pool)
wait for closure if admission is still closing. Keep the final check
under the lock for a concurrent stop.

Once open, call the provider directly to [borrow only the key field](#typed-partitions).
Wrapping that call in another `async` block over `&job` can capture
the entire borrow and require `Job: Sync` on workers.
[Construction checks](TESTING.md#submission-start)

When a caller submits inside a worker `Handler`, check the entire
outer future with `impl_send_handler!`. Keep generic worker callers
on the existing `SendHandler` bound. A generic `Handler` alone
cannot promise a transferable future. A synchronous choice can use
`ready` after inspecting the job. Only the data actually shared across
suspension needs `Sync`. Check [assignment](#typed-partitions) adapters
for implicit captures of the job or tag. Keep local submission available
without transfer bounds. [Worker checks](TESTING.md#nested-submission)

A [route](#typed-route) chooses the destination once. Within that
destination, worker selection can retry until a queue accepts the job.
Keep the pending job with its submitter during retries.

1. Read the policy's turn and walk in rotation order, wrapping once.
   Check health and [capacity](#capacity-observation) with `is_full()`
   and `is_closed()`. For built-in round robin the first eligible
   worker suffices as a one-element sample. `LeastLoaded` takes one
   [workload estimate](#load-measurement) per eligible worker.
   Keep the sample fixed for this attempt.
2. With no candidates, register, recheck and wait. Otherwise pass
   the first sample and the remaining slice as a nonempty view to
   `ComputerRef<App, Code, Candidates<'a, Group>, Output = WorkerId<Group>>`.
   Round robin takes the first. Least loaded keeps the first minimum
   in one pass. Neither sorts nor reads live state during ranking.
   Only the coordinator waits. Reject any ID outside this sample
   with the unsent job. A stale score can select a busier worker.
3. Apply [policy-first admission](#pool-admission). The channel enforces
   space and closure. A change in load alone leaves the choice valid.
4. On `Full`, keep the returned job. Reconsider eligible peers for
   unkeyed work without reading another input. Do the same on a lost
   turn or health change. On `Closed`, apply the
   [shutdown](#close-worker-pool) or [worker loss rules](#worker-pool-ownership)
   and return the original refused job.

The application supplies the **health check**. Use the pool's existing
`FieldGetter` for worker settings to specify which positions require
a first pass. The default needs no extra application field. Validate
positions before spawning and freeze the set for this pool. Initialize
those workers as ineligible and the others as healthy before opening
admission. Startup returns even if all workers await a first pass.
The proposed `owner.health()` gives the application a publisher for
that pool. Enumerate `health.ids()` and call
`health.set(worker_id, healthy).await`. Require `WorkerId<Group>`,
recheck the index and apply updates in commit order under the worker
lock. A retained publisher cannot keep admission open or update a
replacement pool. A change wakes affected submitters to
recheck eligibility. A healthy worker can still have a full
queue. Exclude unhealthy and full workers from unkeyed selection.
If none qualify, register for changes and recheck before sleeping.
On wake, resample or settle cancellation or closure. A notification
grants no slot. Read-only views never need to subscribe.
[Wake checks](TESTING.md#health-checks)

| Policy | Decision at submission |
| --- | --- |
| Round robin | Start after the last worker that accepted a job and skip ineligible workers. |
| Least loaded | Choose the lowest [estimated outstanding work](#load-measurement) among the candidates and rotate among ties. |
| Key affinity | Wait for the assigned worker to be healthy and have room. Never spill to a peer. |

Select the policy at the type level. The only load measure in v0.16
is `estimated_outstanding`, so `LeastLoaded` needs no metric parameter.
[Queue depth alone can change the winner.](TESTING.md#ranking-samples)

Keep one cursor per rotating policy in each pool, shared by its feeds and direct
submitters. Start at the first worker in pool order. Rotate from the
last acceptance under that policy, including when breaking a load tie.
Keyed work leaves both cursors unchanged.

**Affinity.** Bind the [assignment](#typed-partitions) and frozen layout
once on the pool. Without an assignment, `Affinity` fails to compile.
After the open check, apply the assignment to the actual job type
before checking worker eligibility. Reject an extraction error or invalid index
with the unsent job. Keep the assigned worker across waits and skip
candidate ranking entirely. The same layout, key and algorithm give
the same index in a partitioned feed and a worker group.

For ordered updates, send every revision of a key through `Affinity`
on the same pool. For source order, also use one submitting feed and
preserve order before admission. Set a preparing map's limit to one
or restore order using original positions. A concurrent `FilterMap`
can submit a later revision first. Affinity cannot undo that reorder.
A rotating submission of that key can run concurrently
on a peer. An assigned job uses the same admission checks without a
turn and waits only for its worker. Independent claims on a free
peer can proceed. Claims sharing a rotating policy can wait for
its turn lock. Rotation promises no order or bounded wait among
submitters.

#### Using these operations in a proxy {#proxy-composition .design}

Start with one application `Handler` per request. Bound the number
driven concurrently. See [HTTP intermediaries](https://www.rfc-editor.org/rfc/rfc9110.html#section-3.7).
Reserve upstream and downstream for stream direction.

- **Forward proxy.** Check the requested target before lookup. Resolve
  once and authorize the selected endpoint. Carry that endpoint with
  the request through any wait and use it for the connection.
- **Reverse proxy.** Choose the configured service once with a
  [borrowed policy](#typed-route). Match its enum in Rust. Where
  shared capacity is needed, submit directly to the selected pool
  and await that request's own waiter. Keep its request ID at the
  caller through refusal, job completion and task failure.

For existing per-service handlers, CGP can dispatch the pair
`(service, request)` after selection. The application alias
`TryPromote<MatchFirstWithFieldHandlers<TryPromote<Submit>>>`
passes `(Field<Symbol!("Blue"), Nil>, Request)` to the Blue arm
under the original code tag. Use `CgpData` on that service enum.
Native `match` works with the [minimal routing enum](#typed-route).
Neither path reselects on a full or closed pool.
[Service checks](TESTING.md#service-choice)

Independent requests can progress while another service is full,
given spare caller and transfer capacity. Use [`Route` followed by
`Balance`](#load-balancing) when a shared feed should pause behind
a blocked destination.

**Proposed forward pipe.** Keep the application types and policy local.

```rust
use cgp_handler::{PipeHandlers, PromoteAsync};
use cgp_handler_extra::Validate;

type Forward = PipeHandlers<Product![
    Validate<AllowTarget, Deny>,
    Validate<StillActive, RejectStopped>,
    Resolve, PromoteAsync<Authorize>, Dispatch
]>;
```

Both validators pass the original request on success. `Resolve` returns
the request and selected endpoint together. A synchronous
`TryComputer` checks that pair and constructs an `Approved` value
with a private constructor. `Dispatch` accepts only `Approved`, so a
pipe that skips endpoint approval fails to compile. Test the initial
target check separately because `Validate` preserves the input type.
[Check the actual connection](TESTING.md#forward-checks) too, since
resolving the name again can give a different answer.

**Cancellation before dispatch.** Check the request token before
invoking a target check, service selector, lookup, submission or
permit wait. Race suspended calls against the token, polling cancellation
first. A single race around `PipeHandlers` can miss a stop raised
between stages in the same poll. Here `StillActive` checks the token
and [`Validate`](#validating-before-a-pipe-continues) uses `RejectStopped`
to report cancellation. Omit that stage when the resolver checks the
token itself before starting work. Apply the same rule between
service selection and submission.

Use the [scoped wait](#pool-admission) so a
cancelled request releases its pending submission or permit wait
before reporting the interruption. A peer can then take the next
permit even if reporting stalls. Acceptance still gives the pool the
job. Check the token in the accepted handler and again
immediately before initiating transport I/O. If already stopped, return
an application cancellation outcome without dispatch. After that final
check an attempt may have started. Signal stop, finish cleanup and
never infer safe replay from cancellation or a lost waiter.
[Dispatch checks](TESTING.md#proxy-dispatch)

**Return headers and a readable body together.** A handler that fills
a bounded body before returning its only reader can block forever.
Return the body owner through the same request waiter. The worker
can now take another job. The transport reads the body and collects
one terminal outcome. A late error ends that response. Dispose of
an unclaimed reply with its body if the waiter has gone.

**Drain ready responses.** Collecting live bodies into a batch can
strand the only exchange permit in a later reply. Even with ready-order
delivery, waiting for each body before asking for the next can stall
peers. For independent requests, keep body handling inside
the bounded call.

**Keep the reply with the request.** The application's `Respond`
handler keeps the transport writer while `Serve` runs the forward
pipe or reverse service call. Match the result before moving the
writer. Only the successful arm starts the body. A later error ends
that response. In this example `reject` belongs to the transport.

```rust
match Serve::handle(app, tag, request).await {
    Ok(response) => FinishBody::handle(app, tag, (reply, response)).await,
    Err(error) => reply.reject(error).await,
}
```

Drive `Map::<Respond>::stream(&app, tag, requests)` for independent
calls. Never match reports to callers by arrival order.
A task failure can produce the same outer error before or
after a reply. On writer loss the transport interrupts an unfinished
response and preserves a finished one. Never replay or send another
reply on the strength of a map error. [Correlation checks](TESTING.md#reply-correlation)

With spare call and transfer capacity, a peer can finish during a
stalled read. Split `Map<Serve>` and the body map only for separate
limits. Handle service errors with their caller before the split.
[`TryPromote<ReturnInput>`](#compose-a-queue-in-a-pipe) can skip body
handling on error but cannot recover the caller. Collect ordered
reports after each call finishes its own transfer.
[Response order](TESTING.md#response-order) · [Stalled reader](TESTING.md#independent-bodies)

**One permit per exchange.** The transport shares one permit between
the upload and response readers and their relays. Keep it through the
last read or discard and both relay exits. An early response can start
while the upload is blocked. Use separate chunk budgets for each
direction. At one chunk each, up to two chunks can coexist. Acquire
before production and release on take or discard. A one-slot spawned
[connection](#connection-admission-and-delivery) can also retain an
unread output. Use a chunk permit when the total must be exact.

Use the existing request `CancellationToken` with a child per direction.
If a final response ends the upload early, stop and dispose of the upload
while serving the response. A deadline or disconnect stops both.
Dropping a waiter alone leaves accepted work running.
[Duplex checks](TESTING.md#duplex-checks)

**Graceful shutdown.** Stop polling for new requests at the input to
`Map<Respond>`. Use a separate intake signal so running calls keep
their request tokens.

```rust
use futures_util::StreamExt;

let input = requests.take_until(stop_intake.cancelled());
let reports = Map::<Respond>::stream(&app, tag, input);
```

Keep polling reports to EOF. Stopping the result stream instead can
abandon the active calls. A read already in progress can yield one
last request. Settle it once. If the [pool closes](#close-worker-pool)
before admission, return the refusal to its caller. Accepted jobs drain.
Drive close and response consumers concurrently. An unread response can hold the
only permit needed by the next accepted job. On interruption, signal
the request token and dispose of the waiter or body, including a reply
already buffered. Keep driving relay cleanup. Finish transport shutdown
after the active calls, pool and transfers settle. Pool exit alone
says nothing about the last reader. [Shutdown checks](TESTING.md#proxy-drain)

Transport, discovery and retries stay with the application.
[Proxy checks](TESTING.md#proxy-checks) are [unscheduled](ROADMAP.md#proxy-work).

### Diagnose a run across tasks {#stream-diagnostics .design}

Proposed for v0.17. [Diagnostics](TRACEABILITY.md#diagnostics) consume
the [existing observations](#observation-wiring). Add run, stage and item
identity to records at submission. Keep these identities out of metric
labels. Carry the submitting parent into the job and restore it for
each poll. Interleaved reports can share an application tag.

For a [shared worker](#job-boundary), capture the submitting parent
on the [submission future's first poll](#worker-pool-ownership),
before selection or locking. A feed polls under its run and item
parent. Dropping an unpolled submission creates no job record.
Carry the same parent through retries and enqueue. A worker can
take the job before submission returns. Scope the parent to that
job's polls and cleanup. Restore the previous
context on suspension, return and unwind. [Parent checks](TESTING.md#trace-checks)

The [feed and pool](#load-balancing) can belong to different applications.
The feed records intake and delivery. The pool records execution and
cleanup. Each applies its own filters, sampling and exporter through
its [recorder](#observation-wiring). Pass only the parent and correlation
IDs across the boundary. A local feed can keep its `Rc` recorder while
submitting to a worker. [Application isolation](TESTING.md#export-checks)

Inspect [map](#outcome-origin) and [pool](#job-boundary) outcomes
before error conversion. For a returned application error, use
`ComputerRef<App, Code, App::Error, Output = Kind>` to classify
the borrowed error. Classify task failures directly, including a
cleanup panic after return. Forward only the category and correlation
IDs to the existing [recorder](#observation-wiring). Preserve the
caller's typed result and omit raw HTTP log lines by default. Close a
run trace once on success, failure, cancellation or drop. Record a stop
request and actual task exit separately. Later cleanup can reference
the run without closing it again. A trace ending cannot certify
[final stage counts](#terminal-accounting).

Choose filters, sampling, subscribers and exporters per application.
Record synchronously only through a nonblocking sink. Keep formatting
and transport outside the scheduling path and the `no_std` facade.
The application sink counts rejected records locally. Its exporter
counts later failures in the same application. Each lost record counts
once. Keep the recorder's `()` return and continue processing. An application
recorder must return promptly and must not panic. No balancing decision
depends on the recorder.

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
