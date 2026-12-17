# Composing concurrent handlers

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

## Rebuilding the current behavior

The steps below build on one another. Each ends with a result a caller can check.
The [coverage guide](TESTING.md#caller-coverage) lists the execution modes and examples for each requirement.

| Build in this order | What a caller should be able to demonstrate |
| --- | --- |
| Define a handler and its inputs | Route one value, compose typed steps, or fold and search a stream. Try the same item handler with one request, a finite source and an open feed. A batch can itself be one request. [Stream inputs](#stream-inputs) |
| Give concurrent work an owner | Join independent checks. Run owned tasks locally or on workers, refuse a submission, cancel a group and wait for cleanup. For blocking work, distinguish cancellation before and after the call starts. [Execution choices](#choosing-execution-policy) · [Task ownership](#tasks-and-ownership) · [Blocking work](#blocking-work) |
| Add bounded processing | Hold the first input pending and let the second fail. A live map can deliver the second error immediately. An ordered collector can admit another input and still return the error in second position. Keep the input open to test the live path. [Live delivery](#admission-errors-and-drop) · [Ordered collection](#shared-execution-for-finite-inputs) |
| Compose graphs with those operations | Reject an invalid dependency before any step starts. Run a valid graph, then put the same graph handler in the bounded map. Hold one request, finish or fail its peer, and account for both at shutdown. [Graph scheduling](#validation-and-scheduling) · [Mapped requests](TESTING.md#mapped-graph-requests) |

## Design goals

CGP Concurrency extends CGP’s inline handler composition with structured
concurrency and parallel execution. Define the data flow once. Keep each
group responsible for the work it starts, including cancellation and cleanup.

**Execution is selected through CGP wiring.** The application chooses where
independent work runs. Tokio and Smol implement the task operations behind
that choice. Three decisions determine how a pipeline runs.

1. **Sequence the stages.** Upstream CGP's `ComposeHandlers<A, B>` awaits
   `A` in the calling task. On success it passes the output to `B` and awaits
   it in that same task. An error skips the remaining stages. `PipeHandlers`
   chains these pairs. Composition itself adds no task and needs no executor
   binding. Inline execution here simply means awaiting the next stage directly.
2. **Run independent branches.** Bind `AsyncExecutorComponent` on the
   application for joins, default parallel groups, bounded batches and graph nodes.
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

Both spawning providers share one owned clone of the application per group,
map or graph. Local tasks share it through `Rc`. Their inputs, results and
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

## Choosing concurrency

### Provider contracts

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
a task owner. The application can [replace a group or graph runner][Replace a group or graph runner] through its provider bindings.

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

### Data flow

#### One input through a pipe or across branches

The [typed pipeline contract][Feed typed results into the next handler] covers the handoff between stages. The [branch copy limit][Limit copies when starting branches] applies when several branches use one input.

A **pipe** feeds each success into the next stage. A [stage error stops the pipe][Stop a pipeline on a stage error].
A successful stage can instead return [individual results][Keep individual results available] for the next
handler to inspect, including errors.

```text
PipeHandlers<Product![Read, Check, Save]>

input ──► Read ──► Check ──► Save ──► result
```

A **parallel group** gives each branch the same input. This distribution is called
*fan-out*. The group waits for every branch. On success it collects the outputs
into a typed product in declaration order. A downstream handler can combine those
values into one decision (*fan-in*). If branches fail, [the first error in declaration
order wins][Report the first listed branch error] and the next stage is skipped.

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

#### When a graph adds something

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

### Combinators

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

#### Map finite collections

For iterable compatibility, call `Map::<H>::map(&app, inputs)` for the unit code tag or bind `Map<H>` to
`AsyncComputerComponent` to supply a tag. On first poll, the map reads the
positive limit once, even for empty input. It pulls items only into free slots
and retains results for the whole batch. Dropping it also drops its iterator
and any unread inputs it owns. [Map example](../crates/main/cgp-concurrency/examples/map.rs)

### Execution

#### One input per handler

`Join` and `Fork` both [pair handlers with inputs by position][Check branch inputs].
The input and result types can differ across positions. Choose based on who
drives the work and how long it can live.
A join can [overlap independent branches][Overlap independent branches]. The [empty join][Complete an empty join] finishes
immediately. [Dropping the join][Release a dropped join] releases its retained results and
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
the caller gets a typed product with [one `Result` per handler in declaration order][Join results in branch order]. The inline future retains unfinished branches and completed results. The [join size check][Bound the size of an inline join] guards against duplicating storage for the remaining branches.

A [fork](../crates/main/cgp-concurrency/examples/fork.rs) submits owned tasks to the
application's executor and returns a group owner. Another caller can
[await the group after the submitter exits][Wait after the submitter exits]. Awaiting it preserves both task
failures and handler errors. For example, `TaskOutcome::Completed(Err(e))` means
the task finished and its handler reported `e`. Use `tasks.await` or
`tasks.join().await` to collect a fork. Calling `Join::join` creates a
separate computation.

Both operations can run the same handlers when their inputs meet the ownership
requirements. A context can select a local or worker spawner for a fork. Switching
a join to a fork also changes lifetimes, cancellation and the result type. Keep
that choice visible to the caller.

#### Choosing execution policy

Choose providers by type when wiring the application. Read limits and build
child contexts per call. The code tag travels to the handlers independently
of the policy key. [Inline borrowing][Poll borrowed work inline] · [Local task ownership][Run owned work on a local executor]

| Family | Where the application chooses | What can change per call |
| --- | --- | --- |
| `ParallelHandlers<Jobs, Select>` | A `TypeProvider` keyed by the full stage selects an `AsyncComputer`. Defaults to `Join<Jobs>`. | The provider can vary admission and polling order. |
| `Join<Jobs>` | `AsyncExecutorComponent` starts each branch. | One input per job. |
| `Map<H, Limit>` | `AsyncExecutorComponent` starts each item. A `FieldGetter` keyed by the stage defaults to the `map_limit` field. | The positive item limit. |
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

#### Selecting execution for a parallel group

A parallel stage owns [input distribution and result collection](#one-input-through-a-pipe-or-across-branches).
The application can replace the provider between those steps.
The compiler [checks the job list and result types][Reject an incompatible execution choice] against the selected
provider. Generic callers can name the [ordered group outcome][Use an ordered group result in generic code] separately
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

#### Scope of concurrency limits

| Policy | What occupies one slot | Who shares the limit |
| --- | --- | --- |
| Finite map limit | One active item, including all its nested checks | [One map call][Bound each nested map independently] |
| Graph definition | One active node, including a nested graph | [One graph run][Hold a parent slot for a nested graph] |
| Blocking pool | One queued or running closure | All submissions using the same pool |
| Planned connection capacity | One queued item, until a receiver takes it | One connection, across its senders |
| Stream map limit | One admitted item, including time before start, until delivery, skip or disposal | One stream map invocation |

For `Map<GraphHandlers<Definition>>`, [a request limit of two admits A and B][Bound graph requests and steps independently].
If each graph returns a node limit of one from `DefineGraph::register`, one
ready root can start in each. Raising the node limit to two lets both graphs
start two ready roots. C stays in the source while A and B are waiting.
[Mapped graph regression](../crates/tests/cgp-concurrency-tests/tests/dispatch/mapped_graphs.rs)

#### Measuring the effect of a limit

The single-request graph workload holds input and requested output fixed while comparing direct execution with a one-item stream. The overlap workload also fixes the number of requests and the response schedule so a change in request capacity can be measured. [The overlap workload checks its results and release rounds before timing][Compare graph concurrency limits]. The batch and stream workloads record executor settings and memory use. For [group overhead][Measure group overhead], compare submission through completion with the same jobs and executor. [Graph measurement][Measure the cost of a single graph request] · [Throughput and memory][Compare throughput and memory use] · [Benchmark workloads](../crates/tests/cgp-concurrency-tests/benches/README.md)

#### Choosing a map limit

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

### Adapting a computation to a handler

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

## Dependency graphs

Each registration gets a distinct graph-scoped ID, even when two nodes use the
same handler. See [when to choose a graph](#when-a-graph-adds-something) and
[where a graph can run](#tasks-and-ownership).

### Composition and execution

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

### Use a graph as a handler

The [endpoint example](../crates/main/cgp-concurrency/examples/graph_stage.rs)
[uses a graph as one step][Reuse a graph as one operation] in a pipe. The graph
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

**At runtime**, each call to `GraphHandlers<Endpoint<Host>>` [builds a fresh graph from the input][Choose steps for each request].
`DefineGraph::register` returns the concurrency limit and output handles. After both
roots succeed, the pipe passes their values to `FormatEndpoint`. Changing the host
provider lets the same pipe render a supplied hostname or a loopback address.

Mapping a single request preserves its [direct result][Match a direct graph call]. With two requests
in flight, the map can [deliver either result first][Deliver a ready peer]. Independent graph
steps can [run simultaneously on different workers][Run separate graphs on separate workers]. The map delivers each graph’s
[result or error independently][Isolate overlapping graph requests].
A caller can [resume an interrupted read][Resume a read with active graphs]. Closing the input lets the caller [drain admitted requests][Drain accepted requests after input closes].
To [cancel the graphs and await cleanup][Cancel overlapping graphs together],
the caller first [stops intake][Stop graph intake on an open feed], signals
the shared parent token and keeps reading outcomes. A scope controls graph
steps. The map can still pull C when a slot opens if its input stays live.
For a two-request run, lend the map a source limited to two items, leaving
the underlying feed open. After draining A and B, release the adapter and
resume the feed at C. [Dropping the map owner][Drop a stream of active graphs]
stops intake and abandons the remaining outcomes.

### Edges and ownership

- `root` supplies an initial input. `then` consumes one output handle or a product
  of handles. A consumer receives the values in the specified edge order.
- Rust rejects [a type mismatch][Check graph input types] or [a second move][Prevent a second move]. To [give multiple readers the same
  allocation][Move or share graph outputs], consume the handle with `share()` and clone the resulting handle.
  Each registered reader receives an `Arc<T>`. The graph [releases its copy after
  the last registered read][Release a shared result after its last read], including any requested result.
- `order(before, after)` [adds a prerequisite by ID and leaves both values available][Order steps without passing data].
  Registration starts no work. [Graph builder](../crates/main/cgp-concurrency/examples/validate_graph.rs)

### Validation and scheduling

`HandlerGraph::run` [checks the entire graph and requested outputs][Reject invalid graphs before execution] before invoking the
configured `HandlerGraphRunnerComponent`. A zero limit, cycle, unknown ID or foreign handle
rejects the run before even an independent root starts. This includes
[disconnected nodes and empty output lists][Validate the whole graph].

`RunDependencyGraph` [fills free slots with ready nodes][Start steps with satisfied prerequisites]. Each active step holds
[one slot within the graph limit][Respect the graph step limit]. Success releases dependents
whose final prerequisite has completed. [Every registered node runs once on success][Run unrequested steps],
including disconnected nodes. [Requested results follow caller order][Return requested outputs in caller order]. A custom runner
receives a `ValidatedGraph` and can choose when to admit ready work. The facade reports
[incomplete execution][Reject incomplete graph runs] if a runner returns success early on a healthy graph.
To preserve an observed failure through cleanup, call `drain_after_error`.
Returning a provider error alone can drop active siblings. Keep admitted work
in the graph so the facade can drain it if cancellation interrupts the runner.
[Runner example](../crates/main/cgp-concurrency/examples/run_graph.rs)

### Failure, cancellation and drop

A [parallel node reports failure][Determine when a parallel step fails] only when its whole group returns. While a branch is pending, another ready step can use a separate slot and supply the first observed node error. [Failure contract][Drain active steps after failure]

- **Failure.** The default runner stops admission on the first observed error, releases
  skipped work and drains admitted handlers. A [spawned task failure][Drain a graph after a task failure] follows
  the same drain path after conversion to an application error. [Failure leaves the cancellation token
  unchanged][Keep cancellation under caller control]. A sibling waiting only on that token needs an explicit cancellation request.
  An error recorded by `drain_after_error` survives provider cleanup and cancellation.
  [Cancel during an error drain](../crates/main/cgp-concurrency/examples/cancel_graph.rs)
- **Cancellation.** `run.cancel()` [signals immediately][Cancel a graph scope]. [Await the run to drain admitted
  handlers][Await a cancelled graph]. With the default runner, [validation errors take precedence][Validate before cancellation], then
  an already recorded failure, then cancellation. Errors seen only while
  draining a cancelled run do not replace cancellation. Give cooperating
  handlers a clone of `graph.cancellation_token()`. A run cancelled before
  its first poll still validates, then exits before binding the context or
  starting work.
- **Drop.** [Dropping the run releases queued inputs, inline futures and retained
  outputs][Release a dropped graph run], including during a drain. For separately spawned nodes it requests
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

### Hypershell graph definitions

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
[definition reads it once during registration][Set one limit per graph run]. Concurrent invocations have separate
budgets. Both forms use the same validation and runner as a hand-written graph.

The macro generates one `DefineGraph` implementation. Bind `Endpoint: Endpoint`
on each application. The alias, the command tags and the `limit_from` key stay
the same when the executor changes.

Each node dispatches its own command tag through the application, even when
the enclosing graph runs under another tag. For worker commands,
`impl_send_handler!` on `UseContext` checks the concrete dispatch future for
each command and input, including nested graphs. The caller can also submit
the enclosing graph through `Fork`. [Runnable registration example](../crates/main/cgp-concurrency/examples/hypershell.rs)

Here both readers receive the same `Arc`. [Terminal outputs form a product in declaration order][Select graph outputs in Rust and Hypershell]. A single terminal returns its value directly. Names must identify [one earlier registration][Reject invalid command references]. Use `At<N>` for the
zero-based position of a repeated command. Rust checks inputs and owned moves. All providers validate the limit
before starting work. [Comparison with hand-written edges](../crates/tests/cgp-concurrency-tests/tests/graphs/hypershell.rs)

## How handlers run

### Tasks and ownership

| Where work runs | What can cross the boundary | What drop does |
| --- | --- | --- |
| Caller polls inline join, map or graph branches | Local borrows and non-`Send` futures | Releases pending futures and retained results. |
| Local executor polls an owned task | Owned `'static` state, including `Rc` | The owner requests abort. The executor must run to reclaim the task. |
| [Worker executor polls an owned task][Run independent work on worker threads] | Child context, input, future, output and error must also be `Send` | Same abort and cleanup rules. |

A handler panic unwinds through its polling task when unwinding is enabled.
The supplied executors report a spawned task panic to its owner. A spawned map item or graph node raises that failure through the application’s error conversion. [Handler failure requirement][Report a spawned handler failure]

Check the complete worker operation with `SendHandler` or `impl_send_handler!`.
A pipe can satisfy `Handler` and still return a non-`Send` future. The graph checks
each registered handler against the [application binding](#design-goals).

### Graphs on workers

Wire `AsyncExecutorComponent: WorkerExecution` to run independent nodes of
one invocation simultaneously. A multithreaded Tokio runtime or multiple
threads driving the same Smol executor can poll separate node tasks in parallel.
The [example](../crates/main/cgp-concurrency/examples/parallel_graph.rs) exchanges
thread IDs between two siblings while both are executing.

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

#### Submit the whole graph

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

#### Cancel the group and drain the graph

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

#### Register against the application’s executor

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

#### Compatibility with the next releases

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
[The proposed connection contract](#shutdown-of-a-bounded-connection) defines how
closure, stage failure and cancellation interact. The current graph API returns its
requested outputs together.

### Fork owned tasks

Call `Fork::<Jobs>::fork(&app, inputs)` to choose the job list at the call site.
Wire `ForkConfigProviderComponent` once across job lists to select a group spawner and
build the child context. The selected spawner declares `ExecutesHandlers<Jobs>`,
sharing the [job list check](#selecting-execution-for-a-parallel-group) with
parallel stages. The default call uses the unit code tag. Pass an explicit tag
and child to `fork_with` to skip the default child constructor. To bind an
executor directly, use
`SpawnLocalTasks::<Jobs>::on(runtime)` or `SpawnWorkerTasks::<Jobs>::on(runtime)`.

Each child owns its input and a clone of the child context. It can outlive the
parent. [The built-in spawners provide three submission paths][Choose where to submit a group].

| Operation | Admission | Cancellation |
| --- | --- | --- |
| `fork`, `fork_with`, `spawn` | Submit immediately. | Drop the group to request abort. |
| `try_fork`, `try_fork_with`, `try_spawn` | First poll checks admission per child in declaration order. | A signalled token rejects further submissions. Give handlers a clone to observe it after admission. |
| `fork_cancellable`, `fork_cancellable_with`, `spawn_cancellable` | [Submit immediately, even with a signalled token][Submit a group after cancellation]. | Only these groups expose `tasks.cancel()`. It signals immediately and returns the join. |

`try_fork` constructs the default child immediately. [Dropping the unpolled
submission starts no jobs][Defer group submission]. [An empty group succeeds even after cancellation][Accept an empty group].
On refusal the spawner stops, [aborts accepted children and drains them][Clean up a partially accepted group] before
returning the admission error. Dropping the pending submission during
this drain releases the remaining handles. Only awaiting the refusal
confirms all accepted children have exited. Effects may already have happened.

Cancellable groups use a fresh token unless the caller supplies one to
`fork_cancellable_with`. Share a token to [signal several groups and await
each separately][Stop a group of jobs]. [Dropping a group or its join][Drop a group independently] requests abort for that group's
unfinished children and leaves the token unchanged. Await the group for [one outcome per job][Collect each job outcome].
[Fork API and examples](../crates/main/cgp-concurrency/README.md#fork-handlers)

## Cancellation and outcomes

Successful [submission][Start or refuse a task] returns a `TaskHandle`. Its owner [chooses how to stop or await the task][Choose how to stop a task].

| Call | Effect |
| --- | --- |
| `request_cancel()` | Signal the cooperative token. [Current waiters wake and later waiters observe the same request][Observe a cancellation request]. The task can clean up or finish normally. |
| `abort()` | [Request a stop at a poll boundary][Abort one task in isolation]. [A completed task keeps its outcome][Preserve an outcome after completion]. A running blocking closure runs to exit. |
| `drain().await` | Borrow the owner until termination. [An interrupted wait can be retried][Cancel a task and resume a wait]. Consume the terminal outcome once. |
| `cancel().await` | Signal cooperative cancellation and drain. |

[A handler error is a completed result][Distinguish task outcomes], `TaskOutcome::Completed(Err(error))`. The other task
outcomes are `Cancelled`, `Panicked` with an optional message, and `RuntimeFailure` if the
executor discards accepted work. Cancellation and abort have separate CGP components, so an
owner can combine a cooperative token with a native abort handle.
Aborting one task leaves peers on the shared token alone. With unwinding,
[an execution panic takes precedence][Preserve the original panic] over a second panic during cleanup.
An [inline panic][Propagate an inline panic] unwinds to the caller without a task boundary.
[Runtime contract and panic handling](../crates/rtes/cgp-concurrency-runtime/README.md#cancellation-and-outcomes)

## Blocking work

Call `executor.with_blocking(slots)?` on either adapter's `Executor` or `LocalExecutor`.
[Zero slots return `io::ErrorKind::InvalidInput`][Reject a zero blocking limit]. The configured executor drives and spawns
on the same runtime. Its `blocking_pool()` handle shares the offload limit with the executor.
To use a native runtime directly, wrap it with the adapter’s `Blocking::new(runtime, slots)`.
Custom CGP contexts can wire either component to `BlockingProvider`.
The caller can [offload the call][Offload a blocking call] while the executor handles other requests.

`BlockOnComponent` drives a future on the calling thread. The future may hold non-`Send`
values across an await, and [its output may borrow from the caller][Wait for borrowed async work].

`UnblockComponent` returns a task owner immediately.
[The closure and result][Check blocking work for transfer] must be `Send + 'static`.
For example, draining `app.unblock(move || std::fs::read(path))`
yields `TaskOutcome<std::io::Result<Vec<u8>>>`.

- **Admission.** [Clones share a positive limit][Bound blocking pool occupancy]. Each submission waits asynchronously for
  a slot and holds it from native submission through closure exit, including time in the queue.
- **Cancellation.** [Stopping a queued closure][Cancel queued blocking work] by cancellation, abort or owner drop prevents user code from running.
  A worker also checks for cancellation immediately before calling user code. In either
  case, cancellation drops the closure and yields `Cancelled`, or `Panicked` if its destructor
  unwinds. [Once user code starts, it can finish normally or unwind][Await a running blocking call].
- **Drain.** The worker releases its slot before publishing the outcome, even if the owner
  has been dropped. Normal return yields `Completed(T)`, [including a typed application error][Return the original file error].
  If the runtime discards the job before startup, drain yields `RuntimeFailure`. An unwind
  during execution or cleanup yields `Panicked`. Dropping a pending `drain()` leaves the
  owner available to await the terminal outcome once.

## Package boundaries

### Current concurrency workspace

The facade works without either optional runtime adapter. Dashed arrows mark
those optional dependencies. Applications can use [handler extensions alone][Use handlers independently].
Graph and worker macros resolve the [dependency name the caller uses][Allow a renamed dependency].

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

### Dependency direction and ownership

The [crate map](#where-each-operation-belongs) separates group policy from native
task submission. The facade’s [runtime features][Support the declared Rust and runtime combinations] select which adapters it re-exports. The adapters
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

### Inside the concurrency facade

Applications import from the [crate root](../crates/main/cgp-concurrency/src/lib.rs)
or [prelude](../crates/main/cgp-concurrency/src/prelude.rs).

| Module | Responsibility |
| --- | --- |
| [executor](../crates/main/cgp-concurrency/src/executor/mod.rs "Implements req-poll-borrowed-work-inline") | Bind the context and start calls inline, locally or on workers. |
| [send_handler](../crates/main/cgp-concurrency/src/send_handler.rs "Implements req-require-transferable-worker-inputs") | Check that a worker can move the handler future between threads. |
| [group](../crates/main/cgp-concurrency/src/group/mod.rs "Implements req-join-results-in-branch-order") | Check fixed handler lists and collect results in declaration order. |
| [join](../crates/main/cgp-concurrency/src/join.rs "Implements req-join-results-in-branch-order") and [parallel](../crates/main/cgp-concurrency/src/parallel.rs "Implements req-report-the-first-listed-branch-error") | Pass separate inputs to branches or distribute one input across them. |
| [fork](../crates/main/cgp-concurrency/src/fork/mod.rs "Implements req-collect-each-job-outcome") | Spawn owned tasks and manage their handles, cancellation and cleanup. |
| [batch](../crates/main/cgp-concurrency/src/batch/mod.rs "Implements req-collect-results-in-input-order") | Limit active calls and return a finite, ordered vector. |
| [stream](../crates/main/cgp-concurrency/src/stream.rs "Implements req-stream-limit") | Attach a native source and limit admitted work through delivery. |
| [graph](../crates/main/cgp-concurrency/src/graph/mod.rs "Implements req-reject-invalid-graphs-before-execution") | Register dependencies, schedule ready nodes and store outputs. |
| [hypershell](../crates/main/cgp-concurrency/src/hypershell.rs "Implements req-select-graph-outputs-in-rust-and-hypershell") | Declare graphs and dispatch commands. |

`HasAsyncExecutor` guarantees `BranchExecutor` so generic graph callers can
name `OutputOf` and `SharedOf`. Only the graph needs the underlying
[storage](../crates/main/cgp-concurrency/src/graph/storage.rs). Other operations
can bind a context with `BindBranches` and start each call with `StartBranch`.

Put concurrent [stream mapping](#stream-inputs) in a facade `stream`
module alongside `batch`. Both can reuse private executor code. Keep source
conversion, consumer composition and folding usable without the facade.

### Planned packages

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

### Where each operation belongs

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

### General handler adapters

[`BranchHandlers`](../crates/main/cgp-handler-extra/src/branch.rs) and
[`Validate`](../crates/main/cgp-handler-extra/src/validate.rs) apply to a single
value and share the borrowed predicate contract with the [collection combinators](#finite-collection-combinators).

#### Publishing a site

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

#### Choosing one branch

Reuse the [borrowed predicate](#borrowing-errors-and-worker-boundaries). The
borrow ends before a branch takes ownership. Forward the original code tag.
Filtering can use the same borrowed check to [keep the original match][Keep the original match].

```text
BranchHandlers<P, Yes, No>                 Validate<P, MakeError>

          +-- true  --> Yes(input)                   +-- true  --> Ok(input)
P(&input) +-- false --> No(input)          P(&input) +-- false --> raise(MakeError(input))
          +-- error --> Err(e)                       +-- error --> Err(e)
```

In the [document example](../crates/main/cgp-handler-extra/examples/branch.rs),
`Ready` borrows the document once. Only `Publish` or `Review` takes ownership.
Both handle the same input and return the same output type under the original
tag. [A predicate error skips both][Propagate a routing error]. [The selected branch's result passes through
unchanged][Route an item to one handler], including an error. There is no fallback or executor binding.

A [stream map][Bound outstanding map items] can select a handler per item and
count the call until it delivers the result. The proposed router would
[pause intake at a full output][Pause intake at a full output] by awaiting the chosen send. The caller owns admission
and cancellation. [Dropping a call during the predicate releases the input][Abandon a pending decision].
After dispatch, recovery depends on the selected handler. The
[publishing review](#publish-into-a-stream-or-router) traces a blocked send.

Check `Send` on the complete future. The [branch tests](../crates/main/cgp-handler-extra/tests/branch.rs)
use a non-`Send` tag that selects providers without entering their futures.

Adapt a handler over `&T` with `PromoteRef<H>`. For a pure `Computer` over
`&T` returning `bool`, use `PromoteRef<Promote<PromoteAsync<C>>>`. Both
forms work with the same predicate bound.

#### Validating before a pipe continues

`Validate<P, MakeError>` uses `BranchHandlers` with upstream `ReturnInput`
on success to [pass the input unchanged][Pass an accepted item unchanged]. On rejection, a private handler passes the original tag and
owned input to the synchronous `MakeError` computer. The context converts
its output through `CanRaiseError`. [A predicate error skips both branches][Distinguish a failed check from rejection].
The [pipe test](../crates/main/cgp-handler-extra/tests/validate.rs) shows that
[either error stops the next handler][Return a validation error].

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

#### Dispatch by variant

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

#### Conversion and error lifting

Three proposed adapters cover conversion and error lifting.
`ConvertTo<T>` would use `Into<T>`. `TryConvertTo<T>` would use `TryInto<T>`
and propagate conversion failure as an application error. `RaiseResult<C>`
would adapt a synchronous computer returning `Result<T, SourceError>` by
raising the cause through `CanRaiseError<SourceError>`. Use [CGP promotion](#adapting-a-computation-to-a-handler)
directly when the error already matches.

## Finite collection combinators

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

### Shared execution for finite inputs

A completion [frees a slot for another call][Refill an ordered batch on completion].
With two slots and a slow first call, the second slot can process every
remaining input. The collector retains those results for the final report,
so storage can grow with the entire batch. [Ordered delivery][Collect results in input order] · [Stopping collection][Stop an ordered batch]

Finite inputs are adapted once to a stream. All three stages share the
[bounded dispatcher](../crates/main/cgp-concurrency/src/stream.rs) with live maps.
The [batch collector](../crates/main/cgp-concurrency/src/batch/mod.rs) keeps each
result at its input position and returns the ordered vector after the source drains.
The collector [stops polling the source at its first end signal][Stop reading at end of input].
An [empty source][Complete an empty report] completes on that poll. Ordered selection
[removes only skips][Preserve ordered selections], keeping errors and selected empty values in place.
Each public combinator reads its limit once using its own stage type as the key.
It passes the resolved limit and inputs to the shared implementation. The executor
carries the code tag as a type parameter and constructs its marker at dispatch. This keeps
[the batch future transferable when the tag alone is non-`Send`][Keep a selection tag local]. A handler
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

### Borrowing, errors and worker boundaries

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
check `Keep<P>` on Tokio and Smol. [A worker can own a `Cell<u8>`][Allow exclusive access on workers] when the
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

### Combining inputs, searching and running effects

[`Fold` and `Reduce`](../crates/main/cgp-handler-extra/examples/accumulate.rs)
implement `Handler` in `cgp-handler-extra`. [Each awaits one step before reading
the next item][Read one item per fold step] and constructs the original command marker at dispatch. A tag
can be non-`Send` when the step future leaves the marker behind. The
[downstream job tests](../crates/tests/cgp-concurrency-tests/tests/facade/accumulate.rs)
check transfer of the whole operation.

For a stream `S` of items `T`, the `stream` module’s wired handlers take `I = S`.
The crate-root compatibility bindings accept iterables and `StreamInput<S>`. The seed and
step arguments are ordinary Rust pairs.

| Provider | Call input | Operation per step | Call result |
| --- | --- | --- | --- |
| `Fold<H>` | `(A, I)` | Combine `(A, T)` into the next `A` | `Result<A, E>`. [Return the seed on empty input][Fold or reduce an empty stream]. |
| `Reduce<H>` | `I` | [Start with the first item][Start a summary from the first item] and combine each `(T, T)` into the next `T` | `Result<Option<T>, E>`. Return `None` on empty input. |
| `Find<P>` | `I` | Borrow each item until a match | `Result<Option<T>, E>`. Move out the first match or return `None`. |
| `Any<P>`, `All<P>` | `I` | Borrow each item until the answer is known | `Result<bool, E>`. [On empty input return false for `Any` and true for `All`][Search empty input]. |

Each provider stops reading at the first step error. A borrowed source
keeps its unread tail. [Dropping the fold][Release a pending summary] releases its accumulator, the current step
and any unread items it owns.
For example, the publication summary passes the filter stream and its seed
directly to `Fold<Count>`. The fold calls `Count` on
`(Summary, Result<Document, E>)`. [An item error can increment the summary][Handle errors supplied as data].
An error returned by `Count` itself [stops the fold before the next read][Stop on a summary step error].

The [ordered searches](../crates/main/cgp-handler-extra/examples/search.rs) share
one loop. `Find` moves out the first match, `Any` tests whether a match exists
and `All` looks for a rejection. Each call passes the original tag, awaits
[one borrowed predicate at a time][Interrupt a pending search] and stops on [the first decisive
answer][Stop at the decisive item] or [a predicate error][Stop a search on error]. At [end of input][Finish a search with no early decision],
the absence of a decision means no match for `Find`, false for `Any` and true for `All`. The [publishing tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/search.rs)
reuse the predicate from `Filter` inline and run whole searches as local or
worker jobs. Mapping first would visit items the caller expects to leave unread.
Any future concurrent search needs an explicit rule for speculative work,
error precedence and cleanup.

The examples compose existing operations to process log files.

| Operation | Composition |
| --- | --- |
| `Zip` | [Pair streams by position][Pair equal-length inputs] until the shorter one ends. For exact-size inputs the caller can [reject a length mismatch][Reject unequal input lengths] before reading either side. |
| `FlatMap` | [Expand each ready log into a stream of lines][Expand log files into lines]. [Use the ordered collector before expansion][Keep expanded results in file order] for an input-ordered report. |
| `Partition` | Map each item to its decision, then collect two ordered groups and [report failures by input position][Preserve original positions when grouping items]. |
| `ForEach` | [Map a unit-returning handler and report failures by input position][Trace notification failures]. |

## Stream inputs

A multi-item pipeline consumes a native `Stream<Item = Input>`. Each item is
one invocation under the stage’s code tag. An array, batch or graph request
can be a single item. Use `stream::once(batch)` for one batch and
`stream::iter(batches)` to supply several. A live source can stay open
between requests. The caller owns polling and may pass a pinned borrow.
[New input wakes the waiting reader][Wake a waiting stream reader]. For a [source with both interfaces][Choose how to read a dual source],
use the stream entry point to select streaming over default iteration.

Keep one copy of the array when adapting owned input. Count the input in
the [pass-through stream’s total size][Avoid duplicate array storage]. For a [fold][Bound array storage for a fold], compare the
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
item. [Dropping before that poll][Release an unread pipeline] drops the source and plan without attaching.
[Call a named source’s `IntoStream::into_stream` once at entry][Connect a custom stage]. In #27,
custom computers received the input during construction and converted their
output with `IntoStream`. Port these stages to prepare from `()` or the
preceding stage and implement `AttachStream<S>` for the prepared output.
Map stages accept `S: Stream` under the same contract.

A live `Map` [reads its limit at construction][Fix the stream limit at setup], [binds the executor on first
poll][Wait for demand] and holds each slot from admission until delivery, skip or disposal.
Errors are items. Closing the source drains admitted calls. Pausing the
consumer pauses admission. Dropping
a borrowed `next()` leaves the map resumable. Dropping the map releases its
input and inline futures and requests abort of outstanding spawned tasks.
Each map in a pipe has its own limit. With `UseContext`, the prelude’s ready and
ordered forms look up the same `HasField<Stage>` the application implements.
The crate-root collector uses the corresponding crate-root map key.
Ordered batch collection enumerates at
entry and stores ready results by position while continuing to admit work.

### One pipeline for a live feed and a report

The [HTTP report](../crates/tests/cgp-concurrency-tests/examples/http_logs/main.rs)
uses the same tagged item handlers for a finite window and for a live feed.
The [command](../crates/tests/cgp-concurrency-tests/examples/http_logs/command.rs)
opens its source once, maps records under the measurement tag, then folds the
delivered outcomes with the caller's seed.

### Where to compose

Start with one map around an ordinary per-item pipe. Use two maps when the
stages need independent limits or an intermediate result matters. A caller
can also [put a Rust adapter between maps][Read and compose a live output stream] without naming its type.

```rust
type Decode = ComposeHandlers<ReadLine, Parse>;
let requests = Map::<Decode>::stream(&app, tag, lines);
let samples = Map::<ToSample>::stream(&app, tag, requests.take(1000));
```

Here `ToSample` receives each `Result<Request, Issue>` and decides how to
handle a decode failure. Without the cutoff the one-map and two-map versions
produced the same report on the fixture. Admission, order, task count and
side effects can differ. Name the two stages with `PipeHandlers` when the
intermediate stream stays inside CGP.

For finite iterables, `Samples::compute_async` still collects an ordered
vector. Pass `stream::iter(items)` to `stream` for incremental output.

### Build once and handle each item

The identity stage lets us measure source setup directly. Its first item needs no heap allocation for the owned native source exercised by the test. [Source storage requirement][Avoid extra storage when adapting a source]

The caller can prepare a pipeline before input arrives. The first read attaches the source, even if that read must wait. [Source attachment requirement][Attach the source on first poll] · [Live log use case](REQUIREMENTS.md#need-open-stream "Addresses")

1. **Build.** `Pipeline::stream(&app, tag, source)` runs the first computer
   with `()` and passes its prepared output to the next. Stages can borrow the
   application and read configuration, such as a map's limit. The returned
   stream holds the source separately.
2. **Attach.** The first poll calls [`AttachStream::attach`](../crates/main/cgp-handler-extra/src/stream.rs)
   once, even when the source is pending. A composed stage attaches its
   predecessor before applying its Rust adapter. Dropping the output before its
   first poll releases the stages and source without attaching them.
3. **Hand off a native stream.** [Callers can pass the stream directly][Accept a native stream] to a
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

### What the Rust 1.89 experiments changed

A separate downstream test crate exercised these alternatives in a temporary
workspace. Repeat the [checks](TESTING.md#stream-verification) in the repository
before stabilizing the API.

**Select the input explicitly.** Rust rejected overlapping iterable and
stream implementations of `Fold` with E0119. Use the single-field wrapper
`pub struct StreamInput<S>(pub S)` and leave `IntoIterator` unimplemented on
it. In the test, one type supported both protocols with different values.
[The crate-root compatibility binding selects iteration for plain input and polling for wrapped input][Preserve iterable imports].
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
[Report across executors](REQUIREMENTS.md#need-execution-placement "Addresses")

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

### Bind a value to its context

An application can [select a command by tag][Dispatch a pipeline by its code tag] and use another tag for its stages.
The compiler [checks the selected command’s inputs and results][Check the types selected by a tag].

The prototype's `Bound<'a, App, Code, Value>` borrowed the application and
retained the tag while `through` changed the value. It also supported
`handle`, `map_value` and `into_inner`. This let a caller reuse the binding across a sequence of ad hoc calls.
Stream construction and named reports use the application’s existing handler wiring.

### Admission, errors and drop

[Map construction](../crates/main/cgp-concurrency/src/stream.rs) reads the
[positive map limit](#choosing-a-map-limit) once. On first poll, the map attaches
its predecessor and calls the private [`BindBranches`](../crates/main/cgp-concurrency/src/executor/context.rs)
once. Each admission passes a copy of the reference or shared handle to
[`StartBranch`](../crates/main/cgp-concurrency/src/executor/mod.rs) for the
application's existing `Handler<App, Code, Item>` wiring. Inline
work shares a borrow. [Local and worker tasks share one application clone][Bound application copies] through
`Rc` or `Arc`. [The source stays with the caller][Keep a borrowed source with the caller] and can borrow even on a worker
map. Local submissions own their inputs. [Require `SendHandler` and transferable
data at worker submission][Require transferable worker inputs]. The downstream log pipe ran inline and on Tokio
and Smol local and worker executors. It kept the source and fold in the
calling task, including when parsing happened on workers.

**Worker setup.** Reuse the [existing executor wiring](#how-handlers-run).
Select `WorkerExecution` for `AsyncExecutorComponent`. The test bound
`RuntimeTypeProviderComponent` to `UseType<R>`, exposed the executor through
`HasRuntime`, bound `TaskSpawnerComponent` to `UseRuntime` and raised
`TaskFailure` into the application error. The worker application must be `Clone` and
`Send + Sync + 'static`. Submitted items, outputs and errors must be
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

The existing [batch loop](../crates/main/cgp-concurrency/src/batch/mod.rs) refills
on completion and stores results in input order. For streams, start with
`futures_util`'s `buffer_unordered` over one dispatch future per item. It polls
up to the positive stage limit and [yields ready results in observed completion
order][Deliver ready map results]. Filters use the same dispatcher to [deliver matches and errors][Deliver ready matches and errors]. Ties have no specified order.

| Event | Stream map contract |
| --- | --- |
| Input admitted | [Reserve one slot immediately][Bound outstanding map items]. Jobs waiting to start, running calls and results waiting for delivery share the limit. [A skip, delivery or disposal frees the slot][Free capacity on a skip]. |
| Handler finishes | [Yield one `Result`][Handle each accepted item once]. Include raised task failures as item errors. [Continue after an error][Continue after an item error]. Completed but unconsumed results still count. |
| Consumer pauses | Stop reading when full. Inline calls need polling to progress. Submitted tasks can finish while the consumer waits. |
| Source closes | [Drain admitted calls][Drain a mapped stream] and deliver remaining results before ending. |
| A limiting adapter returns `None` | [Its owner can still hold the underlying map, inputs, results and tasks][Keep pending work after a preview]. |
| Caller drops a pending borrowed `next()` | [Keep the stream resumable][Resume an interrupted stream read], including work already admitted. |
| Caller drops the stream | [Stop intake][Stop a mapped stream], release owned input and retained results, drop inline futures and request abort of outstanding tasks. Spawned cleanup can finish later. Delivered values stay with the caller. |

On both runtimes, a retained `take(1)` kept a blocked worker task alive
even after `next()` returned `None`. Dropping the owning adapter released
the map and requested abort. If the adapter borrows a pinned map, the caller
can resume the map or drop its owner. For a stack-pinned map, end the scope
of the storage to release it. Dropping a temporary pin handle leaves it alive.

An inline call only progresses when polled. A consumer waiting for another
inline item's side effect before polling again can stall. Use a separate
producer when work must progress independently of demand.

A stream fold [yields during long runs][Yield during long folds] by counting completed steps against a private budget. When it
exhausts the budget, it wakes the caller and returns `Pending` before the
next read. Dropping the fold at that point leaves a borrowed stream at its
first unread item. The [yield tests](../crates/tests/cgp-concurrency-tests/tests/facade/accumulate/yielding.rs)
exercise resumption and cancellation on 16,384 always-ready items, which the
original loop consumed in one poll. The [verification plan](TESTING.md#stream-verification)
calls for measuring the cost of these yields.

The bounded dispatcher budgets source reads and result delivery so [long runs of skips yield][Yield during long runs of skips]. A long
[ready ordered collection][Interrupt an ordered report] or a filter scanning skips wakes the caller and
returns `Pending`. Dropping it releases admitted work. A borrowed source
remains positioned after the last admission. A decisive sequential search
leaves it immediately after the deciding item. An [interrupted search][Interrupt a ready search]
leaves it after the last item checked.

Each nested map owns its limit. This bounds item counts within a stage.
Account separately for source buffers, downstream storage and item sizes.
A report over an open feed needs a policy for retiring old buckets. Explicit
cancellation with an awaitable shutdown belongs to the connection design.
See the [stream checks](TESTING.md#stream-verification).

## Extending beyond finite batches

Keep the finite filter APIs unchanged. The [publishing checks](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs)
use both public filters with the same `Publish` tag. The predicate borrows a
document across an await. A match moves the document into the ordered vector,
a rejection contributes nothing and a failure contributes its error. Each
completion frees a `map_limit` slot even if the vector still holds the result.

### Hand a completed batch to a bounded receiver

The publisher awaits `Filter<PromoteRef<Publishable>>` and sends each
`Result<Document, E>` in order. In the capacity-one check, the queue owns
the first match, the blocked send owns the second and the publisher's iterator
owns an error and a final match. Closing the `async_channel` receiver wakes
the send and [returns the unsent match to the publisher][Recover an unsent item]. The receiver can
still drain the first match. The publisher can recover or drop the unsent
match and the untouched tail.

This recovery path depends on awaiting the failed send. [Dropping the send
future][Release undelivered items] gives the caller no returned value. The [proposed connection shutdown contract](#shutdown-of-a-bounded-connection)
applies when a connection owns the queue and both stages.
Queue capacity cannot limit a vector the publisher already built. To pause
intake earlier, feed smaller batches or hand off individual results.

### Stop consuming a stream of batches

A caller can take finite batches from an open input, run
`FilterMap<Keep<PromoteRef<Publishable>>>` on each and iterate its results.
In the check, the consumer receives a match and an error. The rejected and
failed documents have already dropped. While the consumer pauses, the
iterator still owns the last match. [Dropping the stream releases that match][Release an unfinished batch]
and closes the sole input receiver. The delivered document stays with the
caller. No predicate is running at this point. For drop during a batch, the
[executor checks](../crates/tests/cgp-concurrency-tests/tests/dispatch/executor/combinators.rs)
cover retained results, a pending call and unread input.

Both callers choose inline execution. The stream check uses local `Rc`
titles. Moving work to a worker requires checking the owned item operation
at the [worker boundary](#borrowing-errors-and-worker-boundaries). Sending a
result across threads separately requires a transferable payload.

### Publish into a stream or router

A stream map and a router can reuse the article handlers from the
[site publisher](#publishing-a-site) under the same `Publish` tag.
The application passes the first approved revision from `Find` to `Validate`.
The validation predicate borrows the revision. Rejection consumes it and
keeps only the revision ID and reason. A predicate error bypasses rejection
and drops the revision. Dropping the inline call during validation also
releases the revision. Acceptance moves it intact to `BranchHandlers`.

The caller chooses execution. Worker dispatch requires `Send` on the
complete submitted future and on values transferred across threads.

**Live preview.** [`FilterMap<PublishArticle>` delivers each page or issue][Select or transform matches]
as it becomes ready and releases each skip. The finite section report uses
the same article handler and retains input order. A page or issue waiting
for delivery still occupies its slot.

**Later handoff.** If the map sends directly to a full queue, the pending send keeps
that slot until enqueue or disposal. If a separate producer takes the
result first, count its pending send separately. That producer [waits for the send before taking another result][Pause a producer with a result waiting].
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

**Router.** The proposed router uses [dedicated queues][Give the router dedicated outputs]
for Markdown and plain text. The caller keeps the receivers and gives the
router the only sending endpoints. Releasing them lets both readers reach
the end without closing any unrelated writer's queue. A receiver can
still refuse new sends. The router selects once and awaits that send before
reading again. A full Markdown queue leaves one revision waiting while the
plain-text consumer can drain its queue.
For keyed routing, [keep the same destination for each key][Keep a key on one output]. One send
at a time preserves [arrival order within each output][Keep each output in arrival order], even across keys.

The router owns the revision during selection and until the selected queue accepts it.
[Successful enqueue transfers ownership to the destination][Deliver each item to its selected output].
Even if the router stops before the caller observes success, the receiver
can still read that revision exactly once.

| What happens before acceptance | What the router does |
| --- | --- |
| [The predicate fails][Report a routing check failure] | Stop before dispatch. Return the original revision with the predicate error and leave the next input unread. |
| [The destination closes][Report destination closure] | Return the original revision with the closure error. Leave the next input unread. |
| [The caller cancels or drops the router owner][Account for a router item at shutdown] | Release the waiting revision once without returning or sending it. Leave the next input unread. |
| [The input producer finishes normally][Drain routed outputs after input closes] | Wait for space, finish the send and route any buffered input before stopping. |

[Settle a pending send once][Resolve a send during shutdown]. An accepted item stays in the output.
Before acceptance, record either closure or cancellation first. Closure
reserves the item for the caller even if cancellation arrives before the
caller collects it. Cancellation releases the item and a later close cannot
return it. Dropping the owner releases an uncollected return.

On every exit the router closes its outputs to new sends. Each reader can
[drain accepted revisions in order and observe the end][Drain outputs after the router stops].
This lets readers finish even when the caller abandons the router.

The [delivery tests](../crates/tests/cgp-concurrency-tests/tests/dispatch/input_combinators/publishing.rs)
show recovery and release for a single send. The site's `Issue` carries
only an ID and a reason. Both predicate and destination errors must also
carry the unsent revision so the caller can decide whether to retry.

### Admit individual stream items

A stream can run `Keep<P>` or the handler inside `FilterMap<H>` under the
original tag. The [handoff test](../crates/main/cgp-concurrency/src/executor/tests.rs)
shows why delivery matters. Selection finishes and releases its context,
but a blocked send still owns the match.

A map delivers `Ok(None)` as an item. The stream filter releases a
skip when it observes it. A match or error waiting for delivery still
occupies one slot. Attach positions before filtering when the caller needs
source indices or wants to restore input order after completion-order delivery.

When connecting stages, **bound both queued work and undelivered results**. The
application sets positive limits per connection and map stage. Count items,
including errors. A byte limit would also need bounds on individual payloads.

**[Bounded connections][Bound the queue between stages]** would release one
queue slot when a receiver takes an item. A blocked producer must stop reading
upstream. Count any item it already holds separately.

```text
producer             queue (capacity 1)       stream map (limit 2)
D waiting to send -> C queued            ->   A running
                                              B finished, waiting for delivery
```

**[Stream maps][Bound outstanding map items]** reserve room for each result
when admitting its input. Keep that slot until delivery, skip or disposal.

```text
queued items                                  <= connection capacity
waiting to start + running + retained results <= stream map limit
```

Here B finishing frees no admission capacity. Once B is delivered, the next
poll can take C, which lets the producer enqueue D. Deliver ready results so B can
pass A. Any future input-ordered mode must count results waiting for earlier
items against the same limit.

The example holds at most four items across these stages. With several
producers, also bound pending sends or reserve capacity before reading.
Include any prefetch or intermediate buffers in the accounting. [Each stage
owns its limit][Bound adjacent stages independently]. Values already delivered to the caller leave that budget.

### Shutdown of a bounded connection

The proposed connection owns its queue and both stages. On normal input
closure, [hand off every accepted item in enqueue order][Finish a bounded connection].
A downstream map can [deliver B before A][Deliver ready map results] even
when it received A first. [A merge preserves each feed's emitted order][Drain feeds independently].
Report success after delivery and both stage exits. [Unread output keeps
the wait pending][Stop waiting for unread output]. Keep polling the reader
during normal shutdown. A caller that wants no more results can cancel
and await both exits without reading again. Cancellation releases any
unread result still owned by the connection.

If [producer failure][Release pending work after producer failure] starts shutdown, stop
intake and stop the consumer. Release the internal queue, unfinished calls
and retained results. An individual item error can still travel downstream
as data and [leave the connection open][Continue past a connected item error].

If the consumer starts shutdown by failing or by finishing with work
outstanding, wake the producer and [discard the abandoned queue][Recover from an abandoned connection].
Awaiting the failed send returns its unsent item. Dropping the send releases it.
If [early success][Report early consumer exit] starts shutdown, record downstream closure before
waking the producer. A failed send during cleanup cannot replace it.

The owner records one cause before signalling shutdown. A stage error,
early consumer exit with outstanding input or explicit cancellation can
start shutdown. Later events cannot replace that cause. Return it after
both owned stages exit, preserving the original error on failure.
The owner retains that outcome across an [interrupted shutdown wait][Resume a connection shutdown wait].
Dropping a borrowed wait leaves shutdown in effect. A later wait on the
same owner can collect the outcome once without restarting either stage.

If cancellation starts shutdown, stop intake and wake blocked sends and receives.
In the example above, release the running call A, retained result B, queued
item C and pending send D. This frees both map slots and the queue slot.
The next item, E, stays unread. On every shutdown path, readers keep records
already received and caller-owned destinations keep records already accepted.
[Dropping a borrowed read leaves the connection resumable][Resume a connection read]. [Dropping its owner
releases inline work and requests abort of spawned work][Release a dropped connection]. A dropped nested map’s
spawned calls finish cleanup as their executor runs.
[Normal drain][Finish a bounded connection] · [Peer shutdown][Wake the peer after a stage fails] · [Cancellation][Stop a blocked connection] · [Item ownership][Account for items after cancellation] · [Failure precedence][Report the first terminal cause]

### Worker pool ownership

All submitters [share each worker’s queue limit][Share admission capacity]. [Taking a job frees
one slot][Free a queue slot when a worker takes a job], so another job can
queue while that worker runs. Track running work separately. For unkeyed
jobs, [rotate among queues with space][Choose a worker with room]. A [keyed submission][Keep a key on its assigned worker]
waits for its assigned worker even when a peer has space.

| When submission ends | Who owns the job |
| --- | --- |
| [The caller withdraws before acceptance][Withdraw a waiting job] | Release the pending job once. It never starts. |
| [The pool refuses the job][Refuse waiting jobs on closure] | Return the original job with the refusal. It never starts. |
| [The queue accepts the job][Account for every accepted pool job] | The pool owns it, even if the caller has yet to observe acceptance. Graceful closure drains queued and running jobs with one outcome each. |

Submission and waiting for an outcome have separate lifetimes. [A submitter
can leave][Keep accepted jobs when a submitter leaves] while another caller
waits for the result. [An error or an unwinding panic][Isolate a failed pool job]
ends only that job. Once it exits, the next job for its key can start in
[acceptance order][Serialize jobs for the same key]. [Other workers continue
independently throughout][Keep unrelated jobs moving].

[Dropping the pool owner][Stop work when the pool owner is dropped] stops
admission and wakes waiting submitters with their jobs. Cancel accepted
jobs still in queues without starting them and request a stop for running
jobs. Retained waiters can collect one outcome per accepted job. Keep
published results intact. A running job may finish before it stops, so
publish its actual outcome after exit. Dropping the owner cannot wait
for that cleanup.

### Observing stream progress

The proposed monitor separates [queue depth and blocked sends][Identify which limit stopped intake]
from map slots. An admitted job can be waiting to start, running or holding a
result for delivery. Each occupies one slot. This explains why intake can
pause even with no jobs running.

Count [completion][Remove exited jobs from running counts] when a handler
returns a value or item error. A panic can yield a delivered task error
without a completion. A completed result can be discarded before delivery.
Count [admissions][Count each admission once] at the stage boundary. Record
one [delivery][Account for every delivery] for a value or error handed on,
one [skip][Count intentional skips separately] when selection intentionally
omits an item, or one [discard][Account for discarded work] when shutdown
releases an item still owned by the stage. After cleanup these three counts
sum to admissions. A plain map has zero skips. A blocked upstream send has
yet to enter this stage.

Keep [counts][Isolate application counts] and [trace filters][Control diagnostics per application] local to the application. Observe
[existing admission and delivery decisions][Observe a run without changing its results] without advancing the source
or taking ownership of results. Leave [shutdown and cleanup][Preserve cleanup under observation] with the
same owners. Disabled observation must preserve [zero-allocation paths][Preserve zero-allocation workloads with observation disabled].
Carry [run, stage and item identity][Locate a failure across tasks] across task boundaries. Default HTTP
events [omit the raw log line][Exclude raw log entries by default]. [End the run
trace once][Close each trace once] on success, failure, explicit cancellation
or owner drop. A later drop or cleanup event cannot end the same trace again.

### Work across service instances

These proposed contracts leave the transport, membership service and
partition authority open. Each service must expose enough information
for a caller to decide whether another attempt would be safe.

**Remote requests.** Distinguish an [unknown route][Report where dispatch failed] from [failure
before sending to a known destination][Identify an unsent request]. After sending, correlate replies
by request ID and destination.

| Reply | What the caller knows |
| --- | --- |
| [Refusal][Recognize a remote refusal] | The service neither accepted nor performed the work. |
| [Receipt][Distinguish acceptance from completion] | The service accepted the request. A completion reply establishes the result, which can include an application error. |
| [Missing reply][Report an uncertain remote outcome] | With neither receipt nor result, acceptance is unknown. With a receipt, only completion is unknown. |

[Repeat the same request by ID][Retry a remote request safely] only within the destination’s stated
guarantee. Otherwise [return the uncertainty without automatic retry][Avoid an unsafe retry].

**Worker loss.** Gateways [select workers with space][Choose an available remote worker] and [skip a
departed worker][Skip a departed worker] until it rejoins. A [shared admission decision][Enforce a shared worker limit] prevents
two gateways from claiming the last slot. Keep the job ID usable through a
surviving gateway. [Lookup preserves confirmed acceptance][Account for a job after worker loss] and returns
the recorded result or an explicit indication that completion is unknown.
Neither lookup nor worker loss [automatically resubmits a job][Avoid duplicate work after worker loss].

**Moving a key.** Use the [same assignment across gateways][Agree on a key’s owner]. During
handoff, [hold the next job][Preserve key order during handoff] until the earlier outcome is settled.
If completion is unknown, the job keeps waiting. Only [the new owner][Protect the new owner’s result]
can commit the next result. [Unaffected partitions][Keep other keys moving] can keep running.

### Durable queue recovery

The proposed queue hands a work item to one consumer at a time. The
application selects a queue provider through its CGP context and supplies
the destination that records the effect. The provider owns persistence,
claim coordination and recovery with storage intact. The portable operations
need no embedded broker or storage engine.

An item ID, a receipt and a claim answer different questions.

| What the caller holds | What it establishes |
| --- | --- |
| Item ID chosen before submission | Which logical item to look up after a lost reply and which effect the destination should recognize on redelivery. |
| [Acceptance receipt][Recover an acknowledged item] | The queue has stored the item durably and taken responsibility for it. The producer can release its copy. |
| [Delivery claim][Claim an item for processing] | Which consumer attempt can renew, release or confirm the item until expiry. Redelivery issues a fresh claim. |

[Refusal returns the item. A lost reply leaves acceptance uncertain][Distinguish refusal from uncertain acceptance].
Keep the ID and contents until the producer can [recover the receipt][Resolve a lost queue receipt].
During the provider's stated retention window, the same submission resolves
to the original receipt, even after confirmation. [Different contents under
that ID conflict][Reject conflicting queue submissions]. Outside the window
leave unresolved work with the caller for reconciliation.

**Capacity.** A worker's local queue frees a slot on take. A durable queue
still owes the item while a consumer holds it. Count ready, delayed and
claimed items against [one shared limit][Share queue capacity across producers].
Bound [active claims][Bound active deliveries] and [item size][Limit the size of a queued item]
separately. Renewing a claim or changing delivery attempts consumes no
extra outstanding slot. Confirmation or a durable move to failed work
releases it once.

**Processing.** Delivery is at least once. A consumer records the effect
before [confirming processing][Retire confirmed work]. If it crashes in
between, the next attempt can [receive the same ID][Recognize a redelivered item].
Use an idempotent destination or atomically record the ID with the effect.
Only the current claim can change the item. [Reject stale attempts][Reject an expired delivery claim]
and treat a repeated confirmation of the successful attempt as the same
confirmation. Claims protect queue state. They cannot undo external writes.

**Recovery.** [Stop taking claims][Stop a queue consumer safely] before
draining or giving up active work. Expiry frees the claim. Each delivery
counts toward the attempt limit, including an attempt that expires.
[Delay retries within an attempt limit][Bound delivery retries] and let
[independent work proceed][Allow independent deliveries to finish out of order].
Preserve [failed items and their causes][Preserve failed queue items]
separately. [Deliberate replay][Replay a failed queue item] needs space,
starts a new attempt budget and keeps the logical ID. Retain the failed
record until the queue accepts the replay. [Queue counts and age][Inspect outstanding queue work]
let the caller see the backlog without claiming work.

## Extending the design

The facade and portable runtime are `no_std`. Adapters may use `std`. The facade builds with
neither, either, or both runtime features. All crates forbid unsafe code. Bare-metal support
requires a compatible dependency chain and a successful target build.

Add a portable operation when a public feature needs it and both adapters can honor its
contract. Leave storage to the provider. When a contract changes,
update the public guide and verify the behavior through the facade. Exercise a replaceable
component with a second representation. [Verification](TESTING.md#verification)

[Abandon a pending decision]: REQUIREMENTS.md#req-abandon-a-pending-decision "Realizes"
[Abort one task in isolation]: REQUIREMENTS.md#req-abort-one-task-in-isolation "Realizes"
[Accept a native stream]: REQUIREMENTS.md#req-accept-a-native-stream "Realizes"
[Accept an empty group]: REQUIREMENTS.md#req-accept-an-empty-group "Realizes"
[Account for a job after worker loss]: REQUIREMENTS.md#req-account-for-a-job-after-worker-loss "Realizes"
[Account for a router item at shutdown]: REQUIREMENTS.md#req-account-for-a-router-item-at-shutdown "Realizes"
[Account for discarded work]: REQUIREMENTS.md#req-account-for-discarded-work "Realizes"
[Account for every accepted pool job]: REQUIREMENTS.md#req-account-for-every-accepted-pool-job "Realizes"
[Account for every delivery]: REQUIREMENTS.md#req-account-for-every-delivery "Realizes"
[Account for items after cancellation]: REQUIREMENTS.md#req-account-for-items-after-cancellation "Realizes"
[Agree on a key’s owner]: REQUIREMENTS.md#req-agree-on-a-keys-owner "Realizes"
[Allow a renamed dependency]: REQUIREMENTS.md#req-allow-a-renamed-dependency "Realizes"
[Allow exclusive access on workers]: REQUIREMENTS.md#req-allow-exclusive-access-on-workers "Realizes"
[Allow independent deliveries to finish out of order]: REQUIREMENTS.md#req-allow-independent-deliveries-to-finish-out-of-order "Realizes"
[Attach the source on first poll]: REQUIREMENTS.md#req-attach-the-source-on-first-poll "Realizes"
[Avoid an unsafe retry]: REQUIREMENTS.md#req-avoid-an-unsafe-retry "Realizes"
[Avoid duplicate array storage]: REQUIREMENTS.md#req-avoid-duplicate-array-storage "Realizes"
[Avoid duplicate work after worker loss]: REQUIREMENTS.md#req-avoid-duplicate-work-after-worker-loss "Realizes"
[Avoid extra storage when adapting a source]: REQUIREMENTS.md#req-avoid-extra-storage-when-adapting-a-source "Realizes"
[Await a cancelled graph]: REQUIREMENTS.md#req-await-a-cancelled-graph "Realizes"
[Await a running blocking call]: REQUIREMENTS.md#req-await-a-running-blocking-call "Realizes"
[Bound active deliveries]: REQUIREMENTS.md#req-bound-active-deliveries "Realizes"
[Bound adjacent stages independently]: REQUIREMENTS.md#req-bound-adjacent-stages-independently "Realizes"
[Bound application copies]: REQUIREMENTS.md#req-bound-application-copies "Realizes"
[Bound array storage for a fold]: REQUIREMENTS.md#req-bound-array-storage-for-a-fold "Realizes"
[Bound blocking pool occupancy]: REQUIREMENTS.md#req-bound-blocking-pool-occupancy "Realizes"
[Bound delivery retries]: REQUIREMENTS.md#req-bound-delivery-retries "Realizes"
[Bound each nested map independently]: REQUIREMENTS.md#req-bound-each-nested-map-independently "Realizes"
[Bound graph requests and steps independently]: REQUIREMENTS.md#req-bound-graph-requests-and-steps-independently "Realizes"
[Bound outstanding map items]: REQUIREMENTS.md#req-stream-limit "Realizes"
[Bound the queue between stages]: REQUIREMENTS.md#req-bound-the-queue-between-stages "Realizes"
[Bound the size of an inline join]: REQUIREMENTS.md#req-bound-the-size-of-an-inline-join "Realizes"
[Cancel a graph scope]: REQUIREMENTS.md#req-cancel-a-graph-scope "Realizes"
[Cancel a task and resume a wait]: REQUIREMENTS.md#req-cancel-a-task-and-resume-a-wait "Realizes"
[Cancel overlapping graphs together]: REQUIREMENTS.md#req-cancel-overlapping-graphs-together "Realizes"
[Cancel queued blocking work]: REQUIREMENTS.md#req-cancel-queued-blocking-work "Realizes"
[Check blocking work for transfer]: REQUIREMENTS.md#req-check-blocking-work-for-transfer "Realizes"
[Check branch inputs]: REQUIREMENTS.md#req-check-branch-inputs "Realizes"
[Check graph input types]: REQUIREMENTS.md#req-check-graph-input-types "Realizes"
[Check the types selected by a tag]: REQUIREMENTS.md#req-check-the-types-selected-by-a-tag "Realizes"
[Choose a worker with room]: REQUIREMENTS.md#req-choose-a-worker-with-room "Realizes"
[Choose an available remote worker]: REQUIREMENTS.md#req-choose-an-available-remote-worker "Realizes"
[Choose how to read a dual source]: REQUIREMENTS.md#req-choose-how-to-read-a-dual-source "Realizes"
[Choose how to stop a task]: REQUIREMENTS.md#req-choose-how-to-stop-a-task "Realizes"
[Choose steps for each request]: REQUIREMENTS.md#req-choose-steps-for-each-request "Realizes"
[Choose where to submit a group]: REQUIREMENTS.md#req-choose-where-to-submit-a-group "Realizes"
[Claim an item for processing]: REQUIREMENTS.md#req-claim-an-item-for-processing "Realizes"
[Clean up a partially accepted group]: REQUIREMENTS.md#req-clean-up-a-partially-accepted-group "Realizes"
[Close each trace once]: REQUIREMENTS.md#req-close-each-trace-once "Realizes"
[Collect each job outcome]: REQUIREMENTS.md#req-collect-each-job-outcome "Realizes"
[Collect results in input order]: REQUIREMENTS.md#req-collect-results-in-input-order "Realizes"
[Compare graph concurrency limits]: REQUIREMENTS.md#req-compare-graph-concurrency-limits "Realizes"
[Compare throughput and memory use]: REQUIREMENTS.md#req-compare-throughput-and-memory-use "Realizes"
[Complete an empty join]: REQUIREMENTS.md#req-complete-an-empty-join "Realizes"
[Complete an empty report]: REQUIREMENTS.md#req-complete-an-empty-report "Realizes"
[Connect a custom stage]: REQUIREMENTS.md#req-connect-a-custom-stage "Realizes"
[Continue after an item error]: REQUIREMENTS.md#req-continue-after-an-item-error "Realizes"
[Continue past a connected item error]: REQUIREMENTS.md#req-continue-past-a-connected-item-error "Realizes"
[Control diagnostics per application]: REQUIREMENTS.md#req-control-diagnostics-per-application "Realizes"
[Count each admission once]: REQUIREMENTS.md#req-count-each-admission-once "Realizes"
[Count intentional skips separately]: REQUIREMENTS.md#req-count-intentional-skips-separately "Realizes"
[Defer group submission]: REQUIREMENTS.md#req-defer-group-submission "Realizes"
[Deliver a ready peer]: REQUIREMENTS.md#req-deliver-a-ready-peer "Realizes"
[Deliver each item to its selected output]: REQUIREMENTS.md#req-deliver-each-item-to-its-selected-output "Realizes"
[Deliver ready map results]: REQUIREMENTS.md#req-deliver-ready-map-results "Realizes"
[Deliver ready matches and errors]: REQUIREMENTS.md#req-deliver-ready-matches-and-errors "Realizes"
[Determine when a parallel step fails]: REQUIREMENTS.md#req-determine-when-a-parallel-step-fails "Realizes"
[Dispatch a pipeline by its code tag]: REQUIREMENTS.md#req-dispatch-a-pipeline-by-its-code-tag "Realizes"
[Distinguish a failed check from rejection]: REQUIREMENTS.md#req-distinguish-a-failed-check-from-rejection "Realizes"
[Distinguish acceptance from completion]: REQUIREMENTS.md#req-distinguish-acceptance-from-completion "Realizes"
[Distinguish refusal from uncertain acceptance]: REQUIREMENTS.md#req-distinguish-refusal-from-uncertain-acceptance "Realizes"
[Distinguish task outcomes]: REQUIREMENTS.md#req-distinguish-task-outcomes "Realizes"
[Drain a graph after a task failure]: REQUIREMENTS.md#req-drain-a-graph-after-a-task-failure "Realizes"
[Drain a mapped stream]: REQUIREMENTS.md#req-stream-drain "Realizes"
[Drain accepted requests after input closes]: REQUIREMENTS.md#req-drain-accepted-requests-after-input-closes "Realizes"
[Drain active steps after failure]: REQUIREMENTS.md#req-drain-active-steps-after-failure "Realizes"
[Drain feeds independently]: REQUIREMENTS.md#req-drain-feeds-independently "Realizes"
[Drain outputs after the router stops]: REQUIREMENTS.md#req-drain-outputs-after-the-router-stops "Realizes"
[Drain routed outputs after input closes]: REQUIREMENTS.md#req-drain-routed-outputs-after-input-closes "Realizes"
[Drop a group independently]: REQUIREMENTS.md#req-drop-a-group-independently "Realizes"
[Drop a stream of active graphs]: REQUIREMENTS.md#req-drop-a-stream-of-active-graphs "Realizes"
[Enforce a shared worker limit]: REQUIREMENTS.md#req-enforce-a-shared-worker-limit "Realizes"
[Exclude raw log entries by default]: REQUIREMENTS.md#req-exclude-raw-log-entries-by-default "Realizes"
[Expand log files into lines]: REQUIREMENTS.md#req-expand-log-files-into-lines "Realizes"
[Feed typed results into the next handler]: REQUIREMENTS.md#req-feed-typed-results-into-the-next-handler "Realizes"
[Finish a bounded connection]: REQUIREMENTS.md#req-finish-a-bounded-connection "Realizes"
[Finish a search with no early decision]: REQUIREMENTS.md#req-finish-a-search-with-no-early-decision "Realizes"
[Fix the stream limit at setup]: REQUIREMENTS.md#req-fix-the-stream-limit-at-setup "Realizes"
[Fold or reduce an empty stream]: REQUIREMENTS.md#req-fold-or-reduce-an-empty-stream "Realizes"
[Free a queue slot when a worker takes a job]: REQUIREMENTS.md#req-free-a-queue-slot-when-a-worker-takes-a-job "Realizes"
[Free capacity on a skip]: REQUIREMENTS.md#req-free-capacity-on-a-skip "Realizes"
[Give the router dedicated outputs]: REQUIREMENTS.md#req-give-the-router-dedicated-outputs "Realizes"
[Handle each accepted item once]: REQUIREMENTS.md#req-handle-each-accepted-item-once "Realizes"
[Handle errors supplied as data]: REQUIREMENTS.md#req-handle-errors-supplied-as-data "Realizes"
[Hold a parent slot for a nested graph]: REQUIREMENTS.md#req-hold-a-parent-slot-for-a-nested-graph "Realizes"
[Identify an unsent request]: REQUIREMENTS.md#req-identify-an-unsent-request "Realizes"
[Identify which limit stopped intake]: REQUIREMENTS.md#req-identify-which-limit-stopped-intake "Realizes"
[Inspect outstanding queue work]: REQUIREMENTS.md#req-inspect-outstanding-queue-work "Realizes"
[Interrupt a pending search]: REQUIREMENTS.md#req-interrupt-a-pending-search "Realizes"
[Interrupt a ready search]: REQUIREMENTS.md#req-interrupt-a-ready-search "Realizes"
[Interrupt an ordered report]: REQUIREMENTS.md#req-interrupt-an-ordered-report "Realizes"
[Isolate a failed pool job]: REQUIREMENTS.md#req-isolate-a-failed-pool-job "Realizes"
[Isolate application counts]: REQUIREMENTS.md#req-isolate-application-counts "Realizes"
[Isolate overlapping graph requests]: REQUIREMENTS.md#req-isolate-overlapping-graph-requests "Realizes"
[Join results in branch order]: REQUIREMENTS.md#req-join-results-in-branch-order "Realizes"
[Keep a borrowed source with the caller]: REQUIREMENTS.md#req-keep-a-borrowed-source-with-the-caller "Realizes"
[Keep a key on its assigned worker]: REQUIREMENTS.md#req-keep-a-key-on-its-assigned-worker "Realizes"
[Keep a key on one output]: REQUIREMENTS.md#req-keep-a-key-on-one-output "Realizes"
[Keep a selection tag local]: REQUIREMENTS.md#req-keep-a-selection-tag-local "Realizes"
[Keep accepted jobs when a submitter leaves]: REQUIREMENTS.md#req-keep-accepted-jobs-when-a-submitter-leaves "Realizes"
[Keep cancellation under caller control]: REQUIREMENTS.md#req-keep-cancellation-under-caller-control "Realizes"
[Keep each output in arrival order]: REQUIREMENTS.md#req-keep-each-output-in-arrival-order "Realizes"
[Keep expanded results in file order]: REQUIREMENTS.md#req-keep-expanded-results-in-file-order "Realizes"
[Keep individual results available]: REQUIREMENTS.md#req-keep-individual-results-available "Realizes"
[Keep other keys moving]: REQUIREMENTS.md#req-keep-other-keys-moving "Realizes"
[Keep pending work after a preview]: REQUIREMENTS.md#req-keep-pending-work-after-a-preview "Realizes"
[Keep the original match]: REQUIREMENTS.md#req-keep-the-original-match "Realizes"
[Keep unrelated jobs moving]: REQUIREMENTS.md#req-keep-unrelated-jobs-moving "Realizes"
[Limit copies when starting branches]: REQUIREMENTS.md#req-limit-copies-when-starting-branches "Realizes"
[Limit the size of a queued item]: REQUIREMENTS.md#req-limit-the-size-of-a-queued-item "Realizes"
[Locate a failure across tasks]: REQUIREMENTS.md#req-locate-a-failure-across-tasks "Realizes"
[Match a direct graph call]: REQUIREMENTS.md#req-match-a-direct-graph-call "Realizes"
[Measure group overhead]: REQUIREMENTS.md#req-measure-group-overhead "Realizes"
[Measure the cost of a single graph request]: REQUIREMENTS.md#req-measure-the-cost-of-a-single-graph-request "Realizes"
[Move or share graph outputs]: REQUIREMENTS.md#req-move-or-share-graph-outputs "Realizes"
[Observe a cancellation request]: REQUIREMENTS.md#req-observe-a-cancellation-request "Realizes"
[Observe a run without changing its results]: REQUIREMENTS.md#req-observe-a-run-without-changing-its-results "Realizes"
[Offload a blocking call]: REQUIREMENTS.md#req-offload-a-blocking-call "Realizes"
[Order steps without passing data]: REQUIREMENTS.md#req-order-steps-without-passing-data "Realizes"
[Overlap independent branches]: REQUIREMENTS.md#req-overlap-independent-branches "Realizes"
[Pair equal-length inputs]: REQUIREMENTS.md#req-pair-equal-length-inputs "Realizes"
[Pass an accepted item unchanged]: REQUIREMENTS.md#req-pass-an-accepted-item-unchanged "Realizes"
[Pause a producer with a result waiting]: REQUIREMENTS.md#req-pause-a-producer-with-a-result-waiting "Realizes"
[Pause intake at a full output]: REQUIREMENTS.md#req-pause-intake-at-a-full-output "Realizes"
[Poll borrowed work inline]: REQUIREMENTS.md#req-poll-borrowed-work-inline "Realizes"
[Preserve an outcome after completion]: REQUIREMENTS.md#req-preserve-an-outcome-after-completion "Realizes"
[Preserve cleanup under observation]: REQUIREMENTS.md#req-preserve-cleanup-under-observation "Realizes"
[Preserve failed queue items]: REQUIREMENTS.md#req-preserve-failed-queue-items "Realizes"
[Preserve iterable imports]: REQUIREMENTS.md#req-preserve-iterable-imports "Realizes"
[Preserve key order during handoff]: REQUIREMENTS.md#req-preserve-key-order-during-handoff "Realizes"
[Preserve ordered selections]: REQUIREMENTS.md#req-preserve-ordered-selections "Realizes"
[Preserve original positions when grouping items]: REQUIREMENTS.md#req-preserve-original-positions-when-grouping-items "Realizes"
[Preserve the original panic]: REQUIREMENTS.md#req-preserve-the-original-panic "Realizes"
[Preserve zero-allocation workloads with observation disabled]: REQUIREMENTS.md#req-preserve-zero-allocation-workloads-with-observation-disabled "Realizes"
[Prevent a second move]: REQUIREMENTS.md#req-prevent-a-second-move "Realizes"
[Propagate a routing error]: REQUIREMENTS.md#req-propagate-a-routing-error "Realizes"
[Propagate an inline panic]: REQUIREMENTS.md#req-propagate-an-inline-panic "Realizes"
[Protect the new owner’s result]: REQUIREMENTS.md#req-protect-the-new-owners-result "Realizes"
[Read and compose a live output stream]: REQUIREMENTS.md#req-read-and-compose-a-live-output-stream "Realizes"
[Read one item per fold step]: REQUIREMENTS.md#req-read-one-item-per-fold-step "Realizes"
[Recognize a redelivered item]: REQUIREMENTS.md#req-recognize-a-redelivered-item "Realizes"
[Recognize a remote refusal]: REQUIREMENTS.md#req-recognize-a-remote-refusal "Realizes"
[Recover an acknowledged item]: REQUIREMENTS.md#req-recover-an-acknowledged-item "Realizes"
[Recover an unsent item]: REQUIREMENTS.md#req-recover-an-unsent-item "Realizes"
[Recover from an abandoned connection]: REQUIREMENTS.md#req-recover-from-an-abandoned-connection "Realizes"
[Refill an ordered batch on completion]: REQUIREMENTS.md#req-refill-an-ordered-batch-on-completion "Realizes"
[Refuse waiting jobs on closure]: REQUIREMENTS.md#req-refuse-waiting-jobs-on-closure "Realizes"
[Reject a zero blocking limit]: REQUIREMENTS.md#req-reject-a-zero-blocking-limit "Realizes"
[Reject an expired delivery claim]: REQUIREMENTS.md#req-reject-an-expired-delivery-claim "Realizes"
[Reject an incompatible execution choice]: REQUIREMENTS.md#req-reject-an-incompatible-execution-choice "Realizes"
[Reject conflicting queue submissions]: REQUIREMENTS.md#req-reject-conflicting-queue-submissions "Realizes"
[Reject incomplete graph runs]: REQUIREMENTS.md#req-reject-incomplete-graph-runs "Realizes"
[Reject invalid command references]: REQUIREMENTS.md#req-reject-invalid-command-references "Realizes"
[Reject invalid graphs before execution]: REQUIREMENTS.md#req-reject-invalid-graphs-before-execution "Realizes"
[Reject unequal input lengths]: REQUIREMENTS.md#req-reject-unequal-input-lengths "Realizes"
[Release a dropped connection]: REQUIREMENTS.md#req-release-a-dropped-connection "Realizes"
[Release a dropped graph run]: REQUIREMENTS.md#req-release-a-dropped-graph-run "Realizes"
[Release a dropped join]: REQUIREMENTS.md#req-release-a-dropped-join "Realizes"
[Release a pending summary]: REQUIREMENTS.md#req-release-a-pending-summary "Realizes"
[Release a shared result after its last read]: REQUIREMENTS.md#req-release-a-shared-result-after-its-last-read "Realizes"
[Release an unfinished batch]: REQUIREMENTS.md#req-release-an-unfinished-batch "Realizes"
[Release an unread pipeline]: REQUIREMENTS.md#req-release-an-unread-pipeline "Realizes"
[Release pending work after producer failure]: REQUIREMENTS.md#req-release-pending-work-after-producer-failure "Realizes"
[Release undelivered items]: REQUIREMENTS.md#req-release-undelivered-items "Realizes"
[Remove exited jobs from running counts]: REQUIREMENTS.md#req-remove-exited-jobs-from-running-counts "Realizes"
[Replace a group or graph runner]: REQUIREMENTS.md#req-replace-a-group-or-graph-runner "Realizes"
[Replay a failed queue item]: REQUIREMENTS.md#req-replay-a-failed-queue-item "Realizes"
[Report a routing check failure]: REQUIREMENTS.md#req-report-a-routing-check-failure "Realizes"
[Report a spawned handler failure]: REQUIREMENTS.md#req-report-a-spawned-handler-failure "Realizes"
[Report an uncertain remote outcome]: REQUIREMENTS.md#req-report-an-uncertain-remote-outcome "Realizes"
[Report destination closure]: REQUIREMENTS.md#req-report-destination-closure "Realizes"
[Report early consumer exit]: REQUIREMENTS.md#req-report-early-consumer-exit "Realizes"
[Report the first listed branch error]: REQUIREMENTS.md#req-report-the-first-listed-branch-error "Realizes"
[Report the first terminal cause]: REQUIREMENTS.md#req-report-the-first-terminal-cause "Realizes"
[Report where dispatch failed]: REQUIREMENTS.md#req-report-where-dispatch-failed "Realizes"
[Require transferable worker inputs]: REQUIREMENTS.md#req-require-transferable-worker-inputs "Realizes"
[Resolve a lost queue receipt]: REQUIREMENTS.md#req-resolve-a-lost-queue-receipt "Realizes"
[Resolve a send during shutdown]: REQUIREMENTS.md#req-resolve-a-send-during-shutdown "Realizes"
[Respect the graph step limit]: REQUIREMENTS.md#req-respect-the-graph-step-limit "Realizes"
[Resume a connection read]: REQUIREMENTS.md#req-resume-a-connection-read "Realizes"
[Resume a connection shutdown wait]: REQUIREMENTS.md#req-resume-a-connection-shutdown-wait "Realizes"
[Resume a read with active graphs]: REQUIREMENTS.md#req-resume-a-read-with-active-graphs "Realizes"
[Resume an interrupted stream read]: REQUIREMENTS.md#req-stream-resume "Realizes"
[Retire confirmed work]: REQUIREMENTS.md#req-retire-confirmed-work "Realizes"
[Retry a remote request safely]: REQUIREMENTS.md#req-retry-a-remote-request-safely "Realizes"
[Return a validation error]: REQUIREMENTS.md#req-return-a-validation-error "Realizes"
[Return requested outputs in caller order]: REQUIREMENTS.md#req-return-requested-outputs-in-caller-order "Realizes"
[Return the original file error]: REQUIREMENTS.md#req-return-the-original-file-error "Realizes"
[Reuse a graph as one operation]: REQUIREMENTS.md#req-reuse-a-graph-as-one-operation "Realizes"
[Route an item to one handler]: REQUIREMENTS.md#req-route-an-item-to-one-handler "Realizes"
[Run independent work on worker threads]: REQUIREMENTS.md#req-run-independent-work-on-worker-threads "Realizes"
[Run owned work on a local executor]: REQUIREMENTS.md#req-run-owned-work-on-a-local-executor "Realizes"
[Run separate graphs on separate workers]: REQUIREMENTS.md#req-run-separate-graphs-on-separate-workers "Realizes"
[Run unrequested steps]: REQUIREMENTS.md#req-run-unrequested-steps "Realizes"
[Search empty input]: REQUIREMENTS.md#req-search-empty-input "Realizes"
[Select graph outputs in Rust and Hypershell]: REQUIREMENTS.md#req-select-graph-outputs-in-rust-and-hypershell "Realizes"
[Select or transform matches]: REQUIREMENTS.md#req-select-or-transform-matches "Realizes"
[Serialize jobs for the same key]: REQUIREMENTS.md#req-serialize-jobs-for-the-same-key "Realizes"
[Set one limit per graph run]: REQUIREMENTS.md#req-set-one-limit-per-graph-run "Realizes"
[Share admission capacity]: REQUIREMENTS.md#req-share-admission-capacity "Realizes"
[Share queue capacity across producers]: REQUIREMENTS.md#req-share-queue-capacity-across-producers "Realizes"
[Skip a departed worker]: REQUIREMENTS.md#req-skip-a-departed-worker "Realizes"
[Start a summary from the first item]: REQUIREMENTS.md#req-start-a-summary-from-the-first-item "Realizes"
[Start or refuse a task]: REQUIREMENTS.md#req-start-or-refuse-a-task "Realizes"
[Start steps with satisfied prerequisites]: REQUIREMENTS.md#req-start-steps-with-satisfied-prerequisites "Realizes"
[Stop a blocked connection]: REQUIREMENTS.md#req-stop-a-blocked-connection "Realizes"
[Stop a group of jobs]: REQUIREMENTS.md#req-stop-a-group-of-jobs "Realizes"
[Stop a mapped stream]: REQUIREMENTS.md#req-stop-a-mapped-stream "Realizes"
[Stop a pipeline on a stage error]: REQUIREMENTS.md#req-stop-a-pipeline-on-a-stage-error "Realizes"
[Stop a queue consumer safely]: REQUIREMENTS.md#req-stop-a-queue-consumer-safely "Realizes"
[Stop a search on error]: REQUIREMENTS.md#req-stop-a-search-on-error "Realizes"
[Stop an ordered batch]: REQUIREMENTS.md#req-stop-an-ordered-batch "Realizes"
[Stop at the decisive item]: REQUIREMENTS.md#req-stop-at-the-decisive-item "Realizes"
[Stop graph intake on an open feed]: REQUIREMENTS.md#req-stop-graph-intake-on-an-open-feed "Realizes"
[Stop on a summary step error]: REQUIREMENTS.md#req-stop-on-a-summary-step-error "Realizes"
[Stop reading at end of input]: REQUIREMENTS.md#req-stop-reading-at-end-of-input "Realizes"
[Stop waiting for unread output]: REQUIREMENTS.md#req-stop-waiting-for-unread-output "Realizes"
[Stop work when the pool owner is dropped]: REQUIREMENTS.md#req-stop-work-when-the-pool-owner-is-dropped "Realizes"
[Submit a group after cancellation]: REQUIREMENTS.md#req-submit-a-group-after-cancellation "Realizes"
[Support the declared Rust and runtime combinations]: REQUIREMENTS.md#req-support-the-declared-rust-and-runtime-combinations "Realizes"
[Trace notification failures]: REQUIREMENTS.md#req-trace-notification-failures "Realizes"
[Use an ordered group result in generic code]: REQUIREMENTS.md#req-use-an-ordered-group-result-in-generic-code "Realizes"
[Use handlers independently]: REQUIREMENTS.md#req-use-handlers-independently "Realizes"
[Validate before cancellation]: REQUIREMENTS.md#req-validate-before-cancellation "Realizes"
[Validate the whole graph]: REQUIREMENTS.md#req-validate-the-whole-graph "Realizes"
[Wait after the submitter exits]: REQUIREMENTS.md#req-wait-after-the-submitter-exits "Realizes"
[Wait for borrowed async work]: REQUIREMENTS.md#req-wait-for-borrowed-async-work "Realizes"
[Wait for demand]: REQUIREMENTS.md#req-wait-for-demand "Realizes"
[Wake a waiting stream reader]: REQUIREMENTS.md#req-wake-a-waiting-stream-reader "Realizes"
[Wake the peer after a stage fails]: REQUIREMENTS.md#req-wake-the-peer-after-a-stage-fails "Realizes"
[Withdraw a waiting job]: REQUIREMENTS.md#req-withdraw-a-waiting-job "Realizes"
[Yield during long folds]: REQUIREMENTS.md#req-yield-during-long-folds "Realizes"
[Yield during long runs of skips]: REQUIREMENTS.md#req-yield-during-long-runs-of-skips "Realizes"
