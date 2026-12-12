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
- Read about [graphs on workers](#graphs-on-workers), [composable streams](#composable-streams) and [bounded connections](#admit-individual-stream-items).

The [v0.9 combinators](TASKS.md#v090--combinators) process finite collections.
The [stream fold](#composable-streams) accepts open inputs. Stream construction
and concurrent mapping are the next features in the [v0.10 plan](TASKS.md#v0100--composable-streams).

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

Consider the [port report](crates/main/cgp-concurrency/examples/fork_pipeline.rs).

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

| Application binding | [Tokio adapter](crates/rtes/cgp-concurrency-tokio/README.md) | [Smol adapter](crates/rtes/cgp-concurrency-smol/README.md) |
| --- | --- | --- |
| `LocalTaskSpawnerComponent: UseRuntime` | `SpawnOnTokio` submits to a `LocalSet` | `SpawnOnSmol` submits to a Smol `LocalExecutor` |
| `TaskSpawnerComponent: UseRuntime` | `SpawnOnTokio` submits through a runtime `Handle` | `SpawnOnSmol` submits to a Smol `Executor` |

For example, wire `AsyncExecutorComponent: LocalExecution` and expose the
adapter’s `LocalExecutor` on the context. Each check gets a separate local task
that can progress while the pipe waits. For workers, wire `WorkerExecution`,
forward the worker spawner and expose the adapter’s `Executor`. The checks
can overlap on different threads with a multithreaded Tokio runtime or
multiple threads driving the same Smol executor. The
[parallel example](crates/main/cgp-concurrency/examples/parallel_graph.rs)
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
pipe with their results. The [caller guide](crates/main/cgp-concurrency/README.md#run-a-whole-pipeline-as-one-task)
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

[Branch dispatch](crates/main/cgp-concurrency/src/executor/mod.rs)
· [Inline and worker combinators](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/combinators.rs)
· [Local task tests](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/local.rs)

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

[One definition and three application bindings](crates/main/cgp-concurrency/examples/graph_registration.rs)
· [Worker execution and ownership](#graphs-on-workers)

## Choosing concurrency

### Provider contracts

| Operation | Input | What happens on a handler error |
| --- | --- | --- |
| `PipeHandlers<Stages>` | One value passed from stage to stage | Stop at the failing stage. |
| `ParallelHandlers<Jobs>` | One value distributed to every branch | Wait for all. Return the first error in declaration order. |
| `GraphHandlers<Definition>` | One request split into dependent nodes | The default runner stops admission on the first observed failure and drains active nodes. |
| `Join<Jobs>` | One value per job in a typed product | Keep every result in declaration order. |
| `Map<H>` | A finite iterable for one handler | Keep every result in input order and continue admitting items. |
| `FilterMap<H>` | A finite iterable for one handler | Keep errors and selected values in relative input order. Skip only `Ok(None)`. |
| `Filter<P>` | A finite iterable and a predicate that borrows each item | Keep original matches and predicate errors in relative input order. |
| `Fork<Jobs>` | One owned input per submitted task | Await the group for one task outcome per job, including completed handler errors. |

Pipes, parallel groups and graphs implement `Handler` and describe **data flow**.
`Join` collects a fixed list of results. `Map`, `FilterMap` and `Filter` admit items
up to their limits. All four use the application’s executor and implement `AsyncComputer`. Use
`Promote` to feed their complete results to a handler. A fork gives the caller
a task owner.

For example, a failed check has a different effect at each level of this pipe.

```text
PipeHandlers<Product![Promote<Map<ParallelHandlers<Checks>>>, Report]>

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

A **pipe** feeds each success into the next stage. An error stops the pipe.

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
Inside [`ParallelHandlers`](crates/main/cgp-concurrency/src/parallel.rs),
`Distribute` clones once per extra branch and moves the original into the last
branch. A single branch can consume a non-cloneable input. The selected provider
returns a product of results. `Collect` turns it into one result containing a
product of successes, or propagates the first declared error.
Use a reference, `Rc` or `Arc` when every branch needs the same allocation.

Both helpers are private. The application supplies an ordinary handler for
fan-in. Here `Approve` checks that both receipts identify the same image.

When approval needs to inspect failures too, use `Promote<Join<Jobs>>`
with one input per job and pass the product of results to a reporting handler.

The [container example](crates/main/cgp-concurrency/examples/build/README.md)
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

The [two-root example](crates/main/cgp-concurrency/examples/graph_checks.rs)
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
a new one from it. These combinators work on a finite collection supplied as
the input to a call. The context supplies services and execution policy. The
code tag identifies the command.

For example, `Check` reads one document and returns a report or an error.
`Map<Check>` takes an iterable of documents and returns an ordered result for
each one. The application can reuse `Check` unchanged. The two roles can
overlap. Wrap the map in `Promote` and the whole batch operation becomes a
handler that can appear in a pipe or graph.

The context supplies a [stage limit](#choosing-a-map-limit), defaulting to `map_limit`.
With two slots, either completion frees a slot for the next input. Every
result keeps its input position, including errors.

```text
Map<Check> with two slots

         time ──────────────────────────────────────────────►
slot A   Check(document 0) ───────────────────► Ok(report 0)
slot B   Check(document 1) ──► Err(e)
                                Check(document 2) ──► Ok(report 2)

result   [Ok(report 0), Err(e), Ok(report 2)]
```

Document 2 can start while document 0 is still pending. The error stays at index 1.

The [provider selection example](crates/main/cgp-concurrency/examples/provider_selection.rs)
maps a whole parallel group over each document. The application supplies `map_limit`
when it constructs the context.

```rust
type Checks = ParallelHandlers<Product![CheckBytes, CheckLines]>;
type Review = Map<Checks>;
```

With two slots, up to four checks can be active. A document holds its slot until
both checks finish.
With a limit of one, documents run in sequence and the two checks on each
document can still overlap. Each map invocation has its own slots.

#### Map finite collections

Call `Map::<H>::map(&app, inputs)` for the unit code tag or bind `Map<H>` to
`AsyncComputerComponent` to supply a tag. On first poll, the map reads the
positive limit once, even for empty input. It pulls items only into free slots
and retains results for the whole batch. Dropping it also drops its iterator
and any unread inputs it owns. [Map example](crates/main/cgp-concurrency/examples/map.rs)

### Execution

#### One input per handler

`Join` and `Fork` both pair handlers with inputs by position.
The input and result types can differ across positions. Choose based on who
drives the work and how long it can live.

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

The caller awaits a [join](crates/main/cgp-concurrency/examples/join.rs). Local
branches may borrow caller data. Worker branches own their inputs. Once all finish,
the caller gets a typed product with one `Result` per handler in declaration order.

A [fork](crates/main/cgp-concurrency/examples/fork.rs) submits owned tasks to the
application's executor and returns a group owner. Awaiting it preserves both task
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
of the policy key.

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
Set `Select` to `UseContext` to look up the group provider on the application. The [parallel example](crates/main/cgp-concurrency/examples/parallel.rs)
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

The full stage type lets one application [select different providers](crates/tests/cgp-concurrency-tests/tests/parallel.rs)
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
| Finite map limit | One active item, including all its nested checks | One map call |
| Graph definition | One active node, including a nested graph | One graph run |
| Blocking pool | One queued or running closure | All submissions using the same pool |
| Planned connection capacity | One queued item, until a receiver takes it | One connection, across its senders |
| Stream map limit | One admitted item, through delivery of its success or error | One stream map invocation |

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

The [nested example](crates/main/cgp-concurrency/examples/map_limits.rs) groups
sensor readings by batch. The [admission test](crates/tests/cgp-concurrency-tests/tests/acceptance/map_collections.rs)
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

The [composition tests](crates/tests/cgp-concurrency-tests/tests/acceptance/composition.rs)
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
[custom runner](crates/main/cgp-concurrency/README.md#write-a-custom-graph-runner).

### Use a graph as a handler

The [endpoint example](crates/main/cgp-concurrency/examples/graph_stage.rs) wires a
graph into an ordinary pipe. The graph registers two independent roots, one for the
host and one for the port. It requests both values in that order.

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

### Edges and ownership

- `root` supplies an initial input. `then` consumes one output handle or a product
  of handles. A consumer receives the values in the specified edge order.
- Rust rejects a type mismatch or a second move. To give multiple readers the same
  allocation, consume the handle with `share()` and clone the resulting handle.
  Each registered reader receives an `Arc<T>`. The graph releases its copy after
  the last registered read, including any requested result.
- `order(before, after)` adds a prerequisite by ID and leaves both values available.
  Registration starts no work. [Graph builder](crates/main/cgp-concurrency/examples/validate_graph.rs)

### Validation and scheduling

`HandlerGraph::run` checks the entire graph and requested outputs before invoking the
configured `HandlerGraphRunnerComponent`. A zero limit, cycle, unknown ID or foreign handle
rejects the run before even an independent root starts.

`RunDependencyGraph` fills free slots with ready nodes. Success releases dependents
whose final prerequisite has completed. Every registered node runs once on success,
including disconnected nodes. Requested results follow caller order. A custom runner
receives a `ValidatedGraph` and can choose when to admit ready work. The facade reports
incomplete execution if a runner returns success early on a healthy graph.
To preserve an observed failure through cleanup, call `drain_after_error`.
Returning a provider error alone can drop active siblings. Keep admitted work
in the graph so the facade can drain it if cancellation interrupts the runner.
[Runner example](crates/main/cgp-concurrency/examples/run_graph.rs)

### Failure, cancellation and drop

- **Failure.** The default runner stops admission on the first observed error, releases
  skipped work and drains admitted handlers. Failure leaves the cancellation token
  unchanged. A sibling waiting only on that token needs an explicit cancellation request.
  An error recorded by `drain_after_error` survives provider cleanup and cancellation.
  [Cancel during an error drain](crates/main/cgp-concurrency/examples/cancel_graph.rs)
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
definition reads it once during registration. Concurrent invocations have separate
budgets. Both forms use the same validation and runner as a hand-written graph.

The macro generates one `DefineGraph` implementation. Bind `Endpoint: Endpoint`
on each application. The alias, the command tags and the `limit_from` key stay
the same when the executor changes.

Each node dispatches its own command tag through the application, even when
the enclosing graph runs under another tag. For worker commands,
`impl_send_handler!` on `UseContext` checks the concrete dispatch future for
each command and input, including nested graphs. The caller can also submit
the enclosing graph through `Fork`. [Runnable registration example](crates/main/cgp-concurrency/examples/hypershell.rs)

Here both readers receive the same `Arc`. Terminal outputs form a product in
declaration order. A single terminal returns its value directly. Names refer to
earlier registrations. Use `At<N>` for the zero-based position of a repeated
command. Rust checks inputs and owned moves. All providers validate the limit
before starting work. [Comparison with hand-written edges](crates/tests/cgp-concurrency-tests/tests/acceptance/hypershell.rs)

## How handlers run

### Tasks and ownership

| Where work runs | What can cross the boundary | What drop does |
| --- | --- | --- |
| Caller polls inline join, map or graph branches | Local borrows and non-`Send` futures | Releases pending futures and retained results. |
| Local executor polls an owned task | Owned `'static` state, including `Rc` | The owner requests abort. The executor must run to reclaim the task. |
| Worker executor polls an owned task | Child context, input, future, output and error must also be `Send` | Same abort and cleanup rules. |

A handler panic unwinds through its polling task when unwinding is enabled.
The supplied executors report a spawned task panic to its owner.

Check the complete worker operation with `SendHandler` or `impl_send_handler!`.
A pipe can satisfy `Handler` and still return a non-`Send` future. The graph checks
each registered handler against the [application binding](#design-goals).

### Graphs on workers

Wire `AsyncExecutorComponent: WorkerExecution` to run independent nodes of
one invocation simultaneously. A multithreaded Tokio runtime or multiple
threads driving the same Smol executor can poll separate node tasks in parallel.
The [example](crates/main/cgp-concurrency/examples/parallel_graph.rs) exchanges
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

The [worker registration](crates/main/cgp-concurrency/src/graph/worker.rs)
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

[Parallel execution tests](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/parallel.rs)
check simultaneous polls, dependency readiness, ordering and failure handling
on both runtimes. [Caller guide](crates/main/cgp-concurrency/README.md#run-independent-nodes-on-worker-threads)

#### Submit the whole graph

An application can submit a graph or its enclosing pipe as one owned `Fork`
job on Tokio or Smol. In the [runnable example](crates/main/cgp-concurrency/examples/graph_registration.rs),
the inline call borrows text, the local tasks own an `Rc` and the workers own a `String`. All use
the same graph through `UseContext` and pass the same requested values to the formatter.

Submitting a node checks that node’s future. Submitting a graph also checks
the coordinator, including the application’s runner. Apply `impl_send_handler!`
to the concrete graph or pipe at that boundary. A custom runner can retain
local state when only its nodes cross threads.

The caller can await the worker stage directly. Using `Fork` gives the coordinator
and formatter their own task and returns a group handle. In either case the
coordinator submits each admitted node to the worker context's spawner.
The [worker tests](crates/tests/cgp-concurrency-tests/tests/acceptance/executor.rs)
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
inputs until they finish or drop. The [worker lifecycle tests](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/lifecycle.rs)
retain spare handles and observe release on success, failure, cancellation
and abort on both runtimes.

#### Register against the application’s executor

[`DefineGraph`](crates/main/cgp-concurrency/src/graph/composite.rs), `HandlerGraph`
and `GraphHandlers` use the same types across applications. For a definition
generic over the context, use `HasAsyncExecutor`, `OutputOf<App, T>` and
`SharedOf<App, T>`. Each `RegisterNode` bound checks one concrete handler
before erasure. Worker registrations and pending joins retain `Send`, so the
complete graph can itself serve as a worker branch.
[Registration guide](crates/main/cgp-concurrency/README.md#one-graph-with-three-executors)

Worker output handles hold weak references. An owned slot stores `T` and the read
count. Only `graph.share(output)` adds a graph-owned slot for `Arc<T>`, so only
shared reads require `Sync`. The first reader creates the allocation and the last
registered reader takes the graph's copy. Discarding the job factory releases both
kinds of slots, even if a spare handle survives.
[Worker storage](crates/main/cgp-concurrency/src/graph/worker.rs)

`PipeHandlers<Product![UseContext, FormatReport]>` delegates its first stage to
the application's `HandlerComponent` for the incoming code tag and input.
Bind that slot to `GraphHandlers<Report>` on each application. If the enclosing
pipe already occupies that slot, name the stage provider explicitly or use
a distinct dispatch key to avoid calling the pipe recursively.

Check the complete pipe with `impl_send_handler!` on the concrete worker context,
code tag and input. `SpawnWorkerTasks` receives one job for the pipe. The graph
still counts admitted nodes against its own limit, including a nested run as one
outer node. [Parity tests](crates/tests/cgp-concurrency-tests/tests/acceptance/executor.rs)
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

In the [two-worker example](crates/main/cgp-concurrency/examples/parallel_graph.rs)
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
[Bounded stages](#extending-beyond-finite-batches) will define how closure,
stage failure and cancellation interact. The current graph API returns its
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
parent. The built-in spawners provide three submission paths.

| Operation | Admission | Cancellation |
| --- | --- | --- |
| `fork`, `fork_with`, `spawn` | Submit immediately. | Drop the group to request abort. |
| `try_fork`, `try_fork_with`, `try_spawn` | First poll checks admission per child in declaration order. | A signalled token rejects further submissions. Give handlers a clone to observe it after admission. |
| `fork_cancellable`, `fork_cancellable_with`, `spawn_cancellable` | Submit immediately, even with a signalled token. | Only these groups expose `tasks.cancel()`. It signals immediately and returns the join. |

`try_fork` constructs the default child immediately. Dropping the unpolled
submission starts no jobs. An empty group succeeds even after cancellation.
On refusal the spawner stops, aborts accepted children and drains them before
returning the admission error. Effects may already have happened.

Cancellable groups use a fresh token unless the caller supplies one to
`fork_cancellable_with`. Share a token to signal several groups and await
each separately. Dropping a group or its join requests abort for that group's
unfinished children and leaves the token unchanged.
[Fork API and examples](crates/main/cgp-concurrency/README.md#fork-handlers)

## Cancellation and outcomes

For a single `TaskHandle`, choose the operation by the guarantee you need.

| Call | Effect |
| --- | --- |
| `request_cancel()` | Signal the cooperative token. The task can clean up or finish normally. |
| `abort()` | Request a stop at a poll boundary. A completed task keeps its outcome. A running blocking closure runs to exit. |
| `drain().await` | Borrow the owner until termination. An interrupted wait can be retried. Consume the terminal outcome once. |
| `cancel().await` | Signal cooperative cancellation and drain. |

A handler error is a completed result, `TaskOutcome::Completed(Err(error))`. The other task
outcomes are `Cancelled`, `Panicked` with an optional message, and `RuntimeFailure` if the
executor discards accepted work. Cancellation and abort have separate CGP components, so an
owner can combine a cooperative token with a native abort handle.
[Runtime contract and panic handling](crates/rtes/cgp-concurrency-runtime/README.md#cancellation-and-outcomes)

## Blocking work

Call `executor.with_blocking(slots)?` on either adapter's `Executor` or `LocalExecutor`.
Zero slots returns `io::ErrorKind::InvalidInput`. The configured executor drives and spawns
on the same runtime. Its `blocking_pool()` handle shares the offload limit with the executor.
To use a native runtime directly, wrap it with the adapter’s `Blocking::new(runtime, slots)`.
Custom CGP contexts can wire either component to `BlockingProvider`.

`BlockOnComponent` drives a future on the calling thread. The future may hold non-`Send`
values across an await, and its output may borrow from the caller.

`UnblockComponent` returns a task owner immediately. The closure and result must be
`Send + 'static`. For example, draining `app.unblock(move || std::fs::read(path))`
yields `TaskOutcome<std::io::Result<Vec<u8>>>`.

- **Admission.** Clones share a positive limit. Each submission waits asynchronously for
  a slot and holds it from native submission through closure exit, including time in the queue.
- **Cancellation.** A request, abort, or owner drop while waiting prevents submission.
  A worker also checks for cancellation immediately before calling user code. In either
  case, cancellation drops the closure and yields `Cancelled`, or `Panicked` if its destructor
  unwinds. Once user code starts, it can finish normally or unwind.
- **Drain.** The worker releases its slot before publishing the outcome, even if the owner
  has been dropped. Normal return yields `Completed(T)`, including a typed application error.
  If the runtime discards the job before startup, drain yields `RuntimeFailure`. An unwind
  during execution or cleanup yields `Panicked`. Dropping a pending `drain()` leaves the
  owner available to await the terminal outcome once.

## Package boundaries

### Current concurrency workspace

The facade works without either optional runtime adapter. Dashed arrows mark
those optional dependencies.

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
task submission. The facade can re-export either runtime adapter. The adapters
implement the portable task contracts and have no dependency on the facade.

The [fork example](crates/main/cgp-concurrency/examples/fork.rs) selects `SpawnWorkerTasks<Jobs>`
for each job list. This provider borrows the application's runtime through `HasRuntime`
and submits each child through `CanSpawnTask`. Replace the runtime's spawn provider to
change admission.

Both adapters expose an `Executor` for owned `Send` tasks and a `LocalExecutor` for
owned tasks that can hold thread-local state. Their `block_on` drives the selected
executor and accepts a borrowed future. Tokio's local executor drives its own `LocalSet`.
Inside an entered Tokio runtime, the facade's `tokio::spawn` uses the current handle
and returns the same abort-on-drop task owner.

### Inside the concurrency facade

Applications import from the [crate root](crates/main/cgp-concurrency/src/lib.rs)
or [prelude](crates/main/cgp-concurrency/src/prelude.rs).

| Module | Responsibility |
| --- | --- |
| [executor](crates/main/cgp-concurrency/src/executor/mod.rs) | Bind the context and start calls inline, locally or on workers. |
| [send_handler](crates/main/cgp-concurrency/src/send_handler.rs) | Check that a worker can move the handler future between threads. |
| [group](crates/main/cgp-concurrency/src/group/mod.rs) | Check fixed handler lists and collect results in declaration order. |
| [join](crates/main/cgp-concurrency/src/join.rs) and [parallel](crates/main/cgp-concurrency/src/parallel.rs) | Pass separate inputs to branches or distribute one input across them. |
| [fork](crates/main/cgp-concurrency/src/fork/mod.rs) | Spawn owned tasks and manage their handles, cancellation and cleanup. |
| [batch](crates/main/cgp-concurrency/src/batch/mod.rs) | Limit active calls and return a finite, ordered vector. |
| [graph](crates/main/cgp-concurrency/src/graph/mod.rs) | Register dependencies, schedule ready nodes and store outputs. |
| [hypershell](crates/main/cgp-concurrency/src/hypershell.rs) | Declare graphs and dispatch commands. |

`HasAsyncExecutor` guarantees `BranchExecutor` so generic graph callers can
name `OutputOf` and `SharedOf`. Only the graph needs the underlying
[storage](crates/main/cgp-concurrency/src/graph/storage.rs). Other operations
can bind a context with `BindBranches` and start each call with `StartBranch`.

Put concurrent [stream mapping](#composable-streams) in a facade `stream`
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

For example, [`Keep<P>`](crates/main/cgp-handler-extra/src/keep.rs) can make a
decision on one owned item anywhere a handler is accepted. The facade
re-exports it and uses it inside [`Filter<P>`](crates/main/cgp-concurrency/src/batch/filter.rs).
Only the batch needs an executor binding, a limit and ordered result storage.
This distinction also applies to inline batches, which poll several calls
in the calling task.

Keep graph execution in the facade and generated registration in
`cgp-concurrency-macros`. Introduce `cgp-workflow` with the first shared
[orchestration requirement](TASKS.md#workflow-orchestration). A workflow
can use both packages. Applications choose which effects are safe to repeat
and where progress persists.

The [publishing example](crates/tests/cgp-concurrency-tests/examples/publish_summary.rs)
imports `Filter` from `cgp-concurrency` and `Fold` from `cgp-handler-extra`.
It filters a batch of documents, then passes an empty summary and the ordered
results to the fold. Each step increments the count of matches or errors.

### Where each operation belongs

| Responsibility | Current or planned home | Operations |
| --- | --- | --- |
| Sequential composition | `cgp-handler` (upstream) | `PipeHandlers`, `ComposeHandlers`, `ReturnInput`, `Promote`, `TryPromote` |
| Variant dispatch | `cgp-dispatch` (upstream) | Match by payload or by tagged field |
| General adapters | `cgp-handler-extra` | `Keep`, `BranchHandlers` and `Validate`. Conversion and error lifting remain proposals. |
| Group execution | `cgp-concurrency` | `Join`, `Fork`, `HandlerTasks`, local and worker group spawners |
| Concurrent composition | `cgp-concurrency` | `ParallelHandlers`, `HandlerGraph`, graph runners and `GraphHandlers` |
| Concurrent combinators | `cgp-concurrency` | `Map`, `FilterMap` and `Filter` |
| Sequential combinators | `cgp-handler-extra` | `Fold`, `Reduce`, `Find`, `Any` and `All`. `Fold` also accepts a Rust stream wrapped in `StreamInput`. |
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

**Why keep `ParallelHandlers` in the facade?** Its [implementation](crates/main/cgp-concurrency/src/parallel.rs)
distributes an input and collects an ordered product. Those two operations
could be useful upstream. The public stage also defaults to `Join<Jobs>`
and checks the exact job list through `ExecutesHandlers<Jobs>` and the
facade's handler list. Even a [custom execution provider](crates/tests/cgp-concurrency-tests/tests/parallel.rs)
must preserve that list. Matching output types alone cannot detect swapped
jobs with the same signature.

Keep distribution and collection private for now. A future general adapter
would need a caller outside the join API and a way to preserve job identity
using CGP contracts alone. The facade would still own the default join,
branch execution and cleanup.

### General handler adapters

[`BranchHandlers`](crates/main/cgp-handler-extra/src/branch.rs) and
[`Validate`](crates/main/cgp-handler-extra/src/validate.rs) apply to a single
value and share the borrowed predicate contract with the [collection combinators](#finite-collection-combinators).

#### Publishing a site

The [site publisher](crates/tests/cgp-concurrency-tests/examples/publish_site/main.rs)
passes `Publish` through two nested limits. `Map` admits two sections.
Each section runs its own `FilterMap` over three articles at a time.
Up to six article calls can overlap inline. Each call searches its history
sequentially. A review error stops `Find`. If nothing matches, the article is skipped.
For a match, `ComposeHandlers` runs `Validate` before `BranchHandlers`
chooses the renderer. The application wraps a successful page in `Some`.
Only that renderer loads the body. Both renderers attach the selected
revision ID to a load error. The search never falls back to an older revision.

Each section folds its ordered results into a named report. The step records
article errors as entries so later pages still appear. The
[smaller example](crates/tests/cgp-concurrency-tests/examples/publish_summary.rs)
starts with empty counters. Here the section name must survive filtering,
even when every article is skipped. Upstream `cgp-handler` supplies composition
and predicate promotion. Neither caller needs a shared seed provider. Keep
the seed and the conversion from an optional revision to an optional page
with the application.

#### Choosing one branch

Reuse the [borrowed predicate](#borrowing-errors-and-worker-boundaries). The
borrow ends before a branch takes ownership. Forward the original code tag.

```text
BranchHandlers<P, Yes, No>                 Validate<P, MakeError>

          +-- true  --> Yes(input)                   +-- true  --> Ok(input)
P(&input) +-- false --> No(input)          P(&input) +-- false --> raise(MakeError(input))
          +-- error --> Err(e)                       +-- error --> Err(e)
```

In the [document example](crates/main/cgp-handler-extra/examples/branch.rs),
`Ready` borrows the document once. Only `Publish` or `Review` takes ownership.
Both handle the same input and return the same output type under the original
tag. A predicate error skips both. The selected branch's result passes through
unchanged, including an error. There is no fallback or executor binding.

A [stream map](TASKS.md#map-streams) can select a handler per item and
count the call until it delivers the result. A [router](TASKS.md#v0130--merge-and-route-streams)
can await the chosen send before reading again. The caller owns admission
and cancellation. Dropping a call during the predicate releases the input.
After dispatch, recovery depends on the selected handler. The
[publishing review](#publish-into-a-stream-or-router) traces a blocked send.

Check `Send` on the complete future. The [branch tests](crates/main/cgp-handler-extra/tests/branch.rs)
use a non-`Send` tag that selects providers without entering their futures.

Adapt a handler over `&T` with `PromoteRef<H>`. For a pure `Computer` over
`&T` returning `bool`, use `PromoteRef<Promote<PromoteAsync<C>>>`. Both
forms work with the same predicate bound.

#### Validating before a pipe continues

`Validate<P, MakeError>` uses `BranchHandlers` with upstream `ReturnInput`
on success. On rejection, a private handler passes the original tag and
owned input to the synchronous `MakeError` computer. The context converts
its output through `CanRaiseError`. A predicate error skips both branches.
The [pipe test](crates/main/cgp-handler-extra/tests/validate.rs) shows that
either error stops the next handler.

The [downstream port checks](crates/tests/cgp-concurrency-tests/tests/acceptance/composition/validation.rs)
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

The [size check](crates/main/cgp-handler-extra/examples/validate.rs) keeps the
article in a rejection for retry. A retained error can therefore hold the
whole article. The [site publisher](#publish-into-a-stream-or-router) keeps
only its identifier and the reason. For worker submission, check `Send` on
the complete future, including the tag captured by `ReturnInput`.

#### Dispatch by variant

The [build sketch](crates/main/cgp-concurrency/examples/build/README.md#proposed-application-extensions)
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

[Additional adapters](TASKS.md#general-handler-adapters) are proposals.
`ConvertTo<T>` would use `Into<T>`. `TryConvertTo<T>` would use `TryInto<T>`
and propagate conversion failure as an application error. `RaiseResult<C>`
would adapt a synchronous computer returning `Result<T, SourceError>` by
raising the cause through `CanRaiseError<SourceError>`. Use [CGP promotion](#adapting-a-computation-to-a-handler)
directly when the error already matches. Propose reusable adapters upstream.

## Finite collection combinators

[`FilterMap`](crates/main/cgp-concurrency/examples/filter_map.rs) and
[`Filter`](crates/main/cgp-concurrency/examples/filter.rs) share admission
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

Finite inputs are adapted once to a stream. All three stages share the
[bounded dispatcher](crates/main/cgp-concurrency/src/stream.rs) with live maps.
The [batch collector](crates/main/cgp-concurrency/src/batch/mod.rs) keeps each
result at its input position and returns the ordered vector after the source drains.
Each public combinator reads its limit once using its own stage type as the key.
It passes the resolved limit and inputs to the shared implementation. The executor
carries the code tag as a type parameter and constructs its marker at dispatch. This keeps
the batch future transferable when the tag alone is non-`Send`. A handler
or wrapper that retains the marker can still require `Code: Send`. For example,
CGP’s `Promote` captures the marker in its handler future. The
[worker test](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/combinators.rs)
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
[heap measurements](crates/tests/cgp-concurrency-tests/benches/README.md#ordered-map-results).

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

The [executor tests](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/combinators.rs)
check `Keep<P>` on Tokio and Smol. A worker can own a `Cell<u8>` when the
predicate copies the byte before constructing its future. Only the byte
enters the predicate future. A predicate holding an `Rc` across an await
works inline and in local tasks. The [worker check](crates/main/cgp-concurrency/src/batch/filter.rs)
rejects that future. For a non-`Send` command tag, implement `HandlerRef` directly
and construct a future that leaves the marker behind. CGP’s `PromoteRef` captures it.

Accumulation and ordered search run in the calling task. A local caller
can hold an `Rc` across an await. A worker can run the same sequence when
the enclosing job meets its submission bounds.

The [predicate pipe](crates/tests/cgp-concurrency-tests/tests/acceptance/input_combinators.rs)
runs `Filter<PromoteRef<Publishable>>` and passes the ordered results to
a title extractor. It checks borrowing, tag forwarding and worker compatibility.

```text
documents       first       draft      invalid       last
predicate       true        false      error         true
pipe receives   Ok(first)              Err(error)    Ok(last)
```

The same pipe runs with borrowed documents in the caller and owned documents
on both worker adapters. Here the worker owns the entire pipe and `InlineExecution`
polls the items inside that task. The [combinator tests](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/combinators.rs)
wire `WorkerExecution` to submit each item separately. The pipe’s
`impl_send_handler!` checks the complete pipe for
the concrete child, tag and input. The outer outcome reports task termination,
the handler result reports pipeline failure and the vector retains item errors.

### Combining inputs, searching and running effects

[`Fold` and `Reduce`](crates/main/cgp-handler-extra/examples/accumulate.rs)
implement `Handler` in `cgp-handler-extra`. Each awaits one step before reading
the next item and constructs the original command marker at dispatch. A tag
can be non-`Send` when the step future leaves the marker behind. The
[downstream job tests](crates/tests/cgp-concurrency-tests/tests/acceptance/accumulate.rs)
check transfer of the whole operation.

For an iterable `I` of items `T`, use ordinary Rust pairs for the seed and
step arguments so a preceding pipe stage can construct them directly.

| Provider | Call input | Operation per step | Call result |
| --- | --- | --- | --- |
| `Fold<H>` | `(A, I)` | Combine `(A, T)` into the next `A` | `Result<A, E>`. Return the seed on empty input. |
| `Reduce<H>` | `I` | Start with the first item and combine each `(T, T)` into the next `T` | `Result<Option<T>, E>`. Return `None` on empty input. |
| `Find<P>` | `I` | Borrow each item until a match | `Result<Option<T>, E>`. Move out the first match or return `None`. |
| `Any<P>`, `All<P>` | `I` | Borrow each item until the answer is known | `Result<bool, E>`. On empty input return false for `Any` and true for `All`. |

Each provider stops reading at the first step error. A borrowed iterator
keeps its unread tail. Dropping an owned sequence releases the current step
and iterator. A seed or running accumulator can itself retain earlier values.
For example, after a promoted filter an application handler can pair the
ordered results with an empty summary. `Fold<Count>` then calls `Count` on
`(Summary, Result<Document, E>)`. An item error can increment the summary.
An error returned by `Count` itself stops the fold before the next read.

The [ordered searches](crates/main/cgp-handler-extra/examples/search.rs) share
one loop. `Find` moves out the first match, `Any` tests whether a match exists
and `All` looks for a rejection. Each call passes the original tag, awaits
one borrowed predicate at a time and stops on the first decisive answer or
error. The [publishing tests](crates/tests/cgp-concurrency-tests/tests/acceptance/input_combinators/search.rs)
reuse the predicate from `Filter` inline and run whole searches as local or
worker jobs. Mapping first would visit items the caller expects to leave unread.
Any future concurrent search needs an explicit rule for speculative work,
error precedence and cleanup.

The [composition examples](TASKS.md#compose-existing-operations) use existing
operations directly.

| Operation | Composition |
| --- | --- |
| `Zip` | Feed `Iterator::zip` into a handler. Check lengths first if truncation would lose work. |
| `FlatMap` | Follow `Map` with a handler that expands each borrowed log into lines in order and retains errors between logs. |
| `Partition` | Map each item to its decision, then collect two ordered groups and report failures by input position. |
| `ForEach` | Map a unit-returning handler and report failures by input position. |

## Composable streams

`Fold<Step>` starts with a seed, updates it as each stream item arrives and
returns the accumulated value when the stream ends. It runs in the calling
task. The [latency report](crates/tests/cgp-concurrency-tests/examples/stream_fold/main.rs)
uses one `PipeHandlers` binding to fold, validate and save readings from either
a vector or a borrowed stream.

The [stream map](TASKS.md#map-streams) lets a caller read individual results
while the source stays open. Polling the output drives the map.
Independently running producers, queues and coordinated shutdown come [later](TASKS.md#connect-handler-stages).

Rust already supplies the boundaries through the futures traits. A `Stream`
lets a consumer request the next item. A `Sink` can signal when it can accept
another, flush and close. A caller can use either with existing adapters.
CGP supplies the tagged handlers, application wiring and choice of executor.
The new work is to keep those choices available as items arrive and to limit
how many calls and results the pipeline owns.

### One pipeline for a live feed and a report

Consider HTTP logs. Each line contains an event time, method, route, status
and latency. Start with one ordinary handler pipeline per line. A failed
read skips parsing. A failed parse skips sample construction. One map gives
the entire operation one admission limit and delivers one result per line.

```rust
type ParseSample = PipeHandlers<Product![ReadLine, Parse, SampleRequest]>;
type Samples = Map<ParseSample>;
```

Choose the entry point by what the caller already has. The examples use
the facade prelude, CGP handler traits and `futures_util::StreamExt`.

| Caller | Call |
| --- | --- |
| Fold an existing Rust stream | `Fold::<Accumulate>::handle(&app, tag, (seed, StreamInput(samples))).await?` |
| Read individual mapped results or apply Rust adapters | `Samples::stream(&app, tag, lines)` |
| Run a report from raw logs through the map | `app.handle(PhantomData::<Ingest>, (seed, lines)).await?` with the wiring below |

**Live samples.** Return an ordinary `impl Stream`. An unchanged handler
accepting `S: Stream<Item = Result<Sample, Issue>>` can consume it. Rust
adapters can appear before or after any map. Pin locally when using `next()`.

```rust
let samples = Samples::stream(&app, tag, lines);
PrintLive::handle(&app, tag, samples.take(1000)).await?;
```

This limits **delivered results**. Other calls may already have started.
For a report over the first 1,000 **source records**, put `take(1000)` on
`lines` before mapping and drain the map. An output cutoff can change which
records count. If A will fail but B finishes first, taking one output can
produce a successful report without ever observing A's error.

**A reusable report.** The existing `Fold` gains one input form. Wrap any
stream in `StreamInput` to select asynchronous reads. The same report pipe
accepts a collected vector directly. Only the fold sees the initial metrics.

```rust
type SaveMetrics = PipeHandlers<Product![
    Fold<Accumulate>, ValidateReport, SaveReport,
]>;

let samples = Samples::stream(&app, tag, lines.take(1000));
let input = (Metrics::default(), StreamInput(samples));
SaveMetrics::handle(&app, tag, input).await?;
```

The step can count malformed lines, stop on a delivered read error and group
successes by event minute, method and route. Two requests taking 40 and 160 ms
in the same bucket give a mean of 100 ms even if they finish in reverse order.
A fold or validation error skips saving. An open source needs a cutoff for
the report to finish.

**A single application call.** Package the two calls in an ordinary
application handler when callers always supply raw logs. In this example
`SaveReport` returns a count. The outer command is `Ingest`. The handler
explicitly selects `Measure` for the existing item and report providers.

```rust
#[cgp_impl(new SaveLogs)]
impl<S: Stream<Item = Line>> Handler<Ingest, (Metrics, S)> for App {
    type Output = u64;

    fn handle(
        &self,
        _: PhantomData<Ingest>,
        (seed, lines): (Metrics, S),
    ) -> impl Future<Output = Result<u64, Issue>> {
        async move {
            let tag = PhantomData::<Measure>;
            let samples = Samples::stream(self, tag, lines);
            SaveMetrics::handle(self, tag, (seed, StreamInput(samples))).await
        }
    }
}
```

An application exposing both commands can add this entry to its delegation.

```rust
HandlerComponent: UseDelegate<new Commands {
    Ingest: SaveLogs,
    Measure: SaveMetrics,
}>,
```

Callers with raw logs can then use the application directly.

```rust
app.handle(PhantomData::<Ingest>, (Metrics::default(), lines)).await?;
```

Changing a delegation key alone leaves the inner providers expecting their
original tag. Either select it explicitly as above or implement the stages
for the new tag. An application with a single command can forward the same
tag throughout. The seed stays inside the report operation in both cases.

### Where to compose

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
side effects can differ. Name the two stages with `PipeHandlers` when the
intermediate stream stays inside CGP.

For finite iterables, `Samples::compute_async` still collects an ordered
vector. Pass `stream::iter(items)` to `stream` for incremental output.

### Build once and handle each item

A native stream supplies one request per item. Use `stream::once(request)`
for a singleton, `stream::iter(requests)` for an iterable, or supply an open
receiver directly. A collection can itself be one request. Call
`IntoStream::into_stream` on a named source at entry. To migrate a custom
stage, move source attachment into `AttachStream<S>` on the prepared output.
The first computer takes `()`. Later computers take their predecessor.

1. **Build.** `Pipeline::stream(&app, tag, source)` runs the first computer
   with `()` and passes its prepared output to the next. Stages can borrow the
   application and read configuration, such as a map's limit. The returned
   stream holds the source separately.
2. **Attach.** The first poll calls [`AttachStream::attach`](crates/main/cgp-handler-extra/src/stream.rs)
   once, even when the source is pending. A composed stage attaches its
   predecessor before applying its Rust adapter. Dropping the output before its
   first poll releases the stages and source without attaching them.
3. **Hand off a native stream.** Callers can pass the stream directly to a
   consumer, apply Rust adapters or return it within the application borrow.
   A generic provider may need a bound such as
   `for<'a> Samples: Computer<&'a App, Measure, (),
   Output: AttachStream<S, Item = Result<Sample, Issue>>>` for the log example.
   A concrete application can let Rust infer the types.
4. **Fold.** Pass a native stream to `Fold::<Step>::fold_stream`. A wired
   handler accepts `(seed, StreamInput(source))`. A finite handler call adapts
   its iterator on first poll. All three paths use the same ordered loop.
   The fold pins the stream locally and uses `core::future::poll_fn` to
   read one item at a time. Each step finishes before the next read.
   Empty input returns the seed. An item error is data for the step.
   A step error ends the fold and drops its input. Already admitted work
   follows the map's ownership and drop contract.

### What the Rust 1.89 experiments changed

A separate downstream test crate exercised these alternatives in a temporary
workspace. Repeat the [checks](TESTING.md#stream-verification) in the repository
before stabilizing the API.

**Select the input explicitly.** Rust rejected overlapping iterable and
stream implementations of `Fold` with E0119. Use the single-field wrapper
`pub struct StreamInput<S>(pub S)` and leave `IntoIterator` unimplemented on
it. In the test, one type supported both protocols with different values.
The plain input selected iteration and the wrapped input selected polling.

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
The application handler worked across all executors. Defer the
[report adapter](TASKS.md#compose-a-named-report) until several applications
need the same forwarding code.

**Reuse application wiring.** Item and terminal handlers run on `App`.
Construction uses `Computer<&App, ...>`, which does not inherit
`Computer<App, ...>` wiring. A wired source computer can run once before
either entry point, for example `let lines = app.compute(tag, lines);`.
The test skipped the first line this way. A dereferencing provider also
worked inside a named pipe. Defer a public forwarder until callers need it.

**Public imports.** The facade and its prelude re-export `Fold` and
`StreamInput` alongside the `StreamPipeline` extension trait.
Keep `IntoStream` and named associated output types
in documented provider modules. Importing both `IntoStream` and `TryStreamExt`
made `.into_stream()` ambiguous on result streams. Qualified calls worked.
Keep executor binding, branch submission and cooperative polling private.

### Bind a value to its context

Track [general value binding](TASKS.md#bind-values-to-a-context) independently.
The prototype's `Bound<'a, App, Code, Value>` borrowed the application and
retained the tag while `through` changed the value. It also supported
`handle`, `map_value` and `into_inner`. This can help a sequence of ad hoc
calls. Revisit it with a separate caller that benefits from retaining the
binding across value changes. Stream construction and named reports work
without it.

### Admission, errors and drop

[Map construction](crates/main/cgp-concurrency/src/stream.rs) reads the
[positive map limit](#choosing-a-map-limit) once. On first poll, the map attaches
its predecessor and calls the private [`BindBranches`](crates/main/cgp-concurrency/src/executor/context.rs)
once. Each admission passes a copy of the reference or shared handle to
[`StartBranch`](crates/main/cgp-concurrency/src/executor/mod.rs) for the
application's existing `Handler<App, Code, Item>` wiring. Inline
work shares a borrow. Local and worker tasks share one application clone through
`Rc` or `Arc`. The source stays with the caller and can borrow even on a worker
map. Local submissions own their inputs. Require `SendHandler` and transferable
data at worker submission. The downstream log pipe ran inline and on Tokio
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

Follow the [finite fold](crates/main/cgp-handler-extra/src/accumulate.rs)
when the tag only selects code. Discard the incoming marker before building
the future and construct `PhantomData::<Code>` at each dispatch. Capturing
the marker in an `async fn` made an otherwise transferable streaming fold
fail with an `Rc` tag. A step that itself retains a non-transferable value
can still prevent transfer.

The existing [batch loop](crates/main/cgp-concurrency/src/batch/mod.rs) refills
on completion and stores results in input order. For streams, start with
`futures_util`'s `buffer_unordered` over one dispatch future per item. It polls
up to the positive stage limit and yields ready results in observed completion
order. Ties have no specified order. No background collector is needed.

| Event | Stream map contract |
| --- | --- |
| Input admitted | Reserve one slot until delivery or disposal. Active calls plus undelivered results stay within the limit for this invocation. |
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

A stream fold counts completed steps against a private budget. When it
exhausts the budget, it wakes the caller and returns `Pending` before the
next read. Dropping the fold at that point leaves a borrowed stream at its
first unread item. The [yield tests](crates/tests/cgp-concurrency-tests/tests/acceptance/accumulate/yielding.rs)
exercise resumption and cancellation on 16,384 always-ready items, which the
original loop consumed in one poll. The [verification plan](TESTING.md#stream-verification)
calls for measuring the cost of these yields.

A model of a long run of skipped items also yielded and resumed at the next
match. Apply the same rule when adding stream selection. This gives the
executor a scheduling opportunity. It cannot preempt a blocking step or
force arbitrary application consumers to yield.

Each nested map owns its limit. This bounds item counts within a stage.
Account separately for source buffers, downstream storage and item sizes.
A report over an open feed needs a policy for retiring old buckets. Explicit
cancellation with an awaitable shutdown belongs to the connection design.
See the [stream checks](TESTING.md#stream-verification).

## Extending beyond finite batches

Keep the finite filter APIs unchanged. The [publishing checks](crates/tests/cgp-concurrency-tests/tests/acceptance/input_combinators/publishing.rs)
use both public filters with the same `Publish` tag. The predicate borrows a
document across an await. A match moves the document into the ordered vector,
a rejection contributes nothing and a failure contributes its error. Each
completion frees a `map_limit` slot even if the vector still holds the result.

### Hand a completed batch to a bounded receiver

The publisher awaits `Filter<PromoteRef<Publishable>>` and sends each
`Result<Document, E>` in order. In the capacity-one check, the queue owns
the first match, the blocked send owns the second and the publisher's iterator
owns an error and a final match. Closing the `async_channel` receiver wakes
the send and returns the unsent match to the publisher. The receiver can
still drain the first match. The publisher can recover or drop the unsent
match and the untouched tail.

This recovery path depends on awaiting the failed send. Dropping the send
future gives the caller no returned value. The [bounded stage task](TASKS.md#connect-handler-stages)
must decide how peers shut down and which failure wins a cancellation race.
Queue capacity cannot limit a vector the publisher already built. To pause
intake earlier, feed smaller batches or hand off individual results.

### Stop consuming a stream of batches

A caller can take finite batches from an open input, run
`FilterMap<Keep<PromoteRef<Publishable>>>` on each and iterate its results.
In the check, the consumer receives a match and an error. The rejected and
failed documents have already dropped. While the consumer pauses, the
iterator still owns the last match. Dropping the stream releases that match
and closes the sole input receiver. The delivered document stays with the
caller. No predicate is running at this point. For drop during a batch, the
[executor checks](crates/tests/cgp-concurrency-tests/tests/acceptance/executor/combinators.rs)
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

**Live preview.** In v0.10, `Map<PublishArticle>` delivers every outcome.
The display ignores `Ok(None)`, prints pages and reports issues as they arrive.
The finite section report retains its input order. In v0.11, stream selection
can discard a skip inside the stage and release its slot immediately. A page
or issue waiting for delivery still counts, so a full map stops reading.

**Later handoff.** If the map sends directly to a full queue, the pending send keeps
that slot until enqueue or disposal. If a separate producer takes the
result first, count its pending send separately. After enqueue, the queue
owns the result.

Dropping the inline call during rendering releases the pending body,
as the [site test](crates/tests/cgp-concurrency-tests/examples/publish_site/tests.rs)
checks. Dropping an undelivered result releases it. The consumer keeps any
result already handed over.

To restore input order, number histories before selection. A consumer
cannot distinguish a skipped position from a slow article by looking at
pages and errors alone. Either restore order before removing skips or
tell the consumer which positions to skip. Bound the pending positions
and keep errors as report entries. Finish each report at a section
boundary or another finite cutoff.

**Router.** Replace the two renderers with sends to Markdown and plain-text
queues. Validate once and await the selected send before reading again.
A full Markdown queue leaves one extra revision in the pending send. The
plain-text consumer can drain its queue. Enqueue transfers ownership to
the destination. A later cancellation cannot recall that revision.

The [delivery tests](crates/tests/cgp-concurrency-tests/tests/acceptance/input_combinators/publishing.rs)
exercise this boundary with publication and review queues. Closing a full
destination and awaiting the send returns the unsent document. Dropping
the pending call releases it without a return value. The queued document
survives in both cases. The site's `Issue` holds only an ID and a reason.
A router that supports retry on closure needs an error that can carry the
unsent revision or a separate owner. Recovery on cancellation also needs
that owner or a shutdown path that awaits the failed send.

The [map contract](#admission-errors-and-drop) covers items up to delivery.
The [router](TASKS.md#v0130--merge-and-route-streams) must also coordinate
shutdown across destinations.

### Admit individual stream items

A stream can run `Keep<P>` or the handler inside `FilterMap<H>` under the
original tag. The [handoff test](crates/main/cgp-concurrency/src/executor/tests.rs)
shows why delivery matters. Selection finishes and releases its context,
but a blocked send still owns the match.

In a [selecting stage](TASKS.md#select-stream-results), observing `Ok(None)`
frees a slot immediately. A match or error waiting for delivery
still occupies one. Attach positions before filtering if the caller needs
source indices or wants to restore input order after completion-order delivery.
Keep errors as items, just as in the stream map.

When connecting stages, **bound both queued work and undelivered results**. The
application sets positive limits per connection and map stage. Count items,
including errors. A byte limit would also need bounds on individual payloads.

**[Bounded connections](TASKS.md#connect-handler-stages)** release one
queue slot when a receiver takes an item. A blocked producer must stop reading
upstream. Count any item it already holds separately.

```text
producer             queue (capacity 1)       stream map (limit 2)
D waiting to send -> C waiting to start  ->   A running
                                              B finished, waiting for delivery
```

**[Stream maps](TASKS.md#map-streams)** reserve room for each result
when admitting its input. Keep that slot until delivery or disposal.

```text
queued                       <= connection capacity
active + undelivered results <= stream map limit
```

Here B finishing frees no admission capacity. Once B is delivered, the next
poll can take C, which lets the producer enqueue D. Deliver ready results so B can
pass A. Any future input-ordered mode must count results waiting for earlier
items against the same limit.

The example holds at most four items across these stages. With several
producers, also bound pending sends or reserve capacity before reading.
Include any prefetch or intermediate buffers in the accounting. Each stage
owns its limit. Values already delivered to the caller leave that budget.

On normal input closure, drain admitted work and deliver its results.
On explicit pipeline shutdown, stop intake, wake blocked peers and release
reservations for discarded items. The connection owner must let the caller
await termination. Test cancellation and drop with both limits full.

## Extending the design

The facade and portable runtime are `no_std`. Adapters may use `std`. The facade builds with
neither, either, or both runtime features. All crates forbid unsafe code. Bare-metal support
requires a compatible dependency chain and a successful target build.

Add a portable operation when a public feature needs it and both adapters can honor its
contract. Leave storage to the provider. When a contract changes,
update the public guide and verify the behavior through the facade. Exercise a replaceable
component with a second representation. [Testing strategy](TESTING.md) · [Release tasks](TASKS.md)
