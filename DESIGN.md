# Composing concurrent handlers

A CGP handler takes a context, a code tag and a typed input. It returns one output or
an application error. A whole pipe or dependency graph can implement the same contract,
so callers can nest them. Start with [the operation](#choosing-concurrency),
compare [a pipe with a graph](#when-a-graph-adds-something), or look up
[the owning crate](#where-each-operation-belongs).

[v0.6 Graph Handlers](TASKS.md#v060--graph-handlers) makes a dependency graph
one handler. [v0.7 Composable concurrency](TASKS.md#v070--composable-concurrency)
combines handlers in parallel, maps a composition over a batch and forks owned
jobs. [v0.8 Input combinators](TASKS.md#v080--input-combinators) extends finite
batches with selection, accumulation, pairing and search.

## Package boundaries

Arrows show the main dependency paths. The application can use the facade without
either of the optional runtime adapters shown by dashed arrows.

```mermaid
flowchart TB
    app["Application<br/>Domain handlers and provider selection"]
    app --> handlers["cgp-handler<br/>Handler and sequential composition"]
    app --> facade["cgp-concurrency<br/>Groups, concurrent maps and graphs"]
    facade --> handlers
    facade --> macros["cgp-concurrency-macros<br/>Graph syntax"]
    facade --> runtime["cgp-concurrency-runtime<br/>Portable task lifecycle"]
    facade -.-> tokio["cgp-concurrency-tokio"]
    facade -.-> smol["cgp-concurrency-smol"]
    tokio --> runtime
    smol --> runtime
    runtime --> selection["cgp-runtime<br/>Runtime selection"]
```

### Where each operation belongs

Choose the crate by what the operation needs to do. A pipe only forwards a value.
A parallel group must also poll several futures. Both compose handlers, but only
the latter needs concurrency machinery. The same rule applies to collection operations.

| Responsibility | Owning crate | Operations |
| --- | --- | --- |
| Sequential composition | `cgp-handler` (upstream) | `PipeHandlers`, `ComposeHandlers`, `ReturnInput`, `Promote`, `TryPromote`. See the proposed adapters below. |
| Variant dispatch | `cgp-dispatch` (upstream) | Value matching. Propose `MatchHandlers` over the existing matcher. |
| Group execution | `cgp-concurrency` | `Join`, `parent.spawn`, `HandlerTasks`, local and worker group spawners |
| Concurrent composition | `cgp-concurrency` | `ParallelHandlers`, `HandlerGraph`, graph runners and `GraphHandlers` |
| Concurrent input combinators | `cgp-concurrency` | `Map` in v0.7, followed by `FilterMap` and `Filter` in v0.8 |
| Sequential input combinators | `cgp-handler` (upstream) | Proposed `Fold`, `Reduce`, `Find`, `Any` and `All` |
| Graph syntax | `cgp-concurrency-macros` | Expand graph declarations into facade registrations |
| Task lifecycle | `cgp-concurrency-runtime` | Portable spawn, blocking, cancellation, abort and outcome contracts |
| Native execution | `cgp-concurrency-tokio`, `cgp-concurrency-smol` | Executor integration, native submission and task handles |

Applications own domain handlers such as `Approve`, graph definitions, provider
bindings and limit values. Share services through the context and pass per-run
artifacts through handler outputs. Keep `Distribute` and `Collect` private to the
parallel group. None of the proposed operations needs a new crate. A future
`cgp-workflow` could own shared run history, retries or recovery if applications
need them.

### Proposed upstream CGP adapters

Keep general adapters with their first caller and propose reusable ones upstream.
Extract a separate handler extension crate only when several callers need it.

| Upstream home | Proposed composition |
| --- | --- |
| `cgp-handler` | Insert `ConvertTo<T>` or `TryConvertTo<T>` as a stage. Lift a fallible computer with `RaiseResult` and `CanRaiseError`. |
| `cgp-handler` | `BranchHandlers<P, Yes, No>` borrows the input for a predicate and moves it into one branch. `Validate<P, E>` uses `ReturnInput` and `RaiseError<E>` as the branches. |
| `cgp-dispatch` | `MatchHandlers` dispatches a variant by payload type through context wiring and forwards the selected result. |

## Choosing concurrency

Start with the handler's input and output. Then decide how to connect handlers,
who drives them and whether the caller needs to own a running task.

| Concern | Question | Current building blocks |
| --- | --- | --- |
| [Tasks](#tasks-and-ownership) | Who owns running work and observes its termination? | `TaskHandle`, `HandlerTasks`, `CancellationToken`, `TaskOutcome` |
| [Data flow](#data-flow) | Which handler receives which value? | `PipeHandlers`, `ParallelHandlers`, `GraphHandlers` |
| [Execution](#execution) | Who drives the jobs? | `Join`, `parent.spawn`, `HandlerGraphRunner` |
| [Input combinators](#input-combinators) | How does one handler apply across a collection? | `Map` today, with filters planned for v0.8 |

### Provider contracts

`PipeHandlers`, `ParallelHandlers` and `GraphHandlers` implement CGP's `Handler`.
Each can be a stage in another composition. A stage returns one success or
application error. Choose how to expose individual results at the boundary.

| Role | Provider | What the caller gets |
| --- | --- | --- |
| Execute in the caller | `Join<Jobs>` | One result per handler, in declaration order |
| Execute on an executor | `parent.spawn` | An owned `HandlerTasks` group to await later |
| Transform a finite input | `Map<H>` | One result per item, in input order |

`Join` and `Map` both implement `AsyncComputer`. Use CGP's `Promote` to pass
all their results to the next handler. For example, `Map<ParallelHandlers<Jobs>>`
applies a whole group to each item. The map limit counts items. The group
decides which branch error to return for each item.

### Tasks and ownership

A handler describes work such as building an image. Calling it produces a future.
The caller can poll that future directly. Spawning gives the executor responsibility
for polling and gives the caller a handle to the running task.

| Caller needs to | Use |
| --- | --- |
| Own one submitted job | A single task handle implementing `TaskHandle` |
| Own several submitted jobs together | `HandlerTasks` from a fork |
| Ask cooperating jobs to stop | A `CancellationToken`, optionally shared across groups |
| Stop a spawned task and wait for cleanup | Call `abort()` on its handle and await `drain()` |
| Distinguish a failed check from a task that never returned | Inspect `TaskOutcome<Result<T, E>>` |

Dropping an owned group requests abort. A cancellation request alone does not
wait for termination. See [cancellation and outcomes](#cancellation-and-outcomes).

### Execution

#### One input per handler

`Join` and `parent.spawn` both pair handlers with inputs by position.
The input and result types can differ across positions. Choose based on who
drives the work and how long it can live.

```text
Join::<Product![ReadHost, ParsePort]>::join

name ──► ReadHost ───► Result<Host, Error> ─┐
                                            ├──► caller receives both results
text ──► ParsePort ──► Result<Port, Error> ─┘

parent.spawn with ReadHost and ParsePort

caller ──► submit owned jobs ──► HandlerTasks ──► await later
             │                                       │
             ├──► ReadHost(name)  ──► task outcome ──┤
             └──► ParsePort(text) ──► task outcome ──┘
```

The caller polls a [join](crates/main/cgp-concurrency/examples/join.rs) and can
lend data to its handlers. Once all finish, the caller gets a typed product with
one `Result` per handler in declaration order.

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

Execution policy can change who polls jobs or how many may run at once.
For the `Map` input combinator, the application chooses a limit. The caller
still polls the item handlers. Changing the limit preserves the transformation.

| Family | Application choice | What stays fixed |
| --- | --- | --- |
| `ParallelHandlers<Jobs, Select>` | A CGP `TypeProvider` keyed by the stage selects the `AsyncComputer`. The default is `Join<Jobs>`. | Distribute one input, wait for all results and select errors in declaration order. |
| `Map<H, Limit>` | A CGP `FieldGetter` keyed by the stage reads a positive item limit. The default reads `map_limit`. | Admit a finite batch in the caller and keep every result in input order. |
| `GraphHandlers<Definition>` | The application binds `HandlerGraphRunnerComponent`. The definition chooses edges, requested outputs and a node limit per invocation. | Validate before scheduling, propagate nested cancellation and return requested outputs in caller order. |

The default parallel join polls every branch. To cap a fixed group, select a
provider that controls admission and preserves the result product, or register
the branches as graph nodes under one node limit. The graph has its own failure
rules. Several graph definitions can choose different limits and share a runner.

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
requires no context binding. Set `Select` to `UseContext` to look up the provider
on the application. The [parallel example](crates/main/cgp-concurrency/examples/parallel.rs)
uses the same pipe on two editors.

```rust
type Summary = ParallelHandlers<Jobs, UseContext>;
type Pipeline = PipeHandlers<Product![Summary, DisplaySummary]>;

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

`ParallelHandlers` requires `ExecutesHandlers<Jobs>` for the
exact ordered product. A stage declaring A then B rejects `Join<Product![B, A]>`
even if both jobs have the same signature. Rust also checks the parallel result
types. A custom provider must forward the code tag and put each result in its
declared position, whatever the completion order.

Use `parent.spawn` explicitly when the caller needs to own tasks and handle cancellation,
panic or runtime failure. Those outcomes need an application decision before
they can enter a fallible pipe.

#### Scope of concurrency limits

| Policy | What occupies one slot | Who shares the limit |
| --- | --- | --- |
| Map stage limit | One active item, including all its nested checks | One map call |
| Graph definition | One active node, including a nested graph | One graph run |
| Blocking pool | One queued or running closure | All submissions using the same pool |

#### Choosing a map limit

`Map<H>` reads `map_limit` by default. For independent budgets on the same
application, select fields by name. The application supplies both numbers as
`NonZeroUsize` and can change them without changing the pipeline type.

```rust
use cgp::field::impls::UseField;

type Fetches = Map<Fetch, UseField<Symbol!("fetch_limit")>>;
type Resizes = Map<Resize, UseField<Symbol!("resize_limit")>>;
```

For a reusable stage, use `type Fetches = Map<Fetch, UseContext>`. Each application
implements `HasField<Fetches, Value = NonZeroUsize>` and chooses the field to
return. The full stage type is the key. Two aliases for the same type share that
selection. Use distinct field selectors when the same handler needs two limits.
The code tag still goes to the handler. Direct and delegated calls use the same
limit lookup.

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

Both helpers are private. The application supplies an ordinary handler for
fan-in. Here `Approve` checks that both receipts identify the same image.

When approval needs to inspect failures too, use `Promote<Join<Jobs>>`
with one input per job and pass the product of results to a reporting handler.

The [container example](crates/main/cgp-concurrency/examples/build/README.md)
also stages the image in a third branch.

#### Choosing one branch

Sometimes exactly one branch should receive the input. The proposed
`BranchHandlers` chooses by a predicate. The proposed `MatchHandlers` chooses
by the input variant and forwards its payload. The selected branch can itself
be a pipe, parallel group or graph.

```text
BranchHandlers
                       ┌── yes ──► Publish
image ─► ShouldPublish ┤
                       └── no ───► KeepLocal

MatchHandlers
                       ┌── Debug ───► BuildDebug
request ─► variant tag ┤
                       └── Release ─► BuildRelease
```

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

The graph also supports ordering without passing a value, registration that
varies per call, validation before work starts, a limit across the graph's nodes
and selection of which outputs to return. The [scheduling and failure rules](#validation-and-scheduling)
matter even for a simple diamond. A parallel group waits for all branches and
selects errors by declaration order. The default graph runner stops admitting
work on the first observed error and drains admitted nodes.

#### How the graph becomes one handler

The three composition providers implement the same `Handler` contract.
`PipeHandlers` connects stages in sequence. `ParallelHandlers` sends one input
to every branch. The graph adapter represents a whole dependency graph, which
can have several roots. Each root receives an input at registration.

| Part | Role in the example |
| --- | --- |
| `DefineGraph::register` | Split the request into source and pending policy, register the dependencies, choose a limit and request the approval output. |
| `HandlerGraph` | Build and validate the typed graph. Call `run` directly when the caller owns the graph. |
| `HandlerGraphRunnerComponent` | Select the scheduling provider on the context. The default algorithm is `RunDependencyGraph`. |
| `GraphHandlers<Definition>` | Build a fresh graph for one handler call, run it with the application's provider and return the requested values or an application error. |

The smoke node runs a parallel group so it can pass the image along with the
test result. The release pipe takes the graph's approval and publishes the image.

```rust
type Smoke = ParallelHandlers<Product![ReturnInput, SmokeTest]>;
type Release = PipeHandlers<Product![GraphHandlers<Checks>, Publish]>;
```

Each handler registered as a node occupies one slot until it returns. Its internal
checks can overlap. Register those checks as separate nodes if the graph's
limit must count each one. See the [runnable graph stage](#use-a-graph-as-a-handler).

For the earlier graph names and a custom runner binding, see the
[provider migration guide](crates/main/cgp-concurrency/README.md#migrating-graph-providers).

### Input combinators

An input combinator applies an ordinary handler across a collection. Its name
describes what happens to each item. The context supplies any concurrency limit.

#### One handler, many inputs

`Map<H>` applies the same handler to each item of a finite collection. The context
supplies a [stage limit](#choosing-a-map-limit), defaulting to `map_limit`. With a
limit of two, either completion frees a slot for the next input. Every result keeps its input position, including errors.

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
maps a whole parallel group over each document. The types describe the checks.
The application sets the limit when it constructs the context.

```rust
type Checks = ParallelHandlers<Product![CheckBytes, CheckLines]>;
type Review = Map<Checks>;

#[derive(HasField)]
struct Limits {
    map_limit: NonZeroUsize,
    max_bytes: usize,
    max_lines: usize,
}

// Inside the caller
let limits = Limits { map_limit: NonZeroUsize::new(2).unwrap(), max_bytes: 12, max_lines: 1 };
let reports = Review::map(&limits, documents).await;
```

Two documents can be active, each with two checks. That means up to four active
checks. A document holds its slot until both checks finish.
With a limit of one, documents run in sequence and the two checks on each
document can still overlap. Each map invocation has its own slots.

#### Adapting a computation to a handler

Reuse CGP for the transitions between stages.

| Need | Use |
| --- | --- |
| Pass a value through unchanged | `ReturnInput`, also useful for retaining the original in a fan-out group |
| Feed one success into another handler | `ComposeHandlers<A, B>` for a pair or `PipeHandlers<Stages>` for a list |
| Pass every map or join result to an application handler | `Promote<Map<H>>` or `Promote<Join<Jobs>>` |
| Propagate an async computer's single `Result<T, E>` as the handler result | `TryPromote` when `E` is the context error |
| Choose one branch, validate or convert a value | See the [proposed upstream adapters](#proposed-upstream-cgp-adapters) |

The [composition tests](crates/tests/cgp-concurrency-tests/tests/acceptance/composition.rs)
reuse one fallible pipe in a batch and a graph.

## Dependency graphs

Use a graph when a stage depends on selected earlier results, registrations vary by
invocation or the whole computation shares a concurrency limit. Each registration gets
a distinct graph-scoped ID, even when two nodes use the same handler.

### Composition and execution

| API | Responsibility |
| --- | --- |
| `HandlerGraph` | Register nodes, validate dependencies and run a graph directly. |
| `DefineGraph::register` | Build a fresh graph from each input and select its limit and outputs. |
| `GraphHandlers<Definition>` | Expose that definition as an ordinary CGP handler. |
| `HandlerGraphRunnerComponent` | Bind the scheduling provider. Consumers require `CanRunHandlerGraph`. |
| `HandlerGraphRunner` | Implement scheduling for a validated graph. The default is `RunDependencyGraph`. |

For a direct run, bind `HandlerGraphRunnerComponent` to `RunDependencyGraph`.
For `GraphHandlers`, use `WithGraphScope<RunDependencyGraph>` or supply a
`NestedGraphScope` in a custom runner. The scoped binding supports both entry
points and carries cancellation through nested calls. See the
[custom runner](crates/main/cgp-concurrency/README.md#migrating-graph-providers).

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
incomplete execution if a runner returns success early.
[Runner example](crates/main/cgp-concurrency/examples/run_graph.rs)

### Failure, cancellation and drop

- **Failure.** The default runner stops admission on the first observed error, releases
  skipped work and drains admitted handlers. Failure leaves the cancellation token
  unchanged. A sibling waiting only on that token needs an explicit cancellation request.
  An error recorded by `drain_after_error` survives provider cleanup and cancellation.
  [Cancel during an error drain](crates/main/cgp-concurrency/examples/cancel_graph.rs)
- **Cancellation.** `run.cancel()` signals immediately. Await the run to drain admitted
  handlers. Handlers can observe a clone of `graph.cancellation_token()`. A run cancelled
  before its first poll still validates, then exits before binding the context or starting work.
- **Drop.** Dropping the run releases queued inputs, active futures and retained outputs,
  including during a drain. A running [blocking closure](#blocking-work) retains its slot.
- **Composition.** `GraphHandlers` forwards handler errors. The application's
  `CanRaiseError<GraphRunError<Infallible>>` translates invalid, cancelled and incomplete runs.

A nested DAG holds one outer slot and has its own limit. Wire
`WithGraphScope<RunDependencyGraph>` and provide a `graph_scope: GraphScope` field
to bind a child token on a per-invocation context clone. Custom contexts can supply
`NestedGraphScope`. The scope passes through ordinary pipes. Parent cancellation
signals descendants. Cancelling a child signals only its subtree. If that child returns
an error, the parent applies its ordinary failure policy. Top-level runs are independent.

### Hypershell graph definitions

The facade re-exports `#[graph]` and `hypershell!` from `cgp_concurrency::hypershell`.
Use them for a fixed graph of application commands with unit input.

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

The macro generates a `DefineGraph` implementation and an alias for `GraphHandlers`. Here it registers
one root, shares its output and connects both readers with `then`. Wire each command
tag to a handler and the endpoint tag to `Endpoint`. The two readers receive the same
`Arc`. Their terminal outputs form a product in declaration order. A single terminal
node returns its value directly. [Runnable example](crates/main/cgp-concurrency/examples/hypershell.rs)

Names refer to earlier registrations. Use `At<N>` for the zero-based position of a
repeated command. Rust checks the generated handler inputs and owned moves. Each
invocation uses the application's configured graph runner and validates the limit
before starting work. [Repeated commands and builder equivalence](crates/tests/cgp-concurrency-tests/tests/acceptance/hypershell.rs)

## Dependency direction and ownership

The [crate map](#where-each-operation-belongs) separates group policy from native
task submission. The facade can re-export either runtime adapter. The adapters
implement the portable task contracts and have no dependency on the facade.

The application selects local or worker spawners on its parent context.

Both adapters expose an `Executor` for owned `Send` tasks and a `LocalExecutor` for
owned tasks that can hold thread-local state. Their `block_on` drives the selected
executor and accepts a borrowed future. Tokio's local executor drives its own `LocalSet`.
Inside an entered Tokio runtime, the facade's `tokio::spawn` uses the current handle
and returns the same abort-on-drop task owner.

## How handlers run

Join and map can run non-`Send` futures. Dropping either operation drops its pending futures
and retained results. A handler panic unwinds through the caller when unwinding is enabled.

### Map finite collections in the caller's task

Call `Map::<Branch>::map(&app, inputs)` or bind `Map<Branch>` to
`AsyncComputerComponent`. The [stage selector](#choosing-a-map-limit) reads a positive limit through
CGP field access. The map reads it once per invocation and pulls inputs only
when a slot is free. The result vector grows with the batch. Dropping the map
also drops the iterator and any unread inputs it owns.
[Map example](crates/main/cgp-concurrency/examples/map.rs)

### Fork owned tasks

Each child owns its input and a clone of the child context, so the group can outlive its
parent. Local spawning accepts `'static` futures and outputs, including non-`Send` values.
Worker spawning also requires a `Send` future, output, and handle. `SendHandler` expresses
the worker future bound. Awaiting the group collects one `TaskOutcome<Result<Output, Error>>`
per child in declaration order.

| Operation | When work starts and how it ends |
| --- | --- |
| `spawn` | Submits all children before returning the owned group. |
| `try_spawn` | Submits in declaration order on first poll. An empty group succeeds. On the first refusal, it stops submission, aborts all accepted children, drains them together, then returns the admission error. |
| `spawn_cancellable` | Gives the child constructor a fresh token. Calling `tasks.cancel()` signals it immediately and returns the join. Children may acknowledge cancellation or finish normally. |

Dropping the group or an unfinished join requests abort for remaining children. Dropping an
unpolled submission releases its inputs before any child starts.
[Fork API and examples](crates/main/cgp-concurrency/README.md#fork-handlers)

## Cancellation and outcomes

Fallible spawn rejects a task with `SpawnError::Cancelled` if its token was already signalled.
After admission, `request_cancel()` signals every clone of the token and lets the work clean
up. Each owner can independently request `abort()`. A pending spawned future stops at a poll boundary,
and a completed task keeps its outcome. The executor must run to reclaim the task.
A caller can drop a pending `drain()` and borrow the owner again to
observe termination after the task future is destroyed.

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

## Extending the design

The facade and portable runtime are `no_std`. Adapters may use `std`. The facade builds with
neither, either, or both runtime features. All crates forbid unsafe code. Bare-metal support
requires a compatible dependency chain and a successful target build.

Add a portable operation when a public feature needs it and both adapters can honor its
contract. Leave storage to the provider. When a contract changes,
update the public guide and verify the behavior through the facade. Exercise a replaceable
component with a second representation. [Testing strategy](TESTING.md) · [Release tasks](TASKS.md)
