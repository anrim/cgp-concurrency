# Composing concurrent handlers

A CGP handler takes a context, a code tag and a typed input. It returns one output or
an application error. A whole pipe or dependency graph can implement the same contract,
so callers can nest them.

## Package boundaries

Arrows show the main dependency paths. The application can use the facade without
either of the optional runtime adapters shown by dashed arrows.

```mermaid
flowchart TB
    app["Application<br/>Domain handlers and provider selection"]
    app --> handlers["cgp-handler<br/>Handler and sequential composition"]
    app --> facade["cgp-concurrency<br/>Joins, bounded maps and graphs"]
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

- **Data flow.** CGP's `PipeHandlers` forwards successful outputs. The application
  defines typed inputs, graph edges and requested outputs. Insert an ordinary handler
  when two stages need different representations. Variant dispatch belongs in `cgp-dispatch`.
- **Execution.** The concurrency facade drives joins, bounded maps and graph scheduling.
  Bind execution providers on the context. Keep reusable services there and pass
  per-invocation values through the handlers.
- **Ownership.** The portable runtime supplies task owners, cancellation and outcomes.
  Tokio and Smol implement native execution. A future workflow package could share
  run history or recovery across applications.

### Proposed upstream CGP adapters

Keep general adapters with their first caller and propose reusable ones upstream.
Extract a separate handler extension crate only when several callers need it.

| Upstream home | Proposed composition |
| --- | --- |
| `cgp-handler` | Insert `ConvertTo<T>` or `TryConvertTo<T>` as a stage. Lift a fallible computer with `RaiseResult` and `CanRaiseError`. |
| `cgp-handler` | `BranchHandlers<P, Yes, No>` borrows the input for a predicate and moves it into one branch. `Validate<P, E>` uses `ReturnInput` and `RaiseError<E>` as the branches. |
| `cgp-dispatch` | `MatchHandlers` dispatches a variant by payload type through context wiring and forwards the selected result. |

## Choosing concurrency

| Caller needs | Operation | Result |
| --- | --- | --- |
| Feed one success into the next stage | `PipeHandlers` | Final output or the first error |
| Run a fixed list with distinct inputs | `JoinHandlers` | Every result in declaration order |
| Apply one handler to many inputs | `BoundedParallel` | Every result in input order |
| Start owned tasks and await them later | `SpawnLocalTasks` or `SpawnWorkerTasks` | One terminal outcome per child |
| Schedule dependencies under a shared limit | `HandlerGraph` or `GraphHandlers<Definition>` | Requested outputs or a graph error |

The caller polls pipes, joins, maps and the default graph runner. Their handlers may
borrow data and hold local values across an await. Spawned tasks own their inputs.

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

Dropping an owned group requests abort. Await cleanup to observe termination. See [cancellation and outcomes](#cancellation-and-outcomes).

### Choosing execution policy

Use a pipe when each stage needs the previous result. Use a graph when
different nodes become ready at different times. For example, a smoke test
can start after a build while a scan also waits for a policy. Register the
build and policy fetch as independent roots. Share the build output and give
the scan both inputs. Only the scan waits for the policy.

The graph definition sets the node limit. The application selects a runner
for both direct and composed calls.

| Limit | One slot covers | Scope |
| --- | --- | --- |
| Finite map | One active input and all its nested work | One map call |
| Graph | One active node and all its nested work | One graph run |
| Blocking pool | One queued or running closure | All callers sharing that pool |

A nested graph holds one outer slot until it returns. Register checks as separate
nodes when the outer limit must count each check.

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

Graph handlers can borrow the invocation input. Use an owned task when the
caller needs to submit work now and await its outcome later. The
[composition roadmap](TASKS.md#v070--composable-concurrency) covers parallel
branches, finite maps and owned forks.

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

Wire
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

The [package diagram](#package-boundaries) shows the dependency direction.
The facade owns admission, ordering and group cleanup. Each runtime provider
implements the portable operations for its executor.

`SpawnWorkerTasks<Jobs>` implements `HandlerTaskSpawnerComponent` by borrowing the parent's
runtime through `HasRuntime` and submitting each child through `CanSpawnTask`. Replace the
runtime’s spawn provider to change admission. [Fork example](crates/main/cgp-concurrency/examples/fork.rs)

Both adapters expose an `Executor` for owned `Send` tasks and a `LocalExecutor` for
owned tasks that can hold thread-local state. Their `block_on` drives the selected
executor and accepts a borrowed future. Tokio's local executor drives its own `LocalSet`.
Inside an entered Tokio runtime, the facade's `tokio::spawn` uses the current handle
and returns the same abort-on-drop task owner.

## How handlers run

Join and map can run non-`Send` futures. Dropping either operation drops its pending futures
and retained results. A handler panic unwinds through the caller when unwinding is enabled.

### Join a fixed set of handlers

`JoinHandlers<Jobs>` pairs each handler with its input. It polls pending branches and keeps
each result, including an application error, until all finish. The caller gets a typed product
in declaration order, so one branch can return a borrowed title and another a word count.
[Join example](crates/main/cgp-concurrency/examples/join.rs)

### Map finite collections in the caller's task

`BoundedParallel<Branch, LIMIT>` reads one input per free slot. Success or error frees the
slot immediately. Results accumulate in input order, so the compile-time limit bounds active
handlers and the result vector grows with the batch. Dropping the map releases unread input.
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
