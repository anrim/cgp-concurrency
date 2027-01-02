# cgp-graph

Declare dependencies with `Graph!` and check handler signatures with
`DagHandlers`. Enable `execution` to run the same graph on one request
or a stream.

[Check a graph](#check-explicit-dependencies) · [Run it](#run-one-request-or-a-stream) ·
[Compose stages](#compose-stages) · [Cancellation](#errors-and-cancellation) ·
[Generic graphs](#export-a-generic-graph)

## Declare nodes and edges

In the [publishing example][publish], `Build` and `LoadPolicy` can start
together. `Inspect` needs only the image, so it can start while the policy
loads. `Approve` needs both results.

```text
            ┌─ Build ──→ Inspect ──┐
Revision ───┤                      ├──→ Approve ──→ Receipt
            └─ LoadPolicy ─────────┘
```

Declare the connections without choosing an executor.

```rust
extern crate cgp_core as cgp;
use cgp::prelude::*;
use cgp_graph::{DagHandlers, Graph};

struct Build;
struct LoadPolicy;
struct Inspect;
struct Approve;

type Nodes = Product![Build, LoadPolicy, Inspect, Approve];
type Edges = Product![(Build, Inspect), (Inspect, Approve), (LoadPolicy, Approve)];
type ReleaseGraph = Graph![Nodes, Edges];
type Release = DagHandlers<ReleaseGraph>;
```

Each edge `(From, To)` sends the output of `From` to `To`. `Graph!` finds
both nodes by type and rejects duplicate nodes and unknown endpoints.

## Check explicit dependencies

List each producer before its consumers. The last node supplies the result.
`DagHandlers` uses the incoming edges to determine each handler’s input.

| Incoming edges | Handler input | Example |
| --- | --- | --- |
| None | The request | `Build` takes a `Revision` |
| One | The producer’s whole result | `Inspect` takes an `Image` |
| Several | A product in edge order | `Approve` takes `Product![Report, Policy]` |

Edge order matters even when two producers return the same type.
Each result can move once. To include the request in a join, add CGP’s
`ReturnInput` as a root. At run time, each extra root needs one request clone.

`Release::check::<App, Publish, Revision, Receipt>()` checks the dependency
order, handler signatures and result ownership without an executor.
Here is the same check for a graph that returns its input unchanged.

```rust
extern crate cgp_core as cgp;
use cgp::error::ErrorOnly;
use cgp::prelude::*;
use cgp_graph::{DagHandlers, Graph};
use cgp_handler::ReturnInput;

type Echo = DagHandlers<Graph![Product![ReturnInput], Product![]]>;
const _: () = Echo::check::<ErrorOnly<()>, (), u32, u32>();
```

## Run one request or a stream

Enable `cgp-graph/execution`. Bind `AsyncExecutorComponent` to
`InlineExecution`, `LocalExecution` or `WorkerExecution`. Provide
`cancel: CancellationToken` and implement `CanRaiseError<Cancelled>`.
For multiple jobs, set `max_parallelism: NonZeroUsize` per request.
Inline errors may borrow from the application. Worker jobs need `SendHandler`.

| Call | Behavior |
| --- | --- |
| `app.handle(tag, revision).await` | One request through a singleton stream. Bind `HandlerComponent: Release` and import `cgp_handler::CanHandle`. |
| `Release::stream(&app, tag, revisions)` | Bind jobs on first poll. Return one `Result` before pulling again. Import `cgp_concurrency::StreamPipeline`. |
| `Map::<Release>::stream(&app, tag, revisions)` | Overlap up to `map_limit` requests, each with its own job limit. Deliver ready results first. |

The [revision example][revisions] shows how to resume an interrupted read.

### Compose stages

In a stream pipe, the next stage receives the whole item, including
ordinary errors. In `PipeHandlers<Product![First, Checks, Second]>`,
each branch of `Checks` receives `First`’s `Result`. `Second` receives
one group result. Use `ParallelHandlers<Product![First, Second]>` to
give two graphs the same input.

Use `cgp_handler::PipeHandlers` at every nesting level.

| Attachment | Call |
| --- | --- |
| First poll | `Feed::stream(&app, tag, source)` |
| Immediate | Import `cgp_handler::Computer` and `cgp_concurrency::stream::AttachStream`. Call `Feed::compute(&&app, tag, ()).attach(source)`. |
| Delegated | Bind `ComputerComponent` on `&App` to `Feed`. Import `CanCompute` and call `(&app).compute(tag, ()).attach(source)`. |

**Before a graph or parallel group**, bind `stream::StreamCancellationComponent`
on each custom prepared input. The execution checks show the source binding.

- Choose `stream::Interruptible` if a pending read can safely be dropped.
- For buffered or active work, choose `stream::Propagate` and implement
  `stream::ForwardStop`. Pass the signal upstream and drain started calls.
- A `stream::Queue` of maps or filters stops reading at the source and
  drains accepted items before a graph or group.

**Between graphs**, a generic adapter such as `Fuse` can keep
`Previous: AttachStream<S>` and `type Item = Previous::Item`. Require
`Previous::Item: Clone` only for cloneable results. Forward every item,
including the final error, and end with the input.

Both attachment methods use the same pipe. Maps, filters, groups and
graphs pass results to each other directly. Use `stream::Forwarded` when
a result-only logger feeds a generic adapter. Bind `StreamLifecycleComponent`
to `FromStage<P>` on a prepared adapter that forwards `P` unchanged and to
`Inherit` on ordinary map jobs, filter predicates and parallel branches.

| Stages | Why |
| --- | --- |
| `Checks, Map<H>, FilterMap<F>, Second` | Each stage carries the cancellation mode. |
| `First, Fuse, Map<Inspect>, Fuse, Second` | The map restores the mode for the second `Fuse`. |
| `First, Forwarded<Log>, Fuse, Second` | The logger sees the whole result. In reverse order, use `Fuse, Log`. |

For `Log`, declare `type Item = Result<T, E>`. Carry `Mode` and `Via` in
`AttachStream<S, Mode, Via>`. Implement `stream::AttachWithMode` and
forward the mode with `attach_mode` so cancellation reaches an earlier group.

### Errors and cancellation

The first job failure or cancellation stops new jobs for that request.
Even an unused job can fail the request. Keep polling until active jobs
finish and the first cause is reported once.

| Event | Result |
| --- | --- |
| Ordinary error | The next request can succeed. A following map, filter or group may handle the error as data. |
| `app.cancel.request_cancel()` | `Release::stream` and `Map::<Release>::stream` wake idle readers and stop intake. A pre-cancelled feed reads nothing. A pre-cancelled direct call returns cancellation. |
| Cancellation during a pull | The item gets a cancellation error without starting its job. Later items stay upstream. |
| Cancellation in a graph pipe | Maps, filters and groups on either side drain started calls. Queued calls preserve an earlier error or return cancellation. Later graphs skip execution. The default join preserves the first branch failure observed before cancellation. |
| Dropped read | Resume the same request on the next read. |
| Dropped stream | Release inline work and request abort of spawned tasks. Drive the executor through cleanup. |

A graph inside `Map`, `Map::owned` or `ParallelHandlers` watches
`app.cancel`. Keep polling to drain accepted work. A single pipe
carries this policy across stages automatically.

If you attach a live producer separately, use
`PipeHandlers<Product![stream::DrainResults, Next]>` for the consumer
or `map.drain_results().attach(producer)` for an owned map.
The producer must share the token, stop its own input and finish draining.
A raw stream can lose a pending read on cancellation, even if it shares
the token. Use raw input only when discarding that read is safe.

## Select handlers by role

With `UseContext`, nodes name roles. The application picks a handler
for each role in `delegate_components!`. Two roles can use the same
handler and still supply separate results.

```rust
extern crate cgp_core as cgp;
use cgp::component::UseContext;
use cgp::prelude::*;
use cgp_graph::{DagHandlers, Graph};
use cgp_handler::ReturnInput;

struct App;
impl HasErrorType for App {
    type Error = ();
}

struct Primary;
struct Backup;
struct Collect;
type Roles = Product![Primary, Backup, Collect];
type Edges = Product![(Backup, Collect), (Primary, Collect)];
type Review = DagHandlers<Graph![Roles, Edges], UseContext>;

delegate_components! {
    App {
        [Primary, Backup, Collect]: ReturnInput,
    }
}
const _: () = Review::check::<App, (), u32, Product![u32, u32]>();
```

Change a binding to replace a handler without editing the graph.
The application’s `TypeProviderComponent` stays free for other uses.

## Find a node by type

Ordinary products allow 16 nodes and 16 edges by default. Raise either
limit with `Graph![Nodes, Edges; nodes = 24, edges = 32]` or add
`#[cgp_index]` to the node product to remove both limits.

```rust
extern crate cgp_core as cgp;
use cgp::field::types::Index;
use cgp::prelude::*;
use cgp_graph::{IndexOf, Items, cgp_index};

struct Build;
struct Inspect;

#[cgp_index]
type Nodes = Product![Build, Inspect];

const _: PhantomData<Index<1>> = PhantomData::<IndexOf<Nodes, Inspect>>;
const _: Nodes<Items> = product![Build, Inspect];
```

`IndexOf` maps each type to its zero-based position. `Nodes<Items>` gives
you the original product for pipes and parallel groups. `Graph!` uses the
index automatically and produces the same graph type.

## Export a generic graph

Index the nodes and leave the limits unset. Callers can then choose
providers. Here CGP adapts an async reader and a fallible validator to
handlers. The adapters keep the nodes distinct even when both use
`ReturnInput`.

```rust
extern crate cgp_core as cgp;
use cgp::error::ErrorOnly;
use cgp::prelude::*;
use cgp_graph::{DagHandlers, Graph, cgp_index};
use cgp_handler::{Promote, PromoteAsync, ReturnInput};

#[cgp_index]
type Nodes<R, V> = Product![Promote<R>, PromoteAsync<V>];
type Edges<R, V> = Product![(Promote<R>, PromoteAsync<V>)];
pub type Pipeline<R, V> = DagHandlers<Graph![Nodes<R, V>, Edges<R, V>]>;

type Echo = Pipeline<ReturnInput, ReturnInput>;
const _: () = Echo::check::<ErrorOnly<()>, (), u32, u32>();
```

With explicit arguments like `Nodes<Json>`, `Graph!` expects an index.
For concrete products without one, pass bare aliases like `JsonNodes`
and `JsonEdges` or set a limit. Rust can defer checks until use, so
call `check` with the chosen types.

## Check several graphs together

Use `#[check_providers(First, Second)]` in CGP’s `check_components!`.
With identical edges, Rust can report overlap (`E0119`) for plain node
aliases or indexes from another crate. Name one graph to distinguish its
type without changing execution, as in
`Graph![Nodes, Edges; name = Symbol!("release")]`.

[publish]: examples/publish.rs
[revisions]: examples/revisions.rs
