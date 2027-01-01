# cgp-graph

`Graph!` describes which nodes depend on each other. `DagHandlers` checks
that the handlers fit those connections. Enable `execution` to run the
same graph on one request or a stream.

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

Enable `cgp-graph/execution`. For `app.handle`, bind `HandlerComponent: Release`.
Bind `AsyncExecutorComponent` to `InlineExecution`, `LocalExecution`
or `WorkerExecution`.
Provide `cancel: CancellationToken` and implement `CanRaiseError<Cancelled>`.
Inline graphs can return errors that borrow from the application.
For two or more jobs, `max_parallelism: NonZeroUsize` limits active jobs
within each request. Worker jobs also need `SendHandler`.

- **One request.** `app.handle(tag, revision).await` runs a one-item stream.
- **A feed.** `Release::stream(&app, tag, revisions)` binds the jobs on the
  first poll. It yields one `Result` before reading the next revision.
  The [revision example][revisions] shows how to resume a pending read.
- **Overlapping requests.** `Map::<Release>::stream(&app, tag, revisions)`
  runs up to `map_limit` requests at once. Each gets its own job limit.

Import `cgp_handler::CanHandle` for `handle` and
`cgp_concurrency::StreamPipeline` for `Release::stream`.
A graph inside `Map`, `Map::owned` or `ParallelHandlers` watches
`app.cancel`. Keep polling to drain accepted work. A single pipe
carries this policy across stages automatically.

If you attach a live producer separately, use
`PipeHandlers<Product![stream::DrainResults, Next]>` for the consumer.
The producer must share the token, stop its own input and finish draining.
A raw stream can lose a pending read on cancellation, even if it shares
the token. Use raw input only when discarding that read is safe.

### Compose stages

`PipeHandlers<Product![First, Second]>` passes the first graph’s result
to the second. In a stream, the next stage receives the whole item,
including the `Result` wrapper. `ParallelHandlers<Product![First, Second]>`
gives both graphs the same input. In `PipeHandlers<Product![First, Checks, Second]>`,
`Checks` can be a parallel group. Its branches receive the whole result
of `First`. `Second` receives one result for the group.

Before the first graph or parallel group, bind
`stream::StreamCancellationComponent` on each custom prepared input.
Choose `stream::Interruptible` if a pending read can safely be dropped.
For a stage that buffers requests or owns active work, choose
`stream::Propagate` and implement `stream::ForwardStop`. Forward the
signal to the input, skip queued calls and let started calls finish.
The crate’s **Execution checks** show a complete source binding with
`execution` enabled.

Between two graphs, a generic stage like `Fuse` can keep
`Previous: AttachStream<S>` and `type Item = Previous::Item`. It can require
`Previous::Item: Clone` for cloneable results. Forward every item, including
the final error, and finish when the input ends.

Use `cgp_handler::PipeHandlers` at every nesting level.
`Feed::stream(&app, tag, source)` infers map forwarding and attaches on the first poll.
To attach immediately, import `cgp_handler::Computer` and
`cgp_concurrency::stream::AttachStream`, then call
`Feed::compute(&&app, tag, ()).attach(source)`.
If `&App` delegates `ComputerComponent` to `Feed`, use `CanCompute`
and call `(&app).compute(tag, ()).attach(source)`.

A prepared `stream::Queue` of maps or filters can precede a graph or group.
It stops reading at the source and drains accepted items. Maps, filters
and groups restore forwarding on both attachment paths. For example, use
`PipeHandlers<Product![First, Fuse, Map<Inspect>, Fuse, Second]>`.
Bind `StreamLifecycleComponent` to `FromStage<P>` on the prepared adapter
that wraps `P` and to `Inherit` on ordinary jobs such as `Inspect`.

For a logger `Log` that accepts only results, declare `type Item = Result<T, E>`
and carry `Mode` and `Via` in `AttachStream<S, Mode, Via>`. Implement
`stream::AttachWithMode` and forward the mode to the input with
`attach_mode` so cancellation reaches an earlier group. When `Log` feeds `Fuse`, use
`PipeHandlers<Product![First, Forwarded<Log>, Fuse, Second]>` with either
attachment method. With `Fuse` first, plain `Log` works.

A parallel group, map or filter can handle ordinary errors as data.
On cancellation, running calls finish. Each queued item skips the handler
and returns its original error or a cancellation error. This also applies
to maps, filters and groups before the first graph. Cancellation stops
intake and lets active checks finish. The default join keeps the first branch failure it observed
before cancellation. Otherwise the graph reports cancellation.

### Errors and cancellation

The first error or cancellation stops new jobs for that request.
The graph waits for active jobs to finish, then returns that first cause.
Even a job whose output goes unused can fail the request.

- After an error, the feed can process the next request.
- If you cancel while the first graph is running, the pipe waits for
  active jobs, skips the next graph and reports the first cause once.
- The next read resumes an interrupted request. Dropping the stream
  releases inline work and requests abort of spawned tasks. Keep driving
  the executor until cleanup finishes.
- For both `Release::stream` and `Map::<Release>::stream`,
  `app.cancel.request_cancel()` stops reads and wakes an idle reader.
  Keep polling until admitted requests finish. A request pulled during
  cancellation gets a cancellation error. If already cancelled, a feed
  reads nothing and a direct call returns the cancellation error.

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
