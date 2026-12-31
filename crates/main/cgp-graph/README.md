# cgp-graph

Use `Graph!` to describe which handlers depend on each other.
`DagHandlers` checks the graph at compile time. Enable `execution` to
run it on one request or a stream.

## Declare nodes and edges

In the [publishing example][publish], `Build` and `LoadPolicy` can start
together. `Inspect` needs only the image, so it can start while the policy
loads. `Approve` needs both results.

```text
            ┌─ Build ──→ Inspect ──┐
Revision ───┤                      ├──→ Approve ──→ Receipt
            └─ LoadPolicy ─────────┘
```

Only the handler types are needed to declare the graph.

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
type Release = DagHandlers<Graph![Nodes, Edges]>;
```

List each handler once, before its consumers. The last handler supplies
the result. Each edge `(From, To)` sends the output of `From` to `To`.

## Check explicit dependencies

| Incoming edges | Handler input | Example |
| --- | --- | --- |
| None | The request | `Build` takes a `Revision` |
| One | The producer’s whole result | `Inspect` takes an `Image` |
| Several | A product in edge order | `Approve` takes `Product![Report, Policy]` |

Edge order fixes the input order even if the jobs finish in reverse or
return the same type. Each result can move once. To include the original
request in a join, add CGP’s `ReturnInput` as a root. Each extra root
requires one clone of the request.

`Graph!` rejects duplicate nodes and unknown endpoints. Once the handlers
are implemented, `Release::check::<App, Publish, Revision, Receipt>()`
checks their inputs and the final result without an executor.

Here is a complete check for a graph that returns its input unchanged.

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
For two or more jobs, set `max_parallelism: NonZeroUsize` to limit active
jobs per request. Worker jobs also need `SendHandler`.

- **One request.** `app.handle(tag, revision).await` runs a one-item stream.
- **A feed.** `Release::stream(&app, tag, revisions)` binds the jobs on the
  first poll. It yields one `Result` before reading the next revision.
  The [revision example][revisions] shows how to resume a pending read.
- **Overlapping requests.** `Map::<Release>::stream(&app, tag, revisions)`
  uses `map_limit` to bound requests. Each gets its own job limit.

Import `cgp_handler::CanHandle` for `handle` and
`cgp_concurrency::StreamPipeline` for `stream`.

### Compose stages

`PipeHandlers<Product![First, Second]>` passes the first graph’s result
to the second. In a stream, the next stage receives the whole item,
including the `Result` wrapper. `ParallelHandlers<Product![First, Second]>`
gives both graphs the same input.

An existing `AttachStream<S>` stage can feed a graph unchanged.
In `PipeHandlers<Product![First, Fuse, Second]>`, the generic `Fuse` stage
can keep `Previous: AttachStream<S>` and `type Item = Previous::Item`.
It must forward every item, including the final error, and finish when
its input ends. A logger `Log` that accepts only results should declare
`type Item = Result<T, E>` and carry `Mode` and `Via` in
`AttachStream<S, Mode, Via>`.

Use `cgp_handler::PipeHandlers` at every nesting level.
`Feed::stream(&app, tag, source)` infers map forwarding and attaches on the first poll.
To attach immediately, import `cgp_handler::Computer` and
`cgp_concurrency::stream::AttachStream`, then call
`Feed::compute(&&app, tag, ()).attach(source)`.
If `&App` delegates `ComputerComponent` to `Feed`, use `CanCompute`
and call `(&app).compute(tag, ()).attach(source)`.

In longer pipes, direct attachment can need an explicit hint. Use
`cgp_concurrency::stream::Forwarded` for maps after a graph, as in
`PipeHandlers<Product![First, Fuse, Forwarded<Map<Inspect>>, Fuse, Second]>`.
The same applies to `Filter` and `FilterMap`.

When `Log` feeds `Fuse`, use
`PipeHandlers<Product![First, Forwarded<Log>, Fuse, Second]>` with either
attachment method. With `Fuse` first, plain `Log` works.

A map or filter can handle ordinary errors as data.
On cancellation, running calls finish. Each queued item skips the handler
and returns its original error or a cancellation error.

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
- `app.cancel.request_cancel()` stops intake and wakes an idle reader.
  A request pulled during cancellation gets a cancellation error.
  If already cancelled, a feed reads nothing and a direct call returns
  the cancellation error.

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
