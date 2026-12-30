# cgp-graph

Declare explicit dependencies with `Graph!` and check them with
`DagHandlers::check`. Use `Dag` to run handlers whose dependencies Rust
can infer from their input and output types.

## Declare nodes and edges

The edge `(Build, Inspect)` means `Inspect` depends on `Build`.

```rust
extern crate cgp_core as cgp;

use cgp::prelude::*;
use cgp_graph::Graph;

struct Build;
struct Inspect;

type Nodes = Product![Build, Inspect];
type Edges = Product![(Build, Inspect)];
type ReleaseGraph = Graph![Nodes, Edges];
```

Rust rejects duplicate nodes and unknown endpoints at declaration.
Ordinary products default to 16 nodes and 16 edges.
`Graph![Nodes, Edges; edges = 32]` raises only the edge limit.

## Check explicit dependencies

If two handlers both return a score, the edges tell the next handler
which score comes first. For example, `Product![(Backup, Compare),
(Primary, Compare)]` gives `Compare` the backup score first.

Each root takes the request. A single edge passes a whole result, even a
product. Several edges form a product in incoming edge order. Each result
can move once. List producers before consumers and put the final handler last.

## Find a node by type

Add `#[cgp_index]` to the node product to remove both search limits.
`Graph![Nodes, Edges]` uses the index automatically and produces the
same graph type. Several graphs can share the same index.

```rust
extern crate cgp_core as cgp;

use cgp::field::types::Index;
use cgp::prelude::*;
use cgp_graph::{Graph, IndexOf, Items, cgp_index};

struct Build;
struct Inspect;

#[cgp_index]
type Nodes = Product![Build, Inspect];
type Edges = Product![(Build, Inspect)];
type ReleaseGraph = Graph![Nodes, Edges];

type InspectPosition = IndexOf<Nodes, Inspect>;
const _: PhantomData<Index<1>> = PhantomData::<InspectPosition>;
const _: Nodes<Items> = product![Build, Inspect];
```

Each distinct node type maps to its zero-based position. Lookup goes
one way, from `Inspect` to `Index<1>`. Use `Nodes<Items>` to pass the
original ordered product to `PipeHandlers` or `ParallelHandlers`.

## Publish a revision

The [publishing example][publish] gives each revision two job slots.
Each job can start when its inputs and a slot are available. `Build`
and `LoadPolicy` can start together. The last handler supplies the result.

```text
           ┌─ Build ─→ Image ─→ Inspect ─→ Report ─┐
Revision ──┤                                       ├─→ Approve ─→ Receipt
           └─ LoadPolicy ────────────────→ Policy ─┘
```

If the image is ready first, `Inspect` can take the slot `Build` freed.
Only `Approve` waits for both the report and the policy.

`delegate_and_check_components!` binds `Build` to `(Publish, Revision)`.
`UseContext` calls it. The `const` declaration checks the connections
and the `Receipt` result at compile time.

`type Release = Dag<Product![UseContext, LoadPolicy, Inspect, Approve]>;`\
`const _: () = Release::check::<App, Publish, Revision, Receipt, _>();`

| Handler | Takes | Returns |
| --- | --- | --- |
| `Build` | `Revision` | `Image` |
| `LoadPolicy` | `Revision` | `Policy` |
| `Inspect` | `Image` | `Report` |
| `Approve` | `Product![Report, Policy]` | `Receipt` |

## Choose a feature

| Operation | `cgp-graph` feature |
| --- | --- |
| Declare nodes and edges with `Graph!` | Default |
| Look up a node with `#[cgp_index]` and `IndexOf` | Default |
| Check explicit dependencies and the result with `DagHandlers::check` | Default |
| Check inferred inputs and the result with `Dag::check` | Default |
| Run one request with `Dag::handle` | `execution` |
| Process a stream with `Dag::stream` | `execution` |

## Check a graph

The smallest graph returns its input. Both checks work without an executor.

```rust
extern crate cgp_core as cgp;

use cgp::prelude::*;
use cgp_graph::{Dag, DagHandlers, Graph};
use cgp_handler::ReturnInput;

struct App;
impl HasErrorType for App {
    type Error = ();
}

type Nodes = Product![ReturnInput];
type Edges = Product![];
type Echo = DagHandlers<Graph![Nodes, Edges]>;
const _: () = Echo::check::<App, (), u32, u32>();

type Inferred = Dag<Nodes>;
const _: () = Inferred::check::<App, (), u32, u32, _>();
```

Pass the application, command, input and expected output to `check`.
A type alias alone doesn't check them. With `Dag`, add `_` for Rust to infer
the connections or use a `DagPlan` bound in generic code.

- Each input must have one source, either the request or an earlier
  output. Two matching sources make the input ambiguous.
- A handler can take a whole product or combine outputs in the order it
  declares. `Approve` takes the report first even though `LoadPolicy` comes
  before `Inspect`.
- Each extra consumer of the request needs one clone. Each job result
  can move only once.

## Run one request or a stream

`Release::handle(&app, tag, revision).await` runs a one-item stream.
`Release::stream(&app, tag, revisions)` returns one `Result` per revision
before pulling the next.

- For a **finite batch**, use `collect::<Vec<_>>().await`. A missing policy
  fails only the affected revision.
- For an **open feed**, use `next().await`. The [revision example][revisions]
  reads a draft error, then accepts another revision on the same feed.

### Configure execution

Enable `execution` and import `cgp_concurrency::prelude::*`. Calling
`stream` prepares the stage. The first poll attaches the source and
binds each job once.

- Bind `AsyncExecutorComponent` to `InlineExecution`, `LocalExecution` or
  `WorkerExecution`. Both examples run inline.
- Provide `cancel: CancellationToken` and implement `CanRaiseError<Cancelled>`.
- For two or more jobs, set `max_parallelism: core::num::NonZeroUsize`.

### Compose stages

`PipeHandlers` passes the whole item, including any `Result` wrapper.
For a multi-job graph, use `Dag<Jobs, P>` in a `Pipeline<P>` alias.
`Pipeline::<_>::stream(&app, tag, source)` lets Rust infer `P`.

To overlap requests inline or locally, use
`Map::<Dag<Jobs, _>>::stream(&app, tag, revisions)`. `map_limit` bounds
concurrent requests. `max_parallelism` bounds jobs within each request.

For worker jobs, run the outer map inline and call `Release::handle`
with the worker application. Only jobs crossing threads need `SendHandler`.

### Errors and cancellation

Every job must succeed, even if its output goes unused. The first error
or cancellation the graph observes stops new jobs for that request. The
graph waits for active jobs to finish before returning that outcome.
After a job error, the feed can process the next request.

- Dropping a pending read preserves the request for the next read.
- Drop the stream to release inline work and request abort of spawned tasks.
  Keep driving the executor until cleanup finishes.
- `app.cancel.request_cancel()` stops intake and wakes an idle reader.
  If the source returns an item during cancellation, the graph reports
  cancellation for that item without starting a job.
- With cancellation already requested, a feed ends without pulling and
  a direct call returns the application's cancellation error.

[publish]: examples/publish.rs
[revisions]: examples/revisions.rs
