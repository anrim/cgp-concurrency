# cgp-graph

Check the inputs and result of a flat dependency graph of CGP handlers at
compile time. The crate uses `cgp-core` and `cgp-handler`. It needs no executor.

```rust
extern crate cgp_core as cgp;

use cgp::prelude::*;
use cgp_graph::Dag;
use cgp_handler::ReturnInput;

struct App;
impl HasErrorType for App {
    type Error = ();
}

type Echo = Dag<Product![ReturnInput]>;
const _: () = Echo::check::<App, (), u32, u32, _>();
```

The first handler takes the request. Each later input must match the request
or a unique earlier output. A product can come from one producer or join
several inputs. Each owned result can move once. The last handler determines
the graph's result. Leave the final `_` for Rust to infer the wiring.

A type alias alone does not check the graph. Use `Dag::check` for a concrete
application or a `DagPlan` bound in generic code. Checking never calls a handler.
If Rust cannot infer `_`, look for duplicate producers or an output with the
same type as the request.

In the [publishing example](examples/publish.rs), `Build` and `LoadPolicy`
both accept a `Revision`. They produce an `Image` and a `Policy`. `Approve`
takes `Product![Policy, Image]` and produces a `Receipt`. The order of its
inputs comes from its own signature.

## Run a flat DAG

Enable `execution` to run the same declaration on one request or a stream.
The [revision example](examples/revisions.rs) wires
`AsyncExecutorComponent` to `InlineExecution`, exposes a `cancel: CancellationToken`
field and implements `CanRaiseError<Cancelled>`. Local and worker execution
use the same spawning and error bindings as `cgp_concurrency::stream::Map`.
No `map_limit` or `max_parallelism` field is needed.

Use `Release::handle(&app, tag, revision).await` for a single request or
`Release::stream(&app, tag, revisions)` for a live feed. Both use one job slot.
Jobs run in declaration order. One root takes the original request. Each
additional root needs one clone. Results move into their consumer in the
order its signature declares. Even a job with no consumer must succeed.
An error skips the remaining jobs for that request and leaves the feed open.

A direct call uses the stream stage on one item. The first poll attaches
the source and binds each job once. Each read yields one `Result` before
the next input is pulled. In `PipeHandlers`, a job receives the predecessor's
whole item, including any `Result` wrapper.

For a multi-job graph inside a CGP provider, leave the plan parameter
for Rust to infer. For example, use `type Pipeline<P> = PipeHandlers<Product![Decode, Dag<Jobs, P>]>;`
and `Pipeline::<_>::stream(&app, tag, source)`. A fixed-command `Handler`
can call `Release::handle(self, tag, input).await` in its implementation.

Dropping a read preserves pending work. Dropping the stream releases inline
work or requests abort of the spawned task. Drive the executor for cleanup.
Requesting cancellation on `app.cancel` stops intake and wakes an idle
reader. If cancellation arrives while the source yields an item, the stage
reports cancellation for that item and skips dispatch. An already admitted
job drains before the stage reports cancellation once.
A pre-cancelled feed ends without pulling. A pre-cancelled direct call
returns the application's cancellation error.
