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
