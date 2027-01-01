Use a [`Graph!`](crate::Graph) as one CGP handler or stream stage.

[`Self::check`] follows the edges to check each handler’s inputs and the
final result without an executor. Enable `execution` to bind the graph to
`HandlerComponent` or [run it on a feed](crate#publish-a-revision).

List each producer before its consumers. Each output can move once.
The last handler supplies the result.

- A root takes the request.
- One incoming edge passes the producer’s whole result.
- Several edges form a `Product!` in edge order.

Here `Primary` and `Backup` both produce a `Score`. The edges tell `Compare`
to take the backup score first.

```rust
# extern crate cgp_core as cgp;
# mod example {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/scores.rs"));
use cgp_graph::{DagHandlers, Graph};

type Nodes = Product![Primary, Backup, Compare];
type Edges = Product![(Backup, Compare), (Primary, Compare)];
type ReviewGraph = Graph![Nodes, Edges];
type Review = DagHandlers<ReviewGraph>;

const _: () = Review::check::<App, Evaluate, Request, bool>();
# }
```

## Select handlers by role

By default, each node is its own handler. With `UseContext`, the application
binds each role to a handler. To swap a handler, change only its binding.
Two roles can use the same handler and still produce separate results.

```rust
# extern crate cgp_core as cgp;
# mod example {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/scores.rs"));
use cgp::component::UseContext;
use cgp_graph::{DagHandlers, Graph};

struct Left;
struct Right;
struct Decide;
type Roles = Product![Left, Right, Decide];
type Edges = Product![(Left, Decide), (Right, Decide)];
type Review = DagHandlers<Graph![Roles, Edges], UseContext>;

delegate_components! {
    App {
        Left: Primary,
        Right: Backup,
        Decide: Compare,
    }
}
const _: () = Review::check::<App, Evaluate, Request, bool>();
# }
```

<details>
<summary>Examples that fail to compile</summary>

Every role needs a binding, even when the role itself implements `Handler`.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod example {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/scores.rs"));
# use cgp::component::UseContext;
# use cgp_graph::{DagHandlers, Graph};
type ScoreJob = DagHandlers<Graph![Product![Primary], Product![]], UseContext>;
const _: () = ScoreJob::check::<App, Evaluate, Request, Score>();
# }
```

An empty graph has no result.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod example {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/scores.rs"));
# use cgp_graph::{DagHandlers, Graph};
type Empty = DagHandlers<Graph![Product![], Product![]]>;
const _: () = Empty::check::<App, Evaluate, Request, Score>();
# }
```

A node cannot depend on itself, even when its input and output types match.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod example {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/scores.rs"));
# use cgp_graph::{DagHandlers, Graph};
use cgp_handler::ReturnInput;
type Edges = Product![(ReturnInput, ReturnInput)];
type Cycle = DagHandlers<Graph![Product![ReturnInput], Edges]>;
const _: () = Cycle::check::<App, Evaluate, Score, Score>();
# }
```

A consumer cannot precede its producer.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod example {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/scores.rs"));
# use cgp_graph::{DagHandlers, Graph};
use cgp_handler::ReturnInput;
type Nodes = Product![ReturnInput, Primary];
type Forward = DagHandlers<Graph![Nodes, Product![(Primary, ReturnInput)]]>;
const _: () = Forward::check::<App, Evaluate, Request, Score>();
# }
```

Without an edge from `Build`, `Inspect` receives a `Revision`. It needs an
`Image`. Explicit graphs never infer a missing edge.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod example {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
type Missing = DagHandlers<Graph![Product![Build, Inspect], Product![]]>;
const _: () = Missing::check::<App, Publish, Revision, Report>();
# }
```

`Primary` handles `Evaluate` only. Matching the input and result types
cannot make it handle `Preview`.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod example {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/scores.rs"));
# use cgp_graph::{DagHandlers, Graph};
struct Preview;
type One = DagHandlers<Graph![Product![Primary], Product![]]>;
const _: () = One::check::<App, Preview, Request, Score>();
# }
```

`Approve` expects the report before the policy.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod example {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
type WrongOrder = Product![(Build, Inspect), (LoadPolicy, Approve), (Inspect, Approve)];
type Reversed = DagHandlers<Graph![Nodes, WrongOrder]>;
const _: () = Reversed::check::<App, Publish, Revision, Receipt>();
# }
```

Repeating an edge moves the same score twice, even if the score implements `Copy`.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod example {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/scores.rs"));
# use cgp_graph::{DagHandlers, Graph};
type Nodes = Product![Primary, Compare];
type Edges = Product![(Primary, Compare), (Primary, Compare)];
type Repeated = DagHandlers<Graph![Nodes, Edges]>;
const _: () = Repeated::check::<App, Evaluate, Request, bool>();
# }
```

Indexing the nodes preserves the same ownership check.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod example {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/scores.rs"));
# use cgp_graph::{DagHandlers, Graph};
#[cgp_graph::cgp_index]
type Nodes = Product![Primary, Compare];
type Edges = Product![(Primary, Compare), (Primary, Compare)];
type Repeated = DagHandlers<Graph![Nodes, Edges]>;
const _: () = Repeated::check::<App, Evaluate, Request, bool>();
# }
```

Two different consumers also cannot move the same result.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod example {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/scores.rs"));
# use cgp_graph::{DagHandlers, Graph};
use cgp_handler::{PipeHandlers, ReturnInput};
type Echo = PipeHandlers<Product![ReturnInput]>;
type Nodes = Product![Primary, ReturnInput, Echo];
type Edges = Product![(Primary, ReturnInput), (Primary, Echo)];
type Shared = DagHandlers<Graph![Nodes, Edges]>;
const _: () = Shared::check::<App, Evaluate, Request, Score>();
# }
```

The expected result must match the last handler’s output.

```compile_fail,E0271
# extern crate cgp_core as cgp;
# mod example {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/scores.rs"));
# use cgp_graph::{DagHandlers, Graph};
type One = DagHandlers<Graph![Product![Primary], Product![]]>;
const _: () = One::check::<App, Evaluate, Request, bool>();
# }
```

</details>
