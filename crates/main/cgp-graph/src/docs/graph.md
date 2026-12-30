Declare a graph from a product of nodes and a product of edges.

`Graph!` resolves each endpoint to its position in the node product at
compile time. It needs no handler implementations or executor.

An edge `(From, To)` sends the result of `From` to `To`. Here `Inspect`
needs only `Build`. `Approve` takes the report first and the policy second.

```
# extern crate cgp_core as cgp;
use cgp::prelude::*;
use cgp_graph::Graph;
# struct Build;
# struct LoadPolicy;
# struct Inspect;
# struct Approve;
type Nodes = Product![Build, LoadPolicy, Inspect, Approve];
type Edges = Product![(Build, Inspect), (Inspect, Approve), (LoadPolicy, Approve)];
type ReleaseGraph = Graph![Nodes, Edges];
```

Each node type must be unique. Aliases count as the same type.
Both ends of every edge must name nodes in the list.
Use [`DagHandlers::check`](crate::DagHandlers::check) to check dependency
order, handler signatures and ownership.

# Limits

Ordinary products allow 16 nodes and 16 edges by default. Raise either
limit with `Graph![Nodes, Edges; nodes = 24, edges = 32]`. Larger limits
increase compile time.

Add [`#[cgp_index]`](macro@crate::cgp_index) to the node product to remove
both limits. Either form produces the same graph type.

```
# extern crate cgp_core as cgp;
# use cgp::prelude::*;
use cgp_graph::{Graph, Items, cgp_index};
# struct Build;
# struct Inspect;
#[cgp_index]
type Nodes = Product![Build, Inspect];
type Edges = Product![(Build, Inspect)];

type ReleaseGraph = Graph![Nodes, Edges];
type Plain = Nodes<Items>;
const _: PhantomData<ReleaseGraph> = PhantomData::<Graph![Plain, Edges]>;
```

# Checking graphs with the same edges

If CGP's `check_components!` reports overlapping implementations
(`E0119`) for distinct graphs, give one a type-level name, as in
`Graph![Nodes, Edges; name = Symbol!("release")]`. The name defaults
to `()`. It distinguishes graph types without changing how jobs run.

<details>
<summary>Examples that fail to compile</summary>

A duplicate node is invalid even without edges.

```compile_fail,E0282
# extern crate cgp_core as cgp;
# use cgp::prelude::*;
# use cgp_graph::Graph;
use cgp_handler::ReturnInput;
type Echo = ReturnInput;
type Nodes = Product![ReturnInput, Echo];
type Duplicate = Graph![Nodes, Product![]];
```

Both endpoints must appear in `Nodes`.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# use cgp::prelude::*;
# use cgp_graph::Graph;
# struct Build;
# struct Inspect;
type MissingSource = Graph![Product![Inspect], Product![(Build, Inspect)]];
```

```compile_fail,E0277
# extern crate cgp_core as cgp;
# use cgp::prelude::*;
# use cgp_graph::Graph;
# struct Build;
# struct Inspect;
type MissingDestination = Graph![Product![Build], Product![(Build, Inspect)]];
```

An indexed graph checks the source even when the alias is unused.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# use cgp::prelude::*;
# use cgp_graph::{Graph, cgp_index};
# struct Build;
# struct Inspect;
#[cgp_index]
type Nodes = Product![Inspect];
type MissingSource = Graph![Nodes, Product![(Build, Inspect)]];
```

The first 16 edges are valid. The destination of edge 17 is missing.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod limits {
# mod indexed {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/indexed.rs"));
# }
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/capacity.rs"));
# use self::indexed::Small as NodesByType;
# use cgp_graph::Graph;
struct Missing;
type Links = <Edges as AppendProduct<(N<0>, Missing)>>::Output;
type MissingDestination = Graph![NodesByType, Links];
# }
```

Each edge must be a pair.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# use cgp::prelude::*;
# use cgp_graph::Graph;
# struct Build;
# struct Inspect;
type Invalid = Graph![Product![Build, Inspect], Product![Build, Inspect]];
```

Indexed graphs also require pairs.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# use cgp::prelude::*;
# use cgp_graph::{Graph, cgp_index};
# struct Build;
# struct Inspect;
#[cgp_index]
type Nodes = Product![Build, Inspect];
type Invalid = Graph![Nodes, Product![Build, Inspect]];
```

A higher edge limit still allows only 16 nodes.

```compile_fail,E0080
# extern crate cgp_core as cgp;
# mod limits {
# use cgp_graph::Graph;
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/capacity.rs"));
type TooManyNodes = Graph![ExtraNode, Edges; edges = 17];
# }
```

A higher node limit still allows only 16 edges.

```compile_fail,E0080
# extern crate cgp_core as cgp;
# mod limits {
# use cgp_graph::Graph;
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/capacity.rs"));
type TooManyEdges = Graph![Nodes, ExtraEdge; nodes = 17];
# }
```

</details>
