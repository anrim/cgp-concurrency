//! Compile the declaration as a downstream caller with only upstream CGP providers.
extern crate cgp_core as cgp;

use cgp::prelude::*;
use cgp_graph::__private::{Here, There, Topology};
use cgp_graph::{DagHandlers, Graph};
use cgp_handler::{ComposeHandlers, PipeHandlers, ReturnInput};

type A = ReturnInput;
type B = PipeHandlers<Product![ReturnInput]>;
type C = ComposeHandlers<A, B>;
type Nodes = Product![A, B, C];
type Edges = Product![(B, C), (ReturnInput, C)];

// Specify positions independently of the lookup algorithm.
type First = Here;
type Second = There<First>;
type Third = There<Second>;
type Pairs = Product![(Second, Third), (First, Third)];
type Expected = Topology<Product![A, B, C], Product![(B, C), (A, C)], Pairs>;

const _: PhantomData<Expected> = PhantomData::<Graph![Nodes, Edges]>;
const _: PhantomData<Expected> = PhantomData::<Graph![Nodes, Edges; nodes = 3, edges = 2]>;
const _: PhantomData<Expected> = PhantomData::<Graph![Nodes, Edges; nodes = 24, edges = 32]>;

// A single root needs no edges, including when both limits are exact.
type Root = Topology<Product![A], Product![], Product![]>;
const _: PhantomData<Root> = PhantomData::<Graph![Product![A], Product![]; nodes = 1, edges = 0]>;

// A name distinguishes providers without imposing its own auto traits.
const _: () = {
    type Name = (std::rc::Rc<()>, core::marker::PhantomPinned);
    type Named = Graph![Product![A], Product![]; name = Name];
    const fn check<P: Send + Sync + Unpin>() {}
    check::<DagHandlers<Root>>();
    check::<DagHandlers<Named>>();
};

mod indexed {
    use cgp_graph::cgp_index;

    use super::*;

    #[cgp_index]
    type Indexed = Product![A, B, C];

    const _: PhantomData<Expected> = PhantomData::<Graph![Indexed, Edges]>;
    type Reversed = Product![(A, C), (B, C)];
    type Reordered = Topology<Nodes, Reversed, Product![(First, Third), (Second, Third)]>;
    const _: PhantomData<Reordered> = PhantomData::<Graph![Nodes, Reversed]>;
    const _: PhantomData<Reordered> = PhantomData::<Graph![Indexed, Reversed]>;

    // Capacities apply only to ordinary products.
    const _: PhantomData<Expected> = PhantomData::<Graph![Indexed, Edges; nodes = 0, edges = 0]>;
    type Isolated = Topology<Nodes, Product![], Product![]>;
    const _: PhantomData<Isolated> = PhantomData::<Graph![Indexed, Product![]]>;
}

#[path = "fixtures/capacity.rs"]
mod capacity;

#[path = "fixtures/indexed.rs"]
mod tables;

mod indexed_limits {
    use cgp::field::types::Index;
    use cgp::prelude::*;
    use cgp::types::TypeProviderComponent;
    use cgp_graph::__private::{Here, There, Topology};
    use cgp_graph::{Graph, Items};

    use super::capacity::{ExtraEdge, Nodes};
    use super::tables::{Large as Imported, Small};

    type Seventeen = Graph![Nodes, ExtraEdge; edges = 17];
    const _: PhantomData<Seventeen> = PhantomData::<Graph![Small, ExtraEdge]>;

    // The same edge connects the first two nodes of Small and the last two of Large.
    type Alias = Imported;
    check_components! {
        Alias { TypeProviderComponent: [Index<0>, Index<1>] }
    }
    type Link = Product![(Index<0>, Index<1>)];
    type FirstPair = Topology<Nodes, Link, Product![(Here, There<Here>)]>;
    const _: PhantomData<FirstPair> = PhantomData::<Graph![Small, Link]>;

    type Four<P> = There<There<There<There<P>>>>;
    type Sixteen<P> = Four<Four<Four<Four<P>>>>;
    type P64 = Sixteen<Sixteen<Sixteen<Sixteen<Here>>>>;
    type Expected = Topology<Imported<Items>, Link, Product![(P64, There<P64>)]>;
    const _: PhantomData<Expected> = PhantomData::<Graph![Alias, Link]>;
}

mod limits {
    use cgp::field::traits::AppendProduct;
    use cgp::field::types::Index;
    use cgp::prelude::*;
    use cgp_graph::__private::{Here, There, Topology};
    use cgp_graph::Graph;

    use super::Third;
    use super::capacity::*;

    type DefaultSize = Graph![Nodes, Edges];
    const _: PhantomData<DefaultSize> = PhantomData::<Graph![Nodes, Edges; nodes = 17, edges = 17]>;

    // Cross the digit boundary from position 15 to 16 (zero-based).
    type Four<P> = There<There<There<There<P>>>>;
    type Position15 = Four<Four<Four<There<Third>>>>;
    type Position16 = There<Position15>;
    type Link = Product![(Index<15>, Index<16>)];
    type MoreNodes = Graph![ExtraNode, Link; nodes = 17];
    type Expected = Topology<ExtraNode, Link, Product![(Position15, Position16)]>;
    const _: PhantomData<Expected> = PhantomData::<MoreNodes>;

    // Raising the edge limit must preserve the first 16 pairs and append exactly one.
    type MoreEdges = Graph![Nodes, ExtraEdge; edges = 17];
    const fn check_extra_edge<P: AppendProduct<(Here, Third)>>(
        _: PhantomData<Topology<Nodes, Edges, P>>,
        _: PhantomData<Topology<Nodes, ExtraEdge, P::Output>>,
    ) {
    }
    const _: () = check_extra_edge(PhantomData::<DefaultSize>, PhantomData::<MoreEdges>);
}
