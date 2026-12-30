//! Check explicit dependencies without an executor or any runtime bindings.
extern crate cgp_core as cgp;

use cgp_graph::{DagHandlers, Graph, cgp_index};

include!("fixtures/scores.rs");

check_components! {
    #[check_providers(Primary, Backup)]
    App { HandlerComponent: (Evaluate, Request) }
}
check_components! {
    #[check_trait(CheckCompare)]
    #[check_providers(Compare)]
    App { HandlerComponent: (Evaluate, Product![Score, Score]) }
}

type Nodes = Product![Primary, Backup, Compare];
#[cgp_index]
type Indexed = Product![Primary, Backup, Compare];
type Edges = Product![(Backup, Compare), (Primary, Compare)];
type Plain = DagHandlers<Graph![Nodes, Edges]>;
type ByIndex = DagHandlers<Graph![Indexed, Edges]>;
const _: PhantomData<Plain> = PhantomData::<ByIndex>;
const _: () = Plain::check::<App, Evaluate, Request, bool>();
const _: () = ByIndex::check::<App, Evaluate, Request, bool>();

mod steps {
    use cgp::field::types::Index;
    use cgp_handler::ReturnInput;

    use super::*;

    // A missing or misdirected edge breaks the sequence of input types.
    struct Step<const FROM: usize, const TO: usize>;

    #[cgp_impl(Step<FROM, TO>)]
    impl<const FROM: usize, const TO: usize> Handler<Evaluate, Index<FROM>> for App {
        type Output = Index<TO>;

        async fn handle(&self, _: PhantomData<Evaluate>, _: Index<FROM>) -> Result<Index<TO>, ()> {
            Ok(Index)
        }
    }

    // The edge into C must not split or reorder the three inputs to ReturnInput.
    type A = Step<0, 1>;
    type B = Step<0, 2>;
    type C = Step<1, 3>;
    type D = Step<0, 4>;
    type Nodes = Product![A, B, C, D, ReturnInput];
    type Edges = Product![(D, ReturnInput), (A, C), (B, ReturnInput), (C, ReturnInput)];
    type Joined = DagHandlers<Graph![Nodes, Edges]>;
    const _: () =
        Joined::check::<App, Evaluate, Index<0>, Product![Index<4>, Index<2>, Index<3>]>();

    macro_rules! chain {
        ($($i:literal),+) => {
            #[cgp_index]
            type Steps = Product![$(Step<$i, { $i + 1 }>,)+ Step<17, 18>];
            type Links = Product![$((Step<$i, { $i + 1 }>, Step<{ $i + 1 }, { $i + 2 }>)),+];
        };
    }
    chain!(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16);
    type Chain = DagHandlers<Graph![Steps, Links]>;
    const _: () = Chain::check::<App, Evaluate, Index<0>, Index<18>>();
}
