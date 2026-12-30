//! Check explicit dependencies without an executor, then exercise the same indexed chain.
extern crate cgp_core as cgp;

use cgp_graph::{DagHandlers, Graph, cgp_index};

include!("fixtures/scores.rs");

check_components! {
    #[check_providers(Primary, Backup)]
    App { HandlerComponent: (Evaluate, Request) }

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

    // The index checks the wiring. The counter shows what each graph received.
    type Value<const N: usize> = Product![Index<N>, u32];
    struct Step<const FROM: usize, const TO: usize>;

    #[cgp_impl(Step<FROM, TO>)]
    impl<const FROM: usize, const TO: usize> Handler<Evaluate, Value<FROM>>
    where
        Self: HasErrorType<Error = ()>,
    {
        type Output = Value<TO>;

        async fn handle(
            &self,
            _: PhantomData<Evaluate>,
            input: Value<FROM>,
        ) -> Result<Value<TO>, ()> {
            let product![_, count] = input;
            Ok(product![Index, count + 1])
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
        Joined::check::<App, Evaluate, Value<0>, Product![Value<4>, Value<2>, Value<3>]>();

    macro_rules! chain {
        ($($i:literal),+) => {
            #[cgp_index]
            type Steps = Product![$(Step<$i, { $i + 1 }>,)+ Step<17, 18>];
            type Links = Product![$((Step<$i, { $i + 1 }>, Step<{ $i + 1 }, { $i + 2 }>)),+];
        };
    }
    chain!(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16);
    type Chain = DagHandlers<Graph![Steps, Links]>;
    const _: () = Chain::check::<App, Evaluate, Value<0>, Value<18>>();

    #[cfg(feature = "execution")]
    mod execution {
        use core::num::NonZeroUsize;

        use cgp_concurrency::prelude::*;
        use cgp_handler::{CanHandle, PipeHandlers};
        use futures_lite::future::block_on;

        use super::*;

        #[derive(HasField)]
        struct Runner {
            cancel: CancellationToken,
            max_parallelism: NonZeroUsize,
        }

        impl HasErrorType for Runner {
            type Error = ();
        }

        impl CanRaiseError<Cancelled> for Runner {
            fn raise_error(_: Cancelled) {}
        }

        type Finish = DagHandlers<Graph![Product![Step<18, 19>], Product![]]>;
        type Sibling = DagHandlers<Graph![Product![Step<0, 20>], Product![]]>;
        type Pipe = PipeHandlers<Product![Chain, Finish]>;
        type Both = ParallelHandlers<Product![Chain, Sibling]>;

        delegate_and_check_components! {
            Runner {
                AsyncExecutorComponent: InlineExecution,
                #[check_params((Evaluate, Value<0>))]
                HandlerComponent: Chain,
            }
        }
        check_components! {
            #[check_trait(CheckComposition)]
            // Check the two graphs and their compositions under the same command.
            #[check_providers(Chain, Sibling, Pipe, Both)]
            Runner { HandlerComponent: (Evaluate, Value<0>) }
        }

        // A shared nonempty edge list used to make these checks overlap.
        #[cgp_index]
        type OneRoot = Product![A, C];
        #[cgp_index]
        type TwoRoots = Product![A, B, C];
        type Shared = Product![(A, C)];
        type First = DagHandlers<Graph![OneRoot, Shared]>;
        type Second = DagHandlers<Graph![TwoRoots, Shared]>;
        type OtherRoots = Product![A, D, C];
        type Third = DagHandlers<Graph![OtherRoots, Shared; name = Symbol!("other")]>;

        check_components! {
            #[check_trait(CheckSiblings)]
            #[check_providers(First, Second, Third)]
            Runner { HandlerComponent: (Evaluate, Value<0>) }
        }

        // All three providers implement the same CGP check trait.
        const _: () = {
            const fn checked<H: CheckSiblings<HandlerComponent, Runner, (Evaluate, Value<0>)>>() {}
            checked::<First>();
            checked::<Second>();
            checked::<Third>();
        };

        fn value<const N: usize>(count: u32) -> Value<N> {
            product![Index, count]
        }

        #[test]
        fn indexed_chain_delegates_and_composes_with_other_graphs() {
            let app = Runner {
                cancel: CancellationToken::new(),
                max_parallelism: NonZeroUsize::MIN,
            };
            let tag = PhantomData::<Evaluate>;
            let input = value::<0>(7);
            assert_eq!(
                block_on(app.handle(tag, input.clone())),
                Ok(value::<18>(25))
            );
            assert_eq!(
                block_on(Pipe::handle(&app, tag, input.clone())),
                Ok(value::<19>(26))
            );
            assert_eq!(
                block_on(Both::handle(&app, tag, input)),
                Ok(product![value::<18>(25), value::<20>(8)])
            );
        }
    }
}
