//! Compiled by check-facade-features.sh against the exported library.
extern crate cgp_core as cgp;

use r#async::{DagHandlers, Graph};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::{CanHandle, PipeHandlers, ReturnInput};
use futures_lite::future::block_on;
use graph_consumer::{Independent, Jobs, Linked, Prepare};

type Pair = ParallelHandlers<Product![ReturnInput, ReturnInput]>;
type First = Independent<ReturnInput>;
type Second = Linked<Pair>;
type Pipe = PipeHandlers<Product![First, Second]>;
type Both = ParallelHandlers<Product![First, Second]>;

// Independently resolve both graphs with ordinary products.
type Roots = Product![PipeHandlers<Product![ReturnInput]>, ReturnInput];
type CopyTwice = PipeHandlers<Product![Pair]>;
type Chain = Product![CopyTwice, ReturnInput];
type Link = Product![(CopyTwice, ReturnInput)];
const _: PhantomData<First> = PhantomData::<DagHandlers<Graph![Roots, Product![]]>>;
const _: PhantomData<Second> = PhantomData::<DagHandlers<Graph![Chain, Link]>>;

#[derive(HasField)]
struct App<H> {
    handler: PhantomData<H>,
    cancel: CancellationToken,
    max_parallelism: core::num::NonZeroUsize,
}

impl<H> HasErrorType for App<H> {
    type Error = ();
}

impl<H> CanRaiseError<Cancelled> for App<H> {
    fn raise_error(_: Cancelled) {}
}

delegate_components! {
    <H> App<H> {
        AsyncExecutorComponent: InlineExecution,
        HandlerComponent: H,
    }
}

type Original = App<First>;
type Copies = App<Second>;
check_components! {
    #[check_trait(CheckIndex)]
    Jobs<Pair> { cgp::types::TypeProviderComponent: [Prepare<Pair>, ReturnInput] }
    Original { HandlerComponent: ((), u32) }
    Copies { HandlerComponent: ((), u32) }
    #[check_trait(CheckComposition)]
    #[check_providers(Pipe, Both)]
    Original { HandlerComponent: ((), u32) }
}

fn app<H>() -> App<H> {
    App {
        handler: PhantomData,
        cancel: CancellationToken::new(),
        max_parallelism: core::num::NonZeroUsize::MIN,
    }
}

#[test]
fn each_application_uses_its_own_edges() {
    block_on(async {
        let first: Original = app();
        let second: Copies = app();
        let tag = PhantomData::<()>;
        let original = first.handle(tag, 7_u32).await.unwrap();
        let copies = second.handle(tag, 7_u32).await.unwrap();
        assert_eq!(original, 7);
        assert_eq!(copies, product![7, 7]);
        // Remove only the edge. The final job receives the original input.
        assert_eq!(
            Independent::<Pair>::handle(&second, tag, 7_u32).await,
            Ok(7)
        );
        assert_eq!(Pipe::handle(&first, tag, 7_u32).await.unwrap(), copies);
        assert_eq!(
            Both::handle(&first, tag, 7_u32).await.unwrap(),
            product![original, copies]
        );
    });
}
