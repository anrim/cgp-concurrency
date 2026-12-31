//! The library can check its graph before any application chooses a format.
extern crate cgp_core as cgp;

use cgp::component::{CanUseComponent, UseContext};
use cgp::field::types::Index;
use cgp::prelude::*;
use cgp::types::TypeProviderComponent;
use cgp_graph::{DagHandlers, Graph, IndexOf, Items, cgp_index};
use cgp_handler::ReturnInput;

// Deliberately has no implementations.
pub trait Format {
    type Value;
}

struct Load<'a, T, const N: usize>(PhantomData<(&'a [u8; N], T)>);
struct Validate;

#[cgp_index]
type Jobs<'a, F: Format, const N: usize> = Product![Load<'a, F::Value, N>, Validate];
type Links<'a, const N: usize, F> = Product![(Load<'a, <F as Format>::Value, N>, Validate)];
type Pipeline<'a, F, const N: usize> =
    DagHandlers<Graph![Jobs<'a, F, N>, Links<'a, N, F>], UseContext>;

#[cfg_attr(feature = "execution", derive(HasField))]
struct App {
    #[cfg(feature = "execution")]
    cancel: cgp_concurrency::runtime::CancellationToken,
    #[cfg(feature = "execution")]
    max_parallelism: core::num::NonZeroUsize,
}
impl HasErrorType for App {
    type Error = ();
}

delegate_components! {
    App {
        <'a, T, const N: usize> Load<'a, T, N>: ReturnInput,
        Validate: ReturnInput,
    }
}

pub const fn check<'a, F: Format, const N: usize>(_: &'a [u8; N]) {
    type Original<'a, T, const N: usize> = Product![Load<'a, T, N>, Validate];
    const fn binding<Table: CanUseComponent<TypeProviderComponent, Key>, Key>() {}

    binding::<Jobs<'a, F, N>, Load<'a, F::Value, N>>();
    binding::<Jobs<'a, F, N>, Validate>();
    let _: PhantomData<Index<0>> = PhantomData::<IndexOf<Jobs<'a, F, N>, Load<'a, F::Value, N>>>;
    let _: PhantomData<Original<'a, F::Value, N>> = PhantomData::<Jobs<'a, F, N, Items>>;
    Pipeline::<'a, F, N>::check::<App, F, &'a [u8; N], &'a [u8; N]>();
}

#[cfg(feature = "execution")]
mod execution {
    use cgp_concurrency::prelude::{AsyncExecutorComponent, Cancelled, InlineExecution};
    use cgp_handler::HandlerComponent;

    use super::*;

    impl CanRaiseError<Cancelled> for App {
        fn raise_error(_: Cancelled) {}
    }

    delegate_components! {
        App { AsyncExecutorComponent: InlineExecution }
    }

    // The command and borrowed request constrain every open parameter.
    check_components! {
        #[check_providers(Pipeline<'a, F, N>)]
        <'a, F: Format, const N: usize> App { HandlerComponent: (F, &'a [u8; N]) }
    }
}

#[forbid(type_alias_bounds)]
mod specialization {
    use cgp_handler::PipeHandlers;

    use super::*;

    type Plain<T> = Product![PipeHandlers<Product![T]>, ReturnInput];
    type Link<T> = Product![(PipeHandlers<Product![T]>, ReturnInput)];
    type Nodes = Plain<ReturnInput>;
    type Edges = Link<ReturnInput>;
    type Expected = Graph![Nodes, Edges];
    const _: PhantomData<Expected> =
        PhantomData::<Graph![Plain<ReturnInput>, Link<ReturnInput>; nodes = 2, edges = 1]>;

    // Only the edge alias takes an argument here.
    #[cgp_index]
    type Indexed = Product![PipeHandlers<Product![ReturnInput]>, ReturnInput];
    type ByEdge<T> = Graph![Indexed, Link<T>];
    const _: PhantomData<Expected> = PhantomData::<ByEdge<ReturnInput>>;

    // Neither product spells out type arguments when the application supplies the edges.
    trait Layout {
        type Edges;
    }
    impl Layout for App {
        type Edges = Link<ReturnInput>;
    }
    type ByLayout<T> = Graph![Indexed, <T as Layout>::Edges];
    const _: PhantomData<Expected> = PhantomData::<ByLayout<App>>;
}

#[forbid(type_alias_bounds)]
mod forwarded {
    use super::*;

    macro_rules! graph {
        ($nodes:ty) => {
            Graph![$nodes, Product![]; name = Symbol!("single")]
        };
    }

    #[cgp_index]
    type Single<H> = Product![H];
    type Stage<H> = graph!(Single<H>);
    type Expected = Graph![Product![ReturnInput], Product![]; name = Symbol!("single")];
    const _: PhantomData<Expected> = PhantomData::<Stage<ReturnInput>>;
}
