//! Product lookup and recovery require no executor.
extern crate cgp_core as cgp;

use cgp::error::ErrorOnly;
use cgp::field::traits::HasFields;
use cgp::field::types::Index;
use cgp::prelude::*;
use cgp::types::{TypeOf, TypeProviderComponent};
use cgp_graph::{IndexOf, Items, cgp_index};
use cgp_handler::{Handler, PipeHandlers, ReturnInput};

mod primary {
    pub struct Load;
}

mod backup {
    pub struct Load;
}

use backup::Load as Fallback;
use primary::Load;

#[cgp_index]
type Nodes = Product![Load, ReturnInput, Fallback];

// Check the CGP wiring independently of the positions it returns.
check_components! {
    Nodes { TypeProviderComponent: [primary::Load, ReturnInput, backup::Load] }
}

const _: PhantomData<Index<0>> = PhantomData::<IndexOf<Nodes, primary::Load>>;
const _: PhantomData<Index<1>> = PhantomData::<IndexOf<Nodes, ReturnInput>>;
const _: PhantomData<Index<2>> = PhantomData::<IndexOf<Nodes, backup::Load>>;
const _: PhantomData<TypeOf<Nodes, Fallback>> = PhantomData::<IndexOf<Nodes, backup::Load>>;

type Original = Product![primary::Load, ReturnInput, backup::Load];
const _: PhantomData<Original> = PhantomData::<Nodes<Items>>;
const _: PhantomData<Original> = PhantomData::<<Nodes as HasFields>::Fields>;
const _: Nodes<Items> = product![Load, ReturnInput, Fallback];

// Even Index<0> is an ordinary type key when explicitly listed.
#[cgp_index]
type Tags = Product![Index<7>, Index<0>];
const _: PhantomData<Index<1>> = PhantomData::<IndexOf<Tags, Index<0>>>;

#[cgp_index]
type Handlers = Product![ReturnInput, PipeHandlers<Product![ReturnInput]>];

// Positions belong to each declaration. ReturnInput was second in Nodes.
const _: PhantomData<Index<0>> = PhantomData::<IndexOf<Handlers, ReturnInput>>;

type OutputOf<H> = <H as Handler<ErrorOnly<()>, (), u32>>::Output;
type Serial = PipeHandlers<Handlers<Items>>;
const _: PhantomData<u32> = PhantomData::<OutputOf<Serial>>;

#[cfg(feature = "execution")]
mod parallel {
    use cgp_concurrency::ParallelHandlers;

    use super::*;

    type Both = ParallelHandlers<Handlers<Items>>;
    const _: PhantomData<Product![u32, u32]> = PhantomData::<OutputOf<Both>>;
}
