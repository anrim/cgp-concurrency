//! Prepare stream stages with CGP's pipe, before or after the source type is known.
use cgp::component::DelegateComponent;
use cgp::field::traits::{MapFields, MapType};
use cgp::field::types::{Cons, Field, Nil};
use cgp::prelude::*;
use cgp_handler::{Computer, ComputerComponent, PipeHandlers};

use super::forward::{AttachmentPath, ForwardResults, Mapped, Remapped, Transform};
use super::{AttachStream, Forwarded, Stream, StreamPipeline};

// MapFields preserves the product's shape. PipeHandlers owns composition.
impl MapType for ForwardResults<()> {
    type Map<H> = ForwardResults<H>;
}

type StagesOf<L> = PipeHandlers<<L as MapFields<ForwardResults<()>>>::Mapped>;

// The field value is the prepared stage. Its tag tracks the source, remaining
// steps and whether this pipe needs to restore forwarding.
type Step<P, S, Next, Rest, Change> = Field<(S, Cons<Next, Rest>, Change), P>;
type Changed<P, S, Rest> = Field<(S, Rest, Mapped<()>), P>;

#[cgp_impl(ForwardResults<H>)]
impl<Code, P, S: Stream, H, Mode, Via, Rest, Change>
    Computer<Code, Step<P, S, (Mode, Via), Rest, Change>>
where
    H: Computer<Self, Code, P>,
    AttachmentPath: DelegateComponent<(S, Mode, Via, H::Output)>,
{
    type Output = Field<(S, Rest, Change), H::Output>;

    fn compute(
        &self,
        tag: PhantomData<Code>,
        input: Step<P, S, (Mode, Via), Rest, Change>,
    ) -> Self::Output {
        H::compute(self, tag, input.value).into()
    }
}

// Explicit forwarding works for result-only adapters too. Only transforms
// need automatic forwarding when StreamPipeline knows the source.
#[cgp_impl(Forwarded<H>)]
impl<Code, P, H> Computer<Code, P>
where
    H: Computer<Self, Code, ForwardResults<P>>,
{
    type Output = Remapped<H::Output>;

    fn compute(&self, tag: PhantomData<Code>, previous: P) -> Self::Output {
        Remapped(H::compute(self, tag, ForwardResults(previous)))
    }
}

// A map after a graph changes the item type. Recheck forwarding from here.
#[cgp_impl(ForwardResults<H>)]
impl<Code, P, S: Stream, H, Mode, Via, Rest, Change, Prepared>
    Computer<Code, Step<P, S, Mapped<(Mode, Via)>, Rest, Change>>
where
    P: AttachStream<S, Mode, Forwarded<Via>>,
    H: Transform,
    Forwarded<H>: Computer<Self, Code, P, Output = Prepared>,
{
    type Output = Changed<Prepared, S, Rest>;

    fn compute(
        &self,
        tag: PhantomData<Code>,
        input: Step<P, S, Mapped<(Mode, Via)>, Rest, Change>,
    ) -> Self::Output {
        Forwarded::<H>::compute(self, tag, input.value).into()
    }
}

#[cgp_impl(ForwardResults<PipeHandlers<L>>)]
impl<Code, P, S: Stream, L, Inner, Rest, Change, Prepared>
    Computer<Code, Step<P, S, PipeHandlers<Inner>, Rest, Change>>
where
    PreparePipe<L, S, Inner>: Computer<Self, Code, P, Output = Prepared>,
{
    type Output = Changed<Prepared, S, Rest>;

    fn compute(
        &self,
        tag: PhantomData<Code>,
        input: Step<P, S, PipeHandlers<Inner>, Rest, Change>,
    ) -> Self::Output {
        PreparePipe::<L, S, Inner>::compute(self, tag, input.value).into()
    }
}

pub struct PreparePipe<L, S, Path>(PhantomData<(L, S, Path)>);

// Require a changed output. Ordinary pipes have only the direct setup.
#[cgp_impl(PreparePipe<L, S, Path>)]
impl<Code, S: Stream, L, P, Path, Prepared> Computer<Code, P>
where
    L: MapFields<ForwardResults<()>>,
    StagesOf<L>: Computer<Self, Code, Field<(S, Path, ()), P>, Output = Changed<Prepared, S, Nil>>,
{
    type Output = Prepared;

    fn compute(&self, tag: PhantomData<Code>, input: P) -> Prepared {
        StagesOf::<L>::compute(self, tag, input.into()).value
    }
}

// IsPresent makes the default pipeline's prepared type equal to its Computer
// output. An inferred pipe has a different setup, so retain its original output.
pub struct Inferred<Path, Raw>(PhantomData<fn() -> (Path, Raw)>);

impl<Path, Raw> MapType for Inferred<Path, Raw> {
    type Map<T> = Raw;
}

impl<'a, App: ?Sized + 'a, Code, S: Stream, Mode, Via, Stages, Path, Item, Raw>
    StreamPipeline<'a, App, Code, S, Mode, Via, Inferred<Path, Raw>> for PipeHandlers<Stages>
where
    PipeHandlers<Stages>: Computer<&'a App, Code, (), Output = Raw>,
    PreparePipe<Stages, S, Path>:
        Computer<&'a App, Code, (), Output: AttachStream<S, Mode, Via, Item = Item>>,
{
    type Item = Item;
    type Setup = PreparePipe<Stages, S, Path>;
}
