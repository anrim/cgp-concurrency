//! Choose the attachment policy once for both immediate and first-poll attachment.
use cgp::prelude::*;
use cgp_handler::{Computer, ComputerComponent};

use super::forward::ForwardResults;
use super::{AttachStream, AttachWithMode, Drain, Forwarded, Stream};

/// Choose how a prepared stage attaches to its source. A stage that
/// owns its intake needs no downstream signal.
#[cgp_component(StreamAttachment)]
pub trait StreamMode<S: Stream, P, Via>: Sized
where
    P: AttachStream<S, Self, Via>,
{
    fn connect(plan: P, source: S, mode: Option<Self>) -> impl Stream<Item = P::Item>;
}

pub struct Direct;

delegate_components! {
    () { StreamAttachmentComponent: Direct }
}
delegate_components! {
    <E, Previous> Drain<E, Previous> { StreamAttachmentComponent: Direct }
}

#[cgp_impl(Direct)]
impl<S: Stream, Via, P> StreamAttachment<S, P, Via>
where
    P: AttachStream<S, Self, Via>,
{
    fn connect(plan: P, source: S, _: Option<Self>) -> impl Stream<Item = P::Item> {
        plan.attach(source)
    }
}

/// Pass a downstream signal through the prepared stage to the source.
pub struct PassMode;

#[cgp_impl(PassMode)]
impl<S: Stream, Via, P> StreamAttachment<S, P, Via>
where
    P: AttachWithMode<S, Self, Via>,
{
    fn connect(plan: P, source: S, mode: Option<Self>) -> impl Stream<Item = P::Item> {
        plan.attach_mode(source, mode)
    }
}

// Expose the result to a generic adapter without changing the stage's input.
#[cgp_impl(Forwarded<H>)]
impl<Code, P, H> Computer<Code, P>
where
    H: Computer<Self, Code, P>,
{
    type Output = ForwardResults<H::Output>;

    fn compute(&self, tag: PhantomData<Code>, previous: P) -> Self::Output {
        ForwardResults(H::compute(self, tag, previous))
    }
}
