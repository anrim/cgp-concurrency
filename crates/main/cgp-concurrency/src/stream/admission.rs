//! Stop intake before dispatch and preserve outcomes already in flight.

use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_handler::{Computer, ComputerComponent};
use cgp_handler_extra::stream::{PassMode, StreamAttachmentComponent, StreamMode};

use super::{AttachStream, AttachWithMode, CanCancelStream, Cancellation, Drain, Stream};
use crate::runtime::{CancellationToken, Cancelled};

/// Start a pipe with a live producer that already stops its own intake.
///
/// Use `PipeHandlers<Product![DrainResults, Next]>` for separately attached
/// streams of `Result<T, E>` sharing the application token. The next stage
/// waits for admitted work and preserves an earlier error. This also applies
/// after native adapters that change how the producer is polled.
/// Without this stage the input is a raw source. Cancellation can discard
/// a pending read, even when the source shares the same token.
///
/// The producer must wake and finish on cancellation. Use a regular source
/// for an open feed that cannot stop itself.
pub struct DrainResults;

#[cgp_impl(DrainResults)]
impl<Code> Computer<Code, ()> {
    type Output = super::forward::ForwardResults<DrainResults>;

    fn compute(&self, _: PhantomData<Code>, (): ()) -> Self::Output {
        super::forward::ForwardResults(DrainResults)
    }
}

impl<T, E, S: Stream<Item = Result<T, E>>> AttachStream<S, Drain<E>> for DrainResults {
    type Item = Result<T, E>;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        source
    }
}

/// A prepared handler with a graph in its job list.
pub struct PreparedCancellation<P, App: HasErrorType, Driver = ()> {
    pub(super) driver: PhantomData<fn() -> Driver>,
    pub(super) stage: P,
    pub(super) stop: Cancellation<App::Error>,
}

impl<S: Stream, P, App: HasErrorType<Error = E>, E, T, Mode, Via>
    AttachStream<S, Drain<E, Mode>, Via> for PreparedCancellation<P, App>
where
    P: AttachInputs<App, S, Mode, Via, Item = Result<T, E>>,
{
    type Item = Result<T, E>;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        self.stage.inputs(source, Some(self.stop))
    }
}

/// A graph or group connects to the actual input owner, rechecking
/// admission at the point it is ready to start work.
pub trait AttachInputs<App: HasErrorType, S: Stream, Mode, Via>:
    AttachStream<S, Mode, Via>
{
    fn inputs(
        self,
        source: S,
        stop: Option<Cancellation<App::Error>>,
    ) -> impl Stream<Item = Self::Item>;
    fn admit(
        stop: Option<&Cancellation<App::Error>>,
        item: Self::Item,
    ) -> Result<Self::Item, App::Error>;
}

impl<App: HasErrorType, S: Stream, Via, P: CanCancelStream<S, App::Error, Via>>
    AttachInputs<App, S, (), Via> for P
{
    fn inputs(
        self,
        source: S,
        stop: Option<Cancellation<App::Error>>,
    ) -> impl Stream<Item = Self::Item> {
        self.intake(source, stop)
    }

    fn admit(
        stop: Option<&Cancellation<App::Error>>,
        item: Self::Item,
    ) -> Result<Self::Item, App::Error> {
        <Self as CanCancelStream<S, App::Error, Via>>::admit(stop, item)
    }
}

/// A plain source can stop at the next read. A draining stage passes the
/// stop signal to its own input and keeps delivering accepted work.
#[diagnostic::on_unimplemented(
    message = "cannot handle cancellation for this upstream stage",
    note = "bind StreamCancellationComponent for a source or use Drain<E> with the application's error type"
)]
pub trait OnCancel<App: HasErrorType, Item>: Sized {
    /// Resolve a signal supplied by a downstream stage or an upstream graph.
    fn cancellation(app: &App, mode: Option<&Self>) -> Option<Cancellation<App::Error>>;

    /// Check again after a pull and immediately before dispatch.
    fn admit(
        cancellation: Option<&Cancellation<App::Error>>,
        item: Item,
    ) -> Result<Item, App::Error>;
}

impl<App: HasErrorType, Item> OnCancel<App, Item> for () {
    fn cancellation(_: &App, _: Option<&Self>) -> Option<Cancellation<App::Error>> {
        None
    }

    fn admit(
        cancellation: Option<&Cancellation<App::Error>>,
        item: Item,
    ) -> Result<Item, App::Error> {
        admit_input(cancellation, item)
    }
}

pub(super) fn admit_input<T, E>(stop: Option<&Cancellation<E>>, item: T) -> Result<T, E> {
    if let Some((token, cancelled)) = stop
        && token.is_cancelled()
    {
        return Err(cancelled());
    }
    Ok(item)
}

pub(super) fn admit_result<T, E>(
    cancellation: Option<&Cancellation<E>>,
    item: Result<T, E>,
) -> Result<Result<T, E>, E> {
    if let Some((token, cancelled)) = cancellation
        && token.is_cancelled()
    {
        return Err(item.err().unwrap_or_else(*cancelled));
    }
    Ok(item)
}

impl<App, T, E, Prior> OnCancel<App, Result<T, E>> for Drain<E, Prior>
where
    App: HasErrorType<Error = E>
        + HasField<Symbol!("cancel"), Value = CancellationToken>
        + CanRaiseError<Cancelled>,
{
    fn cancellation(app: &App, _: Option<&Self>) -> Option<Cancellation<E>> {
        Some(super::lifecycle::cancellation(app))
    }

    fn admit(
        cancellation: Option<&Cancellation<E>>,
        item: Result<T, E>,
    ) -> Result<Result<T, E>, E> {
        admit_result(cancellation, item)
    }
}

/// A group inherits the preceding graph's cancellation policy. Before
/// the first graph the same signal travels back through the source.
pub struct GroupMode<E, Previous = ()>(pub(super) Cancellation<E>, PhantomData<fn() -> Previous>);

delegate_components! {
    <E, Previous> GroupMode<E, Previous> { StreamAttachmentComponent: PassMode }
}

impl<E, Previous> super::forward::ForwardMode<E> for GroupMode<E, Previous> {}

impl<App: HasErrorType, T, Previous> OnCancel<App, Result<T, App::Error>>
    for GroupMode<App::Error, Previous>
where
    Previous: OnCancel<App, Result<T, App::Error>>,
{
    fn cancellation(app: &App, mode: Option<&Self>) -> Option<Cancellation<App::Error>> {
        mode.map(|mode| mode.0.clone())
            .or_else(|| Previous::cancellation(app, None))
    }

    fn admit(
        cancellation: Option<&Cancellation<App::Error>>,
        item: Result<T, App::Error>,
    ) -> Result<Result<T, App::Error>, App::Error> {
        admit_result(cancellation, item)
    }
}

impl<App, S, Prior, Via, P, T> AttachInputs<App, S, Drain<App::Error, Prior>, Via> for P
where
    App: HasErrorType,
    S: Stream,
    P: AttachStream<S, Drain<App::Error, Prior>, Via, Item = Result<T, App::Error>>,
{
    fn inputs(
        self,
        source: S,
        _: Option<Cancellation<App::Error>>,
    ) -> impl Stream<Item = Self::Item> {
        Drain::<App::Error, Prior>::connect(self, source, None)
    }

    fn admit(
        stop: Option<&Cancellation<App::Error>>,
        item: Self::Item,
    ) -> Result<Self::Item, App::Error> {
        admit_result(stop, item)
    }
}

impl<App, S, Prior, Via, P, T> AttachInputs<App, S, GroupMode<App::Error, Prior>, Via> for P
where
    App: HasErrorType,
    S: Stream,
    P: AttachWithMode<S, GroupMode<App::Error, Prior>, Via, Item = Result<T, App::Error>>,
{
    fn inputs(
        self,
        source: S,
        stop: Option<Cancellation<App::Error>>,
    ) -> impl Stream<Item = Self::Item> {
        GroupMode::<App::Error, Prior>::connect(
            self,
            source,
            stop.map(|stop| GroupMode(stop, PhantomData)),
        )
    }

    fn admit(
        stop: Option<&Cancellation<App::Error>>,
        item: Self::Item,
    ) -> Result<Self::Item, App::Error> {
        admit_result(stop, item)
    }
}
