//! Carry a graph's cancellation mode through generic stream adapters.
use core::fmt::{self, Debug};
use core::marker::PhantomData;
use core::pin::Pin;
use core::task::{Context, Poll};

use cgp::component::DelegateComponent;
use cgp::prelude::delegate_components;
use futures_util::StreamExt;

use super::{AttachStream, Drain, Stream};

pin_project_lite::pin_project! {
    /// Carry the inferred attachment through the source parameter of AttachStream<S>.
    pub struct Source<S, Path> {
        #[pin]
        inner: S,
        path: PhantomData<fn() -> Path>,
    }
}

impl<S, Path> Source<S, Path> {
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            path: PhantomData,
        }
    }
}

impl<S: Stream, Path> Stream for Source<S, Path> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project().inner.poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

/// Preserve a graph's cancellation mode across a stage that reads results.
///
/// Use `Forwarded<Log>` after a graph when `Log` inspects `Result<T, E>`
/// and the next adapter only knows `AttachStream<S>`. The logger sees the
/// whole result and must pass the terminal error through unchanged.
///
/// [`StreamPipeline::stream`](super::StreamPipeline::stream) infers forwarding
/// for `Map`, `Filter` and `FilterMap`. For direct attachment in longer pipes,
/// mark those stages explicitly, as in `Forwarded<Map<H>>`.
///
/// In an attachment bound, a single graph uses `AttachStream<S, Drain<E>, Forwarded>`.
/// Each subsequent graph adds one layer.
pub struct Forwarded<Via = ()>(PhantomData<fn() -> Via>);

pub struct Mapped<Via>(PhantomData<fn() -> Via>);
pub type MapSource<S, Mode, Via> = Source<S, Mapped<(Mode, Via)>>;

// Only an adapter that keeps this tag can forward a draining result.
// CGP's Field does not implement Clone, even when the item does.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Marked<T>(T);

impl<T> From<T> for Marked<T> {
    fn from(item: T) -> Self {
        Self(item)
    }
}

impl<T: Debug> Debug for Marked<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Expose a draining stage to ordinary item-preserving adapters.
pub struct ForwardResults<P>(pub P);

// The stage saw a plain Result. Restore its tag for the next adapter.
pub struct Remapped<P>(pub P);

impl<S: Stream, Mode, Via, P: AttachStream<S, Mode, Via>> AttachStream<Source<S, (Mode, Via)>>
    for Remapped<P>
{
    type Item = Marked<P::Item>;

    fn attach(self, source: Source<S, (Mode, Via)>) -> impl Stream<Item = Self::Item> {
        self.0.attach(source.inner).map(Marked)
    }
}

// Direct attachment has no pipe setup. Preserve the map path across each
// subsequent graph. Keeping it out of AttachmentPath avoids giving stream()
// two valid ways to prepare the same pipe.
pub struct AfterMap<Via>(PhantomData<fn() -> Via>);

trait MappedPath {}
impl<Via> MappedPath for Mapped<Via> {}
impl<Via> MappedPath for AfterMap<Via> {}

impl<S: Stream, Mode, Via: MappedPath, P: AttachStream<S, Mode, Via>>
    AttachStream<Source<S, AfterMap<(Mode, Via)>>> for ForwardResults<P>
{
    type Item = Marked<P::Item>;

    fn attach(self, source: Source<S, AfterMap<(Mode, Via)>>) -> impl Stream<Item = Self::Item> {
        self.0.attach(source.inner).map(Marked)
    }
}

impl<S: Stream, P: AttachStream<S, Mode, Via>, Mode, Via> AttachStream<Source<S, (Mode, Via)>>
    for ForwardResults<P>
where
    AttachmentPath: DelegateComponent<(S, Mode, Via, P)>,
{
    type Item = Marked<P::Item>;

    fn attach(self, source: Source<S, (Mode, Via)>) -> impl Stream<Item = Self::Item> {
        self.0.attach(source.inner).map(Marked)
    }
}

// Rust needs distinct Via types to infer the attachment and keep these
// implementations disjoint from existing AttachStream<S, Mode> adapters.
macro_rules! forward_results {
    ($path:ident, $tag:ty) => {
        impl<S: Stream, Mode, E, Stage, T, Via> AttachStream<S, Drain<E, Mode>, $path<Via>>
            for Stage
        where
            Stage: AttachStream<Source<S, $tag>, Item = Marked<Result<T, E>>>,
        {
            type Item = Result<T, E>;

            fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
                self.attach(Source::new(source)).map(|item| item.0)
            }
        }
    };
}

forward_results!(Forwarded, (Drain<E, Mode>, Via));
forward_results!(Mapped, Mapped<(Drain<E, Mode>, Via)>);
forward_results!(AfterMap, AfterMap<(Drain<E, Mode>, Via)>);

/// A map consumes the actual input and preserves the cancellation mode on its output.
pub trait MapInput<S, Mode> {
    type Item;
    type OnCancel;
    type Output<T>: From<T>;
    fn inputs(self, source: S) -> impl Stream<Item = Self::Item>;
}

impl<S: Stream, Mode, P: AttachStream<S, Mode>> MapInput<S, Mode> for P {
    type Item = P::Item;
    type OnCancel = Mode;
    type Output<T> = T;

    fn inputs(self, source: S) -> impl Stream<Item = P::Item> {
        self.attach(source)
    }
}

// Keep the tag outside the handler. Its input is still Result<T, E>.
impl<S: Stream, Mode, Via, P: AttachStream<S, Mode, Via>> MapInput<MapSource<S, Mode, Via>, ()>
    for ForwardResults<P>
{
    type Item = P::Item;
    type OnCancel = Mode;
    type Output<T> = Marked<T>;

    fn inputs(self, source: MapSource<S, Mode, Via>) -> impl Stream<Item = P::Item> {
        self.0.attach(source.inner)
    }
}

/// A stream provider that consumes a result and produces a new result.
/// On cancellation it must pass the terminal error through unchanged.
pub trait Transform {}

/// The stage in the key lets Rust infer the path in nested pipes.
pub struct AttachmentPath;

delegate_components! {
    <S: Stream, Mode, P: AttachStream<S, Mode>>
    AttachmentPath { (S, Mode, (), P): () }
}

delegate_components! {
    <S: Stream, Mode, Via, P: AttachStream<S, Mode, Forwarded<Via>>>
    AttachmentPath { (S, Mode, Forwarded<Via>, P): Forwarded<Via> }
}

/// Adapt a prepared map once, even when more graphs follow it.
/// The application and limits were already read during `compute`.
pub trait PrepareDirect {
    type Output;

    fn prepare_direct(self) -> Self::Output;
}

// Remove the tag before the next graph sees the map's result.
pub struct DirectMap<P>(pub P);

impl<S: Stream, Mode, Via, T, P> AttachStream<S, Mode, (Via,)> for DirectMap<P>
where
    P: AttachStream<MapSource<S, Mode, Via>, Item = Marked<T>>,
{
    type Item = T;

    fn attach(self, source: S) -> impl Stream<Item = T> {
        self.0.attach(MapSource::new(source)).map(|item| item.0)
    }
}

impl<P: PrepareDirect> PrepareDirect for ForwardResults<P> {
    type Output = P::Output;

    fn prepare_direct(self) -> Self::Output {
        self.0.prepare_direct()
    }
}

impl<P: PrepareDirect> ForwardResults<P> {
    /// Connect a graph following a map without running setup again.
    pub fn attach<S: Stream, Mode, Via, T>(self, source: S) -> impl Stream<Item = T>
    where
        P::Output: AttachStream<S, Mode, Via, Item = T>,
    {
        self.0.prepare_direct().attach(source)
    }
}
