//! Carry a graph's cancellation mode through generic stream adapters.
use core::fmt::{self, Debug};
use core::marker::PhantomData;
use core::pin::Pin;
use core::task::{Context, Poll};

use futures_util::StreamExt;

use super::{AttachStream, AttachWithMode, Drain, Stream, StreamMode};

pin_project_lite::pin_project! {
    /// Generic adapters pass this source to their predecessor unchanged.
    /// The mode travels toward intake while the marked results travel back.
    pub struct Source<S, Mode, Path> {
        #[pin]
        inner: S,
        mode: Option<Mode>,
        path: PhantomData<fn() -> Path>,
    }
}

impl<S, Mode, Path> Source<S, Mode, Path> {
    fn new(inner: S, mode: Option<Mode>) -> Self {
        Self {
            inner,
            mode,
            path: PhantomData,
        }
    }
}

// Only ForwardResults unwraps this source. An opaque raw input must
// never unify with the marked output of a forwarding stage.
pub struct Input<T>(T);

impl<S: Stream, Mode, Path> Stream for Source<S, Mode, Path> {
    type Item = Input<S::Item>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.project()
            .inner
            .poll_next(cx)
            .map(|item| item.map(Input))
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
/// Maps and filters restore forwarding automatically. A generic adapter
/// can delegate its lifecycle to the preceding stage.
///
/// In an attachment bound, a single graph uses `AttachStream<S, Drain<E>, Forwarded>`.
/// Each subsequent graph adds one layer.
pub struct Forwarded<Via = ()>(PhantomData<fn() -> Via>);

// Only an adapter that keeps this tag can forward a draining result.
// CGP's Field does not implement Clone, even when the item does.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Marked<T>(T);

impl<T: Debug> Debug for Marked<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Expose a draining stage to ordinary item-preserving adapters.
pub struct ForwardResults<P>(pub P);

impl<S: Stream, P: AttachStream<S, Mode, Via>, Mode: StreamMode<S, P, Via>, Via>
    AttachStream<Source<S, Mode, Via>> for ForwardResults<P>
{
    type Item = Marked<P::Item>;

    fn attach(self, source: Source<S, Mode, Via>) -> impl Stream<Item = Self::Item> {
        Mode::connect(self.0, source.inner, source.mode).map(Marked)
    }
}

/// Only forward tagged results that carry the draining stage's error type.
pub trait ForwardMode<E> {}
impl<E, Prior> ForwardMode<E> for Drain<E, Prior> {}

// Rust needs distinct Via types to infer the attachment and keep these
// implementations disjoint from existing AttachStream<S, Mode> adapters.
impl<S: Stream, Mode, E, Stage, T, Via> AttachStream<S, Mode, Forwarded<Via>> for Stage
where
    Mode: ForwardMode<E>,
    Stage: AttachStream<Source<S, Mode, Via>, Item = Marked<Result<T, E>>>,
{
    type Item = Result<T, E>;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        <Self as AttachWithMode<S, Mode, Forwarded<Via>>>::attach_mode(self, source, None)
    }
}

impl<S: Stream, Mode, E, Stage, T, Via> AttachWithMode<S, Mode, Forwarded<Via>> for Stage
where
    Mode: ForwardMode<E>,
    Stage: AttachStream<Source<S, Mode, Via>, Item = Marked<Result<T, E>>>,
{
    fn attach_mode(self, source: S, mode: Option<Mode>) -> impl Stream<Item = Self::Item> {
        self.attach(Source::new(source, mode)).map(|item| item.0)
    }
}
