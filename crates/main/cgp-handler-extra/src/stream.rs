//! Native inputs for pipelines that handle one request per stream item.
//!
//! Pass a live stream directly, use [`iter`] for an iterable, or use [`once`]
//! for one request. For example, `once([1, 2])` supplies one array to a stage.

use core::marker::PhantomData;
use core::pin::Pin;
use core::task::{Context, Poll};

use cgp_handler::Computer;
pub use futures_lite::stream::{Stream, iter, once};
use futures_util::future::{FutureExt, lazy};

#[doc(hidden)]
pub mod forward;
#[doc(inline)]
pub use forward::Forwarded;
mod pipe;
#[doc(hidden)]
pub use pipe::{PassMode, StreamAttachment, StreamAttachmentComponent, StreamMode};

/// A source that can produce a native stream on demand.
///
/// Implement this trait on a named source to expose its items to Rust stream consumers.
/// Any [`Stream`] already supports this conversion by returning itself.
pub trait IntoStream {
    /// The values yielded by the converted stream.
    type Item;

    /// Convert the source without reading its items.
    fn into_stream(self) -> impl Stream<Item = Self::Item>;
}

impl<S: Stream> IntoStream for S {
    type Item = S::Item;

    fn into_stream(self) -> impl Stream<Item = Self::Item> {
        self
    }
}

/// A stage that stops its own intake on cancellation and returns its
/// final error in a `Result<T, E>`. Pipes infer the preceding stage's mode.
pub type Drain<E, Previous = ()> = (cgp::error::ErrorOnly<E>, Previous);

/// A configured stage that connects its adapters to a native input stream.
///
/// Ordinary reads are interruptible. Use `AttachStream<S, Drain<E>>`
/// for a stage that completes accepted work before reporting cancellation.
/// Pipes infer `Via`. A generic stage that forwards `Previous::Item` can
/// keep `Previous: AttachStream<S>` even after a graph. A cloneable result
/// also satisfies `Previous::Item: Clone`. The stage must pass through
/// the final error and finish when its input ends. See [`Forwarded`].
///
/// A stage that accepts only results can name that item type and pass
/// both inferred parameters through. If a generic adapter follows it after
/// a graph, use [`Forwarded`] on the result-only provider.
///
/// ```rust
/// use cgp_handler_extra::stream::{AttachStream, AttachWithMode, Stream};
/// use futures_lite::StreamExt;
///
/// struct LogErrors<P>(P);
///
/// impl<S: Stream, P, Mode, Via, T, E> AttachStream<S, Mode, Via> for LogErrors<P>
/// where
///     P: AttachWithMode<S, Mode, Via, Item = Result<T, E>>,
/// {
///     type Item = Result<T, E>;
///
///     fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
///         self.attach_mode(source, None)
///     }
/// }
///
/// impl<S: Stream, P, Mode, Via, T, E> AttachWithMode<S, Mode, Via> for LogErrors<P>
/// where
///     P: AttachWithMode<S, Mode, Via, Item = Result<T, E>>,
/// {
///     fn attach_mode(self, source: S, mode: Option<Mode>) -> impl Stream<Item = Self::Item> {
///         self.0.attach_mode(source, mode).inspect(|item| {
///             if item.is_err() {
///                 eprintln!("request failed");
///             }
///         })
///     }
/// }
/// ```
pub trait AttachStream<S: Stream, OnCancel = (), Via = ()> {
    /// The items yielded by this stage.
    type Item;

    /// Connect this stage to its source without consuming any items.
    fn attach(self, source: S) -> impl Stream<Item = Self::Item>;
}

/// Forward a downstream signal to the stage that controls intake.
/// A typed adapter must implement this when the mode carries a signal.
/// Generic item-preserving adapters already forward it in their source.
pub trait AttachWithMode<S: Stream, Mode, Via = ()>: AttachStream<S, Mode, Via> {
    /// Stop new reads and keep yielding outcomes for work already accepted.
    fn attach_mode(self, source: S, mode: Option<Mode>) -> impl Stream<Item = Self::Item>;
}

/// The initial stage passes each request through intact.
impl<S: Stream> AttachStream<S> for () {
    type Item = S::Item;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        source
    }
}

/// Build a native stream from a tagged [`Computer`] or a pipe of computers.
///
/// Calling `Pipeline::stream(&app, tag, source)` runs setup immediately with
/// `()` as the initial input. The returned stream holds the source until its
/// first poll and then calls [`AttachStream::attach`] on the prepared output.
/// Dropping the stream before that poll drops both values without attaching.
/// To attach immediately, call `Pipeline::compute(&&app, tag, ()).attach(source)`.
/// Both calls use the same prepared output. See [`Forwarded`] for generic adapters.
/// For a plain `P: StreamPipeline<'a, App, Code, S>`, `P::Item` is the
/// same type as `<P::Output as AttachStream<S>>::Item`.
/// The computer runs on `&'a App` so its output can borrow application data.
/// If `App` wires a source computer, call `app.compute(tag, input)` once
/// and pass its output to `Pipeline::stream` under the same tag.
/// Pass the stream directly to a Rust adapter or to a handler accepting a [`Stream`].
///
/// ```rust
/// # extern crate cgp_core as cgp;
/// use cgp::prelude::*;
/// use cgp_handler::{Computer, PipeHandlers, ReturnInput};
/// use cgp_handler_extra::stream::{AttachStream, once};
/// use futures_lite::{StreamExt, future::block_on};
///
/// type Feed = PipeHandlers<Product![ReturnInput, ReturnInput]>;
/// let app = ();
/// let tag = PhantomData::<()>;
/// let values = Feed::compute(&&app, tag, ()).attach(once(42));
/// assert_eq!(block_on(values.collect::<Vec<_>>()), [42]);
/// ```
///
/// This log preview consumes one warning from an open feed, then resumes for a later arrival.
///
/// ```rust
#[doc = include_str!("../examples/log_preview.rs")]
/// ```
pub trait StreamPipeline<'a, App: ?Sized + 'a, Code, S: Stream, OnCancel = (), Via = ()>:
    Computer<&'a App, Code, (), Output: AttachStream<S, OnCancel, Via, Item = Self::Item>>
{
    /// One output from the attached pipeline.
    type Item;
    /// The pipeline computer. Both entry points use its prepared output.
    type Setup: Computer<&'a App, Code, (), Output = Self::Output>;

    /// Prepare the stages now and attach the source once, on the first poll.
    fn stream(app: &'a App, tag: PhantomData<Code>, source: S) -> impl Stream<Item = Self::Item> {
        let plan = Self::compute(&app, tag, ());
        lazy(move |_| plan.attach(source)).flatten_stream()
    }
}

impl<'a, App: ?Sized + 'a, Code, S: Stream, Pipeline, OnCancel, Via>
    StreamPipeline<'a, App, Code, S, OnCancel, Via> for Pipeline
where
    Pipeline: Computer<&'a App, Code, (), Output: AttachStream<S, OnCancel, Via>>,
{
    type Item = <Pipeline::Output as AttachStream<S, OnCancel, Via>>::Item;
    type Setup = Pipeline;
}

/// Select native stream polling when wiring a multi-item provider.
pub struct Native;

/// The input consumed by a multi-item provider in the selected mode.
/// The [`Native`] mode polls its argument directly. The unit mode converts
/// iterables on first poll or unwraps an explicitly supplied [`crate::StreamInput`].
pub trait PipelineInput<Mode> {
    /// One request for the item handler.
    type Item;
    /// Open the source without reading an item.
    fn into_items(self) -> impl Stream<Item = Self::Item>;
}

impl<S: Stream> PipelineInput<Native> for S {
    type Item = S::Item;
    fn into_items(self) -> impl Stream<Item = Self::Item> {
        self
    }
}

impl<I: IntoIterator> PipelineInput<()> for I {
    type Item = I::Item;
    fn into_items(self) -> impl Stream<Item = Self::Item> {
        iter(self)
    }
}

impl<S: Stream> PipelineInput<()> for crate::StreamInput<S> {
    type Item = S::Item;
    fn into_items(self) -> impl Stream<Item = Self::Item> {
        self.0
    }
}

/// [`crate::Fold`] binding for a tagged handler receiving a seed and a raw stream.
pub type Fold<H> = crate::Fold<H, Native>;

/// [`crate::Reduce`] binding for a tagged handler receiving a raw stream.
pub type Reduce<H> = crate::Reduce<H, Native>;

/// [`crate::Find`] binding for a tagged handler receiving a raw stream.
pub type Find<P> = crate::Find<P, Native>;

/// [`crate::Any`] binding for a tagged handler receiving a raw stream.
pub type Any<P> = crate::Any<P, Native>;

/// [`crate::All`] binding for a tagged handler receiving a raw stream.
pub type All<P> = crate::All<P, Native>;

/// Pause periodically before reading another item from an always-ready source.
///
/// Each adapter has its own polling budget. When exhausted, it wakes the
/// caller and returns `Pending` without touching the source. Dropping the
/// adapter at this point leaves a borrowed source at its first unread item.
/// This controls polling fairness, independent of any concurrency limit.
///
/// ```rust
/// use cgp_handler_extra::stream::{AttachStream, CooperativeReads, iter};
/// use futures_lite::{StreamExt, future::block_on};
///
/// let mut input = iter(1..=4);
/// let pair = CooperativeReads.attach(&mut input).take(2);
/// assert_eq!(block_on(pair.collect::<Vec<_>>()), [1, 2]);
/// assert_eq!(block_on(input.next()), Some(3));
/// ```
pub struct CooperativeReads;

impl<S: Stream> AttachStream<S> for CooperativeReads {
    type Item = S::Item;

    fn attach(self, source: S) -> impl Stream<Item = S::Item> {
        Cooperative {
            source,
            remaining: BUDGET,
        }
    }
}

const BUDGET: usize = 64;

pin_project_lite::pin_project! {
    struct Cooperative<S> {
        #[pin]
        source: S,
        remaining: usize,
    }
}

impl<S: Stream> Stream for Cooperative<S> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<S::Item>> {
        let this = self.project();
        if *this.remaining == 0 {
            *this.remaining = BUDGET;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let item = this.source.poll_next(cx);
        if matches!(item, Poll::Ready(Some(_))) {
            *this.remaining -= 1;
        }
        item
    }
}
