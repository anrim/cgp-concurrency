//! Construction and conversion of named stream stages into native streams.
//!
//! Generic callers can bound a pipeline by `Computer<&'a App, Code, Input,
//! Output: IntoStream<Item = T>>`. Import [`IntoStream`] from this module.
//! When `futures_util::TryStreamExt` is also in scope, use
//! `IntoStream::into_stream(stage)` or `TryStreamExt::into_stream(results)`.

use core::marker::PhantomData;

use cgp_handler::Computer;
use futures_core::Stream;

/// A native stream or a stage that can produce one on demand.
///
/// A [`Computer`] can return a named stage holding
/// its input and an application borrow. Implement this trait on the stage
/// to convert its input and attach a lazy adapter. Polling the returned
/// stream drives source reads and item calls.
/// Any [`Stream`] already supports this conversion by returning itself.
pub trait IntoStream {
    /// The values yielded by the converted stream.
    type Item;

    /// Consume the stage without reading its source.
    fn into_stream(self) -> impl Stream<Item = Self::Item>;
}

impl<S: Stream> IntoStream for S {
    type Item = S::Item;

    fn into_stream(self) -> impl Stream<Item = Self::Item> {
        self
    }
}

/// Build a native stream from a tagged [`Computer`] or a pipe of computers.
///
/// Call `Pipeline::stream(&app, tag, input)` to build and convert its stages.
/// The computer runs on `&'a App` so its output can borrow application data.
/// If `App` wires a source computer, call `app.compute(tag, input)` once
/// and pass its output to `Pipeline::stream` under the same tag.
/// Pass the stream directly to a Rust adapter or to a handler accepting a [`Stream`].
///
/// This log preview consumes one warning from an open feed, then resumes for a later arrival.
///
/// ```rust
#[doc = include_str!("../examples/log_preview.rs")]
/// ```
pub trait StreamPipeline<'a, App: ?Sized + 'a, Code, Input>:
    Computer<&'a App, Code, Input, Output: IntoStream>
{
    /// Run the computer and convert its output now. Lazy stages read their sources
    /// and process items when the caller polls the returned stream.
    fn stream(
        app: &'a App,
        tag: PhantomData<Code>,
        input: Input,
    ) -> impl Stream<Item = <Self::Output as IntoStream>::Item> {
        Self::compute(&app, tag, input).into_stream()
    }
}

impl<'a, App: ?Sized + 'a, Code, Input, Pipeline> StreamPipeline<'a, App, Code, Input> for Pipeline where
    Pipeline: Computer<&'a App, Code, Input, Output: IntoStream>
{
}
