//! Conversion of named stream stages into native streams.

use futures_core::Stream;

/// A native stream or a stage that can produce one on demand.
///
/// A [`Computer`](cgp_handler::Computer) can return a named stage holding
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
