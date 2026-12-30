//! A direct call runs the graph on a stream containing one request.
extern crate alloc;

use core::pin::pin;

use cgp::prelude::*;
use cgp_concurrency::runtime::{CancellationToken, Cancelled};
use cgp_concurrency::stream::{AttachStream, OnCancel, Stream};
use futures_util::StreamExt;

mod owned;

// Only interrupt idle intake. An upstream graph stops its own intake
// and may still need to finish a request and deliver its first error.
fn requests<App, S, P, Mode, Via>(
    app: &App,
    previous: P,
    source: S,
    token: &CancellationToken,
) -> impl Stream<Item = Result<P::Item, App::Error>>
where
    App: CanRaiseError<Cancelled>,
    S: Stream,
    P: AttachStream<S, Mode, Via>,
    Mode: OnCancel<App, P::Item>,
{
    let inputs = previous.attach(source);
    if let Some(drain) = Mode::token(app) {
        inputs
            .map(move |item| Mode::admit(Some(drain), item))
            .left_stream()
    } else {
        inputs
            .take_until(token.cancelled())
            .map(move |item| {
                // Cancellation can also happen inside the source's poll.
                if token.is_cancelled() {
                    Err(App::raise_error(Cancelled))
                } else {
                    Ok(item)
                }
            })
            .right_stream()
    }
}

// A one-item stream can end without a result only if cancelled before the pull.
async fn single_result<App: CanRaiseError<Cancelled>, Output>(
    stream: impl Stream<Item = Result<Output, App::Error>>,
) -> Result<Output, App::Error> {
    pin!(stream)
        .next()
        .await
        .unwrap_or_else(|| Err(App::raise_error(Cancelled)))
}
