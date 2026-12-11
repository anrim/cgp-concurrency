extern crate cgp_core as cgp;

mod accumulate;
#[cfg(any(feature = "tokio", feature = "smol"))]
mod blocking;
#[cfg(any(feature = "tokio", feature = "smol"))]
#[path = "../support/blocking.rs"]
mod blocking_support;
mod composition;
#[cfg(any(feature = "tokio", feature = "smol"))]
mod executor;
#[path = "../support/map_collections.rs"]
mod fixture;
mod graph;
mod graph_drop;
mod graph_stage;
mod handler_streams;
mod hypershell;
mod input_combinators;
mod map_collections;
mod stream_inputs;
mod stream_map;

// Some contracts return a future for a single request. Poll its stream-driven
// response so the test can still pause, cancel or drop the pending operation.
async fn first_response<S, F>(requests: S, handle: impl FnMut(S::Item) -> F) -> F::Output
where
    S: futures_lite::Stream,
    F: Future,
{
    use futures_lite::StreamExt;

    core::pin::pin!(requests.then(handle))
        .next()
        .await
        .expect("expected a request")
}
