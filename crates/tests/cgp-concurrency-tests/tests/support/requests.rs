// Some contracts return a future for a single request. Poll its stream-driven
// response so the test can still pause, cancel or drop the pending operation.
pub(crate) async fn first_response<S, F>(requests: S, handle: impl FnMut(S::Item) -> F) -> F::Output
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
