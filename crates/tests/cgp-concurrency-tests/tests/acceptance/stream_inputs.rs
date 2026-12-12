use core::marker::PhantomData;
use core::pin::pin;

use cgp_concurrency::prelude::{ReturnInput, StreamPipeline};
use cgp_concurrency::stream::{self, Stream};
use cgp_concurrency_tests::try_finish;
use futures_lite::future::block_on;
use futures_lite::stream::StreamExt;

struct ReadPair;

// One request is a pair. The same consumer accepts borrowed and open sources.
fn pairs<S: Stream<Item = [u8; 2]>>(source: S) -> impl Stream<Item = [u8; 2]> {
    ReturnInput::stream(&(), PhantomData::<ReadPair>, source)
}

#[test]
fn each_stream_item_is_one_request() {
    let first = [1, 2];
    let second = [3, 4];
    assert_eq!(
        block_on(pairs(stream::once(first)).collect::<Vec<_>>()),
        [first]
    );

    let requests = [first, second];
    let source = stream::iter(requests.iter().copied());
    assert_eq!(block_on(pairs(source).collect::<Vec<_>>()), requests);

    let (sender, receiver) = async_channel::bounded(1);
    let mut source = pin!(pairs(receiver));
    let mut next = pin!(source.next());
    try_finish(next.as_mut())
        .unwrap_err()
        .assert_triggered_by(|| sender.try_send(first).unwrap());
    assert!(matches!(try_finish(next), Ok(Some(item)) if item == first));
    sender.try_send(second).unwrap();
    drop(sender);
    assert_eq!(block_on(source.next()), Some(second));
    assert_eq!(block_on(source.next()), None);
}
