use core::cell::RefCell;
use core::num::NonZeroUsize;
use core::pin::pin;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::{self, Stream};
use cgp_concurrency_tests::try_finish;
use futures_lite::future::block_on;
use futures_lite::stream::StreamExt;

struct ReadPair;

#[derive(HasField)]
struct Reader {
    map_limit: NonZeroUsize,
    calls: RefCell<Vec<[u8; 2]>>,
}

impl HasErrorType for Reader {
    type Error = ();
}

delegate_components! { Reader { AsyncExecutorComponent: InlineExecution } }

#[cgp_impl(new RecordPair)]
impl Handler<ReadPair, [u8; 2]> for Reader {
    type Output = [u8; 2];

    async fn handle(&self, _: PhantomData<ReadPair>, pair: [u8; 2]) -> Result<[u8; 2], ()> {
        self.calls.borrow_mut().push(pair);
        Ok(pair)
    }
}

// One request is a pair. The same consumer accepts borrowed and open sources.
fn pairs<S: Stream<Item = [u8; 2]>>(app: &Reader, source: S) -> impl Stream<Item = [u8; 2]> {
    Map::<RecordPair>::stream(app, PhantomData::<ReadPair>, source).map(Result::unwrap)
}

#[test]
fn each_stream_item_is_one_request() {
    let app = Reader {
        map_limit: NonZeroUsize::MIN,
        calls: RefCell::default(),
    };
    let first = [1, 2];
    let second = [3, 4];
    assert_eq!(
        block_on(pairs(&app, stream::once(first)).collect::<Vec<_>>()),
        [first]
    );

    let requests = [first, second];
    let source = stream::iter(requests.iter().copied());
    assert_eq!(block_on(pairs(&app, source).collect::<Vec<_>>()), requests);

    let (sender, receiver) = async_channel::bounded(1);
    let mut source = pin!(pairs(&app, receiver));
    let mut next = pin!(source.next());
    try_finish(next.as_mut())
        .unwrap_err()
        .assert_triggered_by(|| sender.try_send(first).unwrap());
    assert!(matches!(try_finish(next), Ok(Some(item)) if item == first));
    sender.try_send(second).unwrap();
    drop(sender);
    assert_eq!(block_on(source.next()), Some(second));
    assert_eq!(block_on(source.next()), None);
    assert_eq!(*app.calls.borrow(), [first, first, second, first, second]);
}
