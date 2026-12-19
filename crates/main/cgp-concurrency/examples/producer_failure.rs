use core::num::NonZeroUsize;
use core::pin::pin;

use cgp_concurrency::prelude::*;
use futures_lite::future::block_on;
use futures_util::StreamExt;

fn main() {
    let owner = stream::connect_with(NonZeroUsize::MIN, |mut output| async move {
        output.send("GET /cart").await.unwrap();
        // This send waits until the reader takes the first record.
        output.send("GET /help").await.unwrap();
        output.fail("log disconnected");
    })
    .start(&ErrorOnly::<&str>::default(), |input| input.map(Ok));
    let mut owner = pin!(owner);
    let delivered = block_on(owner.next());
    assert_eq!(block_on(owner.next()), None);
    assert_eq!(
        block_on(owner.as_mut().wait()),
        Some(ConnectionOutcome::ProducerFailed("log disconnected"))
    );
    assert_eq!(delivered, Some("GET /cart"));
    assert_eq!(block_on(owner.as_mut().wait()), None);
}
