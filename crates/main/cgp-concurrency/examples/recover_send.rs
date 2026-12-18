use core::num::NonZeroUsize;
use core::pin::pin;

use cgp_concurrency::prelude::*;
use futures_lite::future::block_on;
use futures_util::StreamExt;

fn main() {
    let mut lines = ["invalid", "GET /cart 200", "GET /help 404"]
        .map(String::from)
        .into_iter();
    let mut retry = None;
    {
        let source = stream::iter(lines.by_ref());
        let unsent = &mut retry;
        let owner = stream::connect_with(NonZeroUsize::MIN, |mut output| async move {
            *unsent = output.forward(source).await.err();
        })
        .start(&ErrorOnly::<&str>::default(), |input| {
            input.map(|line| {
                let (_, status) = line.rsplit_once(' ').ok_or("missing status")?;
                status.parse::<u16>().map_err(|_| "invalid status")
            })
        });
        let owner = pin!(owner);
        assert_eq!(
            block_on(owner.wait()),
            Some(ConnectionOutcome::ConsumerFailed("missing status"))
        );
    }
    // The consumer rejected the first record while the next send was blocked.
    assert_eq!(retry.as_deref(), Some("GET /cart 200"));
    assert_eq!(lines.next().as_deref(), Some("GET /help 404"));
}
