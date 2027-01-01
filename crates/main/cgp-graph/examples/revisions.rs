extern crate cgp_core as cgp;

use core::pin::pin;

use async_channel::bounded;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_graph::{DagHandlers, Graph};
use cgp_handler::CanHandle;
use futures_lite::StreamExt;
use futures_lite::future::{poll_once, yield_now};

struct Publish;
const TAG: PhantomData<Publish> = PhantomData;

#[derive(HasField)]
struct App {
    cancel: CancellationToken,
}

impl HasErrorType for App {
    type Error = &'static str;
}

impl CanRaiseError<Cancelled> for App {
    fn raise_error(_: Cancelled) -> Self::Error {
        "cancelled"
    }
}

delegate_components! { Validate { stream::StreamLifecycleComponent: stream::Inherit } }

#[cgp_impl(new Validate)]
impl Handler<Publish, u32> for App {
    type Output = u32;

    async fn handle(&self, _: PhantomData<Publish>, revision: u32) -> Result<u32, &'static str> {
        yield_now().await;
        if revision == 0 {
            Err("draft")
        } else {
            Ok(revision)
        }
    }
}

type Check = DagHandlers<Graph![Product![Validate], Product![]]>;
const _: () = Check::check::<App, Publish, u32, u32>();

delegate_and_check_components! {
    App {
        AsyncExecutorComponent: InlineExecution,
        #[check_params((Publish, u32))]
        HandlerComponent: Check,
    }
}

pub async fn check_revisions() {
    let app = App {
        cancel: CancellationToken::new(),
    };
    assert_eq!(app.handle(TAG, 1).await, Ok(1));

    let (feed, input) = bounded(1);
    let mut results = pin!(Check::stream(&app, TAG, input));

    feed.try_send(0).unwrap();
    // Interrupt the first read. The next read resumes the same draft check.
    assert_eq!(poll_once(results.next()).await, None);
    assert_eq!(results.next().await, Some(Err("draft")));

    // Send another revision after the error, while the feed is still open.
    feed.try_send(2).unwrap();
    assert_eq!(results.next().await, Some(Ok(2)));

    drop(feed);
    assert_eq!(results.next().await, None);
}

#[cfg(not(test))]
fn main() {
    futures_lite::future::block_on(check_revisions());
}
