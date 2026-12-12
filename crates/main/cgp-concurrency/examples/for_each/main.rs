extern crate cgp_core as cgp;

use core::num::NonZeroUsize;

use async_channel::{Sender, bounded};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use futures_lite::future::block_on;

#[derive(HasField)]
struct App {
    map_limit: NonZeroUsize,
}

delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for App {
    type Error = &'static str;
}

#[cgp_impl(new Notify)]
impl Handler<(), &Sender<&'static str>> for App {
    type Output = ();

    async fn handle(
        &self,
        _: PhantomData<()>,
        inbox: &Sender<&'static str>,
    ) -> Result<(), &'static str> {
        inbox.send("published").await.map_err(|_| "closed inbox")
    }
}

async fn notify_all<'a>(
    app: &App,
    inboxes: impl stream::Stream<Item = &'a Sender<&'static str>>,
) -> Vec<(usize, &'static str)> {
    // Wait for every send. Enumerate before discarding successes so each
    // failure still identifies the original recipient.
    CollectMap::<Notify>::compute_async(app, PhantomData::<()>, inboxes)
        .await
        .into_iter()
        .enumerate()
        .filter_map(|(index, result)| result.err().map(|error| (index, error)))
        .collect()
}

fn main() {
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let (first, first_mail) = bounded(1);
    let (closed, disconnected) = bounded(1);
    drop(disconnected);
    let (last, last_mail) = bounded(1);

    let failures = block_on(notify_all(&app, stream::iter([&first, &closed, &last])));
    assert_eq!(failures, [(1, "closed inbox")]);
    assert_eq!(first_mail.try_recv(), Ok("published"));
    assert_eq!(last_mail.try_recv(), Ok("published"));
    println!("Failed deliveries: {failures:?}");
}

#[cfg(test)]
mod tests;
