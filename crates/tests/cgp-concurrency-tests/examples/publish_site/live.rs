use core::pin::pin;

use async_channel::bounded;
use futures_util::stream::{self, Stream, StreamExt};

use super::*;

pub(super) fn articles<History, Body>(
    site: &Site,
    histories: impl Stream<Item = History>,
) -> impl Stream<Item = ArticleResult>
where
    History: Stream<Item = Revision<Body>>,
    Body: Future<Output = BodyResult>,
{
    ArticlesStage::stream(site, PhantomData::<Publish>, histories)
}

pub(super) async fn show_guides() {
    let (release, gate) = bounded(1);
    let gate = &gate;
    let [guides, _news] = sample_sections(|source, body| async move {
        if source == "start@1" {
            gate.recv().await.expect("release the Start body");
        }
        Ok(body.to_owned())
    });
    let mut entries = pin!(articles(
        &SITE,
        stream::iter(guides.articles).map(cgp_concurrency::stream::iter)
    ));
    let display = |entry| async move {
        match entry {
            Ok(Page { source, text }) => println!("{source}\n{text}"),
            Err(Issue { source, reason }) => println!("{source} — {reason}"),
        }
    };
    // Show the FAQ issue and the Help page while Start is still waiting.
    entries.as_mut().take(2).for_each(display).await;
    release.try_send(()).unwrap();
    entries.for_each(display).await;
}
