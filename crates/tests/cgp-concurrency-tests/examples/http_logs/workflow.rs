use core::future::ready;
use core::pin::pin;
use std::io;

use async_channel::{Receiver, bounded};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::CanCompute;
use futures_util::stream::{self, StreamExt};
use futures_util::{FutureExt, TryStreamExt};

use super::app::App;
use super::app::report::{Issue, Measure, ParseSample, Samples, StagedSamples, Summary, summarize};

pub(super) const PREVIEW_LINE: &str = "121 GET /cart 503 160";

pub(super) async fn compare_reports(
    app: &App,
    raw: &str,
    max_records: Option<usize>,
) -> Result<[Summary; 3], Issue> {
    let tag = PhantomData::<Measure>;
    let window = || {
        app.compute(tag, raw)
            .take(max_records.unwrap_or(usize::MAX))
    };

    let batch = CollectMap::<ParseSample>::compute_async(app, tag, window()).await;
    let finite = summarize(app, stream::iter(batch)).await?;
    let single = summarize(app, Samples::stream(app, tag, window())).await?;
    let staged = summarize(app, StagedSamples::stream(app, tag, window())).await?;
    Ok([finite, single, staged])
}

pub(super) fn held_first<'a>(
    gate: Receiver<()>,
    first: io::Result<&'a str>,
    second: &'a str,
) -> [impl Future<Output = io::Result<&'a str>>; 2] {
    let slow = async move {
        gate.recv().await.expect("release the first read");
        first
    };
    [slow.left_future(), ready(Ok(second)).right_future()]
}

pub(super) async fn preview_before_close(
    app: &App,
) -> Result<(Summary, Result<Summary, Issue>), Issue> {
    let (release, gate) = bounded(1);
    let (feed, lines) = bounded(2);
    for read in held_first(gate, Err(io::ErrorKind::BrokenPipe.into()), PREVIEW_LINE) {
        feed.try_send(read).unwrap();
    }
    let samples = Samples::stream(app, PhantomData::<Measure>, lines).inspect_ok(|sample| {
        let (minute, method, route) = &sample.bucket;
        println!(
            "Live sample before EOF    minute {minute} {method} {route} {} ms",
            sample.latency_ms
        );
    });
    let mut samples = pin!(samples);
    let preview = summarize(app, samples.as_mut().take(1)).await?;
    // Resume the borrowed map to see the earlier read fail.
    drop(feed);
    release.try_send(()).unwrap();
    let remaining = summarize(app, samples).await;
    Ok((preview, remaining))
}
