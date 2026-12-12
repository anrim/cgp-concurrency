//! Compare an ordered batch with two ways to stream the same HTTP log window.
extern crate cgp_core as cgp;

use core::future::ready;
use core::num::NonZeroUsize;
use core::pin::pin;
use std::io;

use app::command::Ingest;
use app::{App, report};
use async_channel::{Receiver, bounded};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::CanHandle;
use futures_lite::future::block_on;
use futures_util::stream::{self, StreamExt};
use futures_util::{FutureExt, TryStreamExt};

use crate::report::{Accumulate, Issue, Measure, Samples, StagedSamples, Summary, summarize};

mod app;
#[cfg(test)]
mod tests;

const LOG: &str = include_str!("requests.log");
const PREVIEW_LINE: &str = "121 GET /cart 503 160";

async fn compare_reports<'a>(
    app: &App,
    lines: impl Iterator<Item = &'a str> + Clone,
) -> Result<[Summary; 3], Issue> {
    let tag = PhantomData::<Measure>;
    let window = || lines.clone().map(|line| ready(Ok(line)));

    let batch = Samples::compute_async(app, tag, window()).await;
    let finite = Fold::<Accumulate>::handle(app, tag, (Summary::default(), batch)).await?;
    let single = summarize(app, Samples::stream(app, tag, stream::iter(window()))).await?;
    let staged = summarize(app, StagedSamples::stream(app, tag, stream::iter(window()))).await?;
    Ok([finite, single, staged])
}

fn held_first<'a>(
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

async fn preview_before_close(app: &App) -> Result<(Summary, Result<Summary, Issue>), Issue> {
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

fn main() -> Result<(), Issue> {
    let app = App {
        runtime: (),
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    block_on(async {
        let (preview, remaining) = preview_before_close(&app).await?;
        println!("One-output preview        {} bucket", preview.buckets.len());
        println!("Resumed report            {:?}", remaining.unwrap_err());

        let command = app
            .handle(PhantomData::<Ingest>, (Summary::default(), LOG))
            .await?;
        let [finite, single, staged] = compare_reports(&app, LOG.lines()).await?;
        assert_eq!(finite, single);
        assert_eq!(finite, staged);
        assert_eq!(command, finite);
        println!(
            "Ingest and all three reports agree on {} source records",
            LOG.lines().count()
        );
        println!("minute method route    requests  mean_ms  5xx");
        for ((minute, method, route), stats) in &command.buckets {
            let mean_ms = stats.total_ms as f64 / stats.requests as f64;
            println!(
                "{minute:>6} {method:<6} {route:<8} {:>8} {mean_ms:>8.1} {:>4}",
                stats.requests, stats.server_errors
            );
        }
        println!("Malformed lines           {}", command.malformed);
        Ok(())
    })
}
