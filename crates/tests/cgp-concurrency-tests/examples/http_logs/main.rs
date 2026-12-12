//! Compare an ordered batch with two ways to stream the same HTTP log window.
extern crate cgp_core as cgp;

use core::num::NonZeroUsize;

use app::App;
use app::command::Ingest;
use app::report::{Issue, Summary};
use cgp::prelude::*;
use cgp_handler::CanHandle;
use futures_lite::future::block_on;
use workflow::{compare_reports, preview_before_close};

mod app;
#[cfg(test)]
mod tests;
mod workflow;

const LOG: &str = include_str!("requests.log");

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
        let [finite, single, staged] = compare_reports(&app, LOG, None).await?;
        assert_eq!(finite, single);
        assert_eq!(finite, staged);
        assert_eq!(command, finite);
        println!(
            "Ingest and all three reports agree on {} source records",
            command
                .buckets
                .values()
                .map(|bucket| bucket.requests)
                .sum::<u64>()
                + command.malformed as u64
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
