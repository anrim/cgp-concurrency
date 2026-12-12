//! Fold latency readings from a vector or a borrowed stream, validate the report and save it.
extern crate cgp_core as cgp;

use core::cell::Cell;

use cgp::prelude::*;
use cgp_concurrency::stream::AttachStream;
use cgp_concurrency::{Fold, StreamInput, StreamPipeline};
use cgp_handler::{
    CanHandle, Computer, ComputerComponent, Handler, HandlerComponent, PipeHandlers,
};
use futures_lite::Stream;
use futures_lite::future::block_on;
use futures_lite::stream::{self, StreamExt};

#[cfg(test)]
mod tests;

const EXAMPLE_READINGS: &str = "latency_ms 40 160";

struct Measure;

#[derive(Debug, Default, PartialEq, Eq)]
struct Summary {
    count: usize,
    total_ms: u64,
}

struct App<'a> {
    readings: String,
    saves: &'a Cell<usize>,
}

impl HasErrorType for App<'_> {
    type Error = &'static str;
}

type Report = PipeHandlers<Product![Fold<Accumulate>, ValidateReport, SaveReport]>;

struct SkipHeader;

#[cgp_impl(SkipHeader)]
impl Computer<Measure, ()> for &App<'_> {
    type Output = SkipHeader;

    fn compute(&self, _: PhantomData<Measure>, (): ()) -> Self::Output {
        SkipHeader
    }
}

impl<S: Stream> AttachStream<S> for SkipHeader {
    type Item = S::Item;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        source.skip(1)
    }
}

// Check the Measure binding with representative vector and stream inputs.
delegate_and_check_components! {
    <'a> App<'a> {
        #[check_params(
            (Measure, (Summary, Vec<&'a str>)),
            (Measure, (Summary, StreamInput<stream::Empty<&'a str>>)),
        )]
        HandlerComponent: UseDelegate<new Commands {
            Measure: Report,
        }>,
    }
}

#[cgp_impl(new Accumulate)]
impl<'a> Handler<Measure, (Summary, &str)> for App<'a> {
    type Output = Summary;

    async fn handle(
        &self,
        _: PhantomData<Measure>,
        (mut summary, reading): (Summary, &str),
    ) -> Result<Summary, &'static str> {
        let latency = reading.parse::<u32>().map_err(|_| "invalid reading")?;
        summary.total_ms += u64::from(latency);
        summary.count += 1;
        Ok(summary)
    }
}

#[cgp_impl(new ValidateReport)]
impl<'a> Handler<Measure, Summary> for App<'a> {
    type Output = Summary;

    async fn handle(
        &self,
        _: PhantomData<Measure>,
        summary: Summary,
    ) -> Result<Summary, &'static str> {
        if summary.count == 0 {
            return Err("empty report");
        }
        Ok(summary)
    }
}

#[cgp_impl(new SaveReport)]
impl<'a> Handler<Measure, Summary> for App<'a> {
    type Output = Summary;

    async fn handle(
        &self,
        _: PhantomData<Measure>,
        summary: Summary,
    ) -> Result<Summary, &'static str> {
        // The counter stands in for a report store.
        self.saves.set(self.saves.get() + 1);
        Ok(summary)
    }
}

async fn measure_both(app: &App<'_>) -> Result<(Summary, Summary), &'static str> {
    let tag = PhantomData::<Measure>;
    let readings = app.readings.split_whitespace();

    let vector = readings.clone().skip(1).collect::<Vec<_>>();
    let batch = app.handle(tag, (Summary::default(), vector)).await?;

    // StreamInput tells Fold to poll the source. Validation and saving still receive a Summary.
    let samples = SkipHeader::stream(app, tag, stream::iter(readings));
    let streamed = app
        .handle(tag, (Summary::default(), StreamInput(samples)))
        .await?;

    Ok((batch, streamed))
}

fn main() -> Result<(), &'static str> {
    let saves = Cell::new(0);
    let app = App {
        readings: EXAMPLE_READINGS.into(),
        saves: &saves,
    };
    let (batch, streamed) = block_on(measure_both(&app))?;

    println!("Source                 {}", app.readings);
    println!(
        "Vector report          {} readings, {} ms total",
        batch.count, batch.total_ms
    );
    println!(
        "Stream report          {} readings, {} ms total",
        streamed.count, streamed.total_ms
    );
    println!("Reports saved          {}", saves.get());
    Ok(())
}
