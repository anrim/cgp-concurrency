#![expect(
    clippy::needless_lifetimes,
    reason = "OpenLog's output borrows the text, which the generated marker impl omits"
)]

use core::future::{Ready, ready};
use std::{io, str};

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::AttachStream;
use cgp_handler::{CanCompute, Computer, ComputerComponent};
use futures_util::stream::{self, Stream, StreamExt};

use super::report::{Accumulate, Issue, Measure, Sample, Summary};

pub struct Ingest;
pub type Report = Fold<Accumulate>;

type ReadLine<'a> = fn(&'a str) -> Ready<io::Result<&'a str>>;
const HEADER: &str = "seconds method route status latency_ms";

#[cgp_impl(new OpenLog)]
impl<'a> Computer<Measure, &'a str> {
    type Output = stream::Map<stream::Iter<str::Lines<'a>>, ReadLine<'a>>;

    fn compute(&self, _: PhantomData<Measure>, text: &'a str) -> Self::Output {
        let mut rows = text.lines();
        if rows.clone().next() == Some(HEADER) {
            rows.next();
        }
        stream::iter(rows).map(|row| ready(Ok(row)))
    }
}

// The application determines both the source and the executor. Only the terminal
// report needs the seed. The caller can supply any raw input its source computer opens.
#[cgp_impl(new IngestLogs<Pipeline>)]
impl<Pipeline, Raw, Source: Stream> Handler<Ingest, (Summary, Raw)>
where
    Self: HasErrorType<Error = Issue> + CanCompute<Measure, Raw, Output = Source>,
    for<'app> Pipeline: Computer<
            &'app Self,
            Measure,
            (),
            Output: AttachStream<Source, Item = Result<Sample, Issue>>,
        >,
{
    type Output = Summary;

    async fn handle(
        &self,
        _: PhantomData<Ingest>,
        (seed, raw): (Summary, Raw),
    ) -> Result<Summary, Issue> {
        let tag = PhantomData::<Measure>;
        let source = self.compute(tag, raw);
        let samples = Pipeline::stream(self, tag, source);
        Report::handle(self, tag, (seed, StreamInput(samples))).await
    }
}
