#![expect(
    clippy::needless_lifetimes,
    reason = "Parse returns a Request borrowing its input, which the generated marker impl omits"
)]

use std::collections::BTreeMap;
use std::io;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::{Inherit, StreamLifecycleComponent};
use cgp_handler::{PipeHandlers, TryPromote};
use futures_util::Stream;

pub struct Measure;

pub type Decode = PipeHandlers<Product![ReadLine, Parse]>;
pub type ParseSample = PipeHandlers<Product![Decode, SampleRequest]>;
pub type Samples = Map<ParseSample>;

// Each result from Decode is an input to the second map. Propagate its error
// before calling the same SampleRequest handler used by the single map.
pub type ToSample = PipeHandlers<Product![TryPromote<ReturnInput>, SampleRequest]>;
pub type StagedSamples = PipeHandlers<Product![Map<Decode>, Map<ToSample>]>;

#[derive(Debug, PartialEq, Eq)]
pub enum Issue {
    Read(io::ErrorKind),
    Task(TaskFailure),
    Malformed,
}

delegate_components! { ReadLine { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new ReadLine)]
impl<'a, F: Future<Output = io::Result<&'a str>>> Handler<Measure, F>
where
    Self: HasErrorType<Error = Issue>,
{
    type Output = &'a str;

    async fn handle(&self, _: PhantomData<Measure>, read: F) -> Result<&'a str, Issue> {
        read.await.map_err(|error| Issue::Read(error.kind()))
    }
}

pub struct Request<'a> {
    seconds: u64,
    method: &'a str,
    route: &'a str,
    status: u16,
    latency_ms: u32,
}

delegate_components! { Parse { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new Parse)]
impl<'a> Handler<Measure, &'a str>
where
    Self: HasErrorType<Error = Issue>,
{
    type Output = Request<'a>;

    async fn handle(&self, _: PhantomData<Measure>, line: &'a str) -> Result<Request<'a>, Issue> {
        let mut fields = line.split_ascii_whitespace();
        let mut next = || fields.next().ok_or(Issue::Malformed);
        let seconds = next()?.parse().map_err(|_| Issue::Malformed)?;
        let method = next()?;
        let route = next()?;
        let status = next()?.parse().map_err(|_| Issue::Malformed)?;
        let latency_ms = next()?.parse().map_err(|_| Issue::Malformed)?;
        if fields.next().is_some() || !route.starts_with('/') || !(100..=599).contains(&status) {
            return Err(Issue::Malformed);
        }
        Ok(Request {
            seconds,
            method,
            route,
            status,
            latency_ms,
        })
    }
}

type Bucket = (u64, String, String);

#[derive(Debug, PartialEq, Eq)]
pub struct Sample {
    pub bucket: Bucket,
    pub latency_ms: u32,
    server_error: bool,
}

delegate_components! { SampleRequest { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new SampleRequest)]
impl Handler<Measure, Request<'_>>
where
    Self: HasErrorType<Error = Issue>,
{
    type Output = Sample;

    async fn handle(&self, _: PhantomData<Measure>, request: Request<'_>) -> Result<Sample, Issue> {
        Ok(Sample {
            bucket: (
                request.seconds / 60,
                request.method.into(),
                request.route.into(),
            ),
            latency_ms: request.latency_ms,
            server_error: request.status >= 500,
        })
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub requests: u64,
    pub total_ms: u64,
    pub server_errors: u64,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Summary {
    pub buckets: BTreeMap<Bucket, Stats>,
    pub malformed: usize,
}

#[cgp_impl(new Accumulate)]
impl Handler<Measure, (Summary, Result<Sample, Issue>)>
where
    Self: HasErrorType<Error = Issue>,
{
    type Output = Summary;

    async fn handle(
        &self,
        _: PhantomData<Measure>,
        (mut summary, result): (Summary, Result<Sample, Issue>),
    ) -> Result<Summary, Issue> {
        match result {
            Ok(sample) => {
                let bucket = summary.buckets.entry(sample.bucket).or_default();
                bucket.requests += 1;
                bucket.total_ms += u64::from(sample.latency_ms);
                bucket.server_errors += u64::from(sample.server_error);
            }
            Err(Issue::Malformed) => summary.malformed += 1,
            Err(error) => return Err(error),
        }
        Ok(summary)
    }
}

pub async fn summarize(
    app: &impl HasErrorType<Error = Issue>,
    samples: impl Stream<Item = Result<Sample, Issue>>,
) -> Result<Summary, Issue> {
    Fold::<Accumulate>::handle(app, PhantomData::<Measure>, (Summary::default(), samples)).await
}
