//! Compare the HTTP example's one- and two-map pipelines with the same source and fold.
extern crate cgp_core as cgp;

#[path = "../examples/http_logs/app.rs"]
mod app;
#[path = "support/stream_cost.rs"]
mod cost;

use core::future::{Ready, ready};
use core::num::NonZeroUsize;
use std::io;
use std::rc::Rc;
use std::sync::Arc;

use app::{App, report};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency_tests::executors;
use futures_lite::future::block_on;
use futures_util::stream;
use report::{
    Decode, Issue, Measure, Request, Samples, StagedSamples, Summary, ToSample, summarize,
};

fn app<R>(runtime: R) -> App<R> {
    App {
        runtime,
        map_limit: NonZeroUsize::new(8).unwrap(),
    }
}

type Read = Ready<io::Result<&'static str>>;
impl_send_handler!([R: Send + Sync] (App<Arc<R>>, Measure, Read) for Decode);
impl_send_handler!([R: Send + Sync] (App<Arc<R>>, Measure, Result<Request<'static>, Issue>) for ToSample);

const N: u64 = 4096;
const LINES: [&str; 4] = [
    "125 GET /cart 200 40",
    "121 GET /cart 503 160",
    "181 GET /health 200 5",
    "bad",
];
fn reads() -> impl stream::Stream<Item = Read> {
    stream::iter(
        LINES
            .into_iter()
            .cycle()
            .take(N as usize)
            .map(|line| ready(Ok(line))),
    )
}

fn check(result: Result<Summary, Issue>) {
    let summary = result.unwrap();
    assert_eq!(summary.malformed, N as usize / 4);
    assert_eq!(summary.buckets.len(), 2);
    let cart = &summary.buckets[&(2, "GET".into(), "/cart".into())];
    assert_eq!(
        (cart.requests, cart.total_ms, cart.server_errors),
        (N / 2, N / 4 * 200, N / 4)
    );
    let health = &summary.buckets[&(3, "GET".into(), "/health".into())];
    assert_eq!(
        (health.requests, health.total_ms, health.server_errors),
        (N / 4, N / 4 * 5, 0)
    );
}

#[cfg(not(feature = "heap-profile"))]
async fn delivery_times<S: stream::Stream<Item = Result<report::Sample, Issue>>>(
    app: &impl HasErrorType<Error = Issue>,
    build: impl FnOnce() -> S,
) -> (std::time::Duration, std::time::Duration) {
    use core::pin::pin;
    use std::time::Instant;

    use futures_util::StreamExt;

    let start = Instant::now();
    let mut samples = pin!(build());
    let first = samples.next().await.expect("nonempty source");
    let delivered = Instant::now();
    let report = summarize(app, stream::iter([first]).chain(samples)).await;
    let drain = delivered.elapsed();
    check(report);
    (delivered - start, drain)
}

#[cfg(feature = "heap-profile")]
async fn paused_results<R: CanSpawnLocalTask + 'static>(name: &str, runtime: Rc<R>, n: usize) {
    use core::cell::Cell;
    use core::pin::pin;

    use futures_lite::future::poll_once;
    use futures_util::StreamExt;

    let app = app(runtime);
    let limit = app.map_limit.get();
    let admitted = Cell::new(0);
    let (done, finished) = async_channel::bounded(limit);
    let reads = stream::iter((0..n).map(|_| {
        admitted.set(admitted.get() + 1);
        let done = done.clone();
        async move {
            // Parsing and sample construction finish in this same local-task poll.
            done.try_send(()).unwrap();
            Ok(LINES[0])
        }
    }));
    cost::HEAP.reset();
    let idle = cost::HEAP.snapshot().current_bytes;
    let mut samples = pin!(Samples::stream(&app, PhantomData::<Measure>, reads));
    assert!(poll_once(samples.next()).await.is_none());
    for _ in 0..limit {
        finished.recv().await.unwrap();
    }
    let paused = cost::HEAP.snapshot();
    assert_eq!(admitted.get(), limit);
    eprintln!(
        "{name}/paused: inputs={n} admitted={limit} completed_undelivered={limit} live_bytes={} peak_bytes={}",
        paused.current_bytes - idle,
        paused.peak_bytes - idle
    );
    // Resume without admitting more input until the first result is returned.
    assert_eq!(samples.next().await.unwrap().unwrap().latency_ms, 40);
    assert_eq!(admitted.get(), limit);
}

// Expand at the concrete executor so Rust infers each pipeline's native stream type.
macro_rules! compare {
    ($name:literal, $app:expr, $drive:expr) => {{
        let app = $app;
        compare!($name, "/one_map", Samples, app, $drive);
        compare!($name, "/two_maps", StagedSamples, app, $drive);
    }};
    ($name:literal, $layout:literal, $pipeline:ty, $app:ident, $drive:expr) => {{
        let case = concat!($name, $layout);
        let build = || <$pipeline>::stream(&$app, PhantomData::<Measure>, reads());
        cost::measure(
            case,
            $app.map_limit.get(),
            N,
            || ($drive)(summarize(&$app, build())),
            check,
        );
        #[cfg(not(feature = "heap-profile"))]
        for sample in 1..=5 {
            let (first, drain) = ($drive)(delivery_times(&$app, build));
            eprintln!(
                "{case} sample={sample} first_ns={} drain_ns={}",
                first.as_nanos(),
                drain.as_nanos()
            );
        }
    }};
}

fn main() {
    cost::header();
    compare!("inline", app(()), block_on);
    let tokio = Rc::new(cgp_concurrency::tokio::LocalExecutor::new().unwrap());
    compare!("tokio_local", app(tokio.clone()), |f| tokio.block_on(f));
    let smol = Rc::new(cgp_concurrency::smol::LocalExecutor::new());
    compare!("smol_local", app(smol.clone()), |f| smol.block_on(f));
    #[cfg(feature = "heap-profile")]
    for n in [4096, 1_048_576] {
        tokio.block_on(paused_results("tokio_local", tokio.clone(), n));
        smol.block_on(paused_results("smol_local", smol.clone(), n));
    }
    compare!("tokio_worker", app(executors::tokio_pool()), block_on);
    executors::with_smol(|pool| compare!("smol_worker", app(pool), block_on));

    // Isolate growth of the report itself. Prepare distinct keys outside the measured region.
    let lines: Vec<_> = (0..N)
        .map(|i| format!("125 GET /route/{i} 200 40"))
        .collect();
    let app = app(());
    cost::measure(
        "inline/distinct_buckets",
        app.map_limit.get(),
        N,
        || {
            let reads = stream::iter(lines.iter().map(|line| ready(Ok(line.as_str()))));
            block_on(summarize(
                &app,
                Samples::stream(&app, PhantomData::<Measure>, reads),
            ))
        },
        |result| {
            let summary = result.unwrap();
            assert_eq!(summary.buckets.len(), N as usize);
            assert_eq!(summary.malformed, 0);
            assert!(
                summary
                    .buckets
                    .values()
                    .all(|s| (s.requests, s.total_ms) == (1, 40))
            );
        },
    );
}
