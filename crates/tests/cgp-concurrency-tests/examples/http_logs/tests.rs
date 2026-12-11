use core::cell::Cell;

use cgp_concurrency_tests::try_finish;
use futures_util::Stream;

use super::*;
use crate::report::{Accumulate, Sample};

mod command;
mod executors;

const WINDOW: usize = 6;
const LINES: [&str; WINDOW + 1] = [
    "125 GET /cart 200 40",
    PREVIEW_LINE,
    "122 POST /cart 201 30",
    "123 GET /health 200 5",
    "invalid line",
    "181 GET /cart 200 80",
    "182 GET /outside-window 200 999",
];

fn app(limit: usize) -> App {
    App {
        runtime: (),
        map_limit: NonZeroUsize::new(limit).unwrap(),
    }
}

#[test]
fn three_drained_windows_have_the_same_event_buckets() {
    let reports = block_on(compare_reports(&app(2), || {
        stream::iter(LINES).take(WINDOW)
    }))
    .unwrap();
    let expected = [
        ((2, "GET", "/cart"), (2, 200, 1)),
        ((2, "POST", "/cart"), (1, 30, 0)),
        ((2, "GET", "/health"), (1, 5, 0)),
        ((3, "GET", "/cart"), (1, 80, 0)),
    ];
    for report in reports {
        assert_eq!(report.malformed, 1);
        assert_eq!(report.buckets.len(), expected.len());
        for ((minute, method, route), totals) in expected {
            let bucket = &report.buckets[&(minute, method.into(), route.into())];
            assert_eq!(
                (bucket.requests, bucket.total_ms, bucket.server_errors),
                totals
            );
        }
    }
}

#[test]
fn reverse_completions_preserve_finite_order_and_give_both_streams_the_same_report() {
    let app = app(2);
    let tag = PhantomData::<Measure>;
    let pair = || {
        let (release, gate) = bounded(1);
        (release, held_first(gate, Ok(LINES[0]), LINES[1]))
    };
    let (release, reads) = pair();
    let completed = Cell::new(0);
    let batch = Samples::compute_async(
        &app,
        tag,
        reads.map(|read| read.inspect(|_| completed.set(completed.get() + 1))),
    );
    let mut batch = pin!(batch);
    assert!(try_finish(batch.as_mut()).is_err());
    assert_eq!(completed.get(), 1);
    release.try_send(()).unwrap();
    let ordered = block_on(batch);
    let latencies: Vec<_> = ordered
        .iter()
        .map(|item| item.as_ref().unwrap().latency_ms)
        .collect();
    assert_eq!(latencies, [40, 160]);
    let finite = block_on(Fold::<Accumulate>::handle(
        &app,
        tag,
        (Summary::default(), ordered),
    ))
    .unwrap();

    let (release, reads) = pair();
    let single = Samples::stream(&app, tag, stream::iter(reads));
    assert_eq!(drain_in_ready_order(&app, release, single), finite);
    let (release, reads) = pair();
    let staged = StagedSamples::stream(&app, tag, stream::iter(reads));
    assert_eq!(drain_in_ready_order(&app, release, staged), finite);
}

fn drain_in_ready_order(
    app: &App,
    release: async_channel::Sender<()>,
    samples: impl Stream<Item = Result<Sample, Issue>>,
) -> Summary {
    let mut latencies = Vec::new();
    let samples = samples.inspect_ok(|sample| {
        latencies.push(sample.latency_ms);
        if latencies.len() == 1 {
            release.try_send(()).unwrap();
        }
    });
    let report = try_finish(pin!(summarize(app, samples)))
        .ok()
        .expect("the second line can finish while the first is held")
        .unwrap();
    assert_eq!(latencies, [160, 40]);
    report
}

#[test]
fn output_cutoff_can_hide_the_fatal_read_that_a_source_cutoff_selects() {
    let app = app(2);
    let (preview, remaining) = try_finish(pin!(preview_before_close(&app)))
        .ok()
        .expect("preview before EOF")
        .unwrap();
    assert_eq!(
        preview.buckets[&(2, "GET".into(), "/cart".into())].total_ms,
        160
    );
    assert_eq!(remaining, Err(Issue::Read(io::ErrorKind::BrokenPipe)));

    let (release, gate) = bounded(1);
    let reads = held_first(gate, Err(io::ErrorKind::BrokenPipe.into()), LINES[1]);
    let admissions = Cell::new(0);
    let lines = stream::iter(reads).inspect(|_| admissions.set(admissions.get() + 1));
    let samples = Samples::stream(&app, PhantomData::<Measure>, lines.take(1));
    let deliveries = Cell::new(0);
    let samples = samples.inspect(|_| deliveries.set(deliveries.get() + 1));
    let mut report = pin!(summarize(&app, samples));
    assert!(try_finish(report.as_mut()).is_err());
    assert_eq!((admissions.get(), deliveries.get()), (1, 0));
    release.try_send(()).unwrap();
    assert_eq!(
        block_on(report),
        Err(Issue::Read(io::ErrorKind::BrokenPipe))
    );
    assert_eq!((admissions.get(), deliveries.get()), (1, 1));
}

#[test]
fn delivered_read_error_ends_the_two_stage_fold_before_its_next_item() {
    let app = app(1);
    let reads = [
        Ok(LINES[0]),
        Err(io::ErrorKind::UnexpectedEof.into()),
        Ok(LINES[1]),
    ];
    let mut samples = pin!(StagedSamples::stream(
        &app,
        PhantomData::<Measure>,
        stream::iter(reads.map(ready))
    ));
    assert_eq!(
        block_on(summarize(&app, samples.as_mut())),
        Err(Issue::Read(io::ErrorKind::UnexpectedEof))
    );
    assert_eq!(block_on(samples.next()).unwrap().unwrap().latency_ms, 160);
    assert_eq!(block_on(samples.next()), None);
}

#[test]
fn thousand_record_source_window_drains_and_leaves_the_tail_unread() {
    let app = app(2);
    let mut lines = stream::iter(std::iter::repeat_n(LINES[0], 1000).chain([LINES[1]]));
    let reads = (&mut lines).take(1000).map(|line| ready(Ok(line)));
    let report = block_on(summarize(
        &app,
        Samples::stream(&app, PhantomData::<Measure>, reads),
    ))
    .unwrap();
    let stats = &report.buckets[&(2, "GET".into(), "/cart".into())];
    assert_eq!((stats.requests, stats.total_ms), (1000, 40_000));
    assert_eq!(block_on(lines.next()), Some(LINES[1]));
}
