use core::future::Ready;

use cgp_concurrency::stream::{AttachStream, FromStage, StreamLifecycleComponent};
use cgp_handler::{Computer, ComputerComponent, PipeHandlers};

use super::*;
use crate::app::command::IngestLogs;
use crate::app::report::{Decode, ToSample};

fn seed() -> Summary {
    Summary {
        malformed: 7,
        ..Summary::default()
    }
}

#[test]
fn ingest_opens_borrowed_text_and_matches_direct_measure_dispatch() {
    let app = app(2);
    let raw = format!(
        "seconds method route status latency_ms\r\n{}\r\nbad",
        LINES[0]
    );
    let via_command = block_on(app.handle(PhantomData::<Ingest>, (seed(), raw.as_str()))).unwrap();
    let tag = PhantomData::<Measure>;
    let reads = stream::iter([LINES[0], "bad"].map(|line| ready(Ok(line))));
    let samples = Samples::stream(&app, tag, reads);
    let direct = block_on(app.handle(tag, (seed(), samples))).unwrap();
    assert_eq!(via_command, direct);
    assert_eq!(direct.malformed, 8);
    assert_eq!(
        direct.buckets[&(2, "GET".into(), "/cart".into())].total_ms,
        40
    );

    let ingest = |text| block_on(app.handle(PhantomData::<Ingest>, (seed(), text))).unwrap();
    assert_eq!(ingest(""), seed());
    let without_header = ingest(LINES[0]);
    assert_eq!(without_header.buckets, direct.buckets);
    assert_eq!(without_header.malformed, 7);
}

#[derive(Default)]
struct Calls {
    opened: Cell<usize>,
    builds: [Cell<usize>; 2],
    attachments: [Cell<usize>; 2],
}

#[derive(HasField)]
struct Session<'a> {
    map_limit: NonZeroUsize,
    calls: &'a Calls,
}

impl HasErrorType for Session<'_> {
    type Error = Issue;
}

type Pipeline = PipeHandlers<Product![Observe<Map<Decode>, 0>, Observe<Map<ToSample>, 1>]>;

delegate_components! {
    <'a> Session<'a> {
        AsyncExecutorComponent: InlineExecution,
        ComputerComponent: OpenFeed,
        HandlerComponent: IngestLogs<Pipeline>,
    }
}

#[cgp_impl(new OpenFeed)]
impl<'row, S: Stream<Item = &'row str>> Computer<Measure, S> for Session<'_> {
    type Output = stream::Map<stream::Skip<S>, fn(&'row str) -> Ready<io::Result<&'row str>>>;
    fn compute(&self, _: PhantomData<Measure>, rows: S) -> Self::Output {
        self.calls.opened.set(self.calls.opened.get() + 1);
        rows.skip(1).map(|row| ready(Ok(row)))
    }
}

struct Observe<Stage, const INDEX: usize>(PhantomData<Stage>);
delegate_components! { <'a, P> Built<'a, P> { StreamLifecycleComponent: FromStage<P> } }

struct Built<'a, Stage>(&'a Cell<usize>, Stage);

#[cgp_impl(Observe<Stage, INDEX>)]
impl<'app, 'calls, Stage, const INDEX: usize, Previous> Computer<Measure, Previous>
    for &'app Session<'calls>
where
    Stage: Computer<&'app Session<'calls>, Measure, Previous>,
{
    type Output = Built<'calls, Stage::Output>;
    fn compute(&self, tag: PhantomData<Measure>, previous: Previous) -> Self::Output {
        let count = &self.calls.builds[INDEX];
        count.set(count.get() + 1);
        Built(
            &self.calls.attachments[INDEX],
            Stage::compute(self, tag, previous),
        )
    }
}

impl<S: Stream, Stage: AttachStream<S>> AttachStream<S> for Built<'_, Stage> {
    type Item = Stage::Item;
    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        self.0.set(self.0.get() + 1);
        self.1.attach(source)
    }
}

#[test]
fn generic_command_opens_once_and_attaches_each_map_once_across_a_pending_read() {
    let calls = Calls::default();
    let app = Session {
        map_limit: NonZeroUsize::MIN,
        calls: &calls,
    };
    let line = String::from(LINES[1]);
    let (feed, rows) = bounded(2);
    let mut rows = pin!(rows);
    let mut run = pin!(app.handle(PhantomData::<Ingest>, (seed(), rows.as_mut())));
    feed.try_send("header").unwrap();
    let pending = try_finish(run.as_mut()).expect_err("waiting for a record");
    let check_calls = || {
        assert_eq!(calls.opened.get(), 1);
        assert_eq!(calls.builds.each_ref().map(Cell::get), [1, 1]);
        assert_eq!(calls.attachments.each_ref().map(Cell::get), [1, 1]);
    };
    check_calls();
    pending.assert_triggered_by(|| feed.try_send(line.as_str()).unwrap());
    drop(feed);
    let report = block_on(run).unwrap();
    assert_eq!(report.malformed, 7);
    assert_eq!(
        report.buckets[&(2, "GET".into(), "/cart".into())].total_ms,
        160
    );
    check_calls();
}
