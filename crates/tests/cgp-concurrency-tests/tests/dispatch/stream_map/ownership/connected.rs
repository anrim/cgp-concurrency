//! The queue, a pending send and the map each account for different work.
use core::num::NonZeroUsize;
use core::pin::{Pin, pin};
use core::task::Poll;

use async_channel::{Receiver, Sender, bounded, unbounded};
use cgp::field::impls::UseField;
use cgp::field::traits::FieldGetter;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::{
    AttachStream, ConnectionOutcome, Inherit, StageSender, Stream, StreamLifecycleComponent,
};
use cgp_concurrency_tests::{join_notification, try_finish};
use cgp_handler::{HandlerRef, HandlerRefComponent, PipeHandlers, TryPromote};
use futures_lite::future::poll_once;
use futures_util::{FutureExt, StreamExt};

use super::{GatedItem, Probe, WaitForRelease, job};

struct Log;

// Override a map's limit independently of the queue.
struct OneAtATime;

impl<App, Job> FieldGetter<App, Map<Job, OneAtATime>> for OneAtATime {
    type Value = NonZeroUsize;

    fn get_field(_: &App, _: PhantomData<Map<Job, OneAtATime>>) -> &NonZeroUsize {
        &NonZeroUsize::MIN
    }
}

delegate_components! { Read { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new Read)]
impl Handler<Log, GatedItem>
where
    Self: HasErrorType<Error = String>,
{
    type Output = u8;

    async fn handle(&self, _: PhantomData<Log>, item: GatedItem) -> Result<u8, String> {
        item.started.try_send(()).unwrap();
        item.gate
            .recv()
            .await
            .map_err(|_| "invalid record".to_string())?;
        Ok(item.value.try_recv().unwrap())
    }
}

type Record = Result<u8, String>;

delegate_components! { IsError { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new IsError)]
impl HandlerRef<Log, Record>
where
    Self: HasErrorType<Error = String>,
{
    type Output = bool;

    async fn handle_ref(&self, _: PhantomData<Log>, record: &Record) -> Result<bool, String> {
        Ok(record.is_err())
    }
}

#[cfg(any(feature = "tokio", feature = "smol"))]
impl_send_handler!([R: Send + Sync] (crate::executor::App<std::sync::Arc<R>>, Log, Record) for Keep<IsError>);

type ForwardResult = TryPromote<ReturnInput>;
type ReadQueued = PipeHandlers<Product![ForwardResult, Read]>;
type QueuedLogs = stream::Queue<Map<ReturnInput>, Map<ReadQueued>>;
type Lines = Queue<Map<ReturnInput>, Map<ForwardResult>>;
type Nested = Queue<Lines, Map<ForwardResult>>;
type TwoQueues = PipeHandlers<Product![Lines, Queue<Map<ForwardResult>, Map<ForwardResult>>]>;

#[cfg(any(feature = "tokio", feature = "smol"))]
impl_send_handler!([R: Send + Sync, T: Send] (crate::executor::App<std::sync::Arc<R>>, Log, Result<T, String>) for ForwardResult);

#[cfg(any(feature = "tokio", feature = "smol"))]
impl_send_handler!([R: Send + Sync] (crate::executor::App<std::sync::Arc<R>>, Log, Result<GatedItem, String>) for ReadQueued);

#[cfg(panic = "unwind")]
fn failing_feed() -> (Sender<u8>, impl Stream<Item = u8>) {
    let (feed, source) = bounded(1);
    let source = source.inspect(|&id| {
        if id == 0 {
            panic!("feed failed");
        }
    });
    (feed, source)
}

#[cfg(panic = "unwind")]
async fn run_panicking<T: core::fmt::Debug>(
    work: impl Future<Output = T>,
    spawned: bool,
    message: &str,
) -> Option<T> {
    let result = futures_lite::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(work)).await;
    if spawned {
        Some(result.unwrap())
    } else {
        assert_eq!(result.unwrap_err().downcast_ref::<&str>(), Some(&message));
        None
    }
}

#[cfg(panic = "unwind")]
async fn read_until_failure(
    feed: Sender<u8>,
    mut reader: Pin<&mut impl Stream<Item = Record>>,
    spawned: bool,
) {
    feed.try_send(7).unwrap();
    assert_eq!(reader.next().await, Some(Ok(7)));
    feed.try_send(0).unwrap();
    if let Some(next) = run_panicking(reader.next(), spawned, "feed failed").await {
        assert_eq!(next, None);
    }
}

#[cfg(panic = "unwind")]
async fn check_source_failure(
    feed: Sender<u8>,
    mut owner: Pin<&mut impl Connection<Item = Record, Error = core::convert::Infallible>>,
    spawned: bool,
) {
    assert!(poll_once(owner.as_mut().wait()).await.is_none());
    read_until_failure(feed, owner.as_mut(), spawned).await;
    if spawned {
        owner.as_mut().request_cancel();
        let failure = TaskFailure::Panicked(Some("feed failed".into()));
        assert_eq!(
            owner.as_mut().wait().await,
            Some(ConnectionOutcome::TaskFailed(failure))
        );
        assert_eq!(owner.wait().await, None);
    }
}

struct Feed {
    jobs: [Probe; 5],
    reads: Receiver<()>,
    input: Sender<GatedItem>,
}

fn feed() -> (Feed, impl Stream<Item = GatedItem>) {
    let (input, source) = bounded(5);
    let jobs = (*b"ABCDE").map(|id| {
        let (item, probe) = job(id);
        input.try_send(item).unwrap();
        probe
    });
    let (read, reads) = unbounded();
    let source = source.inspect(move |_| read.try_send(()).unwrap());
    (Feed { jobs, reads, input }, source)
}

impl Feed {
    async fn first_report_started(&self) {
        // Either of the first two upstream calls can finish first.
        let [a, b, ..] = &self.jobs;
        futures_lite::future::or(a.started.recv(), b.started.recv())
            .await
            .unwrap();
    }

    async fn fill(&self, mut reader: Pin<&mut impl Stream>) {
        assert!(
            try_finish(pin!(reader.next())).is_err(),
            "A and B are gated"
        );
        self.jobs[0].started.recv().await.unwrap();
        self.jobs[1].started.recv().await.unwrap();
        // Reading D proves C entered the queue. E is still in the source.
        self.expect_reads(4, 1).await;
    }

    async fn expect_reads(&self, count: usize, remaining: usize) {
        for _ in 0..count {
            self.reads.recv().await.unwrap();
        }
        assert!(self.reads.is_empty());
        assert_eq!(self.input.len(), remaining);
    }

    async fn close(&self, mut reader: Pin<&mut impl Stream<Item = Record>>) {
        try_finish(pin!(reader.next())).expect_err("the feed is still open");
        assert!(self.input.close());
        assert_eq!(reader.next().await, None);
    }

    async fn assert_released(self, spawned: bool, unread: usize) {
        if !spawned {
            assert!(self.input.is_closed());
        }
        self.input.closed().await;
        assert_eq!(
            self.input.len(),
            unread,
            "read another item during shutdown"
        );
        drop(self.input);
        for probe in &self.jobs {
            probe.assert_released(spawned).await;
            // Each expected start was observed before shutdown. Check only
            // after cleanup so a deferred start cannot escape the assertion.
            assert!(probe.started.is_empty(), "unexpected handler start");
        }
    }
}

fn finish_b(b: &Probe, error: bool) -> Record {
    if error {
        b.gate.close();
        Err("invalid record".into())
    } else {
        b.gate.try_send(()).unwrap();
        Ok(b'B')
    }
}

async fn downstream(
    mut reader: Pin<&mut impl Stream<Item = Record>>,
    feed: &Feed,
    admitted: Option<Receiver<()>>,
    error: bool,
    spawned: bool,
) {
    let [a, b, c, d, e] = &feed.jobs;
    // Only the direct connection exposes the receiver for instrumentation.
    let check_admissions = |expected| {
        if let Some(records) = &admitted {
            assert_eq!(records.len(), expected);
        }
    };
    feed.fill(reader.as_mut()).await;
    check_admissions(2);
    assert!(c.started.is_empty());
    let expected = finish_b(b, error);
    // A spawned call can finish without the reader. Inline, the read drives it.
    if spawned {
        b.value.closed().await;
    } else {
        assert!(!b.value.is_closed());
    }
    check_admissions(2);
    assert_eq!(feed.input.len(), 1);
    assert_eq!(reader.next().await, Some(expected));
    try_finish(pin!(reader.next())).expect_err("A and C are gated");
    c.started.recv().await.unwrap();
    feed.expect_reads(1, 0).await;
    check_admissions(3);
    assert!(d.started.is_empty() && e.started.is_empty());

    for (probe, id) in [(c, b'C'), (a, b'A'), (d, b'D'), (e, b'E')] {
        probe.gate.try_send(()).unwrap();
        assert_eq!(reader.next().await, Some(Ok(id)));
    }
    feed.close(reader).await;
    check_admissions(5);
}

async fn upstream(
    mut reader: Pin<&mut impl Stream<Item = Record>>,
    feed: &Feed,
    yielded: Receiver<u8>,
    resume: Sender<()>,
    spawned: bool,
) {
    let [a, b, c, d, e] = &feed.jobs;
    try_finish(pin!(reader.next())).expect_err("the consumer is gated");
    a.started.recv().await.unwrap();
    b.started.recv().await.unwrap();
    a.gate.try_send(()).unwrap();
    try_finish(pin!(reader.next())).expect_err("A fills the queue");
    assert_eq!(yielded.recv().await, Ok(b'A'));
    c.started.recv().await.unwrap();
    b.gate.try_send(()).unwrap();
    try_finish(pin!(reader.next())).expect_err("B cannot enter the queue");
    assert_eq!(yielded.recv().await, Ok(b'B'));
    c.gate.try_send(()).unwrap();
    if spawned {
        c.value.closed().await;
    }
    try_finish(pin!(reader.next())).expect_err("C must stay in the map");
    assert_eq!(c.value.is_closed(), spawned);
    feed.expect_reads(3, 2).await;
    assert!(yielded.is_empty());
    resume.try_send(()).unwrap();
    for id in *b"ABC" {
        assert_eq!(reader.next().await, Some(Ok(id)));
    }
    assert_eq!(yielded.recv().await, Ok(b'C'));
    for (probe, id) in [(d, b'D'), (e, b'E')] {
        probe.gate.try_send(()).unwrap();
        assert_eq!(reader.next().await, Some(Ok(id)));
        assert_eq!(yielded.recv().await, Ok(id));
    }
    feed.close(reader).await;
}

#[cfg(any(feature = "tokio", feature = "smol"))]
mod paused;

async fn fail_after_c(
    mut output: StageSender<GatedItem, String>,
    source: Receiver<GatedItem>,
    trigger: Receiver<()>,
) {
    for _ in 0..2 {
        assert!(output.send(source.recv().await.unwrap()).await.is_ok());
    }
    trigger.recv().await.unwrap();
    assert!(output.send(source.recv().await.unwrap()).await.is_ok());
    output.fail("source failed".to_string());
}

// Pause the map once A and B occupy both slots. Only B can wake the
// stalled map. Alternatively let B move to the reader's output slot.
fn pause_map<S: Stream>(
    calls: S,
    admitted: Receiver<()>,
    retain: bool,
    ready: Sender<Option<Receiver<()>>>,
) -> impl Stream<Item = S::Item> {
    let mut calls = Box::pin(calls);
    let mut hold = false;
    futures_util::stream::poll_fn(move |cx| {
        if hold {
            return Poll::Pending;
        }
        let result = calls.as_mut().poll_next(cx);
        if retain && admitted.len() == 2 {
            assert!(result.is_pending());
            hold = true;
            ready
                .try_send(Some(join_notification(&mut calls.next())))
                .unwrap();
        } else if result.is_ready() {
            ready.try_send(None).unwrap();
        }
        result
    })
}

// Exercise the same source through a single queue, nested queues and a prebuilt map.
macro_rules! start_logs {
    (nested, $app:ident, $source:expr) => {
        Nested::start(&*$app, PhantomData::<Log>, $source)
    };
    (typed, $app:ident, $source:expr) => {
        Lines::start(&*$app, PhantomData::<Log>, $source)
    };
    (direct, $app:ident, $source:expr) => {{
        let tag = PhantomData::<Log>;
        let upstream = Map::<ReturnInput>::owned($app.clone(), tag);
        let downstream = Map::<ForwardResult>::owned($app.clone(), tag);
        stream::connect($app.queue_capacity, upstream.attach($source))
            .start(&*$app, |input| downstream.attach(input))
    }};
}

// The same stage definitions run with each application's executor binding.
macro_rules! cases {
    (false, false) => {
        cases!(@maps app, false);
        cases!(@inline typed_queue_cancel_leaves_the_next_input_unread, typed);
        cases!(@inline direct_map_cancel_leaves_the_next_input_unread, direct);
        cases!(@inline nested_queue_cancel_stops_the_original_source, nested);

        #[test]
        fn dropping_two_queues_stops_the_original_source() {
            run(8, async |app| {
                let (feed, source) = bounded(1);
                let mut source = pin!(source);
                let mut output = Box::pin(TwoQueues::stream(&*app, PhantomData::<Log>, source.as_mut()));
                assert!(poll_once(output.next()).await.is_none());
                feed.try_send(7u8).unwrap();
                drop(output);
                assert_eq!(source.try_recv(), Ok(7));
            });
        }
    };
    (@inline $test:ident, $kind:ident) => {
        #[test]
        fn $test() {
            run(8, async |app| {
                let (feed, source) = bounded(1);
                let mut source = pin!(source);
                let mut owner = Box::pin(start_logs!($kind, app, source.as_mut()));
                feed.try_send(1u8).unwrap();
                assert_eq!(owner.next().await, Some(Ok(1)));
                assert!(poll_once(owner.next()).await.is_none());
                feed.try_send(2).unwrap();
                owner.as_mut().request_cancel();
                assert_eq!(owner.as_mut().wait().await, Some(ConnectionOutcome::Cancelled));
                drop(owner);
                assert_eq!(source.try_recv(), Ok(2));
            });
        }
    };
    (true, false) => { cases!(@spawned std::rc::Rc); };
    (true, true) => { cases!(@spawned std::sync::Arc, Send); };
    (@stop $test:ident, $kind:ident $(, $send:ident)?) => {
        #[test]
        fn $test() {
            run(8, async |app| for cancel in [true, false] {
                // Cancel inside the first source poll. All seven remaining items
                // are ready, so an unchecked map would admit them in this poll.
                let (start, source, reads) = interrupt_source();
                let mut owner = Box::pin(start_logs!($kind, app, source));
                let (give_back, returned) = bounded(1);
                start.try_send(Box::new(move || {
                    if cancel {
                        owner.as_mut().request_cancel();
                        give_back.try_send(owner).unwrap();
                    } else {
                        drop(owner);
                    }
                })).unwrap();
                drop(start);
                if cancel {
                    let mut owner = returned.recv().await.unwrap();
                    assert_eq!(owner.as_mut().wait().await, Some(ConnectionOutcome::Cancelled));
                    assert_eq!(owner.next().await, None);
                }
                assert_eq!(reads.recv().await, Ok(0));
                assert!(reads.recv().await.is_err(), "the second item must stay unread");
            });
        }

    };
    (@spawned $shared:path $(, $send:ident)?) => {
        type Stop = Box<dyn FnOnce() $(+ $send)?>;

        fn interrupt_source() -> (Sender<Stop>, impl Stream<Item = u8> $(+ $send)?, Receiver<u8>) {
            let (start, first) = bounded::<Stop>(1);
            let (read, reads) = unbounded();
            let source = first.take(1).map(|stop: Stop| {
                stop();
                0u8
            }).chain(stream::iter(1..8)).inspect(move |&id| read.try_send(id).unwrap());
            (start, source, reads)
        }

        cases!(@maps app, true);
        cases!(@stop typed_queue_cancel_leaves_the_next_input_unread, typed $(, $send)?);
        cases!(@stop direct_map_cancel_leaves_the_next_input_unread, direct $(, $send)?);
        cases!(@stop nested_queue_cancel_stops_the_original_source, nested $(, $send)?);

        #[test]
        fn dropping_two_queues_stops_the_original_source() {
            run(8, async |app| {
                let (start, source, reads) = interrupt_source();
                let setup = app.clone();
                let mut read_pipe = Box::pin(async move {
                    let mut pipe = pin!(TwoQueues::stream(&setup, PhantomData::<Log>, source));
                    pipe.next().await
                });
                assert!(poll_once(read_pipe.as_mut()).await.is_none());
                start.try_send(Box::new(move || drop(read_pipe))).unwrap();
                assert_eq!(reads.recv().await, Ok(0));
                assert!(reads.recv().await.is_err(), "the first queue must stop taking input");
            });
        }

        #[test]
        fn queued_selection_keeps_local_values_local_and_skips_empty_items() {
            use $shared as Shared;
            type Selected = Queue<FilterMap<ReturnInput>, Map<ReturnInput>>;
            run(1, async |app| {
                let value = Shared::new(42);
                let source = stream::iter([None, Some(value.clone())]);
                let setup = app.clone();
                let before = app.clone_count();
                let owner = Selected::start(&setup, PhantomData::<Log>, source);
                drop(setup);
                assert_eq!(app.clone_count() - before, 2);
                let mut output = pin!(owner);
                let received = output.next().await.unwrap().unwrap().unwrap();
                assert!(Shared::ptr_eq(&value, &received));
                assert!(output.next().await.is_none());
                assert_eq!(output.wait().await, Some(ConnectionOutcome::Drained));
                assert_eq!(app.clone_count() - before, 2);
            });
        }

        #[test]
        fn slots_count_unpolled_calls_and_retained_results() {
            use $shared as Shared;
            run(2, async |app| {
                for error in [false, true] {
                    paused::check(app.clone(), Shared::new, error).await;
                }
            });
        }
    };
    (@maps $app:ident, $spawned:literal) => {
        #[test]
        fn queued_stream_delivers_an_error_then_a_new_record_before_close() {
            run(1, async |app| {
                let (feed, source) = bounded(1);
                let (bad, first) = job(b'A');
                feed.try_send(bad).unwrap();
                let mut stream = pin!(QueuedLogs::stream(&*app, PhantomData::<Log>, source));
                assert_eq!(feed.len(), 1, "setup must leave the source unread");
                first.gate.close();
                assert_eq!(stream.next().await, Some(Err("invalid record".into())));

                let (good, second) = job(b'B');
                feed.try_send(good).unwrap();
                second.gate.try_send(()).unwrap();
                assert_eq!(stream.next().await, Some(Ok(b'B')));
                assert!(feed.close());
                assert_eq!(stream.next().await, None);
            });
        }

        #[cfg(panic = "unwind")]
        #[test]
        fn queued_stream_ends_on_spawned_source_failure() {
            run(1, async |app| {
                let (feed, source) = failing_feed();
                let stream = pin!(Lines::stream(&*app, PhantomData::<Log>, source));
                read_until_failure(feed, stream, $spawned).await;

                let (feed, source) = failing_feed();
                let owner = pin!(Lines::start(&*app, PhantomData::<Log>, source));
                check_source_failure(feed, owner, $spawned).await;
            });
        }

        #[cfg(panic = "unwind")]
        #[test]
        fn queued_handler_panic_is_an_item_error_on_spawned_executors() {
            use crate::stream_map::{PlacementMap, PlacementTag};

            type Pipeline = Queue<PlacementMap, Map<ReturnInput>>;
            run(1, async |app| {
                let (feed, source) = bounded(1);
                let (closed, bad) = bounded::<u8>(1);
                drop(closed);
                feed.try_send(bad).unwrap();
                // The tag is an Rc. Only the job inputs and outputs cross threads.
                let mut owner = pin!(Pipeline::start(&*app, PhantomData::<PlacementTag>, source));
                let Some(first) = run_panicking(owner.next(), $spawned, "job inbox closed").await else {
                    return;
                };
                let failure = TaskFailure::Panicked(Some("job inbox closed".into()));
                assert_eq!(first, Some(Ok(Err(failure.to_string()))));
                feed.try_send(cgp_concurrency_tests::prefilled_inbox(7).1).unwrap();
                assert!(matches!(owner.next().await, Some(Ok(Ok((_, 7))))));
                feed.close();
                assert_eq!(owner.next().await, None);
                assert_eq!(owner.as_mut().wait().await, Some(ConnectionOutcome::Drained));
                assert_eq!(owner.wait().await, None);
            });
        }

        #[test]
        fn nested_queues_on_both_sides_drain_once() {
            type Reports = Queue<Map<ForwardResult>, Map<ForwardResult>>;
            type Pipeline = Queue<Lines, Reports>;
            run(1, async |app| {
                let mut owner = pin!(Pipeline::start(&*app, PhantomData::<Log>, stream::iter([7u8, 8])));
                assert!(poll_once(owner.as_mut().wait()).await.is_none());
                assert_eq!(owner.next().await, Some(Ok(7)));
                assert_eq!(owner.next().await, Some(Ok(8)));
                assert_eq!(owner.next().await, None);
                assert_eq!(owner.as_mut().wait().await, Some(ConnectionOutcome::Drained));
                assert_eq!(owner.as_mut().wait().await, None);
            });
        }

        #[cfg(panic = "unwind")]
        #[test]
        fn nested_queue_reports_the_original_source_failure_once() {
            run(1, async |app| {
                let (feed, source) = failing_feed();
                let owner = pin!(Nested::start(&*app, PhantomData::<Log>, source));
                check_source_failure(feed, owner, $spawned).await;
            });
        }

        #[cfg(panic = "unwind")]
        #[test]
        fn nested_queue_failure_releases_a_blocked_report_without_a_read() {
            type Reports = Queue<Lines, Map<ReadQueued>>;
            run(1, async |app| {
                let (feed, source) = bounded(1);
                let (item, probe) = job(7);
                feed.try_send(Some(item)).unwrap();
                let source = source.map(|item| item.unwrap_or_else(|| panic!("feed failed")));
                let mut owner = Box::pin(Reports::start(&*app, PhantomData::<Log>, source));
                try_finish(pin!(owner.as_mut().wait())).expect_err("the last handler is gated");
                probe.started.recv().await.unwrap();
                feed.try_send(None).unwrap();
                if let Some(outcome) = run_panicking(owner.as_mut().wait(), $spawned, "feed failed").await {
                    let failure = TaskFailure::Panicked(Some("feed failed".into()));
                    assert_eq!(outcome, Some(ConnectionOutcome::TaskFailed(failure)));
                    assert_eq!(owner.next().await, None);
                    assert_eq!(owner.as_mut().wait().await, None);
                    probe.assert_released(true).await;
                } else {
                    drop(owner);
                    probe.assert_released(false).await;
                }
            });
        }

        #[test]
        fn queue_selects_records_on_either_side_of_the_handoff() {
            type Errors = Filter<IsError>;
            type Before = Queue<Errors, Map<ForwardResult>>;
            type After = Queue<FilterMap<ForwardResult>, Errors>;
            type Present = Queue<Map<ForwardResult>, FilterMap<ForwardResult>>;

            run(1, async |app| {
                let tag = PhantomData::<Log>;
                // A matched error stays inside the successful filter result.
                let records = stream::iter([Ok(1), Err(String::from("invalid"))]);
                let before = Before::stream(&*app, tag, records).collect::<Vec<_>>().await;
                assert_eq!(before, [Ok(Err(String::from("invalid")))]);

                let records = stream::iter([Ok(None), Ok(Some(1)), Err(String::from("invalid"))]);
                let after = After::stream(&*app, tag, records).collect::<Vec<_>>().await;
                assert_eq!(after, before);

                let records = stream::iter([Ok(None), Err(String::from("invalid")), Ok(Some(7u8))]);
                let present = Present::stream(&*app, tag, records).collect::<Vec<_>>().await;
                assert_eq!(present, [Err(String::from("invalid")), Ok(7)]);
            });
        }

        #[test]
        fn typed_queue_keeps_independent_map_limits() {
            type Logs = Queue<Map<ReturnInput, OneAtATime>, Map<ReadQueued>>;
            run(2, async |app| {
                let (feed, source) = feed();
                let reader = pin!(Logs::stream(&*app, PhantomData::<Log>, source));
                // A and B run, C queues and D waits. A second upstream slot would read E.
                downstream(reader, &feed, None, true, $spawned).await;
            });
        }

        #[test]
        fn typed_queue_limits_the_downstream_map_to_one_slot() {
            type Logs = Queue<Map<ReturnInput>, Map<ReadQueued, OneAtATime>>;
            run(2, async |app| {
                let (feed, source) = feed();
                let mut owner = pin!(Logs::start(&*app, PhantomData::<Log>, source));
                try_finish(pin!(owner.as_mut().wait())).expect_err("the first report is gated");
                feed.first_report_started().await;
                // One reporting, one queued, one waiting to send and one in the first map.
                feed.expect_reads(4, 1).await;
                assert_eq!(owner.as_mut().cancel().await, Some(ConnectionOutcome::Cancelled));
                feed.assert_released($spawned, 1).await;
                assert_eq!(owner.wait().await, None);
            });
        }

        #[test]
        fn two_queues_in_a_pipe_drain_or_release_the_open_source() {
            // Each handoff wraps the incoming result once. Both must be visible.
            type Pass = Queue<Map<ForwardResult>, Map<ReturnInput>>;
            type Pipeline = PipeHandlers<Product![Pass, Pass]>;
            run(1, async |app| for drain in [true, false] {
                let (feed, source) = bounded(1);
                feed.try_send(Err(String::from("invalid"))).unwrap();
                let mut output = Box::pin(Pipeline::stream(&*app, PhantomData::<Log>, source));
                assert_eq!(feed.len(), 1);
                assert_eq!(output.next().await, Some(Ok(Ok(Err("invalid".into())))));
                feed.try_send(Ok(7u8)).unwrap();
                assert_eq!(output.next().await, Some(Ok(Ok(Ok(7)))));
                if drain {
                    assert!(feed.close());
                    assert_eq!(output.next().await, None);
                } else {
                    drop(output);
                    feed.closed().await;
                }
            });
        }

        #[test]
        fn queue_in_a_pipe_keeps_the_stages_on_both_sides() {
            type Stages = Queue<Map<ForwardResult>, Map<ForwardResult>>;
            type Pipeline = PipeHandlers<Product![FilterMap<ForwardResult>, Stages, Map<ReadQueued>]>;
            run(1, async |app| {
                let (feed, source) = bounded(2);
                feed.try_send(Ok(None)).unwrap();
                feed.try_send(Err(String::from("bad input"))).unwrap();
                let mut output = pin!(Pipeline::stream(&*app, PhantomData::<Log>, source));
                assert_eq!(feed.len(), 2);
                assert_eq!(output.next().await, Some(Err("bad input".into())));

                let (item, probe) = job(7);
                feed.try_send(Ok(Some(item))).unwrap();
                // The caller must keep polling to move the queued result into the final map.
                let (result, ()) = futures_lite::future::zip(output.next(), async {
                    probe.started.recv().await.unwrap();
                    probe.gate.try_send(()).unwrap();
                }).await;
                assert_eq!(result, Some(Ok(7)));
                assert!(feed.close());
                assert_eq!(output.next().await, None);
            });
        }

        #[test]
        fn queued_stages_release_a_full_custom_queue_on_drop() {
            type DefaultQueue = Queue<Map<ReturnInput, OneAtATime>, Map<ReadQueued, OneAtATime>>;
            // Use the application's two-slot field for the queue only.
            type Custom = Queue<
                Map<ReturnInput, OneAtATime>,
                Map<ReadQueued, OneAtATime>,
                UseField<Symbol!("map_limit")>,
            >;
            run(2, async |app| {
                assert_eq!(app.queue_capacity, NonZeroUsize::MIN);
                let (baseline, source) = feed();
                let mut stream = Box::pin(DefaultQueue::stream(&*app, PhantomData::<Log>, source));
                try_finish(pin!(stream.next())).expect_err("A is gated");
                baseline.jobs[0].started.recv().await.unwrap();
                baseline.expect_reads(3, 2).await;
                drop(stream);
                baseline.assert_released($spawned, 2).await;

                let (feed, source) = feed();
                let mut output = Box::pin(Custom::stream(&*app, PhantomData::<Log>, source));
                try_finish(pin!(output.next())).expect_err("A is gated");
                feed.jobs[0].started.recv().await.unwrap();
                // A is gated, B and C queued, D blocked and E still unread.
                feed.expect_reads(4, 1).await;
                assert!(feed.jobs[1].started.is_empty());
                drop(output);
                feed.assert_released($spawned, 1).await;
            });
        }

        #[test]
        fn typed_queue_uses_the_context_capacity_and_executor() {
            run(1, async |$app| {
                for slots in [1, 2] {
                    $app.queue_capacity = NonZeroUsize::new(slots).unwrap();
                    let (feed, source) = feed();
                    let mut owner = pin!(QueuedLogs::start(&*$app, PhantomData::<Log>, source));
                    if !$spawned {
                        assert!(feed.reads.is_empty());
                        try_finish(pin!(owner.as_mut().wait())).expect_err("A is gated");
                    }
                    // A is gated, then each queue slot and one blocked send.
                    // Spawned stages reach this point without polling the owner.
                    feed.jobs[0].started.recv().await.unwrap();
                    feed.expect_reads(slots + 2, 3 - slots).await;
                    assert!(poll_once(owner.as_mut().wait()).await.is_none());
                    assert!(feed.jobs[1].started.is_empty());
                    assert!(poll_once(owner.next()).await.is_none());
                    if slots == 2 {
                        assert_eq!(owner.as_mut().cancel().await, Some(ConnectionOutcome::Cancelled));
                        feed.assert_released($spawned, 1).await;
                    } else {
                        feed.input.close();
                        for (id, probe) in (*b"ABCDE").into_iter().zip(&feed.jobs) {
                            let expected = if id == b'B' {
                                finish_b(probe, true)
                            } else {
                                probe.gate.try_send(()).unwrap();
                                Ok(id)
                            };
                            assert_eq!(owner.next().await, Some(expected));
                        }
                        assert!(owner.next().await.is_none());
                        assert_eq!(owner.as_mut().wait().await, Some(ConnectionOutcome::Drained));
                    }
                    assert_eq!(owner.as_mut().wait().await, None);
                }
            });
        }

        #[test]
        fn producer_failure_releases_the_queue_and_both_map_slots() {
            run(2, async |$app| {
                for retain in [true, false].into_iter().take(if $spawned { 2 } else { 1 }) {
                    let (feed, source) = bounded(4);
                    let [a, b, c, d] = (*b"ABCD").map(|id| {
                        let (item, probe) = job(id);
                        feed.try_send(item).unwrap();
                        probe
                    });
                    let (fail, trigger) = bounded(1);
                    let (ready, paused) = bounded(1);
                    let map = Map::<WaitForRelease>::owned($app.clone(), PhantomData::<()>);
                    let owner = stream::connect_with(NonZeroUsize::MIN, |output| fail_after_c(output, source, trigger)).start(&*$app, |input| {
                            let (take, admitted) = bounded(2);
                            let calls = map.attach(input.inspect(move |_| take.try_send(()).unwrap()));
                            pause_map(calls, admitted, retain, ready)
                        });
                    let mut owner = pin!(owner);
                    try_finish(pin!(owner.as_mut().wait())).expect_err("A and B are gated");
                    a.started.recv().await.unwrap();
                    b.started.recv().await.unwrap();
                    if retain {
                        let wake = paused.recv().await.unwrap().unwrap();
                        assert!(wake.is_empty());
                        if $spawned {
                            b.gate.try_send(()).unwrap();
                            wake.recv().await.unwrap();
                            assert!(b.gate.is_closed());
                        }
                    } else {
                        b.gate.try_send(()).unwrap();
                        assert!(paused.recv().await.unwrap().is_none());
                    }
                    assert!(!a.gate.is_closed() && !b.value.is_closed());
                    fail.try_send(()).unwrap();
                    if $spawned {
                        // Neither a reader poll nor receipt drives cleanup.
                        c.value.closed().await;
                        b.value.closed().await;
                    }
                    assert_eq!(owner.as_mut().wait().await,
                        Some(ConnectionOutcome::ProducerFailed("source failed".to_string())));
                    assert!(feed.is_closed());
                    assert_eq!(feed.len(), 1);
                    assert!(!d.value.is_closed());
                    drop(feed);
                    assert!(c.started.is_empty() && d.started.is_empty());
                    for probe in [a, b, c, d] {
                        probe.assert_released($spawned).await;
                    }
                    assert!(owner.next().await.is_none());
                    assert_eq!(owner.as_mut().wait().await, None);
                }
            });
        }

        #[test]
        fn two_maps_account_for_each_handoff() {
            run(2, async |$app| {
                for cancel in [false, true] {
                    let (feed, source) = feed();
                    let (send, yielded) = unbounded();
                    let (take, admitted) = unbounded();
                    let upstream = Map::<ReturnInput>::owned($app.clone(), PhantomData::<Log>)
                        .attach(source)
                        .map(Result::unwrap)
                        .inspect(move |_| send.try_send(()).unwrap());
                    let downstream = Map::<Read, OneAtATime>::owned($app.clone(), PhantomData::<Log>);
                    let owner = stream::connect(NonZeroUsize::MIN, upstream).start(&*$app, |input| {
                        downstream.attach(input.inspect(move |_| take.try_send(()).unwrap()))
                    });
                    let mut owner = pin!(owner);
                    try_finish(pin!(owner.next())).expect_err("downstream is gated");
                    // The third yield requires one take and leaves the next send
                    // blocked. One upstream call still owns the fourth input.
                    for _ in 0..3 {
                        yielded.recv().await.unwrap();
                    }
                    // A worker can refill the queue between the take and its probe.
                    admitted.recv().await.unwrap();
                    feed.first_report_started().await;
                    feed.expect_reads(4, 1).await;
                    assert!(yielded.is_empty() && admitted.is_empty());
                    if cancel {
                        assert_eq!(owner.as_mut().cancel().await, Some(ConnectionOutcome::Cancelled));
                        feed.assert_released($spawned, 1).await;
                        assert!(yielded.is_empty() && admitted.is_empty(), "refilled during cancellation");
                    } else {
                        feed.input.close();
                        for probe in &feed.jobs {
                            probe.gate.try_send(()).unwrap();
                        }
                        let mut ids = owner.as_mut().map(Result::unwrap).collect::<Vec<_>>().await;
                        ids.sort_unstable();
                        assert_eq!(ids, b"ABCDE");
                        assert_eq!(4 + feed.reads.len(), ids.len());
                        assert_eq!(3 + yielded.len(), ids.len());
                        assert_eq!(1 + admitted.len(), ids.len());
                        assert_eq!(owner.as_mut().wait().await, Some(ConnectionOutcome::Drained));
                    }
                }
            });
        }

        #[test]
        fn downstream_refills_one_slot_after_delivery() {
            run(2, async |$app| {
                for error in [false, true] {
                    let (feed, source) = feed();
                    let (take, admitted) = unbounded();
                    let map = Map::<Read>::owned($app.clone(), PhantomData::<Log>);
                    let owner = stream::connect(NonZeroUsize::MIN, source).start(&*$app, |input| {
                        map.attach(input.inspect(move |_| take.try_send(()).unwrap()))
                    });
                    let mut owner = pin!(owner);
                    downstream(owner.as_mut(), &feed, Some(admitted), error, $spawned).await;
                    assert_eq!(owner.as_mut().wait().await, Some(ConnectionOutcome::Drained));
                }
            });
        }

        #[test]
        fn upstream_stops_at_one_pending_send() {
            run(2, async |$app| {
                let (feed, source) = feed();
                let (send, yielded) = unbounded();
                let (resume, gate) = bounded(1);
                let map = Map::<Read>::owned($app.clone(), PhantomData::<Log>).attach(source);
                let results = map.inspect(move |result| send.try_send(*result.as_ref().unwrap()).unwrap());
                let owner = stream::connect(NonZeroUsize::MIN, results).start(&*$app, |input| {
                    async move {
                        gate.recv().await.unwrap();
                        input
                    }.flatten_stream()
                });
                let mut owner = pin!(owner);
                upstream(owner.as_mut(), &feed, yielded, resume, $spawned).await;
                assert_eq!(owner.as_mut().wait().await, Some(ConnectionOutcome::Drained));
            });
        }

        #[test]
        fn cancellation_and_owner_drop_release_all_admitted_work() {
            run(2, async |$app| for cancel in [false, true] {
                let (feed, source) = feed();
                let (publish, yielded) = bounded(1);
                let map = Map::<WaitForRelease>::owned($app.clone(), PhantomData::<()>);
                let owner = stream::connect(NonZeroUsize::MIN, source).start(&*$app, |input| {
                    map.attach(input).inspect(move |result| {
                        assert!(result.is_ok());
                        publish.try_send(()).unwrap();
                    })
                });
                let mut owner = Box::pin(owner);
                feed.fill(owner.as_mut()).await;
                let [a, b, ..] = &feed.jobs;
                b.gate.try_send(()).unwrap();
                // A wait drives inline B. The result still owns its value
                // after both borrowed waits have been interrupted.
                assert!(poll_once(owner.as_mut().wait()).await.is_none());
                yielded.recv().await.unwrap();
                assert!(poll_once(owner.as_mut().wait()).await.is_none());
                assert!(!a.gate.is_closed() && !b.value.is_closed());
                assert_eq!(feed.input.len(), 1);
                if cancel {
                    // Dropping the borrowed cancellation wait must not undo the request.
                    owner.as_mut().request_cancel();
                    assert_eq!(owner.as_mut().wait().await, Some(ConnectionOutcome::Cancelled));
                    assert!(feed.input.is_closed());
                    assert!(owner.next().await.is_none());
                    assert_eq!(owner.as_mut().wait().await, None);
                }
                drop(owner);
                feed.assert_released($spawned, 1).await;
            });
        }
    };
}

crate::bindings::all_executors!(cases);
