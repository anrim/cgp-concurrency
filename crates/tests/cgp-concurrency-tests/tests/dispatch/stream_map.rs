mod composition;
pub(super) mod ownership;
mod selection;

use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::task::Poll;
use std::rc::Rc;
use std::thread::{self, ThreadId};

use async_channel::{Receiver, RecvError, bounded};
use cgp::component::UseContext;
use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::{Inherit, StreamLifecycleComponent};
use cgp_concurrency_tests::{prefilled_inbox, try_finish};
use futures_lite::future::{block_on, yield_now};
use futures_util::stream::{self, Stream, StreamExt};

struct Read;
type Reads = Map<Job, UseContext>;

#[derive(HasField)]
struct App {
    map_limit: NonZeroUsize,
    lookups: Cell<usize>,
    starts: Cell<usize>,
}

impl App {
    fn new(limit: usize) -> Self {
        Self {
            map_limit: NonZeroUsize::new(limit).unwrap(),
            lookups: Cell::new(0),
            starts: Cell::new(0),
        }
    }
}

impl HasField<Reads> for App {
    type Value = NonZeroUsize;

    fn get_field(&self, _: PhantomData<Reads>) -> &NonZeroUsize {
        self.lookups.set(self.lookups.get() + 1);
        &self.map_limit
    }
}

impl HasErrorType for App {
    type Error = RecvError;
}

delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

delegate_components! { Job { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new Job)]
impl Handler<Read, Receiver<u32>> for App {
    type Output = u32;

    fn handle(
        &self,
        _: PhantomData<Read>,
        inbox: Receiver<u32>,
    ) -> impl Future<Output = Result<u32, RecvError>> {
        self.starts.set(self.starts.get() + 1);
        async move { inbox.recv().await }
    }
}

#[test]
fn owned_map_only_requests_another_poll_when_delivery_stalls() {
    let map = Map::<ReturnInput>::owned(App::new(8), PhantomData::<Read>);
    let (feed, more) = bounded(1);
    let mut output = pin!(map.attach(stream::iter(0..8).chain(more)));
    let (waker, wakes) = cgp_concurrency_tests::wake_channel();
    let mut cx = core::task::Context::from_waker(&waker);
    // Give the driver one chance to stop before starting the first handler.
    assert!(output.as_mut().poll_next(&mut cx).is_pending());
    assert_eq!(wakes.try_recv(), Ok(()));
    for expected in 0..8 {
        assert_eq!(
            output.as_mut().poll_next(&mut cx),
            Poll::Ready(Some(Ok(expected)))
        );
        assert!(wakes.is_empty(), "a ready result needs no extra wake");
    }
    assert!(output.as_mut().poll_next(&mut cx).is_pending());
    assert!(wakes.is_empty(), "idle intake must wait for the source");
    feed.try_send(8).unwrap();
    assert_eq!(wakes.try_recv(), Ok(()));
    assert!(output.as_mut().poll_next(&mut cx).is_pending());
    assert_eq!(wakes.try_recv(), Ok(()));
    assert_eq!(output.as_mut().poll_next(&mut cx), Poll::Ready(Some(Ok(8))));
    assert!(wakes.is_empty());
    feed.close();
    assert_eq!(output.poll_next(&mut cx), Poll::Ready(None));
}

#[test]
fn single_slot_owned_map_can_be_read_without_pinning() {
    let map = Map::<ReturnInput>::owned(App::new(1), PhantomData::<Read>);
    let mut output = map.attach(cgp_concurrency::stream::iter(0..10));
    // next() on the unpinned stream requires Unpin even for an async call.
    for expected in 0..10 {
        assert_eq!(block_on(output.next()), Some(Ok(expected)));
    }
    assert_eq!(block_on(output.next()), None);
}

#[test]
fn tagged_map_reads_its_limit_at_setup_and_admits_one_item_per_demand() {
    let app = App::new(1);
    let tag = PhantomData::<Read>;
    let (release, first) = bounded(1);
    let (_, second) = prefilled_inbox(20);
    let (feed, raw) = bounded(2);
    feed.try_send(first).unwrap();
    feed.try_send(second).unwrap();

    let polls = Cell::new(0);
    let mut raw = pin!(raw);
    let mut source = stream::poll_fn(|cx| {
        polls.set(polls.get() + 1);
        raw.as_mut().poll_next(cx)
    });

    let unpolled = Reads::stream(&app, tag, &mut source);
    assert_eq!(app.lookups.get(), 1);
    drop(unpolled);
    assert_eq!((polls.get(), app.starts.get()), (0, 0));

    let mut output = pin!(Reads::stream(&app, tag, source));
    assert_eq!(app.lookups.get(), 2);
    assert_eq!((polls.get(), app.starts.get()), (0, 0));

    let mut next = pin!(output.next());
    let wake = try_finish(next.as_mut()).expect_err("the first job is gated");
    assert_eq!((polls.get(), app.starts.get(), feed.len()), (1, 1, 1));
    wake.assert_triggered_by(|| release.try_send(10).unwrap());
    assert!(matches!(try_finish(next), Ok(Some(Ok(10)))));
    assert_eq!((polls.get(), app.starts.get(), feed.len()), (1, 1, 1));

    assert!(matches!(try_finish(pin!(output.next())), Ok(Some(Ok(20)))));
    assert_eq!((polls.get(), app.starts.get(), feed.len()), (2, 2, 0));
    assert_eq!(app.lookups.get(), 2);
}

#[test]
fn ready_success_or_error_precedes_a_blocked_job_and_refills_on_next_demand() {
    for expected_b in [Ok(20), Err(RecvError)] {
        let app = App::new(2);
        let (a, inbox_a) = bounded(1);
        let (b, inbox_b) = bounded(1);
        let (c, inbox_c) = bounded(1);
        let (feed, source) = bounded(3);
        for inbox in [inbox_a, inbox_b, inbox_c] {
            feed.try_send(inbox).unwrap();
        }
        let mut output = pin!(Map::<Job>::stream(&app, PhantomData::<Read>, source));

        let mut first = pin!(output.next());
        let wake = try_finish(first.as_mut()).expect_err("A and B are gated");
        assert_eq!((app.starts.get(), feed.len()), (2, 1));
        wake.assert_triggered_by(|| match expected_b {
            Ok(value) => b.try_send(value).unwrap(),
            Err(_) => assert!(b.close()),
        });
        assert!(matches!(try_finish(first), Ok(Some(result)) if result == expected_b));
        assert_eq!((app.starts.get(), feed.len()), (2, 1), "C is still queued");

        let mut second = pin!(output.next());
        try_finish(second.as_mut()).expect_err("A and C are gated");
        assert_eq!((app.starts.get(), feed.len()), (3, 0));
        drop(feed);
        c.try_send(30).unwrap();
        assert!(matches!(try_finish(second), Ok(Some(Ok(30)))));

        let mut last = pin!(output.next());
        let wake = try_finish(last.as_mut()).expect_err("the closed source still has A in flight");
        wake.assert_triggered_by(|| a.try_send(10).unwrap());
        assert!(matches!(try_finish(last), Ok(Some(Ok(10)))));
        assert!(matches!(try_finish(pin!(output.next())), Ok(None)));
        assert_eq!(app.starts.get(), 3);
    }
}

#[test]
fn a_job_wakes_the_reader_while_the_open_source_is_pending_with_capacity_to_spare() {
    let app = App::new(2);
    let (release, inbox) = bounded(1);
    let (feed, raw) = bounded(1);
    feed.try_send(inbox).unwrap();

    let reads = Cell::new(0);
    let pending_polls = Cell::new(0);
    let mut raw = pin!(raw);
    let source = stream::poll_fn(|cx| {
        let poll = raw.as_mut().poll_next(cx);
        match poll {
            Poll::Ready(Some(_)) => reads.set(reads.get() + 1),
            Poll::Pending => pending_polls.set(pending_polls.get() + 1),
            Poll::Ready(None) => panic!("the feed is open"),
        }
        poll
    });
    let mut output = pin!(Map::<Job>::stream(&app, PhantomData::<Read>, source));
    let mut next = pin!(output.next());
    let wake = try_finish(next.as_mut()).expect_err("waiting for the job or another input");
    assert_eq!((reads.get(), app.starts.get()), (1, 1));
    assert!(pending_polls.get() > 0);
    wake.assert_triggered_by(|| release.try_send(10).unwrap());
    assert!(matches!(try_finish(next), Ok(Some(Ok(10)))));
    assert_eq!(reads.get(), 1);
}

#[test]
fn an_empty_closed_source_ends_without_starting_a_job() {
    let app = App::new(2);
    let (feed, source) = bounded(1);
    drop(feed);
    let mut output = pin!(Map::<Job>::stream(&app, PhantomData::<Read>, source));
    assert!(matches!(try_finish(pin!(output.next())), Ok(None)));
    assert_eq!(app.starts.get(), 0);
}

pub(super) type PlacementTag = Rc<()>;
pub(super) type PlacementMap = Map<ReadOnThread>;

delegate_components! { ReadOnThread { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new ReadOnThread)]
impl<T> Handler<PlacementTag, Receiver<T>>
where
    Self: HasErrorType,
{
    type Output = (ThreadId, T);

    #[expect(clippy::manual_async_fn, reason = "the tag only selects the handler")]
    fn handle(
        &self,
        _: PhantomData<PlacementTag>,
        inbox: Receiver<T>,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>> {
        async move {
            let item = inbox
                .recv()
                .await
                .unwrap_or_else(|_| panic!("job inbox closed"));
            yield_now().await;
            Ok((thread::current().id(), item))
        }
    }
}

#[test]
fn inline_job_returns_a_caller_borrow_after_suspending() {
    let app = App::new(1);
    let text = String::from("borrowed");
    let (_, inbox) = prefilled_inbox(text.as_str());
    let output = PlacementMap::stream(&app, PhantomData::<PlacementTag>, stream::iter([inbox]));
    let (thread, result) = block_on(pin!(output).next()).unwrap().unwrap();
    assert_eq!(thread, thread::current().id());
    assert!(core::ptr::eq(result, text.as_str()));
}
