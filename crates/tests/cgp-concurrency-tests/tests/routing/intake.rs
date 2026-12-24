//! Close before attachment, inside an input poll, or while a filter scans ready skips.
use core::cell::{Cell, RefCell};
use core::num::NonZeroUsize;
use core::pin::pin;
use core::task::Poll;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency_tests::{join_notification, try_finish};
use cgp_handler::{
    Computer, ComputerComponent, HandlerRef, HandlerRefComponent, PipeHandlers, TryPromote,
};
use futures_util::stream::{Stream, StreamExt, poll_fn};

use super::{Inbox, Serve, Stop, TAG, ready};

type Item = Result<usize, &'static str>;

#[derive(HasField)]
struct App<'a> {
    route_capacity: NonZeroUsize,
    queue_capacity: NonZeroUsize,
    map_limit: NonZeroUsize,
    steps: &'a RefCell<Vec<&'static str>>,
}

impl<'a> App<'a> {
    fn new(steps: &'a RefCell<Vec<&'static str>>) -> Self {
        Self {
            route_capacity: NonZeroUsize::MIN,
            queue_capacity: NonZeroUsize::MIN,
            map_limit: NonZeroUsize::MIN,
            steps,
        }
    }
}

delegate_components! { <'a> App<'a> { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for App<'_> {
    type Error = &'static str;
}

#[cgp_impl(new Select)]
impl HandlerRef<Serve, Item> for App<'_> {
    type Output = Inbox;

    fn handle_ref(
        &self,
        _: PhantomData<Serve>,
        item: &Item,
    ) -> impl Future<Output = Result<Inbox, &'static str>> {
        // Count calls even if the driver drops a future without polling it.
        self.steps.borrow_mut().push("select");
        core::future::ready(item.map(|_| Inbox::Accepted).map_err(|_| "rejected"))
    }
}

struct Prepared<'a>(&'a RefCell<Vec<&'static str>>);

#[cgp_impl(new Observe)]
impl<'a> Computer<Serve, ()> for &App<'a> {
    type Output = Prepared<'a>;

    fn compute(&self, _: PhantomData<Serve>, _: ()) -> Self::Output {
        self.steps.borrow_mut().push("setup");
        Prepared(self.steps)
    }
}

impl<S: Stream> AttachStream<S> for Prepared<'_> {
    type Item = S::Item;

    fn attach(self, source: S) -> impl Stream<Item = S::Item> {
        self.0.borrow_mut().push("attach");
        source
    }
}

#[cgp_impl(new Read)]
impl Handler<Serve, usize> for App<'_> {
    type Output = usize;

    async fn handle(&self, _: PhantomData<Serve>, item: usize) -> Item {
        self.steps.borrow_mut().push("start");
        Ok(item)
    }
}

type Stage = Queue<Map<Read>, Map<TryPromote<ReturnInput>>>;
type Pipeline = PipeHandlers<Product![Observe, Stage, Route<Select>]>;

#[test]
fn stopping_before_poll_skips_attachment_and_leaves_the_pipeline_input_unread() {
    for stop in [Stop::Cancel, Stop::DropOwner] {
        let steps = RefCell::default();
        let app = App::new(&steps);
        let mut source = pin!(stream::once(7).inspect(|_| steps.borrow_mut().push("read")));
        let (owner, mut outputs) = Pipeline::start(&app, TAG, source.as_mut());
        let mut reader = pin!(outputs.take(Inbox::Accepted).unwrap());
        stop.check(Box::pin(owner), || {
            assert!(ready(reader.next()).is_none());
            assert_eq!(*steps.borrow(), ["setup"]);
        });
        let (owner, mut outputs) = Pipeline::start(&app, TAG, source.as_mut());
        let mut reader = pin!(outputs.take(Inbox::Accepted).unwrap());
        let mut owner = pin!(owner);
        assert!(matches!(
            try_finish(pin!(owner.as_mut().wait())),
            Ok(Some(RouteOutcome::Exhausted))
        ));
        assert_eq!(ready(reader.next()), Some(Ok(7)));
        assert!(ready(reader.next()).is_none());
        assert_eq!(
            *steps.borrow(),
            ["setup", "setup", "attach", "read", "start", "select"]
        );
    }
}

#[test]
fn closing_before_poll_skips_queue_attachment_reads_and_upstream_starts() {
    for closed in [true, false] {
        let steps = RefCell::default();
        let app = App::new(&steps);
        let source = stream::once(7).inspect(|_| steps.borrow_mut().push("read"));
        let (owner, mut outputs) = Pipeline::start(&app, TAG, source);
        let mut reader = pin!(outputs.take(Inbox::Accepted).unwrap());
        assert_eq!(*steps.borrow(), ["setup"]);
        if closed {
            reader.close();
        }
        let mut owner = pin!(owner);
        let result = try_finish(pin!(owner.as_mut().wait()));
        if closed {
            assert_eq!(*steps.borrow(), ["setup"]);
            assert!(matches!(result, Ok(Some(RouteOutcome::OutputsClosed))));
        } else {
            assert_eq!(
                *steps.borrow(),
                ["setup", "attach", "read", "start", "select"]
            );
            assert!(matches!(result, Ok(Some(RouteOutcome::Exhausted))));
            assert_eq!(ready(reader.next()), Some(Ok(7)));
        }
        assert!(ready(reader.next()).is_none());
    }
}

#[test]
fn closure_inside_a_poll_honors_its_result_without_polling_the_input_again() {
    use Poll::{Pending, Ready};

    for result in [
        Pending,
        Ready(None),
        Ready(Some(Ok(7))),
        Ready(Some(Err("decode"))),
    ] {
        let steps = RefCell::default();
        let app = App::new(&steps);
        let last = Cell::new(None);
        let input = poll_fn(|_| {
            drop(last.take().expect("repolled after closure"));
            result
        });
        let (owner, outputs) = Route::<Select>::start(&app, TAG, input);
        last.set(Some(outputs));
        let mut owner = pin!(owner);
        let mut wait = pin!(owner.as_mut().wait());
        if result.is_pending() {
            join_notification(&mut wait)
                .try_recv()
                .expect("closure must wake idle intake");
        }
        let outcome = ready(wait);
        match result {
            Pending => assert!(matches!(outcome, Some(RouteOutcome::OutputsClosed))),
            Ready(None) => assert!(matches!(outcome, Some(RouteOutcome::Exhausted))),
            Ready(Some(Ok(_))) => assert!(matches!(
                outcome,
                Some(RouteOutcome::DestinationClosed {
                    item: Ok(7),
                    destination: Inbox::Accepted
                })
            )),
            Ready(Some(Err(_))) => assert!(matches!(
                outcome,
                Some(RouteOutcome::SelectionFailed {
                    item: Err("decode"),
                    error: "rejected"
                })
            )),
        }
        assert!(last.take().is_none());
        let expected = if matches!(result, Ready(Some(_))) {
            &["select"][..]
        } else {
            &[]
        };
        assert_eq!(*steps.borrow(), expected);
    }
}

const SKIPS: usize = 4096;

fn skipping_source(
    reads: &Cell<usize>,
    last: &Cell<Option<stream::RouteOutputs<Item, Inbox>>>,
) -> impl Stream<Item = Option<usize>> {
    stream::iter(0..=SKIPS).map(|id| {
        reads.set(reads.get() + 1);
        if id == 0 {
            drop(last.take().unwrap());
        }
        (id == SKIPS).then_some(id)
    })
}

#[track_caller]
fn stops_at_next_yield(
    wait: impl Future<Output = Option<RouteOutcome<Item, Inbox, &'static str>>>,
    reads: &Cell<usize>,
) {
    let mut wait = pin!(wait);
    join_notification(&mut wait)
        .try_recv()
        .expect("caller must be woken");
    let before = reads.get();
    assert!((1..SKIPS).contains(&before));
    assert!(matches!(ready(wait), Some(RouteOutcome::OutputsClosed)));
    assert_eq!(reads.get(), before);
}

#[test]
fn closing_on_the_first_skip_stops_at_the_inline_filter_maps_next_yield() {
    type Pipeline = PipeHandlers<Product![FilterMap<ReturnInput>, Route<Select>]>;
    let steps = RefCell::default();
    let app = App::new(&steps);
    let last = Cell::new(None);
    let reads = Cell::new(0);
    let (owner, outputs) = Pipeline::start(&app, TAG, skipping_source(&reads, &last));
    last.set(Some(outputs));
    stops_at_next_yield(pin!(owner).as_mut().wait(), &reads);
    assert!(steps.borrow().is_empty());
}

#[test]
fn a_native_filter_needs_a_yield_inside_the_scan_to_stop_before_the_first_match() {
    for cooperative in [false, true] {
        let steps = RefCell::default();
        let app = App::new(&steps);
        let last = Cell::new(None);
        let reads = Cell::new(0);
        let raw = skipping_source(&reads, &last);
        let source = if cooperative {
            stream::CooperativeReads.attach(raw).left_stream()
        } else {
            raw.right_stream()
        };
        let filtered = source.filter_map(|item| core::future::ready(item.map(Ok)));
        let (owner, outputs) = Route::<Select>::start(&app, TAG, filtered);
        last.set(Some(outputs));
        let mut owner = pin!(owner);
        if cooperative {
            stops_at_next_yield(owner.as_mut().wait(), &reads);
            assert!(steps.borrow().is_empty());
        } else {
            // One uninterrupted poll yields an item. The owner must return it.
            assert!(matches!(
                ready(owner.as_mut().wait()),
                Some(RouteOutcome::DestinationClosed {
                    item: Ok(SKIPS),
                    destination: Inbox::Accepted
                })
            ));
            assert_eq!(reads.get(), SKIPS + 1);
            assert_eq!(*steps.borrow(), ["select"]);
        }
    }
}
