//! A full destination pauses intake while other readers can still drain.
use core::cell::{Cell, RefCell};
use core::num::NonZeroUsize;
use core::pin::{Pin, pin};
use std::rc::Rc;

use cgp::core::field::traits::FromVariant;
use cgp::core::field::types::{Field, Nil};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency_tests::try_finish;
use cgp_dispatch::MatchWithFieldHandlersRef;
use cgp_handler::{
    Handler, HandlerComponent, HandlerRef, HandlerRefComponent, PromoteRef, TryPromote,
};
use cgp_handler_extra::{Case, MatchHandlers, Wildcard};
use futures_util::{FutureExt, Stream, StreamExt};

use super::{Stop, ready};

struct Submit;
const TAG: PhantomData<Submit> = PhantomData;

#[derive(Debug)]
struct Record {
    id: char,
    released: Rc<RefCell<String>>,
}

impl Drop for Record {
    fn drop(&mut self) {
        self.released.borrow_mut().push(self.id);
    }
}

#[derive(Debug, CgpData)]
enum Event {
    Work(Record),
    Notice(Record),
}

impl Event {
    fn id(&self) -> char {
        match self {
            Self::Work(record) | Self::Notice(record) => record.id,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, HasFields, FromVariant)]
pub enum Lane {
    Work,
    Notice,
}

impl Lane {
    fn peer(self) -> Self {
        match self {
            Self::Work => Self::Notice,
            Self::Notice => Self::Work,
        }
    }
}

#[derive(HasField)]
struct App {
    route_capacity: NonZeroUsize,
    work_lane: Cell<Lane>,
    reads: RefCell<String>,
    calls: RefCell<String>,
    released: Rc<RefCell<String>>,
}

impl App {
    fn new(capacity: usize) -> Self {
        Self {
            route_capacity: NonZeroUsize::new(capacity).unwrap(),
            work_lane: Cell::new(Lane::Work),
            reads: RefCell::default(),
            calls: RefCell::default(),
            released: Rc::default(),
        }
    }

    fn event(&self, id: char) -> Event {
        // P and Q are notices. Every other ID represents work.
        let record = Record {
            id,
            released: self.released.clone(),
        };
        match id {
            'P' | 'Q' => Event::Notice(record),
            _ => Event::Work(record),
        }
    }

    fn feed(&self, ids: &str) -> (async_channel::Sender<Event>, impl Stream<Item = Event> + '_) {
        let (sender, source) = async_channel::bounded(ids.len());
        for id in ids.chars() {
            sender.try_send(self.event(id)).unwrap();
        }
        (
            sender,
            source.inspect(|item| self.reads.borrow_mut().push(item.id())),
        )
    }

    fn destination(&self, is_work: bool) -> Lane {
        let work = self.work_lane.get();
        if is_work { work } else { work.peer() }
    }

    #[track_caller]
    fn progress(&self, selected: &str, released: &str) {
        assert_eq!(*self.reads.borrow(), selected, "input reads");
        assert_eq!(*self.calls.borrow(), selected, "policy calls");
        assert_eq!(*self.released.borrow(), released, "item releases");
    }
}

impl HasErrorType for App {
    type Error = ();
}

#[cgp_impl(new CountCalls<P>)]
impl<P> HandlerRef<Submit, Event> for App
where
    P: HandlerRef<App, Submit, Event, Output = Lane>,
{
    type Output = Lane;

    fn handle_ref(
        &self,
        tag: PhantomData<Submit>,
        item: &Event,
    ) -> impl Future<Output = Result<Lane, ()>> {
        // Count calls even when the returned future is dropped before its first poll.
        self.calls.borrow_mut().push(item.id());
        P::handle_ref(self, tag, item)
    }
}

type TracedRoute<P> = Route<CountCalls<P>>;

#[cgp_impl(new IsWork)]
impl HandlerRef<Submit, Event> for App {
    type Output = bool;

    async fn handle_ref(&self, _: PhantomData<Submit>, item: &Event) -> Result<bool, ()> {
        Ok(self.destination(matches!(item, Event::Work(_))) == Lane::Work)
    }
}

#[cgp_producer]
fn work() -> Lane {
    Lane::Work
}

#[cgp_producer]
fn notice() -> Lane {
    Lane::Notice
}

type ByPredicate = MatchHandlers<Product![Case<IsWork, Work>, Wildcard<Notice>]>;

#[cgp_impl(new ByName)]
impl<Name> Handler<Submit, Field<Name, &Record>> for App
where
    Lane: FromVariant<Name, Value = Nil>,
{
    type Output = Lane;

    async fn handle(&self, _: PhantomData<Submit>, _: Field<Name, &Record>) -> Result<Lane, ()> {
        let lane = Lane::from_variant(PhantomData::<Name>, Nil);
        Ok(self.destination(lane == Lane::Work))
    }
}

type ByVariant = PromoteRef<TryPromote<MatchWithFieldHandlersRef<TryPromote<ByName>>>>;
type Outcome = RouteOutcome<Event, Lane, ()>;

#[track_caller]
fn read(reader: &mut (impl Stream<Item = Event> + Unpin), id: char) {
    assert_eq!(ready(reader.next()).unwrap().id(), id);
}

#[track_caller]
fn assert_exhausted(wait: Pin<&mut impl Future<Output = Option<Outcome>>>) {
    let Ok(outcome) = try_finish(wait) else {
        panic!("route stalled after the last send");
    };
    assert!(
        matches!(outcome, Some(RouteOutcome::Exhausted)),
        "got {outcome:?}"
    );
}

fn resume<P: HandlerRef<App, Submit, Event, Output = Lane>>(
    app: &App,
    feed: async_channel::Sender<Event>,
    input: impl Stream<Item = Event>,
) {
    let (owner, mut outputs) = TracedRoute::<P>::start(app, TAG, input);
    let lane = app.work_lane.get();
    let mut selected = pin!(outputs.take(lane).unwrap());
    let mut peer = pin!(outputs.take(lane.peer()).unwrap());
    let mut owner = pin!(owner);
    let mut wait = pin!(owner.as_mut().wait());
    let idle = try_finish(wait.as_mut()).expect_err("the feed is still open");
    read(&mut selected, 'C');
    idle.assert_triggered_by(|| drop(feed));
    assert_exhausted(wait);
    assert!(ready(selected.next()).is_none());
    assert!(ready(peer.next()).is_none());
}

#[test]
fn taking_a_full_lane_resumes_the_original_send_after_a_policy_change() {
    fn check<P: HandlerRef<App, Submit, Event, Output = Lane>>() {
        let app = App::new(1);
        let (feed, input) = app.feed("PABC");
        // At the instant the source yields C, B must already be readable.
        let selected = RefCell::new(None);
        let input = pin!(input.inspect(|event| {
            if event.id() == 'C' {
                let mut reader = selected.borrow_mut();
                read(reader.as_mut().expect("C read before A freed a slot"), 'B');
            }
        }));
        let (owner, mut outputs) = TracedRoute::<P>::start(&app, TAG, input);
        let mut peer = pin!(outputs.take(Lane::Notice).unwrap());
        let mut owner = pin!(owner);
        let mut wait = pin!(owner.as_mut().wait());
        let blocked = try_finish(wait.as_mut()).expect_err("B is waiting behind A");
        app.progress("PAB", "");
        read(&mut peer, 'P');
        assert!(peer.next().now_or_never().is_none());

        app.work_lane.set(Lane::Notice);
        let mut work = Box::pin(outputs.take(Lane::Work).unwrap());
        app.progress("PAB", "P");
        blocked.assert_triggered_by(|| read(&mut work, 'A'));
        selected.replace(Some(work));
        let idle = try_finish(wait.as_mut()).expect_err("feed is still open");
        app.progress("PABC", "PAB");
        idle.assert_triggered_by(|| drop(feed));
        assert_exhausted(wait);
        let mut work = selected.borrow_mut().take().unwrap();
        read(&mut peer, 'C');
        assert!(ready(work.next()).is_none());
        assert!(ready(peer.next()).is_none());
        app.progress("PABC", "PABC");
    }
    check::<ByPredicate>();
    check::<ByVariant>();
}

#[test]
fn closing_the_feed_drains_the_blocked_send_then_buffered_input_in_order() {
    fn check<P: HandlerRef<App, Submit, Event, Output = Lane>>() {
        let app = App::new(1);
        let (feed, input) = app.feed("PABCQ");
        let input = pin!(input);
        let (owner, mut outputs) = TracedRoute::<P>::start(&app, TAG, input);
        let mut work = pin!(outputs.take(Lane::Work).unwrap());
        let mut peer = pin!(outputs.take(Lane::Notice).unwrap());
        let mut owner = pin!(owner);
        {
            let mut wait = pin!(owner.as_mut().wait());
            assert!(try_finish(wait.as_mut()).is_err());
            app.progress("PAB", "");
            drop(feed);
            read(&mut peer, 'P');
            let blocked = try_finish(wait.as_mut()).expect_err("EOF cannot free space for B");
            app.progress("PAB", "P");
            blocked.assert_triggered_by(|| read(&mut work, 'A'));
            let blocked = try_finish(wait.as_mut()).expect_err("C now waits behind B");
            app.progress("PABC", "PA");
            blocked.assert_triggered_by(|| read(&mut work, 'B'));
            assert_exhausted(wait);
        }
        assert!(ready(owner.as_mut().wait()).is_none());
        app.progress("PABCQ", "PAB");
        read(&mut peer, 'Q');
        read(&mut work, 'C');
        assert!(ready(work.next()).is_none());
        assert!(ready(peer.next()).is_none());
        app.progress("PABCQ", "PABQC");
    }
    check::<ByPredicate>();
    check::<ByVariant>();
}

#[test]
fn closing_the_selected_lane_returns_b_once_and_leaves_c_unread() {
    fn check<P: HandlerRef<App, Submit, Event, Output = Lane>>(initial: Lane) {
        let app = App::new(1);
        app.work_lane.set(initial);
        let (feed, input) = app.feed("PABC");
        let mut input = pin!(input);
        {
            let (owner, mut outputs) = TracedRoute::<P>::start(&app, TAG, input.as_mut());
            let mut selected = pin!(outputs.take(initial).unwrap());
            let mut peer = pin!(outputs.take(initial.peer()).unwrap());
            let mut owner = pin!(owner);
            {
                let mut wait = pin!(owner.as_mut().wait());
                let blocked = try_finish(wait.as_mut()).expect_err("B is waiting behind A");
                app.progress("PAB", "");
                app.work_lane.set(initial.peer());
                blocked.assert_triggered_by(|| selected.close());
            }
            // Interrupt after the wake. A new wait must finish the original send.
            let Ok(Some(RouteOutcome::DestinationClosed {
                item: refused,
                destination,
            })) = try_finish(pin!(owner.as_mut().wait()))
            else {
                panic!("expected the original destination")
            };
            assert_eq!(destination, initial);
            owner.as_mut().request_cancel();
            assert!(ready(owner.as_mut().wait()).is_none());
            assert_eq!(refused.id(), 'B');
            read(&mut selected, 'A');
            read(&mut peer, 'P');
            assert!(ready(selected.next()).is_none());
            assert!(ready(peer.next()).is_none());
            app.progress("PAB", "AP");
            drop(refused);
            app.progress("PAB", "APB");
        }
        resume::<P>(&app, feed, input.as_mut());
        app.progress("PABC", "APBC");
    }
    for lane in [Lane::Work, Lane::Notice] {
        check::<ByPredicate>(lane);
        check::<ByVariant>(lane);
    }
}

#[test]
fn stopping_a_blocked_send_releases_b_even_if_the_receiver_just_closed() {
    #[derive(Clone, Copy)]
    enum Close {
        BeforeStop,
        AfterStop,
        Never,
    }

    fn check<P: HandlerRef<App, Submit, Event, Output = Lane>>(stop: Stop, close: Close) {
        let app = App::new(1);
        let (feed, input) = app.feed("PABC");
        let mut input = pin!(input);
        let (owner, mut outputs) = TracedRoute::<P>::start(&app, TAG, input.as_mut());
        let mut work = pin!(outputs.take(Lane::Work).unwrap());
        let mut peer = pin!(outputs.take(Lane::Notice).unwrap());
        let mut owner = Box::pin(owner);
        assert!(try_finish(pin!(owner.as_mut().wait())).is_err());
        app.progress("PAB", "");
        if matches!(close, Close::BeforeStop) {
            work.close(); // The owner has not observed the refusal yet.
        }
        stop.check(owner, || {
            app.progress("PAB", "B");
            if matches!(close, Close::AfterStop) {
                work.close();
            }
            read(&mut work, 'A');
            read(&mut peer, 'P');
            assert!(ready(work.next()).is_none());
            assert!(ready(peer.next()).is_none());
            app.progress("PAB", "BAP");
        });
        resume::<P>(&app, feed, input.as_mut());
        app.progress("PABC", "BAPC");
    }
    for (stop, close) in [
        (Stop::DropOwner, Close::Never),
        (Stop::Cancel, Close::Never),
        (Stop::Cancel, Close::BeforeStop),
        (Stop::Cancel, Close::AfterStop),
    ] {
        check::<ByPredicate>(stop, close);
        check::<ByVariant>(stop, close);
    }
}

#[test]
fn cancellation_can_be_collected_before_taking_either_full_output() {
    let app = App::new(1);
    let (feed, input) = app.feed("PABC");
    let mut input = pin!(input);
    {
        let (owner, mut outputs) = TracedRoute::<ByPredicate>::start(&app, TAG, input.as_mut());
        let mut owner = pin!(owner);
        assert!(try_finish(pin!(owner.as_mut().wait())).is_err());
        app.progress("PAB", "");
        owner.as_mut().request_cancel();
        app.progress("PAB", "B");
        assert!(matches!(
            ready(owner.as_mut().wait()),
            Some(RouteOutcome::Cancelled)
        ));
        assert!(ready(owner.as_mut().wait()).is_none());
        for (lane, id) in [(Lane::Work, 'A'), (Lane::Notice, 'P')] {
            let mut reader = pin!(outputs.take(lane).unwrap());
            read(&mut reader, id);
            assert!(ready(reader.next()).is_none());
        }
    }
    resume::<ByPredicate>(&app, feed, input.as_mut());
    app.progress("PABC", "BAPC");
}

#[test]
fn freeing_a_slot_only_transfers_b_if_the_sender_runs_again_before_shutdown() {
    fn check(stop: Stop, resume_send: bool) {
        let app = App::new(1);
        let (feed, input) = app.feed("PAB");
        let mut input = pin!(input);
        let (owner, mut outputs) = TracedRoute::<ByVariant>::start(&app, TAG, input.as_mut());
        let mut work = pin!(outputs.take(Lane::Work).unwrap());
        let mut peer = pin!(outputs.take(Lane::Notice).unwrap());
        let mut owner = Box::pin(owner);
        {
            let mut wait = pin!(owner.as_mut().wait());
            let blocked = try_finish(wait.as_mut()).expect_err("B is waiting behind A");
            app.progress("PAB", "");
            blocked.assert_triggered_by(|| read(&mut work, 'A'));
        }
        if resume_send {
            // A fresh wait admits B and stalls on the open feed.
            assert!(try_finish(pin!(owner.as_mut().wait())).is_err());
        }
        app.progress("PAB", "A");
        feed.try_send(app.event('C')).unwrap();
        stop.check(owner, || {
            if resume_send {
                app.progress("PAB", "A");
                read(&mut work, 'B');
            }
            app.progress("PAB", "AB");
            read(&mut peer, 'P');
            assert!(ready(work.next()).is_none());
            assert!(ready(peer.next()).is_none());
        });
        resume::<ByVariant>(&app, feed, input.as_mut());
        app.progress("PABC", "ABPC");
    }
    for stop in [Stop::Cancel, Stop::DropOwner] {
        check(stop, false);
        check(stop, true);
    }
}

#[test]
fn simultaneous_runs_keep_their_own_policies_capacity_and_wakers() {
    fn check<P: HandlerRef<App, Submit, Event, Output = Lane>>(cancel: bool) {
        let one = App::new(1);
        let two = App::new(2);
        two.work_lane.set(Lane::Notice);
        let (first, input) = one.feed("ABC");
        let (second, other) = two.feed("PXYZ");
        let input = pin!(input);
        let other = pin!(other);
        let (left, mut left_outputs) = TracedRoute::<P>::start(&one, TAG, input);
        let (right, mut right_outputs) = TracedRoute::<P>::start(&two, TAG, other);
        drop((first, second));

        let mut work = pin!(left_outputs.take(Lane::Work).unwrap());
        let mut other_work = pin!(right_outputs.take(Lane::Work).unwrap());
        let mut left = pin!(left);
        let mut right = pin!(right);
        let mut right_wait = pin!(right.as_mut().wait());
        let b = try_finish(pin!(left.as_mut().wait())).expect_err("B is waiting behind A");
        let z = try_finish(right_wait.as_mut()).expect_err("Z is waiting behind X and Y");
        one.progress("AB", "");
        two.progress("PXYZ", "");

        // P and A occupy identically named queues in different runs.
        read(&mut other_work, 'P');
        b.assert_triggered_by(|| read(&mut work, 'A'));
        let c = try_finish(pin!(left.as_mut().wait())).expect_err("C is waiting behind B");
        if cancel {
            left.as_mut().request_cancel();
            one.progress("ABC", "AC");
        }
        let mut notices = pin!(right_outputs.take(Lane::Notice).unwrap());
        z.assert_triggered_by(|| read(&mut notices, 'X'));
        assert_exhausted(right_wait);
        two.progress("PXYZ", "PX");

        if cancel {
            assert!(matches!(
                ready(left.as_mut().wait()),
                Some(RouteOutcome::Cancelled)
            ));
            read(&mut work, 'B');
            one.progress("ABC", "ACB");
        } else {
            // Ending the second run must neither wake nor close the first.
            one.progress("ABC", "A");
            c.assert_triggered_by(|| read(&mut work, 'B'));
            assert_exhausted(pin!(left.as_mut().wait()));
            read(&mut work, 'C');
            one.progress("ABC", "ABC");
        }
        read(&mut notices, 'Y');
        read(&mut notices, 'Z');
        assert!(ready(work.next()).is_none());
        assert!(ready(other_work.next()).is_none());
        assert!(ready(notices.next()).is_none());
        two.progress("PXYZ", "PXYZ");
    }
    for cancel in [false, true] {
        check::<ByPredicate>(cancel);
        check::<ByVariant>(cancel);
    }
}

#[test]
fn retiring_one_lane_before_intake_keeps_the_taken_peer_live_until_refusal() {
    for abandon in [false, true] {
        let app = App::new(1);
        let (feed, input) = app.feed("PBC");
        let mut input = pin!(input);
        {
            let (owner, mut outputs) = TracedRoute::<ByPredicate>::start(&app, TAG, input.as_mut());
            let mut peer = pin!(outputs.take(Lane::Notice).unwrap());
            // Closing a retained reader and abandoning its slot both refuse future sends.
            let closed = if abandon {
                drop(outputs);
                None
            } else {
                let reader = outputs.take(Lane::Work).unwrap();
                reader.close();
                Some(reader)
            };
            let mut owner = pin!(owner);
            let Some(RouteOutcome::DestinationClosed {
                item,
                destination: Lane::Work,
            }) = ready(owner.as_mut().wait())
            else {
                panic!("expected B to be refused")
            };
            assert_eq!(item.id(), 'B');
            app.progress("PB", "");
            read(&mut peer, 'P');
            assert!(ready(peer.next()).is_none());
            if let Some(reader) = closed {
                assert!(ready(pin!(reader).next()).is_none());
            }
            assert!(ready(owner.as_mut().wait()).is_none());
            drop(item);
            app.progress("PB", "PB");
        }
        resume::<ByPredicate>(&app, feed, input.as_mut());
        app.progress("PBC", "PBC");
    }
}

#[test]
fn dropping_the_last_full_lane_releases_a_before_repoll_and_returns_b_once() {
    for take in [false, true] {
        let app = App::new(1);
        let (feed, input) = app.feed("PABC");
        let (retry, rejected) = async_channel::bounded(1);
        let mut input = pin!(input);
        {
            let (owner, mut outputs) = TracedRoute::<ByVariant>::start(&app, TAG, input.as_mut());
            let mut peer = pin!(outputs.take(Lane::Notice).unwrap());
            let selected = take.then(|| outputs.take(Lane::Work).unwrap());
            let mut owner = pin!(owner);
            let item = {
                let mut wait = pin!(owner.as_mut().wait());
                assert!(try_finish(wait.as_mut()).is_err());
                app.progress("PAB", "");
                peer.close();
                let blocked = try_finish(wait.as_mut()).expect_err("B is still waiting for A");
                blocked.assert_triggered_by(|| drop((selected, outputs)));
                app.progress("PAB", "A");
                let Ok(Some(RouteOutcome::DestinationClosed {
                    item,
                    destination: Lane::Work,
                })) = try_finish(wait)
                else {
                    panic!("B must survive final output closure")
                };
                item
            };
            assert_eq!(item.id(), 'B');
            read(&mut peer, 'P');
            assert!(ready(peer.next()).is_none());
            assert!(ready(owner.as_mut().wait()).is_none());
            app.progress("PAB", "AP");
            retry.try_send(item).unwrap();
        }
        // The independent retry queue outlives the stopped route.
        read(&mut pin!(rejected), 'B');
        app.progress("PAB", "APB");
        resume::<ByVariant>(&app, feed, input.as_mut());
        app.progress("PABC", "APBC");
    }
}

#[test]
fn final_close_preserves_accepted_items_and_wins_over_newly_ready_input() {
    let app = App::new(1);
    let (feed, input) = app.feed("PA");
    let mut input = pin!(input);
    {
        let (owner, mut outputs) = TracedRoute::<ByPredicate>::start(&app, TAG, input.as_mut());
        let mut work = pin!(outputs.take(Lane::Work).unwrap());
        let mut peer = pin!(outputs.take(Lane::Notice).unwrap());
        let mut owner = pin!(owner);
        {
            let mut wait = pin!(owner.as_mut().wait());
            let idle = try_finish(wait.as_mut()).expect_err("waiting for input");
            app.progress("PA", "");
            idle.assert_triggered_by(|| {
                peer.close();
                work.close();
            });
            feed.try_send(app.event('C')).unwrap();
            assert!(matches!(ready(wait), Some(RouteOutcome::OutputsClosed)));
        }
        app.progress("PA", "");
        read(&mut work, 'A');
        read(&mut peer, 'P');
        assert!(ready(work.next()).is_none());
        assert!(ready(peer.next()).is_none());
        assert!(ready(owner.as_mut().wait()).is_none());
    }
    app.progress("PA", "AP");
    resume::<ByPredicate>(&app, feed, input.as_mut());
    app.progress("PAC", "APC");
}
