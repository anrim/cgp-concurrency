//! Fallible dispatch borrows the payload until the selected arm completes.
use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::pin;

use cgp::core::field::traits::FromVariant;
use cgp::core::field::types::{Field, Nil};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency_tests::try_finish;
use cgp_dispatch::MatchWithFieldHandlersRef;
use cgp_handler::{Handler, HandlerComponent, PromoteRef, TryPromote};
use futures_util::{FutureExt, Stream, StreamExt};

use super::ready;

struct Release;

#[derive(Debug)]
struct Revision(String);

#[derive(Debug, CgpData)]
enum Event {
    Build(Revision),
    Test(Revision),
    Publish(Revision),
}

// Match by name even when the output declaration order differs from the input.
#[derive(Clone, Copy, Debug, PartialEq, HasFields, FromVariant)]
enum Lane {
    Publish,
    Build,
    Test,
}

// Use a native match as the oracle. Moving the event keeps its string buffer.
fn identity(event: &Event) -> (Lane, *const u8) {
    let (lane, revision) = match event {
        Event::Build(rev) => (Lane::Build, rev),
        Event::Test(rev) => (Lane::Test, rev),
        Event::Publish(rev) => (Lane::Publish, rev),
    };
    assert_eq!(revision.0, "abc");
    (lane, revision.0.as_ptr())
}

#[derive(HasField)]
struct App {
    route_capacity: NonZeroUsize,
    selected: Cell<Option<Lane>>,
    approval: async_channel::Receiver<Result<(), &'static str>>,
}

impl App {
    fn gated() -> (Self, async_channel::Sender<Result<(), &'static str>>) {
        let (release, approval) = async_channel::bounded(1);
        let app = Self {
            route_capacity: NonZeroUsize::MIN,
            selected: Cell::new(None),
            approval,
        };
        (app, release)
    }
}

impl HasErrorType for App {
    type Error = &'static str;
}

#[cgp_impl(new Authorize)]
impl<Name> Handler<Release, Field<Name, &Revision>> for App
where
    Lane: FromVariant<Name, Value = Nil>,
{
    type Output = Lane;

    fn handle(
        &self,
        _: PhantomData<Release>,
        input: Field<Name, &Revision>,
    ) -> impl Future<Output = Result<Lane, &'static str>> {
        let lane = Lane::from_variant(PhantomData::<Name>, Nil);
        assert_eq!(self.selected.replace(Some(lane)), None, "second arm call");
        async move {
            let result = self.approval.recv().await.unwrap();
            assert_eq!(input.value.0, "abc");
            result.map(|()| lane)
        }
    }
}

type CheckedVariant<H> = PromoteRef<TryPromote<MatchWithFieldHandlersRef<TryPromote<H>>>>;

type Outcome = RouteOutcome<Event, Lane, &'static str>;

fn dispatch(
    input: &mut (impl Stream<Item = Event> + Unpin),
    expected: Lane,
    decision: Result<(), &'static str>,
) -> (Outcome, Vec<(Lane, Event)>) {
    let (app, release) = App::gated();
    let (owner, mut outputs) =
        Route::<CheckedVariant<Authorize>>::start(&app, PhantomData::<Release>, input);
    let mut readers = [Lane::Build, Lane::Test, Lane::Publish]
        .map(|lane| (lane, Box::pin(outputs.take(lane).unwrap())));
    let mut owner = pin!(owner);
    let mut wait = pin!(owner.as_mut().wait());
    let wake = try_finish(wait.as_mut()).expect_err("approval is gated");
    assert_eq!(app.selected.get(), Some(expected));
    for (_, reader) in &mut readers {
        assert!(reader.next().now_or_never().is_none());
    }
    wake.assert_triggered_by(|| release.try_send(decision).unwrap());
    let Ok(Some(outcome)) = try_finish(wait) else {
        panic!("expected the route to settle after approval");
    };

    let mut delivered = Vec::new();
    for (lane, mut reader) in readers {
        while let Some(event) = ready(reader.next()) {
            delivered.push((lane, event));
        }
    }
    (outcome, delivered)
}

#[track_caller]
fn assert_delivery(input: &mut (impl Stream<Item = Event> + Unpin), expected: (Lane, *const u8)) {
    let (outcome, delivered) = dispatch(input, expected.0, Ok(()));
    assert!(matches!(outcome, RouteOutcome::Exhausted));
    let [(lane, item)] = delivered.as_slice() else {
        panic!("expected exactly one delivery, got {delivered:?}");
    };
    assert_eq!(*lane, expected.0);
    assert_eq!(identity(item), expected);
}

#[test]
fn suspended_arm_delivers_only_to_its_named_lane() {
    for make in [Event::Build, Event::Test, Event::Publish] {
        let event = make(Revision("abc".into()));
        let expected = identity(&event);
        assert_delivery(&mut stream::iter([event]), expected);
    }
}

#[test]
fn rejected_arm_returns_the_event_and_leaves_the_next_unread() {
    for make in [Event::Build, Event::Test, Event::Publish] {
        let event = make(Revision("abc".into()));
        let (expected, buffer) = identity(&event);
        let next = Event::Build(Revision("abc".into()));
        let next_id = identity(&next);
        let mut input = stream::iter([event, next]);
        let (outcome, delivered) = dispatch(&mut input, expected, Err("denied"));
        let RouteOutcome::SelectionFailed { item, error } = outcome else {
            panic!("expected the arm's rejection, got {outcome:?}");
        };
        assert_eq!(error, "denied");
        assert_eq!(identity(&item), (expected, buffer));
        assert!(delivered.is_empty());
        assert_delivery(&mut input, next_id);
    }
}

#[test]
fn closing_all_outputs_during_approval_preserves_the_arm_result_and_unread_tail() {
    for decision in [Ok(()), Err("denied")] {
        let (app, release) = App::gated();
        let event = Event::Test(Revision("abc".into()));
        let original = identity(&event);
        let next = Event::Build(Revision("abc".into()));
        let next_id = identity(&next);
        let mut input = stream::iter([event, next]);
        {
            let (owner, outputs) =
                Route::<CheckedVariant<Authorize>>::start(&app, PhantomData::<Release>, &mut input);
            let mut owner = pin!(owner);
            assert!(owner.as_mut().wait().now_or_never().is_none());
            assert_eq!(app.selected.get(), Some(Lane::Test));
            drop(outputs);
            let result = {
                let mut wait = pin!(owner.as_mut().wait());
                let gated = try_finish(wait.as_mut()).expect_err("approval still owns the event");
                gated.assert_triggered_by(|| release.try_send(decision).unwrap());
                ready(wait)
            };
            let item = match (decision, result) {
                (
                    Ok(()),
                    Some(RouteOutcome::DestinationClosed {
                        item,
                        destination: Lane::Test,
                    }),
                ) => item,
                (
                    Err("denied"),
                    Some(RouteOutcome::SelectionFailed {
                        item,
                        error: "denied",
                    }),
                ) => item,
                other => panic!("unexpected approval result: {other:?}"),
            };
            assert_eq!(identity(&item), original);
            assert!(ready(owner.as_mut().wait()).is_none());
        }
        assert_delivery(&mut input, next_id);
    }
}
