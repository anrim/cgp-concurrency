extern crate cgp_core as cgp;

use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::pin;

use cgp::field::types::Field;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_dispatch::MatchWithFieldHandlersRef;
use cgp_handler::{Computer, ComputerComponent, ComputerRef, PromoteRef};
use cgp_handler_extra::borrowed::{Promote, PromoteAsync};
use futures_lite::future::zip;
use futures_util::StreamExt;

struct Release;

struct Revision(String);

#[derive(CgpData)]
enum Event {
    Build(Revision),
    Test(Revision),
    Publish(Revision),
}

#[derive(Debug, PartialEq, HasFields, FromVariant)]
enum Destination {
    Builders,
    Testers,
    Registry,
}

#[derive(HasField)]
struct App {
    route_capacity: NonZeroUsize,
    decisions: Cell<usize>,
}

impl App {
    fn select(&self, destination: Destination) -> Destination {
        self.decisions.set(self.decisions.get() + 1);
        destination
    }
}

impl HasErrorType for App {
    type Error = ();
}

// The code tag stays Release. Each variant gives its borrowed payload a distinct type.
type Build<'a> = Field<Symbol!("Build"), &'a Revision>;
type Test<'a> = Field<Symbol!("Test"), &'a Revision>;
type Publish<'a> = Field<Symbol!("Publish"), &'a Revision>;

#[cgp_impl(new Pick)]
impl<'a> Computer<Release, Build<'a>> for App {
    type Output = Destination;

    fn compute(&self, _: PhantomData<Release>, _: Build<'a>) -> Destination {
        self.select(Destination::Builders)
    }
}

#[cgp_impl(Pick)]
impl<'a> Computer<Release, Test<'a>> for App {
    type Output = Destination;

    fn compute(&self, _: PhantomData<Release>, _: Test<'a>) -> Destination {
        self.select(Destination::Testers)
    }
}

#[cgp_impl(Pick)]
impl<'a> Computer<Release, Publish<'a>> for App {
    type Output = Destination;

    fn compute(&self, _: PhantomData<Release>, _: Publish<'a>) -> Destination {
        self.select(Destination::Registry)
    }
}

type BorrowedVariant<C> = PromoteRef<MatchWithFieldHandlersRef<C>>;
type Events = Route<PromoteAsync<Promote<BorrowedVariant<Pick>>>>;

pub async fn route_events(id: String) -> String {
    let app = App {
        route_capacity: NonZeroUsize::MIN,
        decisions: Cell::new(0),
    };
    let tag = PhantomData::<Release>;
    let (feed, events) = async_channel::bounded(1);
    let (owner, mut outputs) = Events::start(&app, tag, events);
    let mut owner = pin!(owner);
    let mut builders = pin!(outputs.take(Destination::Builders).unwrap());
    let mut testers = pin!(outputs.take(Destination::Testers).unwrap());
    let mut registry = pin!(outputs.take(Destination::Registry).unwrap());

    // Each step passes the revision it received on to the next step.
    let (outcome, published) = zip(owner.as_mut().wait(), async {
        let mut revision = Revision(id);
        for make_event in [Event::Build, Event::Test, Event::Publish] {
            let event = make_event(revision);
            let (expected, mut reader) = match &event {
                Event::Build(_) => (Destination::Builders, builders.as_mut()),
                Event::Test(_) => (Destination::Testers, testers.as_mut()),
                Event::Publish(_) => (Destination::Registry, registry.as_mut()),
            };
            assert_eq!(
                BorrowedVariant::<Pick>::compute_ref(&app, tag, &event),
                expected
            );
            assert_eq!(app.decisions.replace(0), 1);

            feed.send(event).await.unwrap();
            revision = match (expected, reader.next().await) {
                (Destination::Builders, Some(Event::Build(rev)))
                | (Destination::Testers, Some(Event::Test(rev)))
                | (Destination::Registry, Some(Event::Publish(rev))) => rev,
                _ => panic!("expected the original event at its named receiver"),
            };
            assert_eq!(app.decisions.replace(0), 1);
            // This stage is finished. The other readers can still receive their events.
            reader.close();
        }
        revision.0
    })
    .await;
    // The last close wakes the owner without another event or input EOF.
    assert!(matches!(outcome, Some(RouteOutcome::OutputsClosed)));
    assert!(owner.as_mut().wait().await.is_none());
    for mut reader in [builders, testers, registry] {
        assert!(reader.next().await.is_none());
    }
    published
}

#[cfg(not(test))]
fn main() {
    let published = futures_lite::future::block_on(route_events("abc".into()));
    assert_eq!(published, "abc");
}
