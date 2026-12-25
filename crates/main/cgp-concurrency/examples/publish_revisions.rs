extern crate cgp_core as cgp;

use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::pin;

use async_channel::Sender;
use cgp::field::traits::FromVariant;
use cgp::field::types::Nil;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::{HandlerRef, HandlerRefComponent};
use cgp_handler_extra::{Case, MatchHandlers, Wildcard};
use futures_lite::future::zip;
use futures_util::{Stream, StreamExt};

struct Submit;
const TAG: PhantomData<Submit> = PhantomData;

#[derive(Debug)]
pub struct Revision {
    id: u8,
    article: &'static str,
    approved: bool,
}

impl AsRef<[u8]> for Revision {
    fn as_ref(&self) -> &[u8] {
        self.article.as_bytes()
    }
}

#[derive(Debug, PartialEq, HasFields, FromVariant)]
enum Desk {
    Review,
    Publish,
}

#[derive(HasField)]
struct App {
    route_capacity: NonZeroUsize,
    layout: stream::Layout,
}

impl HasErrorType for App {
    type Error = ();
}

#[cgp_impl(new Approved)]
impl HandlerRef<Submit, Revision> for App {
    type Output = bool;

    async fn handle_ref(&self, _: PhantomData<Submit>, revision: &Revision) -> Result<bool, ()> {
        Ok(revision.approved)
    }
}

#[cgp_impl(new SendTo<Name>)]
impl<Name> HandlerRef<Submit, Revision> for App
where
    Desk: FromVariant<Name, Value = Nil>,
{
    type Output = Desk;

    async fn handle_ref(&self, _: PhantomData<Submit>, _: &Revision) -> Result<Desk, ()> {
        Ok(Desk::from_variant(PhantomData::<Name>, Nil))
    }
}

type Policy = MatchHandlers<
    Product![
        Case<Approved, SendTo<Symbol!("Publish")>>,
        Wildcard<SendTo<Symbol!("Review")>>,
    ],
>;

struct Articles;
type Editions = Partition<Articles, ByKey<ReturnInput, StableHash>>;

pub async fn publish_revisions(feed: Sender<Revision>, input: impl Stream<Item = Revision>) {
    let app = App {
        route_capacity: NonZeroUsize::MIN,
        layout: stream::Layout {
            count: NonZeroUsize::new(2).unwrap(),
            seed: 11,
        },
    };
    let (route, mut desks) = Route::<Policy>::start(&app, TAG, input);
    let mut drafts = pin!(desks.take(Desk::Review).unwrap());
    let mut approved = pin!(desks.take(Desk::Publish).unwrap());

    // Lend the publishing desk to a second owner. Each owner needs its own driver.
    let intake = Cell::new(0);
    let revisions = approved.as_mut().inspect(|_| intake.set(intake.get() + 1));
    let (editions, mut partitions) = Editions::start(&app, TAG, revisions);
    let mut ids = partitions.ids();
    let mut shared = pin!(partitions.take(ids.next().unwrap()).unwrap());
    let mut other = pin!(partitions.take(ids.next().unwrap()).unwrap());

    let produce_and_read = async {
        for (id, article, approved) in [
            (0, "alpha", false),
            (1, "gamma", true),
            (2, "alpha", true),
            (3, "beta", true),
            (4, "gamma", true),
            (5, "beta", false),
        ] {
            let revision = Revision {
                id,
                article,
                approved,
            };
            let desk = Policy::handle_ref(&app, TAG, &revision).await.unwrap();
            assert_eq!(
                desk,
                if approved {
                    Desk::Publish
                } else {
                    Desk::Review
                }
            );
            feed.send(revision).await.unwrap();
            if id == 0 {
                assert_eq!(drafts.next().await.unwrap().id, 0);
            }
        }
        // Seeing the second draft means gamma 4 reached the one-slot desk.
        // Beta 3 is waiting behind alpha 2 while the other partition can drain.
        assert_eq!(drafts.next().await.unwrap().id, 5);
        assert_eq!(
            intake.get(),
            3,
            "gamma 4 must still be at the publishing desk"
        );
        assert_eq!(other.next().await.unwrap().id, 1);
        drop(feed);
        assert_eq!(shared.next().await.unwrap().id, 2);
        assert_eq!(shared.next().await.unwrap().id, 3);
        assert_eq!(other.next().await.unwrap().id, 4);
        assert_eq!(intake.get(), 4);
        assert!(drafts.next().await.is_none());
        assert!(shared.next().await.is_none());
        assert!(other.next().await.is_none());
    };
    let mut route = pin!(route);
    let mut editions = pin!(editions);
    let drivers = zip(route.as_mut().wait(), editions.as_mut().wait());
    let ((routed, partitioned), ()) = zip(drivers, produce_and_read).await;
    assert!(matches!(routed, Some(RouteOutcome::Exhausted)));
    assert!(matches!(partitioned, Some(RouteOutcome::Exhausted)));
}

#[cfg(not(test))]
fn main() {
    let (feed, input) = async_channel::bounded(1);
    futures_lite::future::block_on(publish_revisions(feed, input));
}
