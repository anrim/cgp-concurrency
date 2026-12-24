#![expect(
    clippy::needless_lifetimes,
    reason = "the CGP marker omits the output borrowing the revision"
)]

extern crate cgp_core as cgp;

use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::pin;

use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::{Computer, ComputerComponent, Promote, PromoteAsync};
use futures_lite::future::poll_once;
use futures_util::StreamExt;

struct Articles;
struct Publish;

#[derive(Debug)]
struct Revision {
    article: String,
    number: usize,
}

#[derive(HasField)]
struct App {
    layouts: [stream::Layout; 2],
    current: Cell<usize>,
    route_capacity: NonZeroUsize,
    decisions: Cell<usize>,
}

// Choose the layout at setup. An active run keeps its own copy.
impl HasField<Symbol!("layout")> for App {
    type Value = stream::Layout;

    fn get_field(&self, _: PhantomData<Symbol!("layout")>) -> &stream::Layout {
        &self.layouts[self.current.get()]
    }
}

impl HasErrorType for App {
    type Error = ();
}

#[cgp_impl(new ReadArticle)]
impl<'a> Computer<Publish, &'a Revision> for App {
    type Output = &'a str;

    fn compute(&self, _: PhantomData<Publish>, revision: &'a Revision) -> &'a str {
        self.decisions.set(self.decisions.get() + 1);
        &revision.article
    }
}

type ArticleId = PromoteAsync<Promote<ReadArticle>>;
type Revisions = Partition<Articles, ByKey<ArticleId, StableHash>>;

pub async fn partition_articles() {
    let app = App {
        layouts: [
            stream::Layout {
                count: NonZeroUsize::new(2).unwrap(),
                seed: 11,
            },
            stream::Layout {
                count: NonZeroUsize::MIN,
                seed: 22,
            },
        ],
        current: Cell::new(0),
        route_capacity: NonZeroUsize::MIN,
        decisions: Cell::new(0),
    };
    let (feed, input) = async_channel::bounded(5);
    for (article, number) in [
        ("gamma", 1),
        ("alpha", 1),
        ("beta", 1),
        ("gamma", 2),
        ("alpha", 2),
    ] {
        feed.try_send(Revision {
            article: article.into(),
            number,
        })
        .unwrap();
    }
    let (owner, mut partitions) = Revisions::start(&app, PhantomData::<Publish>, input);
    let mut owner = pin!(owner);
    let mut ids = partitions.ids();
    let mut edits = pin!(partitions.take(ids.next().unwrap()).unwrap());
    let other_id = ids.next().unwrap();
    let mut other = pin!(partitions.take(other_id).unwrap());

    // At seed 11, alpha and beta share index 0. Gamma goes to index 1.
    assert!(poll_once(owner.as_mut().wait()).await.is_none());
    let first = other.next().await.unwrap();
    assert_eq!((first.article.as_str(), first.number), ("gamma", 1));
    app.current.set(1);
    // Space on index 1 cannot admit beta or let the next gamma bypass it.
    assert!(poll_once(owner.as_mut().wait()).await.is_none());
    assert_eq!(app.decisions.get(), 3);
    drop(feed);

    let first = edits.next().await.unwrap();
    assert_eq!((first.article.as_str(), first.number), ("alpha", 1));
    assert!(poll_once(owner.as_mut().wait()).await.is_none());
    let second = edits.next().await.unwrap();
    assert_eq!((second.article.as_str(), second.number), ("beta", 1));
    assert!(matches!(
        owner.as_mut().wait().await,
        Some(RouteOutcome::Exhausted)
    ));
    assert_eq!(app.decisions.get(), 5);
    for (mut reader, article) in [(edits, "alpha"), (other, "gamma")] {
        let last = reader.next().await.unwrap();
        assert_eq!((last.article.as_str(), last.number), (article, 2));
        assert!(reader.next().await.is_none());
    }

    // Only the next run sees the smaller layout. Index 1 is now out of range.
    let input = stream::once(Revision {
        article: "gamma".into(),
        number: 3,
    });
    let (owner, mut smaller) = Revisions::start(&app, PhantomData::<Publish>, input);
    assert!(smaller.take(other_id).is_none());
    let mut reader = pin!(smaller.take(smaller.ids().next().unwrap()).unwrap());
    let mut owner = pin!(owner);
    assert!(matches!(
        owner.as_mut().wait().await,
        Some(RouteOutcome::Exhausted)
    ));
    let last = reader.next().await.unwrap();
    assert_eq!((last.article.as_str(), last.number), ("gamma", 3));
    assert!(reader.next().await.is_none());
}

#[cfg(not(test))]
fn main() {
    futures_lite::future::block_on(partition_articles());
}
