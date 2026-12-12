//! Caller ownership when publishing pauses at a bounded destination.

use core::pin::pin;
use std::rc::Rc;
use std::sync::Arc;

use async_channel::{Receiver, Sender, bounded};
use cgp_concurrency_tests::try_finish;
use cgp_handler::{HandlerRef, HandlerRefComponent};
use cgp_handler_extra::BranchHandlers;
use futures_lite::stream::{self, StreamExt};

use super::*;

type Article = Document<Arc<str>>;
// Only dispatch needs the tag. The complete delivery future can still move.
type Submit = Rc<()>;

struct Inboxes {
    publication: Sender<Article>,
    review: Sender<Article>,
}

impl HasErrorType for Inboxes {
    type Error = Article;
}

#[cgp_impl(new Ready)]
impl HandlerRef<Submit, Article> for Inboxes {
    type Output = bool;

    fn handle_ref(
        &self,
        _: PhantomData<Submit>,
        doc: &Article,
    ) -> impl Future<Output = Result<bool, Article>> {
        core::future::ready(Ok(doc.0.as_ref() != "draft"))
    }
}

struct Deliver<const PUBLISH: bool>;

#[cgp_impl(Deliver<PUBLISH>)]
impl<const PUBLISH: bool> Handler<Submit, Article> for Inboxes {
    type Output = ();

    fn handle(
        &self,
        _: PhantomData<Submit>,
        doc: Article,
    ) -> impl Future<Output = Result<(), Article>> {
        let inbox = if PUBLISH {
            &self.publication
        } else {
            &self.review
        };
        async move { inbox.send(doc).await.map_err(|err| err.0) }
    }
}

type Route = BranchHandlers<Ready, Deliver<true>, Deliver<false>>;
impl_send_handler!((Inboxes, Submit, Article) for Route);

impl Inboxes {
    fn submit(
        &self,
        title: impl Into<Arc<str>>,
    ) -> impl Future<Output = Result<(), Article>> + Send {
        crate::first_response(stream::once(Document(title.into())), |doc| {
            Route::handle_send(self, PhantomData::<Submit>, doc)
        })
    }
}

fn full_publication_inbox() -> (Inboxes, Receiver<Article>, Receiver<Article>) {
    let (publication, published) = bounded(1);
    let (review, drafts) = bounded(1);
    let app = Inboxes {
        publication,
        review,
    };
    assert!(matches!(try_finish(pin!(app.submit("queued"))), Ok(Ok(()))));
    (app, published, drafts)
}

#[test]
fn closing_the_selected_inbox_returns_the_unsent_document() {
    let (app, published, drafts) = full_publication_inbox();
    assert!(matches!(try_finish(pin!(app.submit("draft"))), Ok(Ok(()))));

    let mut waiting = pin!(app.submit("waiting"));
    let wake = try_finish(waiting.as_mut()).unwrap_err();
    // The other destination can drain while publication is blocked.
    assert_eq!(drafts.try_recv(), Ok(Document("draft".into())));
    wake.assert_triggered_by(|| assert!(published.close()));
    let result =
        try_finish(waiting).unwrap_or_else(|_| panic!("delivery stayed pending after closure"));
    assert_eq!(result, Err(Document("waiting".into())));
    assert_eq!(published.try_recv(), Ok(Document("queued".into())));
    assert!(drafts.is_empty());
}

#[test]
fn cancelling_a_blocked_route_releases_only_the_unsent_document() {
    let (app, published, drafts) = full_publication_inbox();
    let title = Arc::<str>::from("waiting");
    let unsent = Arc::downgrade(&title);
    {
        let route = pin!(app.submit(title));
        try_finish(route).expect_err("delivery finished with a full destination");
        assert!(unsent.upgrade().is_some());
    }

    assert!(unsent.upgrade().is_none());
    assert_eq!(published.try_recv(), Ok(Document("queued".into())));
    assert!(published.is_empty());
    assert!(drafts.is_empty());
}

#[test]
fn closing_a_full_inbox_returns_the_unsent_match_and_leaves_the_batch_tail() {
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let docs = ["queued", "draft", "unsent", "", "last"].map(Document);
    let batch = block_on(Decisions::compute_async(
        &app,
        PhantomData::<Publish>,
        stream::iter(docs),
    ));
    let mut remaining = batch.into_iter();

    let (tx, rx) = bounded(1);
    tx.try_send(remaining.next().unwrap()).unwrap();
    let mut send = pin!(tx.send(remaining.next().unwrap()));
    let wake = try_finish(send.as_mut()).unwrap_err();
    wake.assert_triggered_by(|| assert!(rx.close()));

    let sent = try_finish(send).unwrap_or_else(|_| panic!("send stayed pending after closure"));
    assert_eq!(sent.unwrap_err().0, Ok(Document("unsent")));
    assert_eq!(rx.try_recv(), Ok(Ok(Document("queued"))));
    assert_eq!(
        remaining.as_slice(),
        [Err("missing title"), Ok(Document("last"))]
    );
}

#[test]
fn dropping_a_batch_stream_releases_only_undelivered_matches() {
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let titles = ["delivered", "draft", "", "waiting"].map(Rc::<str>::from);
    let [delivered, skipped, failed, waiting] = titles.each_ref().map(Rc::downgrade);
    let (tx, batches) = bounded(1);
    tx.try_send(titles.map(Document)).unwrap();

    type KeepDocument = Keep<PromoteRef<Publishable>>;

    // The input stays open. Each finite batch finishes before its first result
    // reaches the consumer, and the iterator holds the rest between polls.
    let mut results = Box::pin(
        batches
            .then(|docs| {
                cgp_concurrency::stream::FilterMap::<KeepDocument>::compute_async(
                    &app,
                    PhantomData::<Publish>,
                    stream::iter(docs),
                )
            })
            .flat_map(stream::iter),
    );
    let mut next = || {
        try_finish(pin!(results.next()))
            .unwrap_or_else(|_| panic!("delivery waited for another batch"))
            .expect("the current batch still has results")
    };
    let first = next().unwrap();
    assert!(skipped.upgrade().is_none());
    assert!(failed.upgrade().is_none());
    assert_eq!(next(), Err("missing title"));
    assert!(!tx.is_closed());
    assert!(waiting.upgrade().is_some());

    drop(results);
    assert!(tx.is_closed());
    assert!(waiting.upgrade().is_none());
    assert!(Rc::ptr_eq(&first.0, &delivered.upgrade().unwrap()));
}
