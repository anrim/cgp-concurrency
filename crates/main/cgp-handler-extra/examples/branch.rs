extern crate cgp_core as cgp;

use std::cell::RefCell;

use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent, PromoteRef};
use cgp_handler_extra::BranchHandlers;
use cgp_handler_extra::stream::{self, Stream};
use futures_lite::StreamExt;
use futures_lite::future::block_on;

struct Submit;

struct Document {
    title: String,
    approved: bool,
}

#[derive(Default)]
struct Site {
    published: RefCell<Vec<Document>>,
    pending: RefCell<Vec<Document>>,
}

impl HasErrorType for Site {
    type Error = &'static str;
}

#[cgp_impl(new Ready)]
impl Handler<Submit, &Document> for Site {
    type Output = bool;

    async fn handle(&self, _: PhantomData<Submit>, doc: &Document) -> Result<bool, &'static str> {
        if doc.title.is_empty() {
            return Err("missing title");
        }
        Ok(doc.approved)
    }
}

#[cgp_impl(new Publish)]
impl Handler<Submit, Document> for Site {
    type Output = ();

    async fn handle(&self, _: PhantomData<Submit>, doc: Document) -> Result<(), &'static str> {
        self.published.borrow_mut().push(doc);
        Ok(())
    }
}

#[cgp_impl(new Review)]
impl Handler<Submit, Document> for Site {
    type Output = ();

    async fn handle(&self, _: PhantomData<Submit>, doc: Document) -> Result<(), &'static str> {
        self.pending.borrow_mut().push(doc);
        Ok(())
    }
}

fn route(
    site: &Site,
    documents: impl Stream<Item = Document>,
) -> impl Stream<Item = Result<(), &'static str>> {
    type Route = BranchHandlers<PromoteRef<Ready>, Publish, Review>;
    documents.then(move |doc| Route::handle(site, PhantomData::<Submit>, doc))
}

fn main() {
    let site = Site::default();
    let documents =
        stream::iter([("Report", true), ("Notes", false), ("", true)]).map(|(title, approved)| {
            Document {
                title: title.into(),
                approved,
            }
        });
    let results = block_on(route(&site, documents).collect::<Vec<_>>());
    assert_eq!(results, [Ok(()), Ok(()), Err("missing title")]);

    let published = site.published.into_inner();
    let pending = site.pending.into_inner();
    assert_eq!((published.len(), pending.len()), (1, 1));
    assert_eq!(published[0].title, "Report");
    assert_eq!(pending[0].title, "Notes");
    println!(
        "Published {}. Sent {} for review.",
        published[0].title, pending[0].title
    );
}
