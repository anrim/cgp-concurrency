extern crate cgp_core as cgp;

use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent, PromoteRef};
use cgp_handler_extra::{All, Any, Find, stream};
use futures_lite::future::block_on;

struct App;
struct Publish;

impl HasErrorType for App {
    type Error = &'static str;
}

#[derive(Debug, PartialEq, Eq)]
struct Document {
    title: &'static str,
    draft: bool,
}

#[cgp_impl(new Ready)]
impl Handler<Publish, &Document> for App {
    type Output = bool;

    async fn handle(&self, _: PhantomData<Publish>, doc: &Document) -> Result<bool, &'static str> {
        if doc.title.is_empty() {
            return Err("missing title");
        }
        Ok(!doc.draft)
    }
}

fn main() {
    type Check = PromoteRef<Ready>;
    let tag = PhantomData::<Publish>;
    let docs = || {
        [
            Document {
                title: "Notes",
                draft: true,
            },
            Document {
                title: "Report",
                draft: false,
            },
            Document {
                title: "",
                draft: false,
            },
        ]
    };

    // All three searches decide before reaching the invalid document.
    let mut remaining = stream::iter(docs());
    let first = block_on(Find::<Check>::find_stream(&App, tag, &mut remaining))
        .unwrap()
        .unwrap();
    assert_eq!(first.title, "Report");
    assert_eq!(
        block_on(Any::<Check>::any_stream(&App, tag, stream::iter(docs()))),
        Ok(true)
    );
    assert_eq!(
        block_on(All::<Check>::all_stream(&App, tag, stream::iter(docs()))),
        Ok(false)
    );
    assert_eq!(
        block_on(Find::<Check>::find_stream(&App, tag, remaining)),
        Err("missing title")
    );
    println!("First ready document: {}", first.title);
}
