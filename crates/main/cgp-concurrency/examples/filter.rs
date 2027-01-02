extern crate cgp_core as cgp;

use core::num::NonZeroUsize;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_handler::PromoteRef;
use futures_lite::StreamExt;
use futures_lite::future::block_on;

#[derive(HasField)]
struct App {
    map_limit: NonZeroUsize,
}

delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for App {
    type Error = &'static str;
}

#[derive(Debug, PartialEq, Eq)]
struct Document<'a> {
    title: &'a str,
    published: bool,
}

delegate_components! { Ready { stream::StreamLifecycleComponent: stream::Inherit } }

#[cgp_impl(new Ready)]
impl<'a> Handler<(), &Document<'a>> for App {
    type Output = bool;

    async fn handle(&self, _: PhantomData<()>, doc: &Document<'a>) -> Result<bool, &'static str> {
        if doc.title.is_empty() {
            return Err("missing title");
        }
        Ok(!doc.published)
    }
}

fn main() {
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let title = String::from("Release notes");
    let docs = [
        Document {
            title: "Archive",
            published: true,
        },
        Document {
            title: "",
            published: false,
        },
        Document {
            title: &title,
            published: false,
        },
    ];

    // The predicate borrows each document. The caller gets ownership of each match.
    let selected = Filter::<PromoteRef<Ready>>::stream(&app, PhantomData::<()>, stream::iter(docs));
    let selected = block_on(selected.collect::<Vec<_>>());
    assert_eq!(selected.len(), 2);
    assert!(selected.contains(&Err("missing title")));
    assert!(selected.contains(&Ok(Document {
        title: &title,
        published: false
    })));
    println!("{selected:?}");
}
