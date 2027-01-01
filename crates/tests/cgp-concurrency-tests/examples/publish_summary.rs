extern crate cgp_core as cgp;

use core::num::NonZeroUsize;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_handler::PromoteRef;
use futures_lite::future::block_on;

#[derive(HasField)]
struct App {
    map_limit: NonZeroUsize,
}

delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for App {
    type Error = &'static str;
}

struct Publish;
struct Document<'a> {
    title: &'a str,
    draft: bool,
}

delegate_components! { Ready { stream::StreamLifecycleComponent: stream::Inherit } }

#[cgp_impl(new Ready)]
impl<'a> Handler<Publish, &Document<'a>> for App {
    type Output = bool;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        doc: &Document<'a>,
    ) -> Result<bool, &'static str> {
        if doc.title.is_empty() {
            return Err("missing title");
        }
        Ok(!doc.draft)
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Summary {
    matches: usize,
    errors: usize,
}

#[cgp_impl(new Count)]
impl<'a> Handler<Publish, (Summary, Result<Document<'a>, &'static str>)> for App {
    type Output = Summary;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        (mut summary, item): (Summary, Result<Document<'a>, &'static str>),
    ) -> Result<Summary, &'static str> {
        // A predicate error is an input to this step. Returning Err here would stop the fold.
        match item {
            Ok(_) => summary.matches += 1,
            Err(_) => summary.errors += 1,
        }
        Ok(summary)
    }
}

async fn review<'a>(
    app: &App,
    docs: impl stream::Stream<Item = Document<'a>>,
) -> Result<Summary, &'static str> {
    let tag = PhantomData::<Publish>;
    let selected = Filter::<PromoteRef<Ready>>::stream(app, tag, docs);
    Fold::<Count>::fold_stream(app, tag, Summary::default(), selected).await
}

fn main() {
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let title = String::from("Release notes");
    let docs = [
        Document {
            title: &title,
            draft: false,
        },
        Document {
            title: "Work in progress",
            draft: true,
        },
        Document {
            title: "",
            draft: false,
        },
        Document {
            title: "Changelog",
            draft: false,
        },
    ];
    let summary = block_on(review(&app, stream::iter(docs))).unwrap();
    assert_eq!(
        summary,
        Summary {
            matches: 2,
            errors: 1
        }
    );
    println!("{summary:?}");
}
