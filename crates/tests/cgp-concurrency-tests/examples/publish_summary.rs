extern crate cgp_core as cgp;

use core::num::NonZeroUsize;
use core::pin::pin;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_handler::{PipeHandlers, Promote, PromoteRef};
use cgp_handler_extra::Fold;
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

struct Publish;
struct Document<'a> {
    title: &'a str,
    draft: bool,
}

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

#[cgp_impl(new StartSummary)]
impl<T> Handler<Publish, Vec<T>> for App {
    type Output = (Summary, Vec<T>);

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        items: Vec<T>,
    ) -> Result<Self::Output, &'static str> {
        Ok((Summary::default(), items))
    }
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

type Review = PipeHandlers<
    Product![
        Promote<Filter<PromoteRef<Ready>>>,
        StartSummary,
        Fold<Count>
    ],
>;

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
    let summaries =
        stream::once(docs).then(|issue| Review::handle(&app, PhantomData::<Publish>, issue));
    let summary = block_on(pin!(summaries).next())
        .expect("one issue")
        .unwrap();
    assert_eq!(
        summary,
        Summary {
            matches: 2,
            errors: 1
        }
    );
    println!("{summary:?}");
}
