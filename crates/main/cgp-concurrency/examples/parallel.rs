extern crate cgp_core as cgp;

use core::cell::Cell;
use core::convert::Infallible;
use core::pin::pin;

use cgp::component::UseContext;
use cgp::prelude::*;
use cgp::types::HasType;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_handler::PipeHandlers;
use futures_lite::StreamExt;
use futures_lite::future::block_on;

struct Review;
type Jobs = Product![ReturnInput, CountWords];
// Both editors use this exact stage as the key for their execution provider.
type Summary = ParallelHandlers<Jobs, UseContext>;
type Pipeline = PipeHandlers<Product![Summary, DisplaySummary]>;

#[cgp_impl(new CountWords)]
#[use_type(HasErrorType.Error)]
impl Handler<Review, &str> {
    type Output = usize;

    async fn handle(&self, _: PhantomData<Review>, text: &str) -> Result<usize, Error> {
        Ok(text.split_whitespace().count())
    }
}

#[cgp_impl(new DisplaySummary)]
#[use_type(HasErrorType.Error)]
impl Handler<Review, Product![&str, usize]> {
    type Output = String;

    async fn handle(
        &self,
        _: PhantomData<Review>,
        product![text, words]: Product![&str, usize],
    ) -> Result<String, Error> {
        Ok(format!("{text} ({words} words)"))
    }
}

struct Editor;

delegate_components! { Editor { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for Editor {
    type Error = Infallible;
}

impl HasType<Summary> for Editor {
    type Type = Join<Jobs>;
}

struct MeteredEditor {
    summaries: Cell<usize>,
}

delegate_components! { MeteredEditor { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for MeteredEditor {
    type Error = Infallible;
}

impl HasType<Summary> for MeteredEditor {
    type Type = CountSummaries;
}

// Declare the same ordered jobs that the provider delegates to Join.
impl ExecutesHandlers<Jobs> for CountSummaries {}

// Count once per group and forward the caller's code tag to both jobs.
#[cgp_impl(new CountSummaries)]
impl<Code, Inputs, Results> AsyncComputer<Code, Inputs> for MeteredEditor
where
    Join<Jobs>: AsyncComputer<Self, Code, Inputs, Output = Results>,
{
    type Output = Results;

    async fn compute_async(&self, code: PhantomData<Code>, inputs: Inputs) -> Results {
        self.summaries.set(self.summaries.get() + 1);
        Join::<Jobs>::compute_async(self, code, inputs).await
    }
}

fn main() {
    let draft = String::from("Release notes");
    let metered = MeteredEditor {
        summaries: Cell::new(0),
    };
    let code = PhantomData::<Review>;
    let drafts = || stream::once(draft.as_str());
    let plain = drafts().then(|text| Pipeline::handle(&Editor, code, text));
    let plain = block_on(pin!(plain).next()).expect("one draft").unwrap();
    let counted = drafts().then(|text| Pipeline::handle(&metered, code, text));
    let counted = block_on(pin!(counted).next()).expect("one draft").unwrap();
    assert_eq!(plain, "Release notes (2 words)");
    assert_eq!(counted, plain);
    assert_eq!(metered.summaries.get(), 1);
    println!("{counted}");
}
