extern crate cgp_core as cgp;

use cgp::component::UseContext;
use cgp::prelude::*;
use cgp_graph::Dag;
use cgp_handler::{Handler, HandlerComponent};

#[cfg(not(feature = "execution"))]
struct App;

#[cfg(feature = "execution")]
#[derive(HasField)]
struct App {
    cancel: cgp_concurrency::runtime::CancellationToken,
    max_parallelism: core::num::NonZeroUsize,
}
struct Publish;
#[derive(Clone)]
struct Revision(u16);
struct Image(u16);
struct Policy;
struct Report(u16);
#[derive(Debug, PartialEq)]
struct Receipt(u16);

impl HasErrorType for App {
    type Error = &'static str;
}

#[cgp_impl(new Build)]
impl Handler<Publish, Revision> for App {
    type Output = Image;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        revision: Revision,
    ) -> Result<Image, &'static str> {
        Ok(Image(revision.0))
    }
}

delegate_and_check_components! {
    App {
        #[check_params((Publish, Revision))]
        HandlerComponent: Build,
    }
}

#[cgp_impl(new LoadPolicy)]
impl Handler<Publish, Revision> for App {
    type Output = Policy;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        revision: Revision,
    ) -> Result<Policy, &'static str> {
        if revision.0 == 0 {
            Err("missing policy")
        } else {
            Ok(Policy)
        }
    }
}

// Inspection only needs the image. It can start while the policy is loading.
#[cgp_impl(new Inspect)]
impl Handler<Publish, Image> for App {
    type Output = Report;

    async fn handle(&self, _: PhantomData<Publish>, image: Image) -> Result<Report, &'static str> {
        Ok(Report(image.0))
    }
}

#[cgp_impl(new Approve)]
impl Handler<Publish, Product![Report, Policy]> for App {
    type Output = Receipt;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        input: Product![Report, Policy],
    ) -> Result<Receipt, &'static str> {
        let product![Report(id), Policy] = input;
        Ok(Receipt(id))
    }
}

// UseContext calls the application's Build handler.
type Release = Dag<Product![UseContext, LoadPolicy, Inspect, Approve]>;
const _: () = Release::check::<App, Publish, Revision, Receipt, _>();

fn main() {
    #[cfg(feature = "execution")]
    futures_lite::future::block_on(execution::publish());
}

#[cfg(feature = "execution")]
mod execution {
    use cgp_concurrency::prelude::{
        AsyncExecutorComponent, CancellationToken, Cancelled, InlineExecution, stream,
    };
    use futures_lite::StreamExt;

    use super::*;

    delegate_and_check_components! {
        App { AsyncExecutorComponent: InlineExecution }
    }

    impl CanRaiseError<Cancelled> for App {
        fn raise_error(_: Cancelled) -> Self::Error {
            "cancelled"
        }
    }

    pub async fn publish() {
        let app = App {
            cancel: CancellationToken::new(),
            max_parallelism: core::num::NonZeroUsize::new(2).unwrap(),
        };
        let tag = PhantomData::<Publish>;
        let receipt = Release::handle(&app, tag, Revision(1)).await;
        assert_eq!(receipt, Ok(Receipt(1)));

        // A missing policy affects only that revision.
        let revisions = stream::iter([Revision(1), Revision(0), Revision(2)]);
        let results = Release::stream(&app, tag, revisions)
            .collect::<Vec<_>>()
            .await;
        assert_eq!(
            results,
            [Ok(Receipt(1)), Err("missing policy"), Ok(Receipt(2))]
        );
    }
}
