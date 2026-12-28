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
}
struct Publish;
#[derive(Clone)]
struct Revision(u16);
struct Image(u16);
struct Policy;
#[derive(Debug, PartialEq)]
struct Receipt(u16);

impl HasErrorType for App {
    type Error = ();
}

#[cgp_impl(new Build)]
impl Handler<Publish, Revision> for App {
    type Output = Image;

    async fn handle(&self, _: PhantomData<Publish>, revision: Revision) -> Result<Image, ()> {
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

    async fn handle(&self, _: PhantomData<Publish>, revision: Revision) -> Result<Policy, ()> {
        if revision.0 == 0 { Err(()) } else { Ok(Policy) }
    }
}

#[cgp_impl(new Approve)]
impl Handler<Publish, Product![Policy, Image]> for App {
    type Output = Receipt;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        input: Product![Policy, Image],
    ) -> Result<Receipt, ()> {
        let product![Policy, Image(id)] = input;
        Ok(Receipt(id))
    }
}

type Release = Dag<Product![UseContext, LoadPolicy, Approve]>;

fn main() {
    Release::check::<App, Publish, Revision, Receipt, _>();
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

    delegate_components! {
        App { AsyncExecutorComponent: InlineExecution }
    }

    impl CanRaiseError<Cancelled> for App {
        fn raise_error(_: Cancelled) {}
    }

    pub async fn publish() {
        let app = App {
            cancel: CancellationToken::new(),
        };
        let tag = PhantomData::<Publish>;
        assert_eq!(
            Release::handle(&app, tag, Revision(1)).await,
            Ok(Receipt(1))
        );
        let revisions = stream::iter([Revision(1), Revision(0), Revision(2)]);
        let results = Release::stream(&app, tag, revisions);
        let mut results = core::pin::pin!(results);
        assert_eq!(results.next().await, Some(Ok(Receipt(1))));
        assert_eq!(results.next().await, Some(Err(())));
        assert_eq!(results.next().await, Some(Ok(Receipt(2))));
        assert!(results.next().await.is_none());
    }
}
