extern crate cgp_core as cgp;

use cgp::component::UseContext;
use cgp::prelude::*;
use cgp_graph::Dag;
use cgp_handler::{Handler, HandlerComponent};

struct App;
struct Publish;
#[derive(Clone)]
struct Revision;
struct Image;
struct Policy;
struct Receipt;

impl HasErrorType for App {
    type Error = ();
}

#[cgp_impl(new Build)]
impl Handler<Publish, Revision> for App {
    type Output = Image;

    async fn handle(&self, _: PhantomData<Publish>, _: Revision) -> Result<Image, ()> {
        Ok(Image)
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

    async fn handle(&self, _: PhantomData<Publish>, _: Revision) -> Result<Policy, ()> {
        Ok(Policy)
    }
}

#[cgp_impl(new Approve)]
impl Handler<Publish, Product![Policy, Image]> for App {
    type Output = Receipt;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        _: Product![Policy, Image],
    ) -> Result<Receipt, ()> {
        Ok(Receipt)
    }
}

type Release = Dag<Product![UseContext, LoadPolicy, Approve]>;

fn main() {
    Release::check::<App, Publish, Revision, Receipt, _>();
}
