//! Exercise the public bound with no execution or transfer requirements.
extern crate cgp_core as cgp;

use core::cell::Cell;

use cgp::component::UseContext;
use cgp::prelude::*;
use cgp_graph::{Dag, DagHandlers, DagPlan, Graph};
use cgp_handler::{Handler, HandlerComponent, PipeHandlers, ReturnInput};

struct App;
struct Parse;
struct Source<'a>(&'a Cell<u32>);

impl HasErrorType for App {
    type Error = ();
}

#[cgp_impl(new Decode)]
impl<'a> Handler<Parse, Source<'a>> for App {
    type Output = Product![u32, bool];

    async fn handle(&self, _: PhantomData<Parse>, source: Source<'a>) -> Result<Self::Output, ()> {
        Ok(product![source.0.get(), true])
    }
}

#[cgp_impl(new Inspect)]
impl Handler<Parse, Product![u32, bool]> for App {
    type Output = bool;

    async fn handle(&self, _: PhantomData<Parse>, input: Product![u32, bool]) -> Result<bool, ()> {
        let product![_, ready] = input;
        Ok(ready)
    }
}

delegate_and_check_components! {
    App {
        #[check_params((Parse, Product![u32, bool]))]
        HandlerComponent: Inspect,
    }
}

#[test]
fn accepts_a_generic_handler_without_requiring_clone_send_or_static() {
    fn check<'a>(_: Source<'a>) {
        Dag::<Product![ReturnInput]>::check::<App, Parse, Source<'a>, Source<'a>, _>();
    }
    check(Source(&Cell::new(1)));
}

#[test]
fn a_pipe_supplies_one_product_to_a_delegated_consumer() {
    type Read = PipeHandlers<Product![ReturnInput, Decode]>;
    type Nodes = Product![Read, UseContext];
    type Pipeline = Dag<Nodes>;
    type Explicit = DagHandlers<Graph![Nodes, Product![(Read, UseContext)]]>;

    fn require_plan<'a, Proof>(_: Source<'a>)
    where
        Pipeline: DagPlan<App, Parse, Source<'a>, Proof, Output = bool>,
    {
        Explicit::check::<App, Parse, Source<'a>, bool>();
    }

    require_plan(Source(&Cell::new(1)));
}
