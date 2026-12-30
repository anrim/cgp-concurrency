//! Check borrowed requests and whole products without an executor.
extern crate cgp_core as cgp;

use core::cell::Cell;

use cgp::component::UseContext;
use cgp::prelude::*;
use cgp_graph::{DagHandlers, Graph};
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

type Echo = DagHandlers<Graph![Product![ReturnInput], Product![]]>;

// One edge passes the pipe's entire product to the delegated consumer.
type Read = PipeHandlers<Product![ReturnInput, Decode]>;
type Nodes = Product![Read, UseContext];
type Explicit = DagHandlers<Graph![Nodes, Product![(Read, UseContext)]]>;

// Every request lifetime must work without Clone, Send or an executor.
const _: for<'a> fn(Source<'a>) = check;
fn check<'a>(_: Source<'a>) {
    Echo::check::<App, Parse, Source<'a>, Source<'a>>();
    Explicit::check::<App, Parse, Source<'a>, bool>();
}
