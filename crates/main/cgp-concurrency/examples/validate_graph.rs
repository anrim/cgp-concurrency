extern crate cgp_core as cgp;

use core::num::ParseIntError;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;

type App = ErrorOnly<ParseIntError>;

#[cgp_impl(new ParsePort)]
impl Handler<(), &str> for App {
    type Output = u16;

    async fn handle(&self, _: PhantomData<()>, text: &str) -> Result<u16, ParseIntError> {
        text.parse()
    }
}

fn main() -> Result<(), GraphError> {
    let config = String::from("443");
    let mut graph = HandlerGraph::<App>::new();
    let port_text = graph.root::<ReturnInput, _>(config.as_str());
    let host = graph.root::<ReturnInput, _>("localhost");
    let port = graph.then::<ParsePort, _>(port_text);
    graph.order(host.id(), port.id());
    graph.validate(2)
}
