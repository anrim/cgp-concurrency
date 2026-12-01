extern crate cgp_core as cgp;

use core::convert::Infallible;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;

struct App;

impl HasErrorType for App {
    type Error = Infallible;
}

delegate_components! {
    App { GraphRunnerComponent: RunReadyNodes }
}

fn main() -> Result<(), GraphRunError<Infallible>> {
    let hostname = String::from("localhost");
    let mut graph = HandlerGraph::<App>::new();
    let port = graph.root::<ReturnInput, _>(443_u16);
    let host = graph.root::<ReturnInput, _>(hostname.as_str());
    let endpoint = graph.then_all::<ReturnInput, _>(product![host, port]);
    let scheme = graph.root::<ReturnInput, _>("https");

    let product![scheme, product![host, port]] =
        futures_lite::future::block_on(graph.run(&App, 2, product![scheme, endpoint]))?;
    assert_eq!(format!("{scheme}://{host}:{port}"), "https://localhost:443");
    Ok(())
}
