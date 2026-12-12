extern crate cgp_core as cgp;

use core::convert::Infallible;
use core::pin::pin;
use std::sync::Arc;

use cgp::component::UseContext;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use futures_lite::StreamExt;

struct App;
struct BuildEndpoint;

impl HasErrorType for App {
    type Error = Infallible;
}

delegate_components! {
    App {
        open HandlerComponent;
        @HandlerComponent.BuildEndpoint: ReturnInput,
        AsyncExecutorComponent: InlineExecution,
        HandlerGraphRunnerComponent: RunDependencyGraph,
    }
}

fn main() -> Result<(), GraphRunError<Infallible>> {
    let hostname = String::from("localhost");
    let requests = stream::once(hostname.as_str()).then(check_endpoint);
    futures_lite::future::block_on(pin!(requests).next()).expect("one hostname")
}

async fn check_endpoint(hostname: &str) -> Result<(), GraphRunError<Infallible>> {
    let mut graph = HandlerGraph::<App, BuildEndpoint>::new();
    let port = graph.root::<ReturnInput, _>(443_u16);
    let host = graph.root::<ReturnInput, _>(hostname).share();
    let endpoint = graph.then::<UseContext, _>(product![host.clone(), port]);
    let health_port = graph.root::<ReturnInput, _>(8080_u16);
    let health = graph.then::<UseContext, _>(product![host, health_port]);
    let scheme = graph.root::<ReturnInput, _>("https");

    let product![
        scheme,
        product![host, port],
        product![health_host, health_port]
    ] = graph
        .run(&App, 2, product![scheme, endpoint, health])
        .await?;
    assert_eq!(
        format!("{scheme}://{host}:{port}"),
        format!("https://{hostname}:443")
    );
    assert_eq!(
        format!("{health_host}:{health_port}"),
        format!("{hostname}:8080")
    );
    assert!(Arc::ptr_eq(&host, &health_host));
    Ok(())
}
