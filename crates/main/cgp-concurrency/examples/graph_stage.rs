extern crate cgp_core as cgp;

use core::convert::Infallible;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::{CanHandle, PipeHandlers};
use futures_lite::future::block_on;

struct App;
struct Render;
struct Endpoint;

impl HasErrorType for App {
    type Error = String;
}

impl CanRaiseError<GraphRunError<Infallible>> for App {
    fn raise_error(error: GraphRunError<Infallible>) -> String {
        error.to_string()
    }
}

impl<'s> DefineGraph<App, Render, &'s str> for Endpoint {
    type Requests = Product![NodeOutput<&'s str>, NodeOutput<u16>];

    fn register<'g>(
        _: &'g App,
        graph: &mut HandlerGraph<'g, App, Render>,
        hostname: &'s str,
    ) -> (usize, Self::Requests)
    where
        &'s str: 'g,
    {
        let host = graph.root::<ReturnInput, _>(hostname.trim());
        let port = graph.root::<ReturnInput, _>(443_u16);
        (2, product![host, port])
    }
}

#[cgp_impl(new FormatEndpoint)]
impl Handler<Render, Product![&str, u16]> for App {
    type Output = String;

    async fn handle(
        &self,
        _: PhantomData<Render>,
        product![host, port]: Product![&str, u16],
    ) -> Result<String, String> {
        Ok(format!("{host}:{port}"))
    }
}

delegate_and_check_components! {
    App {
        GraphRunnerComponent: RunReadyNodes,
        #[check_params((Render, &'static str))]
        HandlerComponent: PipeHandlers<Product![Dag<Endpoint>, FormatEndpoint]>,
    }
}

fn main() -> Result<(), String> {
    block_on(async {
        for name in ["localhost", "example.org"] {
            let input = format!(" {name} ");
            let endpoint = App.handle(PhantomData::<Render>, input.as_str()).await?;
            assert_eq!(endpoint, format!("{name}:443"));

            let mut outer = HandlerGraph::<App, Render>::new();
            let address = outer.root::<Dag<Endpoint>, _>(input.as_str());
            let rendered = outer.then::<FormatEndpoint, _>(address);
            assert_eq!(
                outer
                    .run(&App, 1, rendered)
                    .await
                    .map_err(|error| error.to_string())?,
                endpoint
            );
        }
        Ok(())
    })
}
