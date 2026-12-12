extern crate cgp_core as cgp;

use core::convert::Infallible;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_handler::{CanHandle, PipeHandlers};
use futures_lite::StreamExt;
use futures_lite::future::block_on;

#[derive(HasField)]
struct App<Host> {
    graph_scope: GraphScope,
    host: PhantomData<Host>,
}

impl<Host> Clone for App<Host> {
    fn clone(&self) -> Self {
        Self {
            graph_scope: self.graph_scope.clone(),
            host: PhantomData,
        }
    }
}

struct Render;
struct Endpoint<Host>(PhantomData<Host>);

impl<Host> HasErrorType for App<Host> {
    type Error = String;
}

impl<Host> CanRaiseError<GraphRunError<Infallible>> for App<Host> {
    fn raise_error(error: GraphRunError<Infallible>) -> String {
        error.to_string()
    }
}

impl<'s, Context, Host> DefineGraph<Context, Render, &'s str> for Endpoint<Host>
where
    Context: HasErrorType + HasAsyncExecutor,
    Supplied<&'s str>: RegisterNode<Context, Render, Host, Output = &'s str>,
    Supplied<u16>: RegisterNode<Context, Render, ReturnInput, Output = u16>,
    Host: Handler<Context, Render, &'s str> + 'static,
    Host::Output: 's,
{
    type Requests = Product![OutputOf<Context,Host::Output>, OutputOf<Context,u16>];

    fn register<'g>(
        _: &'g Context,
        graph: &mut HandlerGraph<'g, Context, Render>,
        hostname: &'s str,
    ) -> (usize, Self::Requests)
    where
        &'s str: 'g,
    {
        let host = graph.root::<Host, _>(hostname.trim());
        let port = graph.root::<ReturnInput, _>(443_u16);
        (2, product![host, port])
    }
}

#[cgp_impl(new UseLoopback)]
#[use_type(HasErrorType.Error)]
impl Handler<Render, &str> {
    type Output = &'static str;

    async fn handle(&self, _: PhantomData<Render>, _: &str) -> Result<Self::Output, Error> {
        Ok("127.0.0.1")
    }
}

#[cgp_impl(new FormatEndpoint)]
#[use_type(HasErrorType.Error)]
impl Handler<Render, Product![&str, u16]> {
    type Output = String;

    async fn handle(
        &self,
        _: PhantomData<Render>,
        product![host, port]: Product![&str, u16],
    ) -> Result<String, Error> {
        Ok(format!("{host}:{port}"))
    }
}

delegate_components! {
    <Host> App<Host> {
        AsyncExecutorComponent: InlineExecution,
        HandlerGraphRunnerComponent: WithGraphScope<RunDependencyGraph>,
        HandlerComponent: PipeHandlers<Product![GraphHandlers<Endpoint<Host>>, FormatEndpoint]>,
    }
}

fn main() -> Result<(), String> {
    block_on(async {
        let service = App::<ReturnInput> {
            graph_scope: GraphScope::default(),
            host: PhantomData,
        };
        let local = App::<UseLoopback> {
            graph_scope: GraphScope::default(),
            host: PhantomData,
        };
        let mut hosts = stream::iter(["localhost", "example.org"]);
        while let Some(name) = hosts.next().await {
            let input = format!(" {name} ");
            let endpoint = service
                .handle(PhantomData::<Render>, input.as_str())
                .await?;
            assert_eq!(endpoint, format!("{name}:443"));
            assert_eq!(
                local.handle(PhantomData::<Render>, input.as_str()).await?,
                "127.0.0.1:443"
            );

            let mut outer = HandlerGraph::<_, Render>::new();
            let address = outer.root::<GraphHandlers<Endpoint<ReturnInput>>, _>(input.as_str());
            let rendered = outer.then::<FormatEndpoint, _>(address);
            assert_eq!(
                outer
                    .run(&service, 1, rendered)
                    .await
                    .map_err(|error| error.to_string())?,
                endpoint
            );
        }
        Ok(())
    })
}
