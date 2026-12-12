extern crate cgp_core as cgp;

use core::convert::Infallible;
use core::num::NonZeroUsize;
use core::pin::pin;
use std::sync::Arc;

use cgp::field::impls::UseField;
use cgp::prelude::*;
use cgp_concurrency::hypershell::{Apply, Inputs, Shared, graph, hypershell};
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_handler::CanHandle;
use futures_lite::StreamExt;
use futures_lite::future::block_on;

struct ReadHost;
struct KeepHost;
struct FormatUrl;

type Error = GraphRunError<Infallible>;

// Read once. Both commands receive the same hostname.
#[graph(limit_from = UseField<Symbol!("endpoint_limit")>)]
type Endpoint = hypershell! {
    Graph[
        Shared<ReadHost>,
        Apply<KeepHost, Inputs[ReadHost]>,
        Apply<FormatUrl, Inputs[ReadHost]>,
    ]
};

#[derive(Clone, HasField)]
struct App {
    graph_scope: GraphScope,
    endpoint_limit: NonZeroUsize,
    host: &'static str,
}

impl HasErrorType for App {
    type Error = Error;
}

impl CanRaiseError<Error> for App {
    fn raise_error(error: Self::Error) -> Self::Error {
        error
    }
}

#[cgp_impl(new ReadConfiguredHost)]
impl Handler<ReadHost, ()> for App {
    type Output = String;

    async fn handle(&self, _: PhantomData<ReadHost>, _: ()) -> Result<String, Error> {
        Ok(self.host.to_owned())
    }
}

#[cgp_impl(new FormatHttps)]
impl Handler<FormatUrl, Arc<String>> for App {
    type Output = String;

    async fn handle(&self, _: PhantomData<FormatUrl>, host: Arc<String>) -> Result<String, Error> {
        Ok(format!("https://{host}"))
    }
}

delegate_components! {
    App {
        AsyncExecutorComponent: InlineExecution,
        HandlerGraphRunnerComponent: WithGraphScope<RunDependencyGraph>,
        HandlerComponent: UseDelegate<new Commands {
            ReadHost: ReadConfiguredHost,
            KeepHost: ReturnInput,
            FormatUrl: FormatHttps,
            Endpoint: Endpoint,
        }>,
    }
}

fn main() -> Result<(), Error> {
    let app = App {
        graph_scope: GraphScope::default(),
        endpoint_limit: NonZeroUsize::new(2).unwrap(),
        host: "example.org",
    };
    let requests = stream::once(()).then(|request| app.handle(PhantomData::<Endpoint>, request));
    let product![host, url] = block_on(pin!(requests).next()).expect("one endpoint")?;
    assert_eq!(host.as_str(), "example.org");
    assert_eq!(url, "https://example.org");
    Ok(())
}
