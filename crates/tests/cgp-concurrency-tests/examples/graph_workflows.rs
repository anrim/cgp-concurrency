extern crate cgp_core as cgp;

use core::convert::Infallible;
use std::sync::Arc;

use async_channel::{Receiver, Sender, bounded};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::ComposeHandlers;
use futures_lite::future::{block_on, poll_once, zip};

#[derive(Clone, Default, HasField)]
struct App {
    graph_scope: GraphScope,
}

impl HasErrorType for App {
    type Error = String;
}

impl CanRaiseError<GraphRunError<Infallible>> for App {
    fn raise_error(error: GraphRunError<Infallible>) -> String {
        error.to_string()
    }
}

delegate_components! {
    App {
        AsyncExecutorComponent: InlineExecution,
        HandlerGraphRunnerComponent: WithGraphScope<RunDependencyGraph>,
    }
}

pub struct Log {
    line: &'static str,
    parsed: Sender<()>,
    alert_gate: Receiver<()>,
}

pub struct Record {
    status: u16,
    alert_gate: Receiver<()>,
    waiting: (Sender<()>, Receiver<()>),
}

#[cgp_impl(new Parse)]
impl Handler<(), Log>
where
    Self: HasErrorType<Error = String>,
{
    type Output = Record;

    async fn handle(&self, _: PhantomData<()>, log: Log) -> Result<Record, String> {
        log.parsed.try_send(()).unwrap();
        let (_, status) = log.line.rsplit_once(' ').ok_or("missing HTTP status")?;
        let status = status.parse::<u16>().map_err(|e| e.to_string())?;
        Ok(Record {
            status,
            alert_gate: log.alert_gate,
            waiting: bounded(1),
        })
    }
}

#[cgp_impl(new Count)]
impl Handler<(), Arc<Record>>
where
    Self: HasErrorType<Error = String>,
{
    type Output = (usize, Arc<Record>);

    async fn handle(
        &self,
        _: PhantomData<()>,
        record: Arc<Record>,
    ) -> Result<Self::Output, String> {
        record.waiting.1.recv().await.unwrap();
        let errors = usize::from(record.status >= 500);
        Ok((errors, record))
    }
}

#[cgp_impl(new Alert)]
impl Handler<(), Arc<Record>>
where
    Self: HasErrorType<Error = String>,
{
    type Output = (String, Arc<Record>);

    async fn handle(
        &self,
        _: PhantomData<()>,
        record: Arc<Record>,
    ) -> Result<Self::Output, String> {
        {
            let mut wait = core::pin::pin!(record.alert_gate.recv());
            assert!(poll_once(&mut wait).await.is_none());
            record.waiting.0.try_send(()).unwrap();
            wait.await.unwrap();
        }
        Ok((format!("HTTP {}", record.status), record))
    }
}

pub async fn log_report<A>(app: &A)
where
    A: CanRunHandlerGraph<Error = String>,
    A::Executor: ExecuteGraph<A> + ShareOutput<Record>,
    Supplied<Log>: RegisterNode<A, (), Parse, Output = Log>,
    Supplied<Sender<()>>: RegisterNode<A, (), ReturnInput, Output = Sender<()>>,
    SharedOf<A, Record>: RegisterNode<A, (), Count, Output = Arc<Record>>
        + RegisterNode<A, (), Alert, Output = Arc<Record>>,
{
    let (parsed, parses) = bounded(1);
    let (counted, finished) = bounded(1);
    let (release, alert_gate) = bounded(1);
    let mut graph = HandlerGraph::<A>::new();
    let parsed = graph.root::<Parse, _>(Log {
        line: "GET /cart 503",
        parsed,
        alert_gate,
    });
    let shared = graph.share(parsed);
    let count = graph.then::<Count, _>(shared.clone());
    let alert = graph.then::<Alert, _>(shared);
    // The unrequested sender drops only once the counter has returned.
    let done = graph.root::<ReturnInput, _>(counted);
    graph.order(count.id(), done.id());
    let run = graph.run(app, 2, product![alert, count]);
    let (result, ()) = zip(run, async {
        assert!(finished.recv().await.is_err());
        release.try_send(()).unwrap();
    })
    .await;
    let product![(alert, left), (count, right)] = result.unwrap();
    assert_eq!(parses.len(), 1);
    assert!(Arc::ptr_eq(&left, &right));
    assert_eq!(alert, "HTTP 503");
    assert_eq!(count, 1);
}

pub struct Lookup {
    host: &'static str,
    pause: Option<(Sender<()>, Receiver<()>)>,
}

#[cgp_impl(new Resolve)]
impl Handler<(), Lookup>
where
    Self: HasErrorType<Error = String>,
{
    type Output = &'static str;

    async fn handle(&self, _: PhantomData<()>, lookup: Lookup) -> Result<Self::Output, String> {
        if let Some((waiting, gate)) = &lookup.pause {
            let mut wait = core::pin::pin!(gate.recv());
            assert!(poll_once(&mut wait).await.is_none());
            waiting.try_send(()).unwrap();
            wait.await.unwrap();
        }
        Ok(lookup.host.trim())
    }
}

pub struct Endpoint;

impl<A> DefineGraph<A, (), Lookup> for Endpoint
where
    A: HasAsyncExecutor + HasErrorType<Error = String>,
    Supplied<Lookup>: RegisterNode<A, (), Resolve, Output = Lookup>,
    Supplied<u16>: RegisterNode<A, (), ReturnInput, Output = u16>,
{
    type Requests = Product![OutputOf<A, &'static str>, OutputOf<A, u16>];

    fn register<'g>(
        _: &'g A,
        graph: &mut HandlerGraph<'g, A>,
        lookup: Lookup,
    ) -> (usize, Self::Requests)
    where
        Lookup: 'g,
    {
        let port = graph.root::<ReturnInput, _>(443_u16);
        let host = graph.root::<Resolve, _>(lookup);
        graph.order(port.id(), host.id());
        (1, product![host, port])
    }
}

pub type Address = Product![&'static str, u16];

#[cgp_impl(new FormatEndpoint)]
impl Handler<(), Address>
where
    Self: HasErrorType<Error = String>,
{
    type Output = String;

    async fn handle(
        &self,
        _: PhantomData<()>,
        product![host, port]: Address,
    ) -> Result<String, String> {
        Ok(format!("{host}:{port}"))
    }
}

#[cgp_impl(new Sibling)]
impl Handler<(), Sender<()>>
where
    Self: HasErrorType<Error = String>,
{
    type Output = ();

    async fn handle(&self, _: PhantomData<()>, gate: Sender<()>) -> Result<(), String> {
        assert!(gate.is_closed(), "sibling started before the child exited");
        Ok(())
    }
}

type LookupGraph = GraphHandlers<Endpoint>;
type Pipeline = ComposeHandlers<LookupGraph, FormatEndpoint>;

pub async fn endpoint<A>(app: &A)
where
    A: CanRunHandlerGraph<Error = String>,
    A::Executor: ExecuteGraph<A>,
    LookupGraph: Handler<A, (), Lookup, Output = Address>,
    Supplied<Lookup>: RegisterNode<A, (), LookupGraph, Output = Lookup>,
    Supplied<Sender<()>>: RegisterNode<A, (), Sibling, Output = Sender<()>>,
    OutputOf<A, Address>: RegisterNode<A, (), FormatEndpoint, Output = Address>,
{
    let host = "example.org";
    let direct = Pipeline::handle(app, PhantomData, Lookup { host, pause: None })
        .await
        .unwrap();
    assert_eq!(direct, "example.org:443");

    let (release, gate) = bounded(1);
    let (waiting, pending) = bounded(1);
    let mut parent = HandlerGraph::<A>::new();
    let address = parent.root::<LookupGraph, _>(Lookup {
        host,
        pause: Some((waiting, gate)),
    });
    let sibling = parent.root::<Sibling, _>(release.clone());
    let rendered = parent.then::<FormatEndpoint, _>(address);
    let run = parent.run(app, 1, product![rendered, sibling]);
    let (result, ()) = zip(run, async {
        pending.recv().await.unwrap();
        release.try_send(()).unwrap();
    })
    .await;
    assert_eq!(result.unwrap(), product![direct, ()]);
}

pub fn main() {
    let app = App::default();
    block_on(async {
        log_report(&app).await;
        endpoint(&app).await;
    });
}
