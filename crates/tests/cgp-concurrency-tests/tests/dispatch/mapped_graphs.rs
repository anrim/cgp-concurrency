//! Caller-visible outcomes of running the same dependency graph for a stream of requests.
mod configurations;

use core::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_channel::{Receiver, Sender, TryRecvError, bounded};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::AttachStream;
use cgp_concurrency_tests::{join_notification, try_finish};
use cgp_handler::Computer;
use futures_util::stream::{LocalBoxStream, StreamExt};

struct Checks;
struct Request {
    limit: usize,
    image: Image,
    sign_scan: bool,
}

#[derive(Debug)]
struct Receipt {
    image: Arc<Image>,
    signed: bool,
}

type Receipts = Product![Receipt, Receipt];
type ChecksMap = Map<GraphHandlers<Checks>>;

// Both check nodes must see the same build. Each has a separate decision gate.
#[derive(Debug)]
struct Image {
    id: char,
    builds: Arc<AtomicUsize>,
    starts: Sender<usize>,
    decisions: [Receiver<bool>; 2],
    checked: Sender<usize>,
}

#[cgp_impl(new Build)]
impl Handler<(), Image>
where
    Self: HasErrorType,
{
    type Output = Image;

    async fn handle(&self, _: PhantomData<()>, image: Image) -> Result<Image, Self::Error> {
        image.builds.fetch_add(1, Ordering::Relaxed);
        Ok(image)
    }
}

struct Check<const INDEX: usize>;

#[cgp_impl(Check<INDEX>)]
impl<const INDEX: usize> Handler<(), Arc<Image>>
where
    Self: HasErrorType<Error = String>,
{
    type Output = Receipt;

    async fn handle(&self, _: PhantomData<()>, image: Arc<Image>) -> Result<Receipt, String> {
        image.starts.try_send(INDEX).unwrap();
        let approved = image.decisions[INDEX].recv().await.unwrap();
        image.checked.try_send(INDEX).unwrap();
        if approved {
            Ok(Receipt {
                image,
                signed: false,
            })
        } else {
            Err(format!("rejected {}", image.id))
        }
    }
}

#[cgp_impl(new Sign)]
impl Handler<(), Receipt>
where
    Self: HasErrorType,
{
    type Output = Receipt;

    async fn handle(
        &self,
        _: PhantomData<()>,
        mut receipt: Receipt,
    ) -> Result<Receipt, Self::Error> {
        receipt.image.starts.try_send(2).unwrap();
        receipt.signed = true;
        Ok(receipt)
    }
}

impl<App> DefineGraph<App, (), Request> for Checks
where
    App: HasAsyncExecutor + HasErrorType<Error = String>,
    App::Executor: ShareOutput<Image>,
    Supplied<Image>: RegisterNode<App, (), Build, Output = Image>,
    SharedOf<App, Image>: RegisterNode<App, (), Check<0>, Output = Arc<Image>>
        + RegisterNode<App, (), Check<1>, Output = Arc<Image>>,
    OutputOf<App, Receipt>: RegisterNode<App, (), Sign, Output = Receipt>,
{
    type Requests = Product![OutputOf<App, Receipt>, OutputOf<App, Receipt>];

    fn register<'g>(
        _: &'g App,
        graph: &mut HandlerGraph<'g, App>,
        Request {
            limit,
            image,
            sign_scan,
        }: Request,
    ) -> (usize, Self::Requests)
    where
        Request: 'g,
    {
        let build = graph.root::<Build, _>(image);
        let shared = graph.share(build);
        let smoke = graph.then::<Check<0>, _>(shared.clone());
        let scan = graph.then::<Check<1>, _>(shared);
        let scan = if sign_scan {
            graph.then::<Sign, _>(scan)
        } else {
            scan
        };
        (limit, product![smoke, scan])
    }
}

struct Probe {
    starts: Receiver<usize>,
    decisions: [Sender<bool>; 2],
    checked: Receiver<usize>,
    builds: Arc<AtomicUsize>,
}

fn request(id: char, node_limit: usize) -> (Request, Probe) {
    let (starts, started) = bounded(2);
    let (checked, finished) = bounded(2);
    let [(smoke, smoke_gate), (scan, scan_gate)] = [(); 2].map(|()| bounded(1));
    let builds = Arc::new(AtomicUsize::new(0));
    let image = Image {
        id,
        builds: builds.clone(),
        starts,
        decisions: [smoke_gate, scan_gate],
        checked,
    };
    let probe = Probe {
        starts: started,
        decisions: [smoke, scan],
        checked: finished,
        builds,
    };
    (
        Request {
            limit: node_limit,
            image,
            sign_scan: false,
        },
        probe,
    )
}

impl Probe {
    async fn both_started(&self) {
        let mut starts = [
            self.starts.recv().await.unwrap(),
            self.starts.recv().await.unwrap(),
        ];
        starts.sort_unstable();
        assert_eq!(starts, [0, 1]);
    }

    fn approve(&self) {
        for gate in &self.decisions {
            gate.try_send(true).unwrap();
        }
    }

    fn assert_built_once(&self) {
        assert_eq!(self.builds.load(Ordering::Relaxed), 1);
    }
}

fn approved(result: Result<Receipts, String>) -> char {
    let product![smoke, scan] = result.unwrap();
    assert!(
        Arc::ptr_eq(&smoke.image, &scan.image),
        "checks used different builds"
    );
    assert!(!smoke.signed && !scan.signed);
    smoke.image.id
}

struct Feed<'a> {
    submit: Sender<Request>,
    results: LocalBoxStream<'a, Result<Receipts, String>>,
}

fn feed<App>(app: &App) -> Feed<'_>
where
    for<'a> ChecksMap: Computer<
            &'a App,
            (),
            (),
            Output: AttachStream<Receiver<Request>, Item = Result<Receipts, String>>,
        >,
{
    let (submit, requests) = bounded(3);
    let results = ChecksMap::stream(app, PhantomData::<()>, requests).boxed_local();
    Feed { submit, results }
}

impl Feed<'_> {
    fn submit(&self, id: char, node_limit: usize) -> Probe {
        let (request, probe) = request(id, node_limit);
        self.submit.try_send(request).unwrap();
        probe
    }

    async fn start_pair(&mut self) -> [Probe; 2] {
        let pair = ['A', 'B'].map(|id| self.submit(id, 2));
        let mut read = pin!(self.results.next());
        try_finish(read.as_mut()).expect_err("both requests are gated");
        for probe in &pair {
            probe.both_started().await;
        }
        pair
    }
}

async fn singleton(
    mut feed: Feed<'_>,
    direct: impl AsyncFnOnce(Request) -> Result<Receipts, String>,
) {
    let (request, control) = request('A', 2);
    control.approve();
    let expected = approved(direct(request).await);
    assert_eq!(expected, 'A');
    control.assert_built_once();

    let mapped = feed.submit('A', 2);
    mapped.approve();
    drop(feed.submit);
    assert_eq!(approved(feed.results.next().await.unwrap()), expected);
    assert!(feed.results.next().await.is_none());
    mapped.assert_built_once();
}

async fn request_specific_steps(mut feed: Feed<'_>) {
    let a = feed.submit('A', 2);
    let (mut request, b) = request('B', 2);
    request.sign_scan = true;
    feed.submit.try_send(request).unwrap();
    drop(feed.submit);
    try_finish(pin!(feed.results.next())).expect_err("both requests are gated");
    a.both_started().await;
    b.both_started().await;

    b.approve();
    let product![smoke, scan] = feed.results.next().await.unwrap().unwrap();
    assert_eq!(smoke.image.id, 'B');
    assert!(Arc::ptr_eq(&smoke.image, &scan.image));
    assert!(!smoke.signed && scan.signed);
    assert_eq!(b.starts.try_recv(), Ok(2));
    assert!(b.starts.is_empty());
    a.approve();
    assert_eq!(approved(feed.results.next().await.unwrap()), 'A');
    assert!(a.starts.is_empty());
    assert!(feed.results.next().await.is_none());
    a.assert_built_once();
    b.assert_built_once();
}

async fn ready_peer(mut feed: Feed<'_>, scan_passes: bool) {
    let a = feed.submit('A', 2);
    let mut read = pin!(feed.results.next());
    try_finish(read.as_mut()).expect_err("A is gated");
    a.both_started().await;

    // A's scan can reject it while its admitted smoke check still holds the run open.
    let (request, b) = request('B', 2);
    let (result, ()) = futures_lite::future::zip(read, async {
        a.decisions[1].try_send(scan_passes).unwrap();
        assert_eq!(a.checked.recv().await.unwrap(), 1);
        feed.submit.try_send(request).unwrap();
        b.both_started().await;
        b.approve();
    })
    .await;
    assert_eq!(approved(result.unwrap()), 'B');
    a.decisions[0].try_send(true).unwrap();
    let result = feed.results.next().await.unwrap();
    if scan_passes {
        assert_eq!(approved(result), 'A');
    } else {
        assert_eq!(result.unwrap_err(), "rejected A");
    }
    drop(feed.submit);
    assert!(feed.results.next().await.is_none());
}

async fn failed_peer(mut feed: Feed<'_>) {
    let [a, b] = feed.start_pair().await;
    a.decisions[1].try_send(false).unwrap();
    let mut read = pin!(feed.results.next());
    try_finish(read.as_mut()).expect_err("A must drain its active smoke check");
    assert_eq!(a.checked.recv().await.unwrap(), 1);
    try_finish(read.as_mut()).expect_err("smoke still holds A's result");
    a.decisions[0].try_send(true).unwrap();
    assert_eq!(read.await.unwrap().unwrap_err(), "rejected A");
    assert_eq!(
        a.checked.try_recv(),
        Ok(0),
        "A returned before smoke finished"
    );
    b.approve();
    assert_eq!(approved(feed.results.next().await.unwrap()), 'B');
    drop(feed.submit);
    assert!(feed.results.next().await.is_none());
}

async fn resume(mut feed: Feed<'_>) {
    // start_pair drops only the pending read, with both graphs still active.
    let [a, b] = feed.start_pair().await;
    drop(feed.submit);
    for (probe, expected) in [(&b, 'B'), (&a, 'A')] {
        let mut read = feed.results.next();
        let wake = join_notification(&mut read);
        probe.approve();
        // A parked caller polls again only when the replacement read is woken.
        wake.recv().await.expect("resumed reader lost its wakeup");
        assert_eq!(approved(read.await.unwrap()), expected);
        probe.assert_built_once();
    }
    assert!(feed.results.next().await.is_none());
}

async fn limits(mut feed: Feed<'_>, request_limit: usize, node_limits: [usize; 3]) {
    let probes: Vec<_> = ['A', 'B', 'C']
        .into_iter()
        .zip(node_limits)
        .map(|(id, limit)| feed.submit(id, limit))
        .collect();
    try_finish(pin!(feed.results.next())).expect_err("all admitted checks are gated");
    assert_eq!(feed.submit.len(), 3 - request_limit);
    let mut admitted = Vec::new();
    for (probe, node_limit) in probes[..request_limit].iter().zip(node_limits) {
        let first = probe.starts.recv().await.unwrap();
        if node_limit == 2 {
            assert_ne!(probe.starts.recv().await.unwrap(), first);
        }
        admitted.push((probe, first, node_limit));
    }
    for probe in &probes[request_limit..] {
        assert_eq!(probe.starts.try_recv(), Err(TryRecvError::Empty));
    }
    // A one-slot graph can report its error with the other gate still held.
    // If it admitted both nodes, its drain would have to wait for that gate.
    for (probe, first, node_limit) in admitted {
        probe.decisions[first].try_send(false).unwrap();
        if node_limit == 2 {
            probe.decisions[1 - first].try_send(true).unwrap();
        }
    }
    let mut failures = Vec::new();
    for _ in 0..request_limit {
        failures.push(feed.results.next().await.unwrap().unwrap_err());
    }
    failures.sort();
    assert_eq!(failures, ["rejected A", "rejected B"][..request_limit]);
    drop(feed.submit);
    for probe in &probes[request_limit..] {
        probe.approve();
    }
    let mut remaining = Vec::new();
    while let Some(result) = feed.results.next().await {
        remaining.push(approved(result));
    }
    remaining.sort_unstable();
    assert_eq!(remaining, ['A', 'B', 'C'][request_limit..]);
}
