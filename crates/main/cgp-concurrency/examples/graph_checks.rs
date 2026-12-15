extern crate cgp_core as cgp;

use core::convert::Infallible;
use core::num::NonZeroUsize;
use core::pin::{Pin, pin};
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use async_channel::{Receiver, Sender, bounded};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_handler::{CanHandle, PipeHandlers};
use futures_lite::StreamExt;
use futures_lite::future::block_on;

// Build once. Smoke needs only the image. Scan also needs the release policy.
// Keep the image alongside the smoke result so approval can compare receipts.
type Smoke = ParallelHandlers<Product![ReturnInput, SmokeTest]>;
type Release = PipeHandlers<Product![GraphHandlers<Checks>, Publish]>;

#[derive(Debug)]
struct Image {
    name: String,
    smoke_result: RefCell<Option<Receiver<bool>>>,
}
#[derive(Debug)]
struct Approved(Arc<Image>);
struct Checks;
struct Request {
    source: String,
    policy: Receiver<String>,
    smoke_result: Receiver<bool>,
}
type Receipts = Product![Product![Arc<Image>, ()], Arc<Image>];

#[derive(Clone, HasField)]
struct App {
    graph_scope: GraphScope,
    map_limit: NonZeroUsize,
    trace: Rc<RefCell<Vec<&'static str>>>,
}

impl App {
    fn new(map_limit: NonZeroUsize) -> Self {
        Self {
            graph_scope: GraphScope::default(),
            map_limit,
            trace: Rc::default(),
        }
    }

    fn event_count(&self, event: &str) -> usize {
        self.trace.borrow().iter().filter(|&&e| e == event).count()
    }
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
        HandlerComponent: Release,
    }
}

impl DefineGraph<App, (), Request> for Checks {
    type Requests = NodeOutput<Approved>;

    fn register<'g>(
        _: &'g App,
        graph: &mut HandlerGraph<'g, App>,
        request: Request,
    ) -> (usize, Self::Requests)
    where
        Request: 'g,
    {
        let image = graph
            .root::<Build, _>((request.source, request.smoke_result))
            .share();
        let policy = graph.root::<FetchPolicy, _>(request.policy);
        let smoke = graph.then::<Smoke, _>(image.clone());
        let scan = graph.then::<Scan, _>(product![image, policy]);
        let approved = graph.then::<Approve, _>(product![smoke, scan]);
        (2, approved)
    }
}

#[cgp_impl(new Build)]
impl Handler<(), (String, Receiver<bool>)> for App {
    type Output = Image;

    async fn handle(
        &self,
        _: PhantomData<()>,
        (source, smoke_result): (String, Receiver<bool>),
    ) -> Result<Image, String> {
        self.trace.borrow_mut().push("build");
        Ok(Image {
            name: format!("{source}:candidate"),
            smoke_result: RefCell::new(Some(smoke_result)),
        })
    }
}

#[cgp_impl(new FetchPolicy)]
impl Handler<(), Receiver<String>> for App {
    type Output = String;

    async fn handle(&self, _: PhantomData<()>, policy: Receiver<String>) -> Result<String, String> {
        policy.recv().await.map_err(|e| e.to_string())
    }
}

#[cgp_impl(new SmokeTest)]
impl Handler<(), Arc<Image>> for App {
    type Output = ();

    async fn handle(&self, _: PhantomData<()>, image: Arc<Image>) -> Result<(), String> {
        let smoke_result = image
            .smoke_result
            .borrow_mut()
            .take()
            .expect("one smoke check per build");
        self.trace.borrow_mut().push("smoke started");
        if !smoke_result.recv().await.map_err(|e| e.to_string())? {
            return Err(format!("smoke failed for {}", image.name));
        }
        self.trace.borrow_mut().push("smoke passed");
        Ok(())
    }
}

#[cgp_impl(new Scan)]
impl Handler<(), Product![Arc<Image>, String]> for App {
    type Output = Arc<Image>;

    async fn handle(
        &self,
        _: PhantomData<()>,
        product![image, allowed]: Product![Arc<Image>, String],
    ) -> Result<Arc<Image>, String> {
        if image.name != allowed {
            self.trace.borrow_mut().push("scan rejected");
            return Err(format!("policy rejected {}", image.name));
        }
        self.trace.borrow_mut().push("scan passed");
        Ok(image)
    }
}

#[cgp_impl(new Approve)]
impl Handler<(), Receipts> for App {
    type Output = Approved;

    async fn handle(
        &self,
        _: PhantomData<()>,
        product![product![smoked, ()], scanned]: Receipts,
    ) -> Result<Approved, String> {
        if !Arc::ptr_eq(&smoked, &scanned) {
            return Err("checks used different builds".into());
        }
        self.trace.borrow_mut().push("approved");
        Ok(Approved(scanned))
    }
}

#[cgp_impl(new Publish)]
impl Handler<(), Approved> for App {
    type Output = String;

    async fn handle(
        &self,
        _: PhantomData<()>,
        Approved(image): Approved,
    ) -> Result<String, String> {
        Ok(format!("published {}", image.name))
    }
}

fn request(source: &str) -> (Request, Sender<String>, Sender<bool>) {
    let (send_policy, policy) = bounded(1);
    let (finish_smoke, smoke_result) = bounded(1);
    let request = Request {
        source: source.into(),
        policy,
        smoke_result,
    };
    (request, send_policy, finish_smoke)
}

fn ready_request(source: &str) -> Request {
    let (request, policy, smoke) = request(source);
    policy.try_send(format!("{source}:candidate")).unwrap();
    smoke.try_send(true).unwrap();
    request
}

async fn compare_singleton_approval() -> Result<(), String> {
    let tag = PhantomData::<()>;
    let direct_app = App::new(NonZeroUsize::MIN);
    let Approved(direct) =
        GraphHandlers::<Checks>::handle(&direct_app, tag, ready_request("demo")).await?;

    let mapped_app = App::new(NonZeroUsize::MIN);
    let mut approvals = pin!(Map::<GraphHandlers<Checks>>::stream(
        &mapped_app,
        tag,
        stream::once(ready_request("demo")),
    ));
    let Approved(mapped) = approvals.next().await.expect("one approval")?;
    assert!(approvals.next().await.is_none());
    assert_eq!(direct.name, "demo:candidate");
    assert_eq!(mapped.name, direct.name);
    for app in [&direct_app, &mapped_app] {
        // Both checks must pass. Either can finish first on a ready request.
        let mut events = app.trace.take();
        events.sort_unstable();
        assert_eq!(
            events,
            [
                "approved",
                "build",
                "scan passed",
                "smoke passed",
                "smoke started"
            ]
        );
    }
    println!("Direct and singleton runs both approved {}", mapped.name);
    Ok(())
}

fn deliver_ready_approval(first_build_passes_smoke: bool) -> Result<(), String> {
    let app = App::new(NonZeroUsize::new(2).unwrap());
    let (a, policy_a, smoke_a) = request("A");
    let (b, policy_b, smoke_b) = request("B");
    policy_a.try_send("A:candidate".into()).unwrap();
    policy_b.try_send("B:candidate".into()).unwrap();

    let (submit, requests) = bounded(2);
    let mut approvals = pin!(Map::<GraphHandlers<Checks>>::stream(
        &app,
        PhantomData::<()>,
        requests,
    ));
    submit.try_send(a).unwrap();
    let mut first = pin!(approvals.next());
    let waiting = drive(first.as_mut()).expect_err("A is waiting for smoke");
    assert!(app.trace.borrow().contains(&"smoke started"));
    assert!(app.trace.borrow().contains(&"scan passed"));

    waiting.assert_woken_by(|| submit.try_send(b).unwrap());
    let waiting = drive(first.as_mut()).expect_err("both smoke checks are pending");
    waiting.assert_woken_by(|| smoke_b.try_send(true).unwrap());
    let Ok(Some(approval)) = drive(first) else {
        panic!("B should finish while A is waiting");
    };
    let Approved(b) = approval?;
    assert_eq!(b.name, "B:candidate");

    let mut second = pin!(approvals.next());
    let waiting = drive(second.as_mut()).expect_err("A still needs its smoke result");
    waiting.assert_woken_by(|| smoke_a.try_send(first_build_passes_smoke).unwrap());
    let Ok(Some(outcome)) = drive(second) else {
        panic!("A should finish on the same open feed");
    };
    if first_build_passes_smoke {
        let Approved(a) = outcome?;
        assert_eq!(a.name, "A:candidate");
        println!("Open feed approved {} before {}", b.name, a.name);
    } else {
        let error = outcome.unwrap_err();
        assert_eq!(error, "smoke failed for A:candidate");
        assert_eq!(app.event_count("approved"), 1);
        println!("Open feed approved {} before returning '{error}'", b.name);
    }
    Ok(())
}

fn finish_peer_after_scan_rejection() -> Result<(), String> {
    let app = App::new(NonZeroUsize::new(2).unwrap());
    let (a, policy_a, smoke_a) = request("A");
    let (b, policy_b, smoke_b) = request("B");
    policy_b.try_send("B:candidate".into()).unwrap();

    let (submit, requests) = bounded(2);
    submit.try_send(a).unwrap();
    submit.try_send(b).unwrap();
    let mut approvals = pin!(Map::<GraphHandlers<Checks>>::stream(
        &app,
        PhantomData::<()>,
        requests,
    ));
    let mut first = pin!(approvals.next());
    let waiting = drive(first.as_mut()).expect_err("both smoke checks are gated");
    assert_eq!(app.event_count("smoke started"), 2);

    // Reject A's scan while its admitted smoke check is still waiting.
    waiting.assert_woken_by(|| policy_a.try_send("B:candidate".into()).unwrap());
    let waiting = drive(first.as_mut()).expect_err("A is draining its smoke check");
    assert!(app.trace.borrow().contains(&"scan rejected"));
    waiting.assert_woken_by(|| smoke_a.try_send(true).unwrap());
    let Ok(Some(result)) = drive(first) else {
        panic!("A should return its scan error while B waits");
    };
    let error = result.unwrap_err();
    assert_eq!(error, "policy rejected A:candidate");

    let mut second = pin!(approvals.next());
    let waiting = drive(second.as_mut()).expect_err("B still needs its smoke result");
    waiting.assert_woken_by(|| smoke_b.try_send(true).unwrap());
    let Ok(Some(approval)) = drive(second) else {
        panic!("B should finish on the same open feed");
    };
    let Approved(image) = approval?;
    assert_eq!(image.name, "B:candidate");
    assert_eq!(app.event_count("approved"), 1);
    println!("Open feed returned '{error}' and approved {}", image.name);
    Ok(())
}

fn submit_builds_waiting_for_smoke(submit: &Sender<Request>) -> [Sender<bool>; 2] {
    ["A", "B"].map(|source| {
        let (request, policy, smoke) = request(source);
        policy.try_send(format!("{source}:candidate")).unwrap();
        submit.try_send(request).unwrap();
        smoke
    })
}

fn drain_after_source_closure() -> Result<(), String> {
    // Leave one slot free so the map can observe EOF while both graphs wait.
    let app = App::new(NonZeroUsize::new(3).unwrap());
    let (submit, requests) = bounded(2);
    let [smoke_a, smoke_b] = submit_builds_waiting_for_smoke(&submit);
    let mut approvals = pin!(Map::<GraphHandlers<Checks>>::stream(
        &app,
        PhantomData::<()>,
        requests,
    ));

    // This temporary next() drops at the semicolon. The map owns both graphs.
    drive(pin!(approvals.next())).expect_err("both smoke checks are gated");
    assert_eq!(app.event_count("smoke started"), 2);
    drop(submit);

    for (smoke, expected) in [(smoke_b, "B:candidate"), (smoke_a, "A:candidate")] {
        let mut next = pin!(approvals.next());
        let waiting = drive(next.as_mut()).expect_err("the smoke gate is still held");
        waiting.assert_woken_by(|| smoke.try_send(true).unwrap());
        let Ok(Some(approval)) = drive(next) else {
            panic!("the closed feed should still deliver {expected}");
        };
        let Approved(image) = approval?;
        assert_eq!(image.name, expected);
    }
    assert!(matches!(drive(pin!(approvals.next())), Ok(None)));
    assert_eq!(app.event_count("build"), 2);
    println!("Closed feed delivered B:candidate and A:candidate before EOF");
    Ok(())
}

fn cancel_pending_approvals() {
    let stop = CancellationToken::new();
    let app = App {
        graph_scope: GraphScope::from_token(stop.clone()),
        ..App::new(NonZeroUsize::new(2).unwrap())
    };
    let (submit, requests) = bounded(2);
    let smokes = submit_builds_waiting_for_smoke(&submit);
    let mut approvals = pin!(Map::<GraphHandlers<Checks>>::stream(
        &app,
        PhantomData::<()>,
        requests,
    ));
    drive(pin!(approvals.next())).expect_err("both smoke checks are gated");
    assert_eq!(app.event_count("smoke started"), 2);
    drop(submit);
    stop.request_cancel();

    let cancelled = GraphRunError::<Infallible>::Cancelled.to_string();
    for smoke in smokes {
        let mut next = pin!(approvals.next());
        let waiting = drive(next.as_mut()).expect_err("cancellation waits for the active check");
        waiting.assert_woken_by(|| smoke.try_send(true).unwrap());
        let Ok(Some(outcome)) = drive(next) else {
            panic!("finishing one smoke check should deliver its cancellation");
        };
        assert_eq!(outcome.unwrap_err(), cancelled);
        assert!(smoke.is_closed());
    }
    assert!(matches!(drive(pin!(approvals.next())), Ok(None)));
    assert_eq!(app.event_count("approved"), 0);
    println!("Cancelled both builds before either was approved");
}

fn main() -> Result<(), String> {
    let app = App::new(NonZeroUsize::MIN);
    let (request, send_policy, finish_smoke) = request("demo");
    let mut reports =
        pin!(stream::once(request).then(|request| app.handle(PhantomData::<()>, request)));
    let mut release = pin!(reports.next());

    // Withhold the policy. Smoke can already use the build.
    assert!(drive(release.as_mut()).is_err());
    assert_eq!(*app.trace.borrow(), ["build", "smoke started"]);

    // Release the policy. Scan can finish while smoke is still pending.
    send_policy.try_send("demo:candidate".into()).unwrap();
    assert!(drive(release.as_mut()).is_err());
    assert_eq!(
        *app.trace.borrow(),
        ["build", "smoke started", "scan passed"]
    );

    // Only the second receipt lets approval and publication proceed.
    finish_smoke.try_send(true).unwrap();
    let Ok(Some(published)) = drive(release) else {
        panic!("release stalled after both checks");
    };
    let published = published?;
    assert_eq!(
        *app.trace.borrow(),
        [
            "build",
            "smoke started",
            "scan passed",
            "smoke passed",
            "approved"
        ]
    );
    assert_eq!(published, "published demo:candidate");
    println!("{} → {published}", app.trace.borrow().join(" → "));
    block_on(compare_singleton_approval())?;
    for passes_smoke in [true, false] {
        deliver_ready_approval(passes_smoke)?;
    }
    finish_peer_after_scan_rejection()?;
    drain_after_source_closure()?;
    cancel_pending_approvals();
    Ok(())
}

struct Ready(AtomicBool);

impl Wake for Ready {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

impl Ready {
    fn assert_woken_by(&self, release: impl FnOnce()) {
        release();
        assert!(self.0.load(Ordering::Relaxed), "the pending read must wake");
    }
}

// Poll through internal wakeups. A stalled read returns its wake flag so the
// caller can check that releasing a gate wakes it before polling again.
fn drive<F: Future>(mut work: Pin<&mut F>) -> Result<F::Output, Arc<Ready>> {
    let ready = Arc::new(Ready(AtomicBool::new(true)));
    let waker = Waker::from(ready.clone());
    let mut cx = Context::from_waker(&waker);
    while ready.0.swap(false, Ordering::Relaxed) {
        if let Poll::Ready(output) = work.as_mut().poll(&mut cx) {
            return Ok(output);
        }
    }
    Err(ready)
}
