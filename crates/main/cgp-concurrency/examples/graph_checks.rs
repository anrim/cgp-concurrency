extern crate cgp_core as cgp;

use core::convert::Infallible;
use core::pin::{Pin, pin};
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use async_channel::{Receiver, bounded};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_handler::{CanHandle, PipeHandlers};
use futures_lite::StreamExt;

// Build once. Smoke needs only the image. Scan also needs the release policy.
// Keep the image alongside the smoke result so approval can compare receipts.
type Smoke = ParallelHandlers<Product![ReturnInput, SmokeTest]>;
type Release = PipeHandlers<Product![GraphHandlers<Checks>, Publish]>;

struct Image(String);
struct Approved(Arc<Image>);
struct Checks;
type Request = (String, Receiver<String>);
type Receipts = Product![Product![Arc<Image>, ()], Arc<Image>];

#[derive(Clone, HasField)]
struct App {
    graph_scope: GraphScope,
    smoke_result: Receiver<bool>,
    trace: Rc<RefCell<Vec<&'static str>>>,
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
        (source, policy): Request,
    ) -> (usize, Self::Requests)
    where
        Request: 'g,
    {
        let image = graph.root::<Build, _>(source).share();
        let policy = graph.root::<FetchPolicy, _>(policy);
        let smoke = graph.then::<Smoke, _>(image.clone());
        let scan = graph.then::<Scan, _>(product![image, policy]);
        let approved = graph.then::<Approve, _>(product![smoke, scan]);
        (2, approved)
    }
}

#[cgp_impl(new Build)]
impl Handler<(), String> for App {
    type Output = Image;

    async fn handle(&self, _: PhantomData<()>, source: String) -> Result<Image, String> {
        self.trace.borrow_mut().push("build");
        Ok(Image(format!("{source}:candidate")))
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
        self.trace.borrow_mut().push("smoke started");
        if !self.smoke_result.recv().await.map_err(|e| e.to_string())? {
            return Err(format!("smoke failed for {}", image.0));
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
        if image.0 != allowed {
            return Err(format!("policy rejected {}", image.0));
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
        Ok(format!("published {}", image.0))
    }
}

fn main() -> Result<(), String> {
    let (send_policy, policy) = bounded(1);
    let (finish_smoke, smoke_result) = bounded(1);
    let app = App {
        graph_scope: GraphScope::default(),
        smoke_result,
        trace: Rc::default(),
    };

    let mut reports = pin!(
        stream::once((String::from("demo"), policy))
            .then(|request| app.handle(PhantomData::<()>, request))
    );
    let mut release = pin!(reports.next());

    // Withhold the policy. Smoke can already use the build.
    assert!(drive(release.as_mut()).is_pending());
    assert_eq!(*app.trace.borrow(), ["build", "smoke started"]);

    // Release the policy. Scan can finish while smoke is still pending.
    send_policy.try_send("demo:candidate".into()).unwrap();
    assert!(drive(release.as_mut()).is_pending());
    assert_eq!(
        *app.trace.borrow(),
        ["build", "smoke started", "scan passed"]
    );

    // Only the second receipt lets approval and publication proceed.
    finish_smoke.try_send(true).unwrap();
    let Poll::Ready(Some(published)) = drive(release) else {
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
    Ok(())
}

// The only external events are the two responses supplied above. Poll through
// internal wakeups so the assertions do not depend on how often the runner yields.
fn drive<F: Future>(mut work: Pin<&mut F>) -> Poll<F::Output> {
    struct Ready(AtomicBool);

    impl Wake for Ready {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    let ready = Arc::new(Ready(AtomicBool::new(true)));
    let waker = Waker::from(ready.clone());
    let mut cx = Context::from_waker(&waker);
    while ready.0.swap(false, Ordering::Relaxed) {
        if let Poll::Ready(output) = work.as_mut().poll(&mut cx) {
            return Poll::Ready(output);
        }
    }
    Poll::Pending
}
