//! Caller-driven routing through the public facade.
use core::cell::{Cell, RefCell};
use core::mem::discriminant;
use core::num::NonZeroUsize;
use core::pin::{Pin, pin};

use cgp::core::component::UseContext;
use cgp::core::field::traits::HasField;
use cgp::core::field::types::Nil;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency_tests::try_finish;
use cgp_handler::{
    Computer, ComputerRef, HandlerRef, HandlerRefComponent, PromoteRef, TryComputer, TryComputerRef,
};
use cgp_handler_extra::borrowed::{Promote, PromoteAsync};
use cgp_handler_extra::{Case, MatchHandlers, Wildcard};
use futures_util::{FutureExt, StreamExt};

#[path = "routing/closure.rs"]
mod closure;
#[path = "routing/contracts.rs"]
mod contracts;
#[path = "routing/handoff.rs"]
mod handoff;
#[path = "routing/intake.rs"]
mod intake;
#[path = "routing/limits.rs"]
mod limits;
#[path = "routing/partition.rs"]
mod partition;
#[path = "routing/recovery.rs"]
mod recovery;
#[path = "routing/retry.rs"]
mod retry;
#[path = "routing/search.rs"]
mod search;
#[path = "routing/variants.rs"]
mod variants;

struct Serve;
const TAG: PhantomData<Serve> = PhantomData;

#[track_caller]
fn ready<F: Future>(future: F) -> F::Output {
    future.now_or_never().expect("expected an immediate result")
}

#[derive(Clone, Copy)]
enum Stop {
    Cancel,
    DropOwner,
}

impl Stop {
    // Own the pinned box so drop destroys the driver, even while the test continues.
    fn check<F, I, D, E>(
        self,
        mut owner: Pin<Box<stream::RouteOwner<F>>>,
        before_wait: impl FnOnce(),
    ) where
        F: Future<Output = RouteOutcome<I, D, E>>,
    {
        match self {
            Self::DropOwner => {
                drop(owner);
                before_wait();
            }
            Self::Cancel => {
                owner.as_mut().request_cancel();
                before_wait();
                owner.as_mut().request_cancel();
                assert!(matches!(
                    ready(owner.as_mut().wait()),
                    Some(RouteOutcome::Cancelled)
                ));
                owner.as_mut().request_cancel();
                assert!(ready(owner.as_mut().wait()).is_none());
            }
        }
    }
}

// All variants belong to the same deployment group but have distinct queues.
#[derive(Debug, HasFields, FromVariant)]
pub enum Deployment {
    Blue,
    Green(Nil),
    Maintenance,
}

impl PartialEq for Deployment {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

#[derive(Debug)]
struct Request(&'static str);

#[derive(HasField)]
struct App {
    layout: stream::Layout,
    route_capacity: NonZeroUsize,
    lookups: Cell<usize>,
    use_two: Cell<bool>,
}

impl App {
    fn new() -> Self {
        Self {
            layout: stream::Layout {
                count: NonZeroUsize::new(3).unwrap(),
                seed: 11,
            },
            route_capacity: NonZeroUsize::MIN,
            lookups: Cell::new(0),
            use_two: Cell::new(false),
        }
    }
}

impl HasErrorType for App {
    type Error = &'static str;
}

#[cgp_computer]
fn pick(request: &Request) -> Deployment {
    match request.0 {
        "/preview" => Deployment::Green(Nil),
        "/maintenance" => Deployment::Maintenance,
        _ => Deployment::Blue,
    }
}

#[cgp_computer]
fn check(request: &Request) -> Result<Deployment, &'static str> {
    match request.0 {
        "" => Err("missing path"),
        _ => Ok(pick(request)),
    }
}

type Plain = PromoteAsync<Promote<Pick>>;
type Checked = PromoteAsync<Check>;

#[test]
fn native_and_promoted_calls_agree_on_variants_and_errors() {
    let app = App::new();
    let key = |destination: Deployment| discriminant(&destination);
    for (path, destination) in [
        ("/preview", Deployment::Green(Nil)),
        ("/maintenance", Deployment::Maintenance),
        ("/", Deployment::Blue),
        ("", Deployment::Blue),
    ] {
        let request = Request(path);
        let expected = key(destination);
        assert_eq!(key(Pick::compute_ref(&app, TAG, &request)), expected);
        assert_eq!(key(Pick::compute(&app, TAG, &request)), expected);
        assert_eq!(
            ready(Plain::handle_ref(&app, TAG, &request)).map(key),
            Ok(expected)
        );
        let result = if path.is_empty() {
            Err("missing path")
        } else {
            Ok(expected)
        };
        assert_eq!(Check::try_compute_ref(&app, TAG, &request).map(key), result);
        assert_eq!(Check::try_compute(&app, TAG, &request).map(key), result);
        assert_eq!(
            ready(Checked::handle_ref(&app, TAG, &request)).map(key),
            result
        );
        assert_eq!(request.0, path);
    }
}

fn check_delivery<P: HandlerRef<App, Serve, Request, Output = Deployment>>(app: &App) {
    let input = stream::iter(["/", "/preview", "/maintenance"].map(Request));
    let (owner, mut outputs) = Route::<P>::start(app, TAG, input);
    // Take the middle variant first, then the variant that moved into its slot.
    let mut green = pin!(outputs.take(Deployment::Green(Nil)).unwrap());
    assert!(outputs.take(Deployment::Green(Nil)).is_none());
    let mut maintenance = pin!(outputs.take(Deployment::Maintenance).unwrap());
    let mut blue = pin!(outputs.take(Deployment::Blue).unwrap());
    assert!(outputs.take(Deployment::Blue).is_none());
    let mut owner = pin!(owner);
    assert!(matches!(
        try_finish(pin!(owner.as_mut().wait())),
        Ok(Some(RouteOutcome::Exhausted))
    ));
    assert_eq!(ready(green.next()).unwrap().0, "/preview");
    assert_eq!(ready(maintenance.next()).unwrap().0, "/maintenance");
    assert_eq!(ready(blue.next()).unwrap().0, "/");
    assert!(ready(green.next()).is_none());
    assert!(ready(maintenance.next()).is_none());
    assert!(ready(blue.next()).is_none());
}

#[test]
fn variant_identity_survives_custom_equality_and_out_of_order_takes() {
    let app = App::new();
    assert_eq!(Deployment::Green(Nil), Deployment::Blue);
    check_delivery::<Plain>(&app);
    check_delivery::<Checked>(&app);
    check_delivery::<PromoteAsync<Promote<PromoteRef<Pick>>>>(&app);
    check_delivery::<PromoteAsync<PromoteRef<Check>>>(&app);
}

#[derive(Debug, HasFields, FromVariant)]
enum Inbox {
    Accepted,
}

#[cgp_computer]
fn admit(request: &Request) -> Result<Inbox, &'static str> {
    check(request).map(|_| Inbox::Accepted)
}

#[test]
fn a_single_output_keeps_the_accepted_item_when_the_next_is_rejected() {
    let app = App::new();
    let input = stream::iter([Request("/preview"), Request("")]);
    let (owner, mut outputs) = Route::<PromoteAsync<Admit>>::start(&app, TAG, input);
    let mut owner = pin!(owner);
    assert!(matches!(
        try_finish(pin!(owner.as_mut().wait())),
        Ok(Some(RouteOutcome::SelectionFailed {
            item: Request(""),
            error: "missing path",
        }))
    ));
    let mut accepted = pin!(outputs.take(Inbox::Accepted).unwrap());
    assert_eq!(ready(accepted.next()).unwrap().0, "/preview");
    assert!(ready(accepted.next()).is_none());
}

#[cgp_computer]
fn forward(_item: &Result<u8, &'static str>) -> Deployment {
    Deployment::Blue
}

#[test]
fn try_next_and_borrowed_take_keep_the_reader_open() {
    use futures_util::TryStreamExt;

    let app = App::new();
    let mut input = stream::iter([Err("bad row"), Ok(1), Ok(2), Ok(3), Ok(4)]);
    let (owner, mut outputs) =
        Route::<PromoteAsync<Promote<Forward>>>::start(&app, TAG, &mut input);
    let mut reader = Box::pin(outputs.take(Deployment::Blue).unwrap());
    {
        let mut owner = pin!(owner);
        let mut wait = pin!(owner.as_mut().wait());
        let blocked = try_finish(wait.as_mut()).expect_err("error fills the queue");
        blocked.assert_triggered_by(|| {
            assert_eq!(ready(reader.as_mut().try_next()), Err("bad row"));
        });
        let blocked = try_finish(wait.as_mut()).expect_err("first value fills the queue");
        blocked.assert_triggered_by(|| {
            assert_eq!(ready(reader.as_mut().take(1).collect::<Vec<_>>()), [Ok(1)]);
        });
        let blocked = try_finish(wait.as_mut()).expect_err("second value fills the queue");
        blocked.assert_triggered_by(|| {
            assert_eq!(ready(reader.take(1).collect::<Vec<_>>()), [Ok(2)]);
        });
        assert!(matches!(
            try_finish(wait),
            Ok(Some(RouteOutcome::DestinationClosed {
                item: Ok(3),
                destination: Deployment::Blue,
            }))
        ));
    }
    assert_eq!(ready(input.next()), Some(Ok(4)));
}

#[derive(Debug, PartialEq)]
enum Step {
    Read(&'static str),
    Select(&'static str),
    Guard(&'static str),
}

#[derive(HasField)]
struct Gateway {
    route_capacity: NonZeroUsize,
    steps: RefCell<Vec<Step>>,
    release: async_channel::Receiver<()>,
}

impl HasErrorType for Gateway {
    type Error = &'static str;
}

#[cgp_impl(new Preview)]
impl HandlerRef<Serve, Request> for Gateway {
    type Output = bool;

    async fn handle_ref(
        &self,
        _: PhantomData<Serve>,
        item: &Request,
    ) -> Result<bool, &'static str> {
        self.steps.borrow_mut().push(Step::Guard(item.0));
        if item.0 == "/preview" {
            self.release.recv().await.unwrap();
            return Ok(true);
        }
        Ok(false)
    }
}

#[cgp_producer]
fn blue() -> Deployment {
    Deployment::Blue
}

#[cgp_impl(new Decide)]
impl HandlerRef<Serve, Request> for Gateway {
    type Output = Deployment;

    fn handle_ref(
        &self,
        tag: PhantomData<Serve>,
        item: &Request,
    ) -> impl Future<Output = Result<Deployment, &'static str>> {
        // Count invocations even if the returned future is never polled.
        self.steps.borrow_mut().push(Step::Select(item.0));
        // Both guards match a preview. Only the first arm sends it to Green.
        type Rules =
            MatchHandlers<Product![Case<Preview, Pick>, Case<Preview, Blue>, Wildcard<Blue>]>;
        Rules::handle_ref(self, tag, item)
    }
}

#[test]
fn suspended_ordered_selection_makes_one_decision_per_input() {
    use Step::*;
    let (release, gate) = async_channel::bounded(1);
    let app = Gateway {
        route_capacity: NonZeroUsize::MIN,
        steps: RefCell::default(),
        release: gate,
    };
    let input = stream::iter([Request("/preview"), Request("/")])
        .inspect(|item| app.steps.borrow_mut().push(Read(item.0)));
    let (owner, mut outputs) = Route::<Decide>::start(&app, TAG, input);
    let mut green = pin!(outputs.take(Deployment::Green(Nil)).unwrap());
    let mut blue = pin!(outputs.take(Deployment::Blue).unwrap());
    let mut owner = pin!(owner);
    let mut wait = pin!(owner.as_mut().wait());
    let wake = try_finish(wait.as_mut()).expect_err("preview is gated");
    assert_eq!(
        app.steps.take(),
        [Read("/preview"), Select("/preview"), Guard("/preview")]
    );
    assert!(green.next().now_or_never().is_none());
    assert!(blue.next().now_or_never().is_none());
    wake.assert_triggered_by(|| release.try_send(()).unwrap());
    assert!(matches!(
        try_finish(wait),
        Ok(Some(RouteOutcome::Exhausted))
    ));
    assert_eq!(
        app.steps.take(),
        [Read("/"), Select("/"), Guard("/"), Guard("/")]
    );
    assert_eq!(ready(green.next()).unwrap().0, "/preview");
    assert_eq!(ready(blue.next()).unwrap().0, "/");
}

type Counted = Route<Plain, UseContext>;

impl HasField<Counted> for App {
    type Value = NonZeroUsize;

    fn get_field(&self, _: PhantomData<Counted>) -> &NonZeroUsize {
        self.lookups.set(self.lookups.get() + 1);
        const TWO: NonZeroUsize = NonZeroUsize::new(2).unwrap();
        if self.use_two.get() {
            &TWO
        } else {
            &self.route_capacity
        }
    }
}

#[test]
fn dropping_an_unpolled_owner_closes_every_output_without_a_read() {
    let app = App::new();
    let input = futures_util::stream::poll_fn(|_| -> core::task::Poll<Option<Request>> {
        panic!("source was polled")
    });
    let (owner, mut outputs) = Counted::start(&app, TAG, input);
    assert_eq!(app.lookups.get(), 1);
    drop(owner);
    for destination in [
        Deployment::Blue,
        Deployment::Green(Nil),
        Deployment::Maintenance,
    ] {
        let mut reader = pin!(outputs.take(destination).unwrap());
        assert!(ready(reader.next()).is_none());
    }
}

#[test]
fn each_output_uses_the_capacity_read_at_start() {
    let app = App::new();
    for capacity in [1, 2] {
        for paths in [["/", "/preview"], ["/preview", "/"]] {
            app.use_two.set(capacity == 2);
            let reads = Cell::new(0);
            let input = stream::iter((0..=capacity).flat_map(|_| paths.map(Request)))
                .inspect(|_| reads.set(reads.get() + 1));
            let (owner, mut outputs) = Counted::start(&app, TAG, input);
            assert_eq!(app.lookups.get(), 1);
            app.use_two.set(capacity != 2);
            let mut owner = pin!(owner);
            assert!(try_finish(pin!(owner.as_mut().wait())).is_err());
            // Fill the two selected queues without polling the owner during the drain.
            assert_eq!(reads.get(), 2 * capacity + 1);
            assert_eq!(app.lookups.replace(0), 1);
            for (destination, path) in [
                (Deployment::Blue, "/"),
                (Deployment::Green(Nil), "/preview"),
            ] {
                let mut reader = pin!(outputs.take(destination).unwrap());
                for _ in 0..capacity {
                    assert_eq!(ready(reader.next()).unwrap().0, path);
                }
                assert!(reader.next().now_or_never().is_none());
            }
        }
    }
}
