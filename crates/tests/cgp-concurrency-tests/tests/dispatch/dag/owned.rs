//! Owned values, a fixed application command and exactly one job slot.

use cgp_handler::CanHandle;

use super::*;

#[derive(Default)]
struct Counts {
    clones: Cell<u16>,
    drops: Cell<u16>,
    joins: Cell<u16>,
    dropped_at_audit: Cell<u16>,
}

struct Request<'a>(u16, &'a Counts);

impl Clone for Request<'_> {
    fn clone(&self) -> Self {
        self.1.clones.set(self.1.clones.get() + 1);
        Self(self.0, self.1)
    }
}

struct Image<'a>(Request<'a>);
struct Policy<'a>(Request<'a>);

impl Drop for Request<'_> {
    fn drop(&mut self) {
        self.1.drops.set(self.1.drops.get() + 1);
    }
}

#[cgp_impl(new Build)]
impl<'a> Handler<Publish, Request<'a>> for App {
    type Output = Image<'a>;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        request: Request<'a>,
    ) -> Result<Self::Output, &'static str> {
        Ok(Image(request))
    }
}

#[cgp_impl(new LoadPolicy)]
impl<'a> Handler<Publish, Request<'a>> for App {
    type Output = Policy<'a>;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        request: Request<'a>,
    ) -> Result<Self::Output, &'static str> {
        match request.0 {
            2 => return Err("policy"),
            5 => self.gate.recv().await.unwrap(),
            _ => {}
        }
        Ok(Policy(request))
    }
}

#[cgp_impl(new Audit)]
impl<'a> Handler<Publish, Request<'a>> for App {
    type Output = ();

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        request: Request<'a>,
    ) -> Result<(), &'static str> {
        request.1.dropped_at_audit.set(request.1.drops.get());
        self.starts.set(self.starts.get() + 1);
        if request.0 == 4 { Err("audit") } else { Ok(()) }
    }
}

#[cgp_impl(new Approve)]
impl<'a> Handler<Publish, Product![Policy<'a>, Image<'a>]> for App {
    type Output = (u16, u16);

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        input: Product![Policy<'a>, Image<'a>],
    ) -> Result<Self::Output, &'static str> {
        let product![Policy(policy), Image(image)] = input;
        let joins = &image.1.joins;
        joins.set(joins.get() + 1);
        Ok((policy.0, image.0))
    }
}

type Nodes = Product![Build, LoadPolicy, Audit, Approve];
type Edges = Product![(LoadPolicy, Approve), (Build, Approve)];
type Release = DagHandlers<Graph![Nodes, Edges]>;

delegate_and_check_components! {
    App {
        #[check_params((Publish, Request<'static>))]
        HandlerComponent: Release,
    }
}

// The public command and the attached feed must agree for any request lifetime.
const _: () = {
    const fn check()
    where
        for<'a> App: CanHandle<Publish, Request<'a>, Output = (u16, u16)>,
        for<'a> Release: Handler<App, Publish, Request<'a>, Output = (u16, u16)>,
        for<'a, 'b> Release: Computer<
                &'b App,
                Publish,
                (),
                Output: AttachStream<
                    Receiver<Request<'a>>,
                    stream::Drain<&'static str>,
                    stream::Forwarded,
                    Item = Result<(u16, u16), &'static str>,
                >,
            >,
    {
        Release::check::<App, Publish, Request<'_>, (u16, u16)>();
    }
    check();
};

#[test]
fn returning_the_request_alongside_a_result_costs_one_clone() {
    type Pair = PipeHandlers<Product![ReturnInput]>;
    type Jobs = Product![ReturnInput, Build, Pair];
    type Links = Product![(ReturnInput, Pair), (Build, Pair)];
    type Both = DagHandlers<Graph![Jobs, Links]>;
    let (app, _release) = app();
    let counts = Counts::default();
    let product![original, Image(built)] =
        ready(Both::handle(&app, TAG, Request(7, &counts))).unwrap();
    assert_eq!((original.0, built.0), (7, 7));
    assert_eq!(counts.clones.get(), 1);
}

#[test]
fn three_roots_clone_twice_and_move_non_clone_results_in_consumer_order() {
    let (app, _release) = app();
    let counts = Counts::default();
    assert_eq!(ready(app.handle(TAG, Request(1, &counts))), Ok((1, 1)));
    assert_eq!((counts.clones.get(), counts.drops.get()), (2, 3));
    assert_eq!((app.starts.get(), counts.joins.get()), (1, 1));
}

#[test]
fn a_failed_producer_or_unused_effect_skips_the_join_and_releases_only_that_row() {
    let (app, _release) = app();
    let counts = Counts::default();
    let input = stream::iter((1..=4).map(|id| Request(id, &counts)));
    let mut results = pin!(Release::stream(&app, TAG, input));
    for (expected, drops, joins) in [
        (Ok((1, 1)), 3, 1),
        (Err("policy"), 6, 1),
        (Ok((3, 3)), 9, 2),
        (Err("audit"), 12, 2),
    ] {
        assert_eq!(ready(results.next()), Some(expected));
        assert_eq!((counts.drops.get(), counts.joins.get()), (drops, joins));
    }
    assert_eq!(ready(results.next()), None);
    assert_eq!(app.starts.get(), 3);
}

#[test]
fn a_pending_root_owns_the_slot_and_dropping_the_stage_releases_earlier_values() {
    let (app, _release) = app();
    let counts = Counts::default();
    {
        let source = stream::once(Request(5, &counts));
        let mut results = pin!(Release::stream(&app, TAG, source));
        assert!(try_finish(pin!(results.next())).is_err());
        assert_eq!((counts.drops.get(), app.starts.get()), (0, 0));
    }
    assert_eq!((counts.drops.get(), counts.joins.get()), (3, 0));
}

#[test]
fn cancellation_drains_the_active_root_and_leaves_the_next_request_unread() {
    let (app, release) = app();
    let counts = Counts::default();
    let mut input = pin!(stream::iter([5, 6]).map(|id| Request(id, &counts)));
    {
        let mut results = pin!(Release::stream(&app, TAG, input.as_mut()));
        assert!(try_finish(pin!(results.next())).is_err());
        app.cancel.request_cancel();
        let wake = try_finish(pin!(results.next())).unwrap_err();
        wake.assert_triggered_by(|| release.try_send(()).unwrap());
        assert_eq!(ready(results.next()), Some(Err("cancelled")));
        assert_eq!(ready(results.next()), None);
    }
    assert_eq!(
        (counts.drops.get(), counts.joins.get(), app.starts.get()),
        (3, 0, 0)
    );
    assert_eq!(ready(input.next()).unwrap().0, 6);
}

#[test]
fn an_unconsumed_output_is_released_before_the_next_root_runs() {
    type Record = DagHandlers<Graph![Product![Build, Audit], Product![]]>;
    let (app, _release) = app();
    let counts = Counts::default();
    assert_eq!(
        ready(Record::handle(&app, TAG, Request(1, &counts))),
        Ok(())
    );
    assert_eq!(counts.dropped_at_audit.get(), 1);
    assert_eq!(counts.drops.get(), 2);
}

#[test]
fn cancellation_inside_a_pull_skips_even_the_first_request_clone() {
    let (app, _release) = app();
    let counts = Counts::default();
    let input = stream::once(Request(1, &counts)).inspect(|_| app.cancel.request_cancel());
    let mut results = pin!(Release::stream(&app, TAG, input));
    assert_eq!(ready(results.next()), Some(Err("cancelled")));
    assert_eq!(ready(results.next()), None);
    assert_eq!((counts.clones.get(), counts.drops.get()), (0, 1));
    assert_eq!(
        ready(Release::handle(&app, TAG, Request(2, &counts))),
        Err("cancelled")
    );
    assert_eq!(counts.clones.get(), 0);
}

#[test]
fn ready_joins_yield_so_cancellation_can_leave_the_next_request_unread() {
    let (app, _release) = app();
    let counts = Counts::default();
    let mut input = pin!(stream::iter(10..1010).map(|id| Request(id, &counts)));
    {
        let results = Release::stream(&app, TAG, input.as_mut());
        let mut drain = pin!(results.count());
        let wake = cgp_concurrency_tests::join_notification(&mut drain);
        assert_eq!(wake.try_recv(), Ok(()));
        let completed = counts.joins.get();
        assert!(completed > 0);
        app.cancel.request_cancel();
        assert_eq!(ready(drain), usize::from(completed));
    }
    assert_eq!(ready(input.next()).unwrap().0, 10 + counts.joins.get());
}

#[cgp_impl(new Sign)]
impl Handler<Publish, Product![Revision, u16]> for App {
    type Output = (u16, u16);

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        input: Product![Revision, u16],
    ) -> Result<Self::Output, &'static str> {
        let product![revision, validated] = input;
        let original = revision?;
        if original == 4 {
            return Err("sign");
        }
        Ok((original, validated))
    }
}

type Signing = Product![ReturnInput, Validate, Sign];
type SignInputs = Product![(ReturnInput, Sign), (Validate, Sign)];
type Signed = DagHandlers<Graph![Signing, SignInputs]>;
type SignRevisions = PipeHandlers<Product![Decode, Signed]>;

check_components! {
    #[check_providers(SignRevisions)]
    <'a> AppRef<'a> { ComputerComponent: (Publish, ()) }
}

#[test]
fn an_attached_join_waits_for_demand_and_cancellation_wakes_an_idle_read() {
    let (app, _release) = app();
    let (feed, input) = bounded(1);
    feed.try_send(2_u16).unwrap();
    let mut input = pin!(input);
    {
        let prepared = SignRevisions::compute(&&app, TAG, ());
        let mut results = pin!(prepared.attach(input.as_mut()));
        assert_eq!((app.attachments.get(), app.pulls.get()), (1, 0));
        assert_eq!(ready(results.next()), Some(Ok((2, 3))));

        let mut read = pin!(results.next());
        let wake = try_finish(read.as_mut()).unwrap_err();
        wake.assert_triggered_by(|| app.cancel.request_cancel());
        feed.try_send(4).unwrap();
        assert_eq!(ready(read), None);
    }
    assert_eq!((app.pulls.get(), app.starts.get()), (1, 1));
    assert_eq!(input.try_recv(), Ok(4));
}

#[test]
fn a_prepared_graph_resumes_its_predecessor_and_keeps_result_inputs_intact() {
    let (app, release) = app();
    let input = stream::iter([1_u16, 3, 4, 2]);
    let mut results = pin!(SignRevisions::stream(&app, TAG, input));
    assert_eq!(
        (app.setup.get(), app.attachments.get(), app.pulls.get()),
        (1, 0, 0)
    );
    let wake = try_finish(pin!(results.next())).unwrap_err();
    assert_eq!(app.pulls.get(), 1);
    wake.assert_triggered_by(|| release.try_send(()).unwrap());
    assert_eq!(ready(results.next()), Some(Err("rejected")));
    assert_eq!(ready(results.next()), Some(Err("malformed")));
    assert_eq!(ready(results.next()), Some(Err("sign")));
    assert_eq!(ready(results.next()), Some(Ok((2, 3))));
    assert_eq!(
        (app.setup.get(), app.attachments.get(), app.pulls.get()),
        (1, 1, 4)
    );
}

struct Draft(Rc<u16>);

#[cgp_impl(new Parse)]
impl Handler<Publish, Draft> for App {
    type Output = Product![Rc<u16>, bool];

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        draft: Draft,
    ) -> Result<Self::Output, &'static str> {
        Ok(product![draft.0, true])
    }
}

// Source resolution permits two roots. Only execution needs a clone.
const _: () = DagHandlers::<Graph![Product![ReturnInput, Parse], Product![]]>::check::<
    App,
    Publish,
    Draft,
    Product![Rc<u16>, bool],
>();

#[cgp_impl(new Inspect)]
impl Handler<Publish, Product![Rc<u16>, bool]> for App {
    type Output = Rc<u16>;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        input: Product![Rc<u16>, bool],
    ) -> Result<Self::Output, &'static str> {
        let product![value, valid] = input;
        assert!(valid);
        Ok(value)
    }
}

#[test]
fn one_root_moves_a_non_clone_request_and_passes_a_whole_product_from_a_pipe() {
    type Read = PipeHandlers<Product![ReturnInput, Parse]>;
    type InspectDraft = DagHandlers<Graph![Product![Read, Inspect], Product![(Read, Inspect)]]>;
    let (app, _release) = app();
    let value = Rc::new(42);
    let output = ready(InspectDraft::handle(&app, TAG, Draft(value.clone()))).unwrap();
    assert!(Rc::ptr_eq(&value, &output));
}
