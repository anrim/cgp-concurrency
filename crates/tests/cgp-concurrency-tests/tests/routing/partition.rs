//! Exercise indexed lookup, assignment and shutdown through the facade.
#![expect(
    clippy::needless_lifetimes,
    reason = "the CGP marker omits the output borrowing the revision"
)]

use core::cell::{Cell, RefCell};
use core::num::NonZeroUsize;
use core::pin::pin;
use std::rc::Rc;

use async_channel::{Receiver, Sender, bounded, unbounded};
use cgp::core::field::traits::FieldGetter;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::{Layout, RouteReceiver};
use cgp_concurrency_tests::try_finish;
use cgp_handler::{Computer, ComputerComponent, HandlerRef, HandlerRefComponent};
use futures_util::{Stream, StreamExt};

use super::{Inbox, Stop, ready};

#[path = "../support/assignment.rs"]
mod assignment;

struct Articles(PhantomData<Rc<()>>);
struct Publish;
const TAG: PhantomData<Publish> = PhantomData;

fn layout(count: usize, seed: u64) -> Layout {
    Layout {
        count: NonZeroUsize::new(count).unwrap(),
        seed,
    }
}

#[test]
fn seeded_text_and_byte_assignments_match_the_same_fixed_indices() {
    for (key, count, seed, expected) in assignment::ASSIGNMENTS {
        let config = layout(count, seed);
        assert_eq!(
            StableHash::compute(&config, TAG, key),
            expected,
            "{key:?} {config:?}"
        );
        assert_eq!(
            StableHash::compute(&config, TAG, key.as_bytes()),
            expected,
            "{key:?} {config:?}"
        );
    }
}

#[derive(Debug)]
struct Revision {
    id: char,
    article: String,
    releases: Sender<char>,
}

impl Drop for Revision {
    fn drop(&mut self) {
        let _ = self.releases.try_send(self.id);
    }
}

#[derive(HasField)]
struct App {
    layout: Layout,
    route_capacity: NonZeroUsize,
    reads: RefCell<String>,
    calls: RefCell<String>,
    gate: Receiver<Result<(), &'static str>>,
    releases: Sender<char>,
    released: Receiver<char>,
}

impl App {
    fn new() -> (Self, Sender<Result<(), &'static str>>) {
        let (resume, gate) = bounded(1);
        let (releases, released) = unbounded();
        (
            Self {
                layout: layout(2, 11),
                route_capacity: NonZeroUsize::MIN,
                reads: RefCell::default(),
                calls: RefCell::default(),
                gate,
                releases,
                released,
            },
            resume,
        )
    }

    fn revision(&self, id: char) -> Revision {
        // With (2, 11), P goes to 1 and A, B and C collide on 0.
        let article = match id {
            'P' => "gamma",
            'B' | 'G' => "beta",
            _ => "alpha",
        };
        Revision {
            id,
            article: article.into(),
            releases: self.releases.clone(),
        }
    }

    fn feed(&self, ids: &str) -> (Sender<Revision>, impl Stream<Item = Revision> + '_) {
        let (feed, input) = bounded(ids.len());
        for id in ids.chars() {
            feed.try_send(self.revision(id)).unwrap();
        }
        (
            feed,
            input.inspect(|item| self.reads.borrow_mut().push(item.id)),
        )
    }

    #[track_caller]
    fn progress(&self, expected: &str, released_since_last_check: &str) {
        assert_eq!(*self.reads.borrow(), expected, "source reads");
        assert_eq!(*self.calls.borrow(), expected, "assignments");
        for id in released_since_last_check.chars() {
            assert_eq!(self.released.try_recv(), Ok(id));
        }
        assert!(self.released.is_empty());
    }
}

impl HasErrorType for App {
    type Error = &'static str;
}

#[cgp_impl(new ArticleId)]
impl<'a> Handler<Publish, &'a Revision> for App {
    type Output = &'a str;

    fn handle(
        &self,
        _: PhantomData<Publish>,
        revision: &'a Revision,
    ) -> impl Future<Output = Result<&'a str, &'static str>> {
        self.calls.borrow_mut().push(revision.id);
        async move {
            if revision.id == 'G' {
                self.gate.recv().await.unwrap()?;
            }
            Ok(revision.article.as_str())
        }
    }
}

type Revisions = Partition<Articles, ByKey<ArticleId, StableHash>>;

#[track_caller]
fn drain(reader: RouteReceiver<Revision>, ids: &str) {
    let mut reader = pin!(reader);
    for id in ids.chars() {
        assert_eq!(ready(reader.next()).unwrap().id, id);
    }
    assert!(ready(reader.next()).is_none());
}

fn restart(app: &App, feed: Sender<Revision>, source: impl Stream<Item = Revision>) {
    let (owner, mut outputs) = Revisions::start(app, TAG, source);
    let mut owner = pin!(owner);
    let idle = try_finish(pin!(owner.as_mut().wait())).expect_err("feed still open");
    idle.assert_triggered_by(|| drop(feed));
    assert!(matches!(
        ready(owner.as_mut().wait()),
        Some(RouteOutcome::Exhausted)
    ));
    let mut ids = outputs.ids();
    drain(outputs.take(ids.next().unwrap()).unwrap(), "C");
    drain(outputs.take(ids.next().unwrap()).unwrap(), "");
}

#[test]
fn ids_ignore_marker_traits_and_only_take_in_range_once() {
    fn check<T: Copy + Eq + Send + Sync>() {}
    check::<PartitionId<Articles>>();
    let (mut app, _resume) = App::new();
    let (zero, one) = {
        let (_owner, mut outputs) = Revisions::start(&app, TAG, stream::iter([]));
        assert_eq!(
            outputs.ids().map(PartitionId::index).collect::<Vec<_>>(),
            [0, 1]
        );
        for id in outputs.ids().rev() {
            assert!(outputs.take(id).is_some());
            assert!(outputs.take(id).is_none());
        }
        let mut ids = outputs.ids();
        let zero = ids.next().unwrap();
        let one = ids.next().unwrap();
        assert_ne!(zero, one);
        (zero, one)
    };
    app.layout = layout(1, 22);
    let (_owner, mut smaller) = Revisions::start(&app, TAG, stream::iter([]));
    assert!(smaller.take(one).is_none());
    assert_eq!(smaller.ids().len(), 1);
    let current = smaller.ids().next().unwrap();
    assert_eq!(current, zero);
    assert!(smaller.take(zero).is_some());
    assert!(smaller.take(current).is_none());
}

struct Settings;
struct Capacity;

struct Config {
    current: Cell<usize>,
    layouts: [Layout; 2],
    capacities: [NonZeroUsize; 2],
    layout_reads: Cell<usize>,
    capacity_reads: Cell<usize>,
}

impl HasErrorType for Config {
    type Error = ();
}

type Configured =
    Partition<Articles, ByKey<cgp_handler::ReturnInput, StableHash>, Settings, Capacity>;

impl FieldGetter<Config, Configured> for Settings {
    type Value = Layout;

    fn get_field(app: &Config, _: PhantomData<Configured>) -> &Layout {
        app.layout_reads.set(app.layout_reads.get() + 1);
        &app.layouts[app.current.get()]
    }
}

impl FieldGetter<Config, Configured> for Capacity {
    type Value = NonZeroUsize;

    fn get_field(app: &Config, _: PhantomData<Configured>) -> &NonZeroUsize {
        app.capacity_reads.set(app.capacity_reads.get() + 1);
        &app.capacities[app.current.get()]
    }
}

#[test]
fn each_run_snapshots_one_layout_and_its_own_queue_capacity() {
    let app = Config {
        current: Cell::new(0),
        layouts: [layout(2, 11), layout(3, 22)],
        capacities: [NonZeroUsize::MIN, NonZeroUsize::new(2).unwrap()],
        layout_reads: Cell::new(0),
        capacity_reads: Cell::new(0),
    };
    let (owner, mut outputs) = Configured::start(&app, TAG, stream::iter(["article"; 3]));
    assert_eq!((app.layout_reads.get(), app.capacity_reads.get()), (1, 1));
    let mut owner = pin!(owner);
    let mut first = pin!(outputs.take(outputs.ids().next().unwrap()).unwrap());
    let blocked = try_finish(pin!(owner.as_mut().wait())).expect_err("one slot");

    // The pending second key and the unread third key must both keep index 0.
    app.current.set(1);
    let (other, mut second) = Configured::start(&app, TAG, stream::iter(["article"; 2]));
    assert_eq!((outputs.ids().len(), second.ids().len()), (2, 3));
    app.current.set(0); // Change settings before the new run's first poll.
    assert!(matches!(
        ready(pin!(other).as_mut().wait()),
        Some(RouteOutcome::Exhausted)
    ));
    let mut both = pin!(second.take(second.ids().nth(1).unwrap()).unwrap());
    for _ in 0..2 {
        assert_eq!(ready(both.next()), Some("article"));
    }
    assert!(ready(both.next()).is_none());
    app.current.set(1);
    blocked.assert_triggered_by(|| assert_eq!(ready(first.next()), Some("article")));
    let last = try_finish(pin!(owner.as_mut().wait())).expect_err("still one slot");
    last.assert_triggered_by(|| assert_eq!(ready(first.next()), Some("article")));
    assert!(matches!(
        ready(owner.as_mut().wait()),
        Some(RouteOutcome::Exhausted)
    ));
    assert_eq!(ready(first.next()), Some("article"));
    assert!(ready(first.next()).is_none());
    assert_eq!((app.layout_reads.get(), app.capacity_reads.get()), (2, 2));
}

#[cgp_impl(new Custom)]
impl Computer<Publish, &str> for Layout {
    type Output = usize;

    fn compute(&self, _: PhantomData<Publish>, key: &str) -> usize {
        match key {
            "alpha" => 1, // StableHash selects 0.
            "beta" => self.count.get(),
            "gamma" => usize::MAX,
            _ => unreachable!(),
        }
    }
}

#[test]
fn a_custom_index_is_checked_before_delivery_and_returns_the_original_item() {
    type CustomRoute = Partition<Articles, ByKey<ArticleId, Custom>>;
    for (ids, index) in [("ABC", 2), ("APC", usize::MAX)] {
        let (app, _resume) = App::new();
        let (feed, input) = app.feed(ids);
        let last_read = Cell::new(core::ptr::null());
        let mut input = pin!(input.inspect(|item| last_read.set(item.article.as_ptr())));
        {
            let (owner, mut outputs) = CustomRoute::start(&app, TAG, input.as_mut());
            let mut owner = pin!(owner);
            let Some(RouteOutcome::SelectionFailed { item, error }) = ready(owner.as_mut().wait())
            else {
                panic!("expected an invalid assignment");
            };
            assert_eq!(
                error,
                PartitionError::InvalidIndex {
                    index,
                    count: app.layout.count
                }
            );
            app.progress(&ids[..2], "");
            assert_eq!(item.article.as_ptr(), last_read.get());
            assert!(ready(owner.as_mut().wait()).is_none());
            let mut slots = outputs.ids().rev();
            drain(outputs.take(slots.next().unwrap()).unwrap(), "A");
            drain(outputs.take(slots.next().unwrap()).unwrap(), "");
            app.progress(&ids[..2], "A");
            drop(item);
            app.progress(&ids[..2], &ids[1..2]);
        }
        restart(&app, feed, input.as_mut());
        app.progress(ids, "C");
    }
}

#[test]
fn closing_all_partitions_during_extraction_preserves_the_error_or_refused_id() {
    for decision in [Err("no key"), Ok(())] {
        let (app, resume) = App::new();
        let (feed, input) = app.feed("PAGC");
        let mut input = pin!(input);
        {
            let (owner, mut outputs) = Revisions::start(&app, TAG, input.as_mut());
            let mut ids = outputs.ids();
            let zero = ids.next().unwrap();
            let work = outputs.take(zero).unwrap();
            let peer = outputs.take(ids.next().unwrap()).unwrap();
            let mut owner = pin!(owner);
            assert!(try_finish(pin!(owner.as_mut().wait())).is_err());
            work.close();
            peer.close();
            let held = try_finish(pin!(owner.as_mut().wait())).expect_err("key still pending");
            app.progress("PAG", "");
            held.assert_triggered_by(|| resume.try_send(decision).unwrap());
            let item = match (decision, ready(owner.as_mut().wait())) {
                (
                    Err("no key"),
                    Some(RouteOutcome::SelectionFailed {
                        item,
                        error: PartitionError::Extraction("no key"),
                    }),
                ) => item,
                (Ok(()), Some(RouteOutcome::DestinationClosed { item, destination })) => {
                    assert_eq!(destination, zero);
                    item
                }
                other => panic!("unexpected result: {other:?}"),
            };
            assert!(ready(owner.as_mut().wait()).is_none());
            assert_eq!(item.id, 'G');
            drain(work, "A");
            drain(peer, "P");
            app.progress("PAG", "AP");
            drop(item);
        }
        app.progress("PAG", "G");
        restart(&app, feed, input.as_mut());
        app.progress("PAGC", "C");
    }
}

#[test]
fn refusing_a_blocked_send_returns_b_and_only_drop_discards_a() {
    enum Retire {
        Close,
        DropReader,
        DropOutputs,
    }
    for retire in [Retire::Close, Retire::DropReader, Retire::DropOutputs] {
        let (app, _resume) = App::new();
        let (feed, input) = app.feed("PABC");
        let mut input = pin!(input);
        {
            let (owner, mut outputs) = Revisions::start(&app, TAG, input.as_mut());
            let mut ids = outputs.ids();
            let zero = ids.next().unwrap();
            let peer = outputs.take(ids.next().unwrap()).unwrap();
            let mut owner = pin!(owner);
            let blocked = try_finish(pin!(owner.as_mut().wait())).expect_err("B behind untaken A");
            app.progress("PAB", "");
            let mut retained = None;
            blocked.assert_triggered_by(|| match retire {
                Retire::Close => {
                    let work = outputs.take(zero).unwrap();
                    work.close();
                    retained = Some(work);
                }
                Retire::DropReader => drop(outputs.take(zero).unwrap()),
                Retire::DropOutputs => drop(outputs),
            });
            app.progress("PAB", if retained.is_some() { "" } else { "A" });
            let Some(RouteOutcome::DestinationClosed { item, destination }) =
                ready(owner.as_mut().wait())
            else {
                panic!("expected B to be refused");
            };
            assert_eq!((item.id, destination), ('B', zero));
            if let Some(reader) = retained {
                drain(reader, "A");
                app.progress("PAB", "A");
            }
            drain(peer, "P");
            app.progress("PAB", "P");
            drop(item);
            assert!(ready(owner.as_mut().wait()).is_none());
        }
        app.progress("PAB", "B");
        restart(&app, feed, input.as_mut());
        app.progress("PABC", "C");
    }
}

#[test]
fn stopping_during_assignment_or_a_blocked_send_releases_only_the_held_revision() {
    for stop in [Stop::Cancel, Stop::DropOwner] {
        for (paths, close) in [
            ("PABC", false),
            ("PABC", true),
            ("PAGC", false),
            ("PAGC", true),
        ] {
            let (app, _resume) = App::new();
            let (feed, input) = app.feed(paths);
            let mut input = pin!(input);
            let (owner, mut outputs) = Revisions::start(&app, TAG, input.as_mut());
            let mut ids = outputs.ids();
            let work = outputs.take(ids.next().unwrap()).unwrap();
            let peer = outputs.take(ids.next().unwrap()).unwrap();
            let mut owner = Box::pin(owner);
            assert!(try_finish(pin!(owner.as_mut().wait())).is_err());
            if close {
                work.close();
                peer.close();
            }
            app.progress(&paths[..3], "");
            stop.check(owner, || {
                app.progress(&paths[..3], &paths[2..3]);
                drain(work, "A");
                drain(peer, "P");
                app.progress(&paths[..3], "AP");
            });
            restart(&app, feed, input.as_mut());
            app.progress(paths, "C");
        }
    }
}

#[test]
fn accepting_b_before_shutdown_keeps_it_with_the_reader() {
    for stop in [Stop::Cancel, Stop::DropOwner] {
        let (app, _resume) = App::new();
        let (feed, input) = app.feed("PAB");
        let mut input = pin!(input);
        let (owner, mut outputs) = Revisions::start(&app, TAG, input.as_mut());
        let mut ids = outputs.ids();
        let zero = ids.next().unwrap();
        let peer = outputs.take(ids.next().unwrap()).unwrap();
        let mut owner = Box::pin(owner);
        let blocked = try_finish(pin!(owner.as_mut().wait())).expect_err("B behind A");
        let mut work = pin!(outputs.take(zero).unwrap());
        blocked.assert_triggered_by(|| assert_eq!(ready(work.next()).unwrap().id, 'A'));
        assert!(try_finish(pin!(owner.as_mut().wait())).is_err());
        app.progress("PAB", "A");
        feed.try_send(app.revision('C')).unwrap();
        stop.check(owner, || {
            assert_eq!(ready(work.next()).unwrap().id, 'B');
            assert!(ready(work.next()).is_none());
            drain(peer, "P");
            app.progress("PAB", "BP");
        });
        restart(&app, feed, input.as_mut());
        app.progress("PABC", "C");
    }
}

#[test]
fn a_borrowed_stage_key_and_input_do_not_require_static_lifetimes() {
    fn run<'a>(app: &App, key: &'a str) {
        type Borrowed<'b> = Partition<&'b str, ByKey<ReturnInput, StableHash>>;
        let (owner, mut outputs) = Borrowed::<'a>::start(app, TAG, stream::once(key));
        let mut reader = pin!(outputs.take(outputs.ids().next().unwrap()).unwrap());
        assert!(matches!(
            ready(pin!(owner).as_mut().wait()),
            Some(RouteOutcome::Exhausted)
        ));
        assert!(core::ptr::eq(ready(reader.next()).unwrap(), key));
    }
    let (app, _resume) = App::new();
    run(&app, &String::from("article"));
}

#[test]
fn stopping_before_the_first_poll_leaves_the_first_revision_for_restart() {
    for stop in [Stop::Cancel, Stop::DropOwner] {
        let (app, _resume) = App::new();
        let (feed, input) = app.feed("C");
        let mut input = pin!(input);
        let (owner, mut outputs) = Revisions::start(&app, TAG, input.as_mut());
        stop.check(Box::pin(owner), || {
            for id in outputs.ids() {
                drain(outputs.take(id).unwrap(), "");
            }
            app.progress("", "");
        });
        restart(&app, feed, input.as_mut());
        app.progress("C", "C");
    }
}

#[cgp_impl(new PublishAll)]
impl HandlerRef<Publish, Revision> for App {
    type Output = Inbox;

    async fn handle_ref(
        &self,
        _: PhantomData<Publish>,
        _: &Revision,
    ) -> Result<Inbox, &'static str> {
        Ok(Inbox::Accepted)
    }
}

#[test]
fn refusal_leaves_the_next_published_revision_with_the_lent_receiver() {
    use futures_lite::future::zip;

    let (app, _resume) = App::new();
    let (feed, input) = app.feed("PABC");
    let (route, mut desks) = Route::<PublishAll>::start(&app, TAG, input);
    let mut route = pin!(route);
    let mut published = pin!(desks.take(Inbox::Accepted).unwrap());
    {
        let (owner, mut outputs) = Revisions::start(&app, TAG, published.as_mut());
        let mut ids = outputs.ids();
        let zero = ids.next().unwrap();
        let full = outputs.take(zero).unwrap();
        let peer = outputs.take(ids.next().unwrap()).unwrap();
        let mut owner = pin!(owner);
        let blocked = try_finish(pin!(zip(route.as_mut().wait(), owner.as_mut().wait())))
            .expect_err("open publisher, B waiting behind A");
        assert_eq!(*app.reads.borrow(), "PABC");
        assert_eq!(*app.calls.borrow(), "PAB");
        blocked.assert_triggered_by(|| full.close());
        let Some(RouteOutcome::DestinationClosed { item, destination }) =
            ready(owner.as_mut().wait())
        else {
            panic!("expected B back");
        };
        assert_eq!((item.id, destination), ('B', zero));
        drain(full, "A");
        drain(peer, "P");
        drop(item);
    }
    drop(feed);
    let (owner, mut outputs) = Revisions::start(&app, TAG, published.as_mut());
    let mut owner = pin!(owner);
    let both = zip(route.as_mut().wait(), owner.as_mut().wait());
    assert!(matches!(
        try_finish(pin!(both)),
        Ok((Some(RouteOutcome::Exhausted), Some(RouteOutcome::Exhausted)))
    ));
    let mut ids = outputs.ids();
    drain(outputs.take(ids.next().unwrap()).unwrap(), "C");
    drain(outputs.take(ids.next().unwrap()).unwrap(), "");
    app.progress("PABC", "APBC");
}
