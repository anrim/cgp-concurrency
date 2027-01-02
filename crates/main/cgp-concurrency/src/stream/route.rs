use alloc::vec::Vec;
use core::convert::identity;
use core::mem::{Discriminant, discriminant};
use core::num::NonZeroUsize;
use core::pin::{Pin, pin};
use core::task::{Context, Poll};

use async_channel::{Receiver, Sender, bounded};
use cgp::field::impls::UseField;
use cgp::field::traits::{FieldGetter, FromVariant, HasFields};
use cgp::field::types::{Either, Field, Nil, Void};
use cgp::prelude::*;
use cgp_handler::{Computer, ComputerComponent, HandlerRef};
use futures_util::future::{FusedFuture, FutureExt, MaybeDone, lazy, maybe_done};
use futures_util::{Stream, StreamExt, TryStreamExt};
use pin_project_lite::pin_project;

use super::connection::discard_queued;
use super::{AttachStream, Calls};

/// Select one named output per item with a borrowed [`HandlerRef`].
///
/// [`StartRoute::start`] reads the application's `route_capacity: NonZeroUsize`
/// once and gives each variant that many slots. Override the field with a
/// [`FieldGetter`] keyed by the route type. The selector returns a nonempty
/// enum deriving `HasFields` and `FromVariant` with unit or [`Nil`] variants.
///
/// Poll [`RouteOwner::wait`] alongside the receivers. Selection runs on the
/// caller. A full destination pauses intake with one item waiting, even
/// if its receiver is still in [`RouteOutputs`]. Reading from that receiver
/// frees a slot for the waiting item without another policy call. Other
/// readers can keep draining their queues.
///
/// A selection error stops the route and returns the original item and
/// error together. If a receiver refuses a send, the owner returns the
/// item and its original destination in [`RouteOutcome::DestinationClosed`].
/// Closing one receiver leaves its peers usable. Closing or dropping the
/// last receiver wakes an idle owner and returns [`RouteOutcome::OutputsClosed`]
/// before another read. Readers that close can still drain accepted items.
///
/// If the last receiver closes during an input poll, the result of that
/// poll stands. EOF means [`RouteOutcome::Exhausted`]. A yielded item still
/// gets one decision, even if the selector suspends. The owner returns the
/// item with its selection error or the destination that refused it.
/// To stop a suspended selection or blocked send, drop the pending wait
/// and call [`RouteOwner::request_cancel`]. This releases the held item
/// immediately. Readers keep every item their queues already accepted.
///
/// To resume after an early stop, pin the input outside the run and
/// pass `files.as_mut()` to [`StartRoute::start`]. Let the owner
/// go out of scope, then lend the same stream to a fresh run. It starts at
/// the next unread item. Retrying the rejected item is up to the caller.
/// An upstream adapter may already have read ahead from its own source.
///
/// With panic unwinding enabled, let the owner drop as the selector
/// unwinds on the caller. This releases the held item and closes the
/// senders. Readers can drain accepted items. A panic produces no outcome.
///
/// When the feed closes, keep polling the owner and readers. The owner
/// finishes the pending send and routes buffered input before reporting
/// [`RouteOutcome::Exhausted`]. Readers can still drain accepted items in
/// arrival order after that outcome.
///
/// ```rust
#[doc = include_str!("../../examples/route_files.rs")]
/// ```
///
/// # Route by event variant
///
/// When several variants carry the same type, `MatchWithFieldHandlersRef`
/// passes the selected arm a `Field` containing the variant name and a
/// borrowed payload. The receiver gets the original event. The application
/// uses `cgp-dispatch` alongside the borrowed handler adapters.
///
/// ```rust
#[doc = include_str!("../../examples/route_events.rs")]
/// ```
///
/// The matcher needs a provider for every variant. Handling only `Build`
/// and `Test` leaves `Publish` uncovered even if the feed starts with `Build`.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::field::types::Field;
/// # use cgp::prelude::*;
/// # use cgp_concurrency::prelude::*;
/// # use cgp_dispatch::MatchWithFieldHandlersRef;
/// # use cgp_handler::{Computer, PromoteRef};
/// # use cgp_handler_extra::borrowed::{Promote, PromoteAsync};
/// # #[derive(HasField)] struct App { route_capacity: core::num::NonZeroUsize }
/// # impl HasErrorType for App { type Error = (); }
/// # struct Release;
/// # struct Revision;
/// # #[derive(HasFields, FromVariant)] enum Destination { Builders, Testers, Registry }
/// #[derive(CgpData)]
/// enum Event { Build(Revision), Test(Revision), Publish(Revision) }
/// type BorrowedVariant<C> = PromoteRef<MatchWithFieldHandlersRef<C>>;
/// fn incomplete<P>(app: &App)
/// where
///     for<'a> P: Computer<App, Release, Field<Symbol!("Build"), &'a Revision>, Output = Destination>
///         + Computer<App, Release, Field<Symbol!("Test"), &'a Revision>, Output = Destination>,
/// {
///     let _ = Route::<PromoteAsync<Promote<BorrowedVariant<P>>>>::start(
///         app, PhantomData::<Release>, stream::once(Event::Build(Revision)));
/// }
/// ```
///
/// # Setup requirements
///
/// The default capacity getter requires a `route_capacity: NonZeroUsize` field.
/// CGP checks this when preparing the route, before it sees a stream.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_concurrency::prelude::*;
/// # use cgp_handler::Computer;
/// struct App;
/// fn prepare<P>(app: &App) {
///     let _ = <Route<P> as Computer<&App, (), ()>>::compute(&app, PhantomData, ());
/// }
/// ```
///
/// # Destination requirements
///
/// A predicate can implement `HandlerRef`, but a route needs a destination enum.
///
/// ```compile_fail,E0599
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_concurrency::prelude::*;
/// # use cgp_handler::HandlerRef;
/// # #[derive(HasField)] struct App { route_capacity: core::num::NonZeroUsize }
/// # impl HasErrorType for App { type Error = (); }
/// fn predicate<P: HandlerRef<App, (), (), Output = bool>>(app: &App) {
///     let _ = Route::<P>::start(app, PhantomData::<()>, stream::once(()));
/// }
/// ```
///
/// The destination set cannot be empty.
///
/// ```compile_fail,E0599
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_concurrency::prelude::*;
/// # use cgp_handler::HandlerRef;
/// # #[derive(HasField)] struct App { route_capacity: core::num::NonZeroUsize }
/// # impl HasErrorType for App { type Error = (); }
/// #[derive(HasFields, FromVariant)]
/// enum Empty {}
/// fn invalid<P: HandlerRef<App, (), (), Output = Empty>>(app: &App) {
///     let _ = Route::<P>::start(app, PhantomData::<()>, stream::once(()));
/// }
/// ```
///
/// A variant names a queue. Its payload cannot carry application data.
///
/// ```compile_fail,E0599
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_concurrency::prelude::*;
/// # use cgp_handler::HandlerRef;
/// # #[derive(HasField)] struct App { route_capacity: core::num::NonZeroUsize }
/// # impl HasErrorType for App { type Error = (); }
/// #[derive(HasFields, FromVariant)]
/// enum Format { Text, Markdown(u8) }
/// fn invalid<P: HandlerRef<App, (), (), Output = Format>>(app: &App) {
///     let _ = Route::<P>::start(app, PhantomData::<()>, stream::once(()));
/// }
/// ```
///
/// A guard in a native selector still needs a fallback for other paths.
///
/// ```compile_fail,E0004
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_concurrency::prelude::*;
/// # use cgp_handler::{ComputerRef, ComputerRefComponent};
/// # use cgp_handler_extra::borrowed::{Promote, PromoteAsync};
/// # #[derive(HasField)] struct App { route_capacity: core::num::NonZeroUsize }
/// # impl HasErrorType for App { type Error = (); }
/// #[derive(HasFields, FromVariant)]
/// enum Format { Text, Markdown }
/// #[cgp_impl(new Classify)]
/// impl ComputerRef<(), String> for App {
///     type Output = Format;
///     fn compute_ref(&self, _: PhantomData<()>, path: &String) -> Format {
///         match path.as_str() {
///             p if p.ends_with(".md") => Format::Markdown,
///         }
///     }
/// }
/// # let app = App { route_capacity: core::num::NonZeroUsize::MIN };
/// # let _ = Route::<PromoteAsync<Promote<Classify>>>::start(
/// #     &app, PhantomData::<()>, stream::once(String::from("a.md")));
/// ```
pub struct Route<Selector, Capacity = UseField<Symbol!("route_capacity")>>(
    PhantomData<(Selector, Capacity)>,
);

/// A route with its capacity fixed, before the input is attached.
pub struct PreparedRoute<'a, App, Previous, Selector> {
    app: &'a App,
    previous: Previous,
    capacity: NonZeroUsize,
    selector: PhantomData<fn() -> Selector>,
}

#[cgp_impl(Route<Selector, Capacity>)]
impl<'a, App, Code, Previous, Selector, Capacity> Computer<Code, Previous> for &'a App
where
    Capacity: FieldGetter<App, Route<Selector, Capacity>, Value = NonZeroUsize>,
{
    type Output = PreparedRoute<'a, App, Previous, Selector>;

    fn compute(&self, _: PhantomData<Code>, previous: Previous) -> Self::Output {
        PreparedRoute {
            app: self,
            previous,
            capacity: *Capacity::get_field(self, PhantomData),
            selector: PhantomData,
        }
    }
}

/// Prepare a [`Route`] or [`super::Partition`] and allocate dedicated output queues.
///
/// Call `start` on a standalone stage or a `PipeHandlers` chain ending in one.
/// The selector borrows the complete item yielded by its predecessor, including
/// either variant of a map's `Result`. To resume after an early exit, lend the
/// prepared stream. Dropping an embedded map can discard prefetched items.
/// To observe an upstream task failure, start the [`super::Queue`] separately,
/// lend its stream and check its own [`wait`](super::Connection::wait).
///
/// # Route approved revisions by article
///
/// Lend one named receiver to a partition. Drive both owners alongside the
/// final readers so either stage can make progress when the other is full.
///
/// HyperShell rewrites string literals. When adapting this policy, define
/// aliases such as `type Review = SendTo<Symbol!("Review")>;` outside
/// `hypershell!` and use the aliases in the arms.
///
/// ```rust
#[doc = include_str!("../../examples/publish_revisions.rs")]
/// ```
///
/// # Selector requirements
///
/// Use the selector's code tag and input type.
///
/// ```compile_fail,E0308
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_concurrency::prelude::*;
/// # use cgp_handler::HandlerRef;
/// # #[derive(HasField)] struct App { route_capacity: core::num::NonZeroUsize }
/// # impl HasErrorType for App { type Error = (); }
/// # #[derive(HasFields, FromVariant)] enum Format { Markdown, Text }
/// struct Read;
/// struct Write;
/// fn wrong_tag<P: HandlerRef<App, Read, String, Output = Format>>(app: &App) {
///     let _ = Route::<P>::start(app, PhantomData::<Write>, stream::once(String::new()));
/// }
/// ```
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_concurrency::prelude::*;
/// # use cgp_handler::HandlerRef;
/// # #[derive(HasField)] struct App { route_capacity: core::num::NonZeroUsize }
/// # impl HasErrorType for App { type Error = (); }
/// # #[derive(HasFields, FromVariant)] enum Format { Markdown, Text }
/// fn wrong_item<P: HandlerRef<App, (), String, Output = Format>>(app: &App) {
///     let _ = Route::<P>::start(app, PhantomData::<()>, stream::once(42u32));
/// }
/// ```
///
/// Selection runs on the caller. A preceding worker map still needs a
/// transferable input. This pipeline accepts an `Arc<String>` on a worker.
/// Keep `Rc<String>` on an inline or local executor.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use std::rc::Rc;
/// # use core::num::NonZeroUsize;
/// # use cgp::field::traits::HasField;
/// # use cgp::prelude::*;
/// # use cgp_concurrency::prelude::*;
/// # use cgp_handler::{HandlerRef, PipeHandlers};
///
/// # #[derive(HasFields, FromVariant)]
/// # enum Desk { Review }
///
/// fn run<App, Select>(app: &App, revision: Rc<String>)
/// where
///     App: HasAsyncExecutor<Executor = WorkerExecution> + HasErrorType<Error = ()>
///         + CanSpawnTask + CanRaiseError<TaskFailure> + Clone + Send + Sync + 'static
///         + HasField<Symbol!("map_limit"), Value = NonZeroUsize>
///         + HasField<Symbol!("route_capacity"), Value = NonZeroUsize>,
///     Select: HandlerRef<App, (), Result<Rc<String>, ()>, Output = Desk>,
/// {
///     type Pipeline<P> = PipeHandlers<Product![Map<ReturnInput>, Route<P>]>;
///     let _ = <Pipeline<Select> as StartRoute<'_, App, (), _>>::start(
///         app, PhantomData::<()>, stream::once(revision));
/// }
/// ```
pub trait StartRoute<'a, App: 'a, Code, S: Stream, Mode = (), Via = ()> {
    /// The terminal result of driving this route.
    type Outcome;
    /// The collection of receivers for this run.
    type Outputs;

    /// Prepare once now. Attach the source on the first poll of [`RouteOwner::wait`]
    /// unless every output has already closed.
    fn start(
        app: &'a App,
        tag: PhantomData<Code>,
        source: S,
    ) -> (
        RouteOwner<impl Future<Output = Self::Outcome>>,
        Self::Outputs,
    );
}

impl<'a, App: 'a, Code, S, Pipeline, Plan, Outcome, Outputs, Mode, Via>
    StartRoute<'a, App, Code, S, Mode, Via> for Pipeline
where
    S: Stream,
    Pipeline: Computer<&'a App, Code, (), Output = Plan>,
    Plan: StartPrepared<Code, S, Mode, Via, Outcome = Outcome, Outputs = Outputs>,
{
    type Outcome = Outcome;
    type Outputs = Outputs;

    fn start(
        app: &'a App,
        tag: PhantomData<Code>,
        source: S,
    ) -> (RouteOwner<impl Future<Output = Outcome>>, Outputs) {
        Self::compute(&app, tag, ()).start_prepared(tag, source)
    }
}

// Dispatch on the terminal plan, including when a pipe produced it.
pub(super) trait StartPrepared<Code, S, Mode, Via> {
    type Outcome;
    type Outputs;

    fn start_prepared(
        self,
        tag: PhantomData<Code>,
        source: S,
    ) -> (
        RouteOwner<impl Future<Output = Self::Outcome>>,
        Self::Outputs,
    );
}

impl<App, Code, S, Previous, Selector, Head, Tail, Mode, Via> StartPrepared<Code, S, Mode, Via>
    for PreparedRoute<'_, App, Previous, Selector>
where
    App: HasErrorType,
    S: Stream,
    Previous: AttachStream<S, Mode, Via>,
    Selector: HandlerRef<App, Code, Previous::Item, Output: HasFields<Fields = Either<Head, Tail>>>,
    Either<Head, Tail>: Variants<Selector::Output>,
{
    type Outcome = RouteOutcome<Previous::Item, Selector::Output, App::Error>;
    type Outputs = RouteOutputs<Previous::Item, Selector::Output>;

    fn start_prepared(
        self,
        tag: PhantomData<Code>,
        source: S,
    ) -> (
        RouteOwner<impl Future<Output = Self::Outcome>>,
        Self::Outputs,
    ) {
        let mut senders = Vec::new();
        let mut receivers = Vec::new();
        Either::<Head, Tail>::visit(&mut |destination| {
            let key = discriminant(&destination);
            let (sender, receiver) = output(self.capacity);
            senders.push((key, sender));
            receivers.push((key, receiver));
        });
        let owner = drive(
            move || self.previous.attach(source),
            senders,
            async move |item| Selector::handle_ref(self.app, tag, item).await,
            variant_index,
        );
        (owner, RouteOutputs { receivers })
    }
}

pub(super) fn output<Item>(capacity: NonZeroUsize) -> (Sender<Item>, RouteReceiver<Item>) {
    let (sender, receiver) = bounded(capacity.get());
    (sender, RouteReceiver { receiver })
}

pub(super) fn drive<S: Stream, Key, Destination, Error>(
    attach: impl FnOnce() -> S,
    senders: Vec<(Key, Sender<S::Item>)>,
    select: impl AsyncFn(&S::Item) -> Result<Destination, Error>,
    index: impl Fn(&[(Key, Sender<S::Item>)], &Destination) -> Option<usize>,
) -> RouteOwner<impl Future<Output = RouteOutcome<S::Item, Destination, Error>>> {
    let driver = async move {
        // Closure is permanent. One listener at a time covers any close order.
        let closed = pin!(async {
            for (_, sender) in &senders {
                sender.closed().await;
            }
        });
        let input = pin!(lazy(move |_| attach()).flatten_stream());
        // Guard intake only. A yielded item still owns its selection and send.
        let mut intake = input.take_until(closed);
        let result = Calls(&select, |select, item| {
            deliver(select, item, &senders, &index)
        })
        .attach(&mut intake)
        .then(identity)
        .try_collect::<()>()
        .await;
        match result {
            Err(outcome) => outcome,
            Ok(()) if intake.take_result().is_some() => RouteOutcome::OutputsClosed,
            Ok(()) => RouteOutcome::Exhausted,
        }
    };
    RouteOwner {
        driver: maybe_done(driver),
    }
}

// Only the tail may be empty. The outer Either bound rules out an empty enum.
trait Variants<D> {
    fn visit(add: &mut impl FnMut(D));
}

impl<D> Variants<D> for Void {
    fn visit(_: &mut impl FnMut(D)) {}
}

impl<D, Tag, Tail> Variants<D> for Either<Field<Tag, Nil>, Tail>
where
    D: FromVariant<Tag, Value = Nil>,
    Tail: Variants<D>,
{
    fn visit(add: &mut impl FnMut(D)) {
        add(D::from_variant(PhantomData, Nil));
        Tail::visit(add);
    }
}

type Slot<D, T> = (Discriminant<D>, T);

// Each side resolves names independently. Taking a receiver can reorder
// the remaining readers, but never changes the sender for that variant.
fn variant_index<D, T>(slots: &[Slot<D, T>], destination: &D) -> Option<usize> {
    let key = discriminant(destination);
    slots.iter().position(|(variant, _)| *variant == key)
}

async fn deliver<Item, Key, Destination, Error>(
    select: &impl AsyncFn(&Item) -> Result<Destination, Error>,
    item: Item,
    senders: &[(Key, Sender<Item>)],
    index: &impl Fn(&[(Key, Sender<Item>)], &Destination) -> Option<usize>,
) -> Result<(), RouteOutcome<Item, Destination, Error>> {
    let destination = match select(&item).await {
        Ok(destination) => destination,
        Err(error) => return Err(RouteOutcome::SelectionFailed { item, error }),
    };
    let Some(index) = index(senders, &destination) else {
        return Err(RouteOutcome::DestinationClosed { item, destination });
    };
    let (_, sender) = &senders[index];
    sender
        .send(item)
        .await
        .map_err(|error| RouteOutcome::DestinationClosed {
            item: error.into_inner(),
            destination,
        })
}

/// The reason a [`Route`] or [`super::Partition`] stopped.
/// Already delivered items remain with their readers.
#[derive(Debug)]
pub enum RouteOutcome<Item, Destination, Error> {
    /// The input ended and every item was accepted. Readers may still have queued items.
    Exhausted,
    /// Every output closed or was dropped before the next input poll.
    OutputsClosed,
    /// Selection failed before sending the item.
    SelectionFailed {
        /// The exact item borrowed by the selector.
        item: Item,
        /// The application's selection error or a [`super::PartitionError`].
        error: Error,
    },
    /// The selected receiver refused the item.
    DestinationClosed {
        /// The unsent item.
        item: Item,
        /// The selected variant or checked [`super::PartitionId`].
        destination: Destination,
    },
    /// The caller stopped the route before the driver recorded another outcome.
    Cancelled,
}

pin_project! {
    /// Drives selection and delivery. Dropping the owner releases the pending
    /// item and any uncollected outcome, and closes all sending endpoints.
    #[must_use = "poll wait alongside the route receivers to drive delivery"]
    pub struct RouteOwner<F: Future> {
        #[pin]
        driver: MaybeDone<F>,
    }
}

impl<F: Future> RouteOwner<F> {
    /// Drive the route to completion. Return its outcome once, then `None`.
    /// Dropping a pending wait leaves the driver in place for another wait.
    pub async fn wait(self: Pin<&mut Self>) -> Option<F::Output> {
        let mut driver = self.project().driver;
        if !driver.is_terminated() {
            driver.as_mut().await;
        }
        driver.take_output()
    }
}

impl<F, Item, Destination, Error> RouteOwner<F>
where
    F: Future<Output = RouteOutcome<Item, Destination, Error>>,
{
    /// Stop the route immediately, even before its first poll.
    ///
    /// Drop any pending [`wait`](Self::wait) first. Cancelling releases the
    /// pending selection or send and closes all senders before returning.
    /// Readers can drain accepted items before the next wait collects
    /// [`RouteOutcome::Cancelled`]. If a receiver closed between polls, the
    /// request wins until the driver observes the refusal. Later requests
    /// leave any recorded outcome intact, even after collection.
    pub fn request_cancel(self: Pin<&mut Self>) {
        let mut driver = self.project().driver;
        if !driver.is_terminated() {
            driver.set(MaybeDone::Done(RouteOutcome::Cancelled));
        }
    }
}

/// The receivers still available to take from one [`Route`].
///
/// Identically named variants from another enum cannot select these receivers.
///
/// ```compile_fail,E0308
/// # use cgp_concurrency::stream::RouteOutputs;
/// enum Input { Text }
/// enum Output { Text }
/// fn wrong_enum(outputs: &mut RouteOutputs<String, Output>) {
///     let _ = outputs.take(Input::Text);
/// }
/// ```
pub struct RouteOutputs<Item, Destination> {
    receivers: Vec<Slot<Destination, RouteReceiver<Item>>>,
}

impl<Item, Destination> RouteOutputs<Item, Destination> {
    /// Take this variant's receiver once. Until then its queue can fill and pause intake.
    /// Application equality is never consulted.
    pub fn take(&mut self, destination: Destination) -> Option<RouteReceiver<Item>> {
        let index = variant_index(&self.receivers, &destination)?;
        let (_, receiver) = self.receivers.swap_remove(index);
        Some(receiver)
    }
}

pin_project! {
    /// The single reader for one destination. Each read frees one queue slot.
    pub struct RouteReceiver<Item> {
        #[pin]
        receiver: Receiver<Item>,
    }

    impl<Item> PinnedDrop for RouteReceiver<Item> {
        fn drop(this: Pin<&mut Self>) {
            discard_queued(&this.receiver);
        }
    }
}

impl<Item> RouteReceiver<Item> {
    /// Refuse new sends while keeping accepted items available to drain.
    pub fn close(&self) {
        self.receiver.close();
    }
}

impl<Item> Stream for RouteReceiver<Item> {
    type Item = Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Item>> {
        self.project().receiver.poll_next(cx)
    }
}

#[cfg(test)]
mod tests {
    use alloc::rc::Rc;

    use cgp_handler::HandlerRefComponent;

    use super::*;

    #[track_caller]
    fn ready<F: Future>(future: F) -> F::Output {
        future.now_or_never().expect("expected an immediate result")
    }

    #[derive(HasField)]
    struct App {
        route_capacity: NonZeroUsize,
    }

    impl HasErrorType for App {
        type Error = ();
    }

    #[derive(HasFields, FromVariant)]
    enum Lane {
        Work,
    }

    #[cgp_impl(new Pick)]
    impl HandlerRef<(), Rc<char>> for App {
        type Output = Lane;

        async fn handle_ref(&self, _: PhantomData<()>, _: &Rc<char>) -> Result<Lane, ()> {
            Ok(Lane::Work)
        }
    }

    #[test]
    fn a_recorded_refusal_survives_cancellation_until_collection_or_owner_drop() {
        let app = App {
            route_capacity: NonZeroUsize::MIN,
        };
        for collect in [false, true] {
            let b = Rc::new('B');
            let mut input = crate::stream::iter([Rc::new('A'), b.clone(), Rc::new('C')]);
            {
                let (owner, mut outputs) = Route::<Pick>::start(&app, PhantomData, &mut input);
                let mut reader = pin!(outputs.take(Lane::Work).unwrap());
                let mut owner = pin!(owner);
                assert!(owner.as_mut().wait().now_or_never().is_none());
                reader.close();
                // Public wait records and collects in the same poll. Stop between them.
                ready(owner.as_mut().project().driver);
                owner.as_mut().request_cancel();
                assert_eq!(Rc::strong_count(&b), 2);
                if collect {
                    let Some(RouteOutcome::DestinationClosed {
                        item,
                        destination: Lane::Work,
                    }) = ready(owner.as_mut().wait())
                    else {
                        panic!("expected the recorded refusal")
                    };
                    assert!(Rc::ptr_eq(&item, &b));
                    assert!(ready(owner.as_mut().wait()).is_none());
                }
                assert_eq!(*ready(reader.next()).unwrap(), 'A');
                assert!(ready(reader.next()).is_none());
            }
            assert_eq!(Rc::strong_count(&b), 1);
            assert_eq!(*ready(input.next()).unwrap(), 'C');
        }
    }
}
