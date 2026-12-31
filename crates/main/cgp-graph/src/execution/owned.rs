//! Bind each job once when the stream attaches. Each request gets its
//! own job limit and failure state.
#![expect(
    clippy::needless_lifetimes,
    reason = "the generated CGP marker omits the prepared stage borrowing App"
)]

use core::future::{Ready, ready};
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::{Context, Poll};

use async_channel::{Receiver, Sender, bounded};
use async_lock::Semaphore;
use cgp::base::types::{Cons, Nil};
use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_concurrency::runtime::{CancellationToken, Cancelled};
use cgp_concurrency::stream::forward::{ForwardResults, PrepareDirect};
use cgp_concurrency::stream::{AttachStream, CooperativeReads, Drain, Forwarded, Stream};
use cgp_concurrency::{BindHandler, StreamPipeline};
use cgp_handler::{Computer, ComputerComponent, Handler, HandlerComponent};
use futures_util::future::{Join as Joined, Map, join};
use futures_util::stream::{Once, once};
use futures_util::{FutureExt, StreamExt};

use super::alloc;
use crate::DagHandlers;
use crate::dependencies::{CheckedJob, Here, Join, Moved, Single, There, Unused, Wiring};
use crate::topology::Topology;

mod worker;

type NonEmpty<First, Tail, Edges, Positions, Bindings, Name = ()> =
    DagHandlers<Topology<Cons<First, Tail>, Edges, Positions, Name>, Bindings>;

// A single job needs no max_parallelism field on the application.
trait JobLimit<App> {
    fn limit(app: &App) -> NonZeroUsize;
}

impl<App> JobLimit<App> for Nil {
    fn limit(_: &App) -> NonZeroUsize {
        NonZeroUsize::MIN
    }
}

impl<App, Head, Tail> JobLimit<App> for Cons<Head, Tail>
where
    App: HasField<Symbol!("max_parallelism"), Value = NonZeroUsize>,
{
    fn limit(app: &App) -> NonZeroUsize {
        *App::get_field(app, PhantomData::<Symbol!("max_parallelism")>)
    }
}

// The graph identifies inputs by position. Moving a result leaves () in
// its place so later jobs can still find their inputs.
pub trait PullOne<Path> {
    type Value;
    type Rest;
    type Read: Future<Output = Option<Self::Value>>;
    fn pull_one(self) -> (Self::Read, Self::Rest);
}

pin_project_lite::pin_project! {
    pub struct ReadSlot<Value> {
        #[pin]
        input: Receiver<Option<Value>>,
    }
}

impl<Value> Future for ReadSlot<Value> {
    type Output = Option<Value>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project()
            .input
            .poll_next(cx)
            .map(|value| value.expect("attached producer"))
    }
}

impl<Value, Rest> PullOne<Here> for Cons<Receiver<Option<Value>>, Rest> {
    type Value = Value;
    type Rest = Cons<(), Rest>;
    type Read = ReadSlot<Value>;

    fn pull_one(self) -> (Self::Read, Self::Rest) {
        (ReadSlot { input: self.0 }, Cons((), self.1))
    }
}

impl<Head, Tail: PullOne<Path>, Path> PullOne<There<Path>> for Cons<Head, Tail> {
    type Value = Tail::Value;
    type Rest = Cons<Head, Tail::Rest>;
    type Read = Tail::Read;

    fn pull_one(self) -> (Self::Read, Self::Rest) {
        let (value, rest) = self.1.pull_one();
        (value, Cons(self.0, rest))
    }
}

// Give the original request to the last root so a single root needs no Clone.
pub struct Roots<Input, Uses>(Input, PhantomData<fn() -> Uses>);

impl<Input> PullOne<Here> for Roots<Input, Moved<Unused>> {
    type Value = Input;
    type Rest = Nil;
    type Read = Ready<Option<Input>>;

    fn pull_one(self) -> (Self::Read, Nil) {
        (ready(Some(self.0)), Nil)
    }
}

impl<Input: Clone, N> PullOne<Here> for Roots<Input, Moved<Moved<N>>> {
    type Value = Input;
    type Rest = Roots<Input, Moved<N>>;
    type Read = Ready<Option<Input>>;

    fn pull_one(self) -> (Self::Read, Self::Rest) {
        (ready(Some(self.0.clone())), Roots(self.0, PhantomData))
    }
}

// Name the pending reads so worker branches can check Send on the exact
// inputs in flight. Inline and local branches can still borrow their inputs.
pub trait Pull<Input, Path> {
    type Rest;
    type Read: Future<Output = Option<Input>>;
    fn pull(self) -> (Self::Read, Self::Rest);
}

impl<S: PullOne<Path, Value = Input>, Input, Path> Pull<Input, Single<Path>> for S {
    type Rest = S::Rest;
    type Read = S::Read;
    fn pull(self) -> (Self::Read, Self::Rest) {
        self.pull_one()
    }
}

impl<S> Pull<Nil, Join<Nil>> for S {
    type Rest = S;
    type Read = Ready<Option<Nil>>;
    fn pull(self) -> (Self::Read, S) {
        (ready(Some(Nil)), self)
    }
}

impl<S, Head, Rest, Path, Tail> Pull<Cons<Head, Rest>, Join<Cons<Path, Tail>>> for S
where
    S: PullOne<Path, Value = Head>,
    S::Rest: Pull<Rest, Join<Tail>>,
{
    type Rest = <S::Rest as Pull<Rest, Join<Tail>>>::Rest;
    type Read = Map<
        Joined<S::Read, <S::Rest as Pull<Rest, Join<Tail>>>::Read>,
        fn((Option<Head>, Option<Rest>)) -> Option<Cons<Head, Rest>>,
    >;

    fn pull(self) -> (Self::Read, Self::Rest) {
        let (head, rest) = self.pull_one();
        let (tail, rest) = rest.pull();
        // Drain both sides, even on failure, before the next request.
        (
            join(head, tail).map(|(head, tail)| Some(Cons(head?, tail?))),
            rest,
        )
    }
}

// A producer sends one message per request. None tells its consumer to
// skip this request. Jobs with no consumer need no channel.
pub trait Store<Value> {
    type Slot: Clone;
    fn connect() -> (Self::Slot, Option<Sender<Option<Value>>>);
}

impl<Value> Store<Value> for Unused {
    type Slot = ();
    fn connect() -> ((), Option<Sender<Option<Value>>>) {
        ((), None)
    }
}

impl<Value> Store<Value> for Moved<Unused> {
    type Slot = Receiver<Option<Value>>;
    fn connect() -> (Self::Slot, Option<Sender<Option<Value>>>) {
        let (send, receive) = bounded(1);
        (receive, Some(send))
    }
}

pub struct Request<'a> {
    slots: Semaphore,
    token: &'a CancellationToken,
    failed: AtomicBool,
}

impl Request<'_> {
    fn stopped(&self) -> bool {
        self.failed.load(Ordering::Relaxed) || self.token.is_cancelled()
    }

    async fn dispatch<Input, Output, Error, F: Future<Output = Result<Output, Error>>>(
        &self,
        inputs: impl Future<Output = Option<Input>>,
        call: impl FnOnce(Input) -> F,
    ) -> Result<Option<Output>, Error> {
        let Some(input) = inputs.await else {
            return Ok(None);
        };
        if self.stopped() {
            return Ok(None);
        }
        // Waiting for inputs costs no slot. A peer can fail or the caller
        // can cancel while this job waits for capacity.
        let _slot = self.slots.acquire().await;
        if self.stopped() {
            return Ok(None);
        }
        let result = call(input).await;
        // A peer may have failed while this job was running. Keep the
        // first error in its join branch until all started jobs finish.
        if self.stopped() {
            return Ok(None);
        }
        match result {
            Ok(output) => Ok(Some(output)),
            Err(error) => {
                self.failed.store(true, Ordering::Relaxed);
                Err(error)
            }
        }
    }
}

#[diagnostic::on_unimplemented(
    message = "cannot run the checked DAG on this executor",
    note = "multiple consuming roots require a Clone request and worker jobs require SendHandler"
)]
pub trait Wire<App: HasErrorType, Code, Values, Output> {
    fn wire(app: &App) -> impl Run<Values, Output, App::Error>;
}

// Named bindings keep the compiler from expanding nested async closures
// for every node when a large graph is composed with other handlers.
pub trait Run<Values, Output, Error> {
    fn run(
        &self,
        values: Values,
        request: &Request<'_>,
    ) -> impl Future<Output = Result<Option<Output>, Error>>;
}

struct Final<Call, Input, Path>(Call, PhantomData<fn(Input, Path)>);

struct Branch<Call, Slot, Value, Next, Input, Path> {
    call: Call,
    slot: Slot,
    publish: Option<Sender<Option<Value>>>,
    next: Next,
    marker: PhantomData<fn(Input, Path)>,
}

impl<Values, Output, Error, Call, Input, Path> Run<Values, Output, Error>
    for Final<Call, Input, Path>
where
    Values: Pull<Input, Path>,
    Call: AsyncFn(Input) -> Result<Output, Error>,
{
    async fn run(&self, values: Values, request: &Request<'_>) -> Result<Option<Output>, Error> {
        request
            .dispatch(values.pull().0, |input| (self.0)(input))
            .await
    }
}

impl<Values, Output, Error, Call, Input, Path, Slot, Next, V> Run<Values, Output, Error>
    for Branch<Call, Slot, V, Next, Input, Path>
where
    Values: Pull<Input, Path>,
    Call: AsyncFn(Input) -> Result<V, Error>,
    Slot: Clone,
    Next: Run<Cons<Slot, Values::Rest>, Output, Error>,
{
    async fn run(&self, values: Values, request: &Request<'_>) -> Result<Option<Output>, Error> {
        let (inputs, rest) = values.pull();
        let job = request.dispatch(inputs, |input| (self.call)(input));
        // Pin the tail here to keep one future layer per node in long chains.
        let next = core::pin::pin!(self.next.run(Cons(self.slot.clone(), rest), request));
        let (status, output) = join(handoff(job, &self.publish), next).await;
        status?;
        output
    }
}

// Notify the consumer even when the producer fails or skips this request.
async fn handoff<Value, Error>(
    job: impl Future<Output = Result<Option<Value>, Error>>,
    publish: &Option<Sender<Option<Value>>>,
) -> Result<(), Error> {
    let (value, status) = match job.await {
        Ok(value) => (value, Ok(())),
        Err(error) => (None, Err(error)),
    };
    if let Some(sender) = publish {
        assert!(sender.try_send(value).is_ok(), "one handoff per request");
    }
    status
}

// The enclosing joins hold the final result until all other jobs finish.
impl<App, Code, Values, Job, Input, Path> Wire<App, Code, Values, Job::Output>
    for Cons<CheckedJob<Job, Input, Path, Unused>, Nil>
where
    App: HasErrorType,
    Values: Pull<Input, Path>,
    Job: BindHandler<App, Code, Input>,
{
    fn wire(app: &App) -> impl Run<Values, Job::Output, App::Error> {
        Final::<_, Input, Path>(Job::bind_handler(app, PhantomData::<Code>), PhantomData)
    }
}

impl<App, Code, Values, Job, Input, Path, Use, Next, Tail, Output> Wire<App, Code, Values, Output>
    for Cons<CheckedJob<Job, Input, Path, Use>, Cons<Next, Tail>>
where
    App: HasErrorType,
    Values: Pull<Input, Path>,
    Job: BindHandler<App, Code, Input>,
    Use: Store<Job::Output>,
    Cons<Next, Tail>: Wire<App, Code, Cons<Use::Slot, Values::Rest>, Output>,
{
    fn wire(app: &App) -> impl Run<Values, Output, App::Error> {
        let (slot, publish) = Use::connect();
        Branch {
            call: Job::bind_handler(app, PhantomData::<Code>),
            slot,
            publish,
            next: Cons::<Next, Tail>::wire(app),
            marker: PhantomData::<fn(Input, Path)>,
        }
    }
}

pub struct Prepared<'a, App, Code, Previous, Graph> {
    app: &'a App,
    token: &'a CancellationToken,
    limit: NonZeroUsize,
    previous: Previous,
    marker: PhantomData<fn() -> (Code, Graph)>,
}

#[cgp_impl(NonEmpty<First, Tail, Edges, Positions, Bindings, Name>)]
impl<'a, App, Code, Previous, First, Tail, Edges, Positions, Bindings, Name>
    Computer<Code, Previous> for &'a App
where
    App: HasField<Symbol!("cancel"), Value = CancellationToken>,
    Tail: JobLimit<App>,
{
    type Output = ForwardResults<
        Prepared<'a, App, Code, Previous, NonEmpty<First, Tail, Edges, Positions, Bindings>>,
    >;

    fn compute(&self, _: PhantomData<Code>, previous: Previous) -> Self::Output {
        ForwardResults(Prepared {
            app: *self,
            token: App::get_field(*self, PhantomData::<Symbol!("cancel")>),
            limit: Tail::limit(*self),
            previous,
            marker: PhantomData,
        })
    }
}

impl<'a, App, Code, Previous: PrepareDirect, Graph> PrepareDirect
    for Prepared<'a, App, Code, Previous, Graph>
{
    type Output = Prepared<'a, App, Code, Previous::Output, Graph>;

    fn prepare_direct(self) -> Self::Output {
        Prepared {
            previous: self.previous.prepare_direct(),
            app: self.app,
            token: self.token,
            limit: self.limit,
            marker: PhantomData,
        }
    }
}

impl<App, Code, Previous, Graph, S, Mode, Via> AttachStream<S, Drain<App::Error, Mode>, Via>
    for Prepared<'_, App, Code, Previous, Graph>
where
    S: Stream,
    Previous: AttachStream<S, Mode, Via>,
    Mode: super::OnCancel<App, Previous::Item>,
    App: CanRaiseError<Cancelled>,
    Graph: Wiring<App, Code, Previous::Item>,
    Graph::Jobs: Wire<App, Code, Roots<Previous::Item, Graph::Roots>, Graph::Output>,
{
    type Item = Result<Graph::Output, App::Error>;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        let run = Graph::Jobs::wire(self.app);
        self.attach_with(source, run)
    }
}

impl<'a, App, Code, Previous, Graph> Prepared<'a, App, Code, Previous, Graph>
where
    App: CanRaiseError<Cancelled>,
{
    fn attach_with<S: Stream, Mode, Via>(
        self,
        source: S,
        run: impl Run<Roots<Previous::Item, Graph::Roots>, Graph::Output, App::Error>,
    ) -> impl Stream<Item = Result<Graph::Output, App::Error>>
    where
        Previous: AttachStream<S, Mode, Via>,
        Mode: super::OnCancel<App, Previous::Item>,
        Graph: Wiring<App, Code, Previous::Item>,
    {
        let token = self.token;
        let limit = self.limit;
        let inputs = CooperativeReads.attach(super::requests::<App, _, _, Mode, Via>(
            self.app,
            self.previous,
            source,
            token,
        ));
        futures_util::stream::unfold(
            (alloc::boxed::Box::pin(inputs), run),
            move |(mut inputs, run)| async move {
                let result = match inputs.next().await? {
                    Err(cause) => Err(cause),
                    Ok(input) => {
                        let request = Request {
                            slots: Semaphore::new(limit.get()),
                            token,
                            failed: AtomicBool::new(false),
                        };
                        match run.run(Roots(input, PhantomData), &request).await {
                            Err(error) => Err(error),
                            Ok(Some(output)) if !token.is_cancelled() => Ok(output),
                            Ok(_) => Err(App::raise_error(Cancelled)),
                        }
                    }
                };
                Some((result, (inputs, run)))
            },
        )
    }
}

#[cgp_impl(NonEmpty<First, Tail, Edges, Positions, Bindings, Name>)]
#[use_type(HasErrorType.Error)]
#[uses(
    HasField<Symbol!("cancel"), Value = CancellationToken>,
    CanRaiseError<Cancelled>,
)]
impl<Code, Input, First, Tail, Edges, Positions, Bindings, Name, Output> Handler<Code, Input>
where
    Tail: JobLimit<Self>,
    NonEmpty<First, Tail, Edges, Positions, Bindings>: Wiring<Self, Code, Input, Output = Output>,
    for<'a> ForwardResults<Prepared<'a, Self, Code, (), NonEmpty<First, Tail, Edges, Positions, Bindings>>>:
        AttachStream<Once<Ready<Input>>, Drain<Error>, Forwarded, Item = Result<Output, Error>>,
{
    type Output = Output;

    async fn handle(&self, tag: PhantomData<Code>, input: Input) -> Result<Output, Error> {
        let stream = NonEmpty::<First, Tail, Edges, Positions, Bindings>::stream(
            self,
            tag,
            once(ready(input)),
        );
        super::single_result::<Self, _>(stream).await
    }
}
