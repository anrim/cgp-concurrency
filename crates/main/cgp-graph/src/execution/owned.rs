//! Bind each job once when the stream attaches. Each request gets its
//! own job limit and failure state.
use core::future::{Ready, ready};
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicBool, Ordering};

use async_channel::{Receiver, bounded};
use async_lock::Semaphore;
use cgp::base::types::{Cons, Nil};
use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_concurrency::runtime::{CancellationToken, Cancelled};
use cgp_concurrency::stream::{AttachStream, CooperativeReads, Stream};
use cgp_concurrency::{BindHandler, StreamPipeline};
use cgp_handler::{Computer, ComputerComponent, Handler, HandlerComponent};
use futures_util::StreamExt;
use futures_util::future::join;
use futures_util::stream::{Once, once};

use super::alloc;
use crate::plan::{Here, Join, Moved, ProofFor, Single, There, Unused};
use crate::{Dag, DagPlan};

type Jobs<First, Second, Tail> = Cons<First, Cons<Second, Tail>>;

// The plan identifies inputs by position. Moving a result leaves () in
// its place so later jobs can still find their inputs.
pub trait PullOne<Path> {
    type Value;
    type Rest;
    fn pull_one(self) -> (impl Future<Output = Option<Self::Value>>, Self::Rest);
}

impl<Value, Rest> PullOne<Here> for Cons<Receiver<Option<Value>>, Rest> {
    type Value = Value;
    type Rest = Cons<(), Rest>;

    fn pull_one(self) -> (impl Future<Output = Option<Value>>, Self::Rest) {
        let Cons(input, tail) = self;
        (
            async move { input.recv().await.expect("attached producer") },
            Cons((), tail),
        )
    }
}

impl<Head, Tail: PullOne<Path>, Path> PullOne<There<Path>> for Cons<Head, Tail> {
    type Value = Tail::Value;
    type Rest = Cons<Head, Tail::Rest>;

    fn pull_one(self) -> (impl Future<Output = Option<Self::Value>>, Self::Rest) {
        let (value, rest) = self.1.pull_one();
        (value, Cons(self.0, rest))
    }
}

// Give the original request to the last root so a single root needs no Clone.
pub struct Roots<Input, Uses>(Input, PhantomData<Uses>);

impl<Input> PullOne<Here> for Roots<Input, Moved<Unused>> {
    type Value = Input;
    type Rest = Nil;

    fn pull_one(self) -> (impl Future<Output = Option<Input>>, Nil) {
        (ready(Some(self.0)), Nil)
    }
}

impl<Input: Clone, N> PullOne<Here> for Roots<Input, Moved<Moved<N>>> {
    type Value = Input;
    type Rest = Roots<Input, Moved<N>>;

    fn pull_one(self) -> (impl Future<Output = Option<Input>>, Self::Rest) {
        (ready(Some(self.0.clone())), Roots(self.0, PhantomData))
    }
}

pub trait Pull<Path> {
    type Value;
    type Rest;
    fn pull(self) -> (impl Future<Output = Option<Self::Value>>, Self::Rest);
}

impl<S: PullOne<Path>, Path> Pull<Single<Path>> for S {
    type Value = S::Value;
    type Rest = S::Rest;

    fn pull(self) -> (impl Future<Output = Option<Self::Value>>, Self::Rest) {
        self.pull_one()
    }
}

impl<S> Pull<Join<Nil>> for S {
    type Value = Nil;
    type Rest = S;

    fn pull(self) -> (impl Future<Output = Option<Nil>>, S) {
        (ready(Some(Nil)), self)
    }
}

impl<S, Path, Tail> Pull<Join<Cons<Path, Tail>>> for S
where
    S: PullOne<Path>,
    S::Rest: Pull<Join<Tail>>,
{
    type Value = Cons<S::Value, <S::Rest as Pull<Join<Tail>>>::Value>;
    type Rest = <S::Rest as Pull<Join<Tail>>>::Rest;

    fn pull(self) -> (impl Future<Output = Option<Self::Value>>, Self::Rest) {
        let (head, rest) = self.pull_one();
        let (tail, rest) = rest.pull();
        let inputs = async move {
            // Read both sides even after a failure. Otherwise a stale value
            // could reach the next request on this stream.
            let (head, tail) = join(head, tail).await;
            Some(Cons(head?, tail?))
        };
        (inputs, rest)
    }
}

// A producer sends one message per request. None tells its consumer to
// skip this request. Jobs with no consumer need no channel.
pub trait Store<Value> {
    type Slot: Clone;
    fn connect() -> (Self::Slot, impl Fn(Option<Value>));
}

impl<Value> Store<Value> for Unused {
    type Slot = ();
    fn connect() -> ((), impl Fn(Option<Value>)) {
        ((), drop)
    }
}

impl<Value> Store<Value> for Moved<Unused> {
    type Slot = Receiver<Option<Value>>;
    fn connect() -> (Self::Slot, impl Fn(Option<Value>)) {
        let (send, receive) = bounded(1);
        (receive, move |value| {
            assert!(send.try_send(value).is_ok(), "one handoff per request");
        })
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

    async fn dispatch<Input, Output, Error>(
        &self,
        inputs: impl Future<Output = Option<Input>>,
        call: &impl AsyncFn(Input) -> Result<Output, Error>,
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
pub trait Wire<App: HasErrorType, Code, Values, Paths, Retained> {
    type Output;
    fn wire(
        app: &App,
    ) -> impl AsyncFn(Values, &Request<'_>) -> Result<Option<Self::Output>, App::Error>;
}

// The enclosing joins hold the final result until all other jobs finish.
impl<App, Code, Values, Job, Input, Path>
    Wire<App, Code, Values, Cons<(Input, Path), Nil>, Cons<Moved<Unused>, Nil>> for Cons<Job, Nil>
where
    App: HasErrorType,
    Values: Pull<Path, Value = Input>,
    Job: BindHandler<App, Code, Input>,
{
    type Output = Job::Output;

    fn wire(
        app: &App,
    ) -> impl AsyncFn(Values, &Request<'_>) -> Result<Option<Self::Output>, App::Error> {
        let call = Job::bind_handler(app, PhantomData::<Code>);
        async move |values, request| request.dispatch(values.pull().0, &call).await
    }
}

impl<App, Code, Values, Job, Rest, Input, Path, Next, Tail, Use, Retained>
    Wire<App, Code, Values, Cons<(Input, Path), Cons<Next, Tail>>, Cons<Use, Retained>>
    for Cons<Job, Rest>
where
    App: HasErrorType,
    Values: Pull<Path, Value = Input>,
    Job: BindHandler<App, Code, Input>,
    Use: Store<Job::Output>,
    Rest: Wire<App, Code, Cons<Use::Slot, Values::Rest>, Cons<Next, Tail>, Retained>,
{
    type Output = Rest::Output;

    fn wire(
        app: &App,
    ) -> impl AsyncFn(Values, &Request<'_>) -> Result<Option<Self::Output>, App::Error> {
        let call = Job::bind_handler(app, PhantomData::<Code>);
        let (slot, publish) = Use::connect();
        let next = Rest::wire(app);
        async move |values, request| {
            let (inputs, rest) = values.pull();
            let job = async {
                match request.dispatch(inputs, &call).await {
                    Ok(value) => {
                        publish(value);
                        Ok(())
                    }
                    Err(error) => {
                        publish(None);
                        Err(error)
                    }
                }
            };
            let (status, output) = join(job, next(Cons(slot.clone(), rest), request)).await;
            status?;
            output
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

#[cgp_impl(Dag<Jobs<First, Second, Tail>, Proof>)]
impl<'a, App, Code, Previous, First, Second, Tail, Proof> Computer<Code, Previous> for &'a App
where
    App: HasField<Symbol!("cancel"), Value = CancellationToken>
        + HasField<Symbol!("max_parallelism"), Value = NonZeroUsize>,
{
    type Output = Prepared<'a, App, Code, Previous, Dag<Jobs<First, Second, Tail>, Proof>>;

    fn compute(&self, _: PhantomData<Code>, previous: Previous) -> Self::Output {
        Prepared {
            app: *self,
            token: App::get_field(*self, PhantomData::<Symbol!("cancel")>),
            limit: *App::get_field(*self, PhantomData::<Symbol!("max_parallelism")>),
            previous,
            marker: PhantomData,
        }
    }
}

type Plan<Handlers, App, Code, Input, Paths> = ProofFor<(Dag<Handlers>, App, Code, Input), Paths>;

impl<App, Code, Previous, Handlers, Paths, S, Input, Output, Count, Retained> AttachStream<S>
    for Prepared<'_, App, Code, Previous, Dag<Handlers, Plan<Handlers, App, Code, Input, Paths>>>
where
    S: Stream,
    Previous: AttachStream<S, Item = Input>,
    App: CanRaiseError<Cancelled>,
    Dag<Handlers>: DagPlan<
            App,
            Code,
            Input,
            Plan<Handlers, App, Code, Input, Paths>,
            Output = Output,
            Roots = Count,
            Retained = Retained,
        >,
    Handlers: Wire<
            App,
            Code,
            Roots<Input, Count>,
            Cons<(Input, Single<Here>), Paths>,
            Retained,
            Output = Output,
        >,
{
    type Item = Result<Output, App::Error>;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        let token = self.token;
        let limit = self.limit;
        let run = Handlers::wire(self.app);
        let inputs = CooperativeReads
            .attach(self.previous.attach(source))
            .take_until(token.cancelled());
        futures_util::stream::unfold(
            (alloc::boxed::Box::pin(inputs), run),
            move |(mut inputs, run)| async move {
                let input = inputs.next().await?;
                // The source may have cancelled while returning this item.
                let result = if token.is_cancelled() {
                    Err(App::raise_error(Cancelled))
                } else {
                    let request = Request {
                        slots: Semaphore::new(limit.get()),
                        token,
                        failed: AtomicBool::new(false),
                    };
                    match run(Roots(input, PhantomData), &request).await {
                        Err(error) => Err(error),
                        Ok(Some(output)) if !token.is_cancelled() => Ok(output),
                        Ok(_) => Err(App::raise_error(Cancelled)),
                    }
                };
                Some((result, (inputs, run)))
            },
        )
    }
}

#[cgp_impl(Dag<Jobs<First, Second, Tail>, Proof>)]
#[use_type(HasErrorType.Error)]
impl<Code, Input, First, Second, Tail, Proof, Output> Handler<Code, Input>
where
    Self: HasField<Symbol!("cancel"), Value = CancellationToken>
        + HasField<Symbol!("max_parallelism"), Value = NonZeroUsize>
        + CanRaiseError<Cancelled>,
    Dag<Jobs<First, Second, Tail>>: DagPlan<Self, Code, Input, Proof, Output = Output>,
    for<'a> Prepared<'a, Self, Code, (), Dag<Jobs<First, Second, Tail>, Proof>>:
        AttachStream<Once<Ready<Input>>, Item = Result<Output, Error>>,
{
    type Output = Output;

    async fn handle(&self, tag: PhantomData<Code>, input: Input) -> Result<Output, Error> {
        let stream = Dag::<Jobs<First, Second, Tail>, Proof>::stream(self, tag, once(ready(input)));
        super::single_result::<Self, _>(stream).await
    }
}

impl<First, Second, Tail> Dag<Jobs<First, Second, Tail>> {
    /// Run one request through the same stage as [`stream`](Self::stream).
    ///
    /// Run up to `max_parallelism` jobs at once. Wait for every started
    /// job to finish, even if its output goes unused.
    ///
    /// ```rust
    /// # extern crate cgp_core as cgp;
    /// # mod example {
    /// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
    /// # pub async fn run() {
    /// # let app = App {
    /// #     cancel: cgp_concurrency::runtime::CancellationToken::new(),
    /// #     max_parallelism: core::num::NonZeroUsize::new(2).unwrap(),
    /// # };
    /// type Release = Dag<Product![UseContext, LoadPolicy, Inspect, Approve]>;
    /// const _: () = Release::check::<App, Publish, Revision, Receipt, _>();
    ///
    /// let tag = PhantomData::<Publish>;
    /// let receipt = Release::handle(&app, tag, Revision(1)).await;
    /// assert_eq!(receipt, Ok(Receipt(1)));
    /// # }
    /// # }
    /// # futures_lite::future::block_on(example::run());
    /// ```
    ///
    /// # Errors
    ///
    /// The first error or cancellation stops new jobs. Return that outcome
    /// after active jobs finish. An already cancelled call starts no work.
    pub async fn handle<App, Code, Input, Proof, Output>(
        app: &App,
        tag: PhantomData<Code>,
        input: Input,
    ) -> Result<Output, App::Error>
    where
        App: HasErrorType,
        Dag<Jobs<First, Second, Tail>, Proof>: Handler<App, Code, Input, Output = Output>,
    {
        Dag::<Jobs<First, Second, Tail>, Proof>::handle(app, tag, input).await
    }

    /// Prepare the graph now. On the first poll, attach the source and
    /// process one request at a time.
    ///
    /// Collect one result per revision in this finite batch. Revision zero
    /// has no policy, so only that revision fails.
    ///
    /// ```rust
    /// # extern crate cgp_core as cgp;
    /// # mod example {
    /// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
    /// # pub async fn run() {
    /// # let app = App {
    /// #     cancel: cgp_concurrency::runtime::CancellationToken::new(),
    /// #     max_parallelism: core::num::NonZeroUsize::new(2).unwrap(),
    /// # };
    /// use cgp_concurrency::stream;
    /// use futures_lite::StreamExt;
    ///
    /// type Release = Dag<Product![UseContext, LoadPolicy, Inspect, Approve]>;
    /// const _: () = Release::check::<App, Publish, Revision, Receipt, _>();
    ///
    /// let revisions = stream::iter([Revision(1), Revision(0), Revision(2)]);
    /// let results = Release::stream(&app, PhantomData::<Publish>, revisions)
    ///     .collect::<Vec<_>>().await;
    ///
    /// assert_eq!(results, [Ok(Receipt(1)), Err("missing policy"), Ok(Receipt(2))]);
    /// # }
    /// # }
    /// # futures_lite::future::block_on(example::run());
    /// ```
    ///
    /// Use `next().await` on an [open feed](crate#check-an-open-feed).
    /// If you drop a pending read, the next read resumes the same request.
    ///
    /// Cancelling stops intake. Dropping the stream releases inline work
    /// and requests abort of pending tasks on the selected executor.
    pub fn stream<'a, App, Code, S, Proof, Output>(
        app: &'a App,
        tag: PhantomData<Code>,
        source: S,
    ) -> impl Stream<Item = Result<Output, App::Error>>
    where
        App: HasErrorType,
        S: Stream,
        Dag<Jobs<First, Second, Tail>, Proof>: StreamPipeline<
                'a,
                App,
                Code,
                S,
                Output: AttachStream<S, Item = Result<Output, App::Error>>,
            >,
    {
        Dag::<Jobs<First, Second, Tail>, Proof>::stream(app, tag, source)
    }
}
