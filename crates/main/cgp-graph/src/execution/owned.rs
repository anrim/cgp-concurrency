//! Execute a checked product in declaration order. Each handler is bound
//! once per attachment. Only the values travel through the chain per item.
use core::future::{Ready, ready};
use core::marker::PhantomData;

use cgp::base::types::{Cons, Nil};
use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_concurrency::runtime::{CancellationToken, Cancelled};
use cgp_concurrency::stream::{AttachStream, CooperativeReads, Stream};
use cgp_concurrency::{BindHandler, StreamPipeline};
use cgp_handler::{Computer, ComputerComponent, Handler, HandlerComponent};
use futures_util::StreamExt;
use futures_util::stream::{Once, once};

use super::alloc;
use crate::plan::{Here, Join, Moved, ProofFor, Single, There, Unused};
use crate::{Dag, DagPlan};

type Jobs<First, Second, Tail> = Cons<First, Cons<Second, Tail>>;

// Walk the proof, never search the values by type. Leave a hole when
// moving an output so all other paths retain their original positions.
pub trait PullOne<Path> {
    type Value;
    type Rest;
    fn pull_one(self) -> (Self::Value, Self::Rest);
}

impl<Value, Rest> PullOne<Here> for Cons<Value, Rest> {
    type Value = Value;
    type Rest = Cons<(), Rest>;

    fn pull_one(self) -> (Value, Self::Rest) {
        (self.0, Cons((), self.1))
    }
}

impl<Head, Tail: PullOne<Path>, Path> PullOne<There<Path>> for Cons<Head, Tail> {
    type Value = Tail::Value;
    type Rest = Cons<Head, Tail::Rest>;

    fn pull_one(self) -> (Self::Value, Self::Rest) {
        let (value, rest) = self.1.pull_one();
        (value, Cons(self.0, rest))
    }
}

// The last root takes the original. Only additional roots require Clone.
pub struct Roots<Input, Uses>(Input, PhantomData<Uses>);

impl<Input> PullOne<Here> for Roots<Input, Moved<Unused>> {
    type Value = Input;
    type Rest = Nil;

    fn pull_one(self) -> (Input, Nil) {
        (self.0, Nil)
    }
}

impl<Input: Clone, N> PullOne<Here> for Roots<Input, Moved<Moved<N>>> {
    type Value = Input;
    type Rest = Roots<Input, Moved<N>>;

    fn pull_one(self) -> (Input, Self::Rest) {
        (self.0.clone(), Roots(self.0, PhantomData))
    }
}

pub trait Pull<Path> {
    type Value;
    type Rest;
    fn pull(self) -> (Self::Value, Self::Rest);
}

impl<S: PullOne<Path>, Path> Pull<Single<Path>> for S {
    type Value = S::Value;
    type Rest = S::Rest;

    fn pull(self) -> (Self::Value, Self::Rest) {
        self.pull_one()
    }
}

impl<S> Pull<Join<Nil>> for S {
    type Value = Nil;
    type Rest = S;

    fn pull(self) -> (Nil, S) {
        (Nil, self)
    }
}

impl<S, Path, Tail> Pull<Join<Cons<Path, Tail>>> for S
where
    S: PullOne<Path>,
    S::Rest: Pull<Join<Tail>>,
{
    type Value = Cons<S::Value, <S::Rest as Pull<Join<Tail>>>::Value>;
    type Rest = <S::Rest as Pull<Join<Tail>>>::Rest;

    fn pull(self) -> (Self::Value, Self::Rest) {
        let (head, rest) = self.pull_one();
        let (tail, rest) = rest.pull();
        (Cons(head, tail), rest)
    }
}

// Preserve positions even for an effect whose output has no consumer.
pub trait Store<Value> {
    type Slot;
    fn store(value: Value) -> Self::Slot;
}

impl<Value> Store<Value> for Unused {
    type Slot = ();
    fn store(_: Value) {}
}

impl<Value> Store<Value> for Moved<Unused> {
    type Slot = Value;
    fn store(value: Value) -> Value {
        value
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
        token: &CancellationToken,
    ) -> impl AsyncFn(Values) -> Result<Self::Output, App::Error>;
}

impl<App: HasErrorType, Code, Last, Earlier> Wire<App, Code, Cons<Last, Earlier>, Nil, Nil>
    for Nil
{
    type Output = Last;

    fn wire(
        _: &App,
        _: &CancellationToken,
    ) -> impl AsyncFn(Cons<Last, Earlier>) -> Result<Last, App::Error> {
        async |values| Ok(values.0)
    }
}

impl<App, Code, Values, Job, Rest, Input, Path, Tail, Use, Retained>
    Wire<App, Code, Values, Cons<(Input, Path), Tail>, Cons<Use, Retained>> for Cons<Job, Rest>
where
    App: CanRaiseError<Cancelled>,
    Values: Pull<Path, Value = Input>,
    Job: BindHandler<App, Code, Input>,
    Use: Store<Job::Output>,
    Rest: Wire<App, Code, Cons<Use::Slot, Values::Rest>, Tail, Retained>,
{
    type Output = Rest::Output;

    fn wire(
        app: &App,
        token: &CancellationToken,
    ) -> impl AsyncFn(Values) -> Result<Self::Output, App::Error> {
        let call = Job::bind_handler(app, PhantomData::<Code>);
        let next = Rest::wire(app, token);
        async move |values| {
            let (input, rest) = values.pull();
            if token.is_cancelled() {
                return Err(App::raise_error(Cancelled));
            }
            let result = call(input).await;
            if token.is_cancelled() {
                return Err(App::raise_error(Cancelled));
            }
            next(Cons(Use::store(result?), rest)).await
        }
    }
}

pub struct Prepared<'a, App, Code, Previous, Graph> {
    app: &'a App,
    token: &'a CancellationToken,
    previous: Previous,
    marker: PhantomData<fn() -> (Code, Graph)>,
}

#[cgp_impl(Dag<Jobs<First, Second, Tail>, Proof>)]
impl<'a, App, Code, Previous, First, Second, Tail, Proof> Computer<Code, Previous> for &'a App
where
    App: HasField<Symbol!("cancel"), Value = CancellationToken>,
{
    type Output = Prepared<'a, App, Code, Previous, Dag<Jobs<First, Second, Tail>, Proof>>;

    fn compute(&self, _: PhantomData<Code>, previous: Previous) -> Self::Output {
        Prepared {
            app: *self,
            token: App::get_field(*self, PhantomData::<Symbol!("cancel")>),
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
        let run = Handlers::wire(self.app, token);
        let inputs = CooperativeReads
            .attach(self.previous.attach(source))
            .take_until(token.cancelled());
        futures_util::stream::unfold(
            (alloc::boxed::Box::pin(inputs), run),
            move |(mut inputs, run)| async move {
                let input = inputs.next().await?;
                // The predecessor can cancel inside its successful poll.
                let result = if token.is_cancelled() {
                    Err(App::raise_error(Cancelled))
                } else {
                    run(Roots(input, PhantomData)).await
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
    Self: HasField<Symbol!("cancel"), Value = CancellationToken> + CanRaiseError<Cancelled>,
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
    /// Run one request through the checked graph with a single job slot.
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

    /// Attach the checked graph on first poll and settle one request at a time.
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
