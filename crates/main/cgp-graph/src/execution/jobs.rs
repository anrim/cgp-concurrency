//! Bind the checked jobs once and poll independent branches together.
use core::marker::PhantomData;

use async_channel::Sender;
use cgp::base::types::{Cons, Nil};
use cgp::prelude::HasErrorType;
use cgp_concurrency::BindHandler;
use futures_util::FutureExt;
use futures_util::future::join;

use super::request::Request;
use super::values::{Pull, Store, handoff};
use crate::handlers::{CheckedJob, Unused};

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

// Drain the tail even if this job failed. Request::dispatch retains only the first error.
pub(super) fn join_branch<Value, Output, Error>(
    job: impl Future<Output = Result<Option<Value>, Error>>,
    publish: &Option<Sender<Option<Value>>>,
    next: impl Future<Output = Result<Output, Error>>,
) -> impl Future<Output = Result<Output, Error>> {
    join(handoff(job, publish), next).map(|(status, output)| status.and(output))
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
        join_branch(job, &self.publish, next).await
    }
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
