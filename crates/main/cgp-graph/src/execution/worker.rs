//! Check that a whole graph can run as a worker job in a parallel group or map.
use core::future::ready;

use cgp::base::types::{Cons, Nil};
use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_concurrency::runtime::{CanSpawnTask, CancellationToken, Cancelled, TaskFailure};
use cgp_concurrency::{HasAsyncExecutor, Join, SendHandler, WorkerExecution};
use cgp_handler::{AsyncComputer, Computer, Handler};
use futures_util::future::join;
use futures_util::stream::once;

use super::jobs::Run;
use super::request::{JobLimit, Request};
use super::values::{Pull, Roots, Store, handoff};
use super::{NonEmpty, single_result};
use crate::DagHandlers;
use crate::handlers::inputs::Unused;
use crate::handlers::{CheckedJob, Wiring};

#[cgp::macros::blanket_trait]
trait WorkerApp:
    HasErrorType<Error: Send + 'static>
    + HasAsyncExecutor<Executor = WorkerExecution>
    + CanSpawnTask
    + CanRaiseError<TaskFailure>
    + Clone
    + Send
    + Sync
    + 'static
{
}

// A whole graph can itself cross a worker boundary. The ordinary binding
// returns an opaque AsyncFn whose calls do not promise Send. For a single
// request, join each job on the same executor with its Send proof intact.
trait WorkerJobs<App: HasErrorType, Code, Values, Output> {
    fn run(
        app: &App,
        values: Values,
        request: &Request<'_>,
    ) -> impl Future<Output = Result<Option<Output>, App::Error>> + Send;
}

async fn worker_job<App, Code, Job, Input>(
    app: &App,
    input: Input,
) -> Result<Job::Output, App::Error>
where
    App: WorkerApp,
    Input: Send + 'static,
    Job: SendHandler<App, Code, Input, Output: Send + 'static>,
{
    let product![result] =
        Join::<Product![Job]>::compute_async(app, PhantomData::<Code>, product![input]).await;
    result
}

impl<App, Code, Values, Job, Input, Path> WorkerJobs<App, Code, Values, Job::Output>
    for Cons<CheckedJob<Job, Input, Path, Unused>, Nil>
where
    App: WorkerApp,
    Input: Send + 'static,
    Job: SendHandler<App, Code, Input, Output: Send + 'static>,
    Values: Pull<Input, Path, Read: Send> + Send,
{
    async fn run(
        app: &App,
        values: Values,
        request: &Request<'_>,
    ) -> Result<Option<Job::Output>, App::Error> {
        let (inputs, _) = values.pull();
        request
            .dispatch(inputs, |input| worker_job::<App, Code, Job, _>(app, input))
            .await
    }
}

impl<App, Code, Values, Job, Input, Path, Use, Next, Tail, Output>
    WorkerJobs<App, Code, Values, Output>
    for Cons<CheckedJob<Job, Input, Path, Use>, Cons<Next, Tail>>
where
    App: WorkerApp,
    Input: Send + 'static,
    Output: Send,
    Job: SendHandler<App, Code, Input, Output: Send + 'static>,
    Values: Pull<Input, Path, Read: Send> + Send,
    Use: Store<Job::Output>,
    Cons<Next, Tail>: WorkerJobs<App, Code, Cons<Use::Slot, Values::Rest>, Output>,
{
    async fn run(
        app: &App,
        values: Values,
        request: &Request<'_>,
    ) -> Result<Option<Output>, App::Error> {
        let (inputs, rest) = values.pull();
        let (slot, publish) = Use::connect();
        let job = request.dispatch(inputs, |input| worker_job::<App, Code, Job, _>(app, input));
        let next = core::pin::pin!(Cons::<Next, Tail>::run(app, Cons(slot, rest), request));
        let (status, output) = join(handoff(job, &publish), next).await;
        status?;
        output
    }
}

struct OnWorker<'a, App, Code, Jobs>(&'a App, PhantomData<fn() -> (Code, Jobs)>);

impl<App: HasErrorType, Code, Jobs, Values, Output> Run<Values, Output, App::Error>
    for OnWorker<'_, App, Code, Jobs>
where
    Jobs: WorkerJobs<App, Code, Values, Output>,
{
    fn run(
        &self,
        values: Values,
        request: &Request<'_>,
    ) -> impl Future<Output = Result<Option<Output>, App::Error>> {
        Jobs::run(self.0, values, request)
    }
}

impl<App, Code, Input, First, Tail, Edges, Positions, Name, Output, List, Uses>
    SendHandler<App, Code, Input> for DagHandlers<NonEmpty<First, Tail, Edges, Positions, Name>>
where
    Self: Handler<App, Code, Input, Output = Output>,
    App: WorkerApp
        + HasField<Symbol!("cancel"), Value = CancellationToken>
        + CanRaiseError<Cancelled>,
    Tail: JobLimit<App>,
    Input: Send,
    Output: Send,
    NonEmpty<First, Tail, Edges, Positions>:
        Wiring<App, Code, Input, Output = Output, Jobs = List, Roots = Uses>,
    List: WorkerJobs<App, Code, Roots<Input, Uses>, Output>,
{
    #[expect(
        clippy::manual_async_fn,
        reason = "construct the tag on the worker so Code need not be Send"
    )]
    fn handle_send(
        app: &App,
        _: PhantomData<Code>,
        input: Input,
    ) -> impl Future<Output = Result<Output, App::Error>> + Send {
        async move {
            let prepared = Self::compute(&app, PhantomData::<Code>, ());
            let run = OnWorker::<_, Code, List>(app, PhantomData);
            let stream = prepared.0.attach_with(once(ready(input)), run);
            single_result::<App, _>(stream).await
        }
    }
}
