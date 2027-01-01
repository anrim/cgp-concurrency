//! Keep the same observer through a composed call and every nested join.
use core::borrow::Borrow;
use core::sync::atomic::{AtomicUsize, Ordering};

use cgp::base::types::{Cons, Nil};
use cgp::prelude::*;
use cgp_handler::Handler;

use super::{CallHandler, Cancellation, RunBranches, RunPipe, StreamLifecycle};
use crate::HasAsyncExecutor;
use crate::executor::{BindBranches, BranchContext, StartBranch, StartWorker};
use crate::group::{BranchList, Branches, HandlerList, JoinBranches};
use crate::parallel::{Collect, Distribute};

type Bound<App> = <<App as HasAsyncExecutor>::Executor as BranchContext>::Context<App>;

// A direct custom group can run without an executor. Only its final product
// is visible. A default group uses the same join as a cancellable map slot.
pub(super) trait StreamGroup<App: HasErrorType, Code, Job: Handler<App, Code, Input>, Input> {
    async fn run(
        app: &App,
        input: Input,
        stop: Cancellation<App::Error>,
    ) -> Result<Job::Output, App::Error>;
}

impl<App: HasErrorType, Code, Job: Handler<App, Code, Input>, Input>
    StreamGroup<App, Code, Job, Input> for CallHandler<true>
{
    async fn run(
        app: &App,
        input: Input,
        (token, cancelled): Cancellation<App::Error>,
    ) -> Result<Job::Output, App::Error> {
        let result = Job::handle(app, PhantomData::<Code>, input).await;
        if token.is_cancelled() {
            Err(cancelled())
        } else {
            result
        }
    }
}

impl<App, Code, Job, Input, Jobs> StreamGroup<App, Code, Job, Input> for RunBranches<Jobs>
where
    App: HasAsyncExecutor + HasErrorType,
    App::Executor: BindBranches<App>,
    Job: Handler<App, Code, Input>,
    Self: Observe<App, Code, Job, Input>,
{
    async fn run(
        app: &App,
        input: Input,
        stop: Cancellation<App::Error>,
    ) -> Result<Job::Output, App::Error> {
        let bound = App::Executor::bind(app);
        Self::observe(bound.borrow(), input, &stop, || {}).await
    }
}

// Only a worker queue moves the driver itself across threads. Recover Send
// there while keeping ordinary callers free to borrow their inputs.
macro_rules! dispatch {
    ($trait:ident, $observe:ident, $list:ident, $launch:ident, $submit:ident $(, $send:ident, $sync:ident)?) => {
        pub(super) trait $trait<App: HasAsyncExecutor + HasErrorType, Code, Job: Handler<App, Code, Input>, Input> {
            fn start(
                bound: impl Borrow<Bound<App>> $(+ $send)?,
                input: Input,
                stop: Option<Cancellation<App::Error>>,
            ) -> impl Future<Output = Result<Job::Output, App::Error>> $(+ $send)?;
        }

        impl<App, Code, Job, Input, D> $trait<App, Code, Job, Input> for D
        where
            App: HasAsyncExecutor + HasErrorType,
            Job: Handler<App, Code, Input>,
            App::Executor: $launch<App, Code, Job, Input>,
            D: $observe<App, Code, Job, Input>,
            $(Input: $send,)?
        {
            fn start(
                bound: impl Borrow<Bound<App>> $(+ $send)?,
                input: Input,
                stop: Option<Cancellation<App::Error>>,
            ) -> impl Future<Output = Result<Job::Output, App::Error>> $(+ $send)? {
                async move {
                    match stop {
                        Some(stop) => D::observe(bound.borrow(), input, &stop, || {}).await,
                        None => App::Executor::$submit(bound, input).await,
                    }
                }
            }
        }

        // Report a failure to enclosing joins as soon as it is observed,
        // even if this branch still has other work to drain.
        trait $observe<App: HasAsyncExecutor + HasErrorType, Code, Job: Handler<App, Code, Input>, Input> {
            fn observe(
                app: &Bound<App>, input: Input, stop: &Cancellation<App::Error>,
                failed: impl Fn() $(+ $sync + $send)?,
            ) -> impl Future<Output = Result<Job::Output, App::Error>> $(+ $send)?;
        }

        impl<App, Code, Job, Input, const GROUP: bool> $observe<App, Code, Job, Input> for CallHandler<GROUP>
        where
            App: HasErrorType + HasAsyncExecutor,
            Job: Handler<App, Code, Input>,
            App::Executor: $launch<App, Code, Job, Input>,
        {
            fn observe(
                app: &Bound<App>,
                input: Input,
                stop: &Cancellation<App::Error>,
                failed: impl Fn() $(+ $sync + $send)?,
            )
                -> impl Future<Output = Result<Job::Output, App::Error>> $(+ $send)? {
                let work = App::Executor::$submit(app, input);
                async move {
                    let result = work.await;
                    if stop.0.is_cancelled() {
                        if GROUP {
                            return Err(stop.1());
                        }
                    } else if result.is_err() {
                        failed();
                    }
                    result
                }
            }
        }

        impl<App, Code, Job, Input, A, B> $observe<App, Code, Job, Input> for RunPipe<A, B>
        where
            App: HasErrorType + HasAsyncExecutor,
            Job: Handler<App, Code, Input, Output = B::Output>,
            A: Handler<App, Code, Input> + StreamLifecycle<App>,
            B: Handler<App, Code, A::Output> + StreamLifecycle<App>,
            A::Dispatch: $observe<App, Code, A, Input>,
            B::Dispatch: $observe<App, Code, B, A::Output>,
            $(Bound<App>: $sync, Input: $send,)?
        {
            async fn observe(
                app: &Bound<App>,
                input: Input,
                stop: &Cancellation<App::Error>,
                failed: impl Fn() $(+ $sync + $send)?,
            )
                -> Result<Job::Output, App::Error> {
                let next = A::Dispatch::observe(app, input, stop, &failed).await?;
                if stop.0.is_cancelled() {
                    return Err(stop.1());
                }
                B::Dispatch::observe(app, next, stop, failed).await
            }
        }

        impl<App, Code, Job, Jobs, Input, Results, Outputs> $observe<App, Code, Job, Input> for RunBranches<Jobs>
        where
            App: HasErrorType + HasAsyncExecutor,
            Job: Handler<App, Code, Input, Output = Outputs>,
            Jobs: Distribute<Input> + $list<App, Code, Jobs::Inputs, Output = Results>,
            Results: Collect<App::Error, Output = Outputs>,
            $(Bound<App>: $sync, Input: $send,)?
        {
            async fn observe(
                app: &Bound<App>,
                input: Input,
                stop: &Cancellation<App::Error>,
                failed: impl Fn() $(+ $sync + $send)?,
            )
                -> Result<Outputs, App::Error> {
                let first = AtomicUsize::new(usize::MAX);
                let record = |index| {
                    if first.compare_exchange(usize::MAX, index, Ordering::Relaxed, Ordering::Relaxed).is_ok() {
                        failed();
                    }
                };
                let branches = Jobs::branches(app, Jobs::distribute(input), stop, 0, &record);
                let results = JoinBranches::new(branches).await;
                let index = first.load(Ordering::Relaxed);
                results.finish((index != usize::MAX).then_some(index), stop.0.is_cancelled())
                    .unwrap_or_else(|| Err(stop.1()))
            }
        }

        trait $list<App: HasAsyncExecutor + HasErrorType, Code, Inputs>: HandlerList<App, Code, Inputs> {
            fn branches(app: &Bound<App>, inputs: Inputs, stop: &Cancellation<App::Error>, index: usize, failed: &(impl Fn(usize) + ?Sized $(+ $sync)?))
                -> impl BranchList<Output = Self::Output> $(+ $send)?;
        }

        impl<App: HasAsyncExecutor + HasErrorType, Code> $list<App, Code, Nil> for Nil {
            fn branches(_: &Bound<App>, _: Nil, _: &Cancellation<App::Error>, _: usize, _: &(impl Fn(usize) + ?Sized $(+ $sync)?))
                -> impl BranchList<Output = Nil> $(+ $send)? { Nil }
        }

        impl<App, Code, H, T, I, Rest> $list<App, Code, Cons<I, Rest>> for Cons<H, T>
        where
            App: HasErrorType + HasAsyncExecutor,
            H: Handler<App, Code, I> + StreamLifecycle<App>,
            H::Dispatch: $observe<App, Code, H, I>,
            T: $list<App, Code, Rest>,
            $(H::Output: $send, App::Error: $send,)?
        {
            fn branches(app: &Bound<App>, inputs: Cons<I, Rest>, stop: &Cancellation<App::Error>, index: usize, failed: &(impl Fn(usize) + ?Sized $(+ $sync)?))
                -> impl BranchList<Output = Self::Output> $(+ $send)? {
                let head = H::Dispatch::observe(app, inputs.0, stop, move || failed(index));
                Branches::new(head, T::branches(app, inputs.1, stop, index + 1, failed))
            }
        }
    };
}

dispatch!(Dispatch, Observe, LiveList, StartBranch, start);
dispatch!(
    WorkerDispatch,
    WorkerObserve,
    WorkerList,
    StartWorker,
    submit,
    Send,
    Sync
);
