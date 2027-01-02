use core::convert::Infallible;
use core::num::NonZeroUsize;

use cgp::field::impls::UseField;
use cgp::field::traits::FieldGetter;
use cgp::prelude::*;
use cgp_handler::{Computer, ComputerComponent, Handler};
use futures_util::Stream;

use super::admission::{admit_input, admit_result};
use super::connection::{QueuePair, QueueScope};
use super::dispatch::{Dispatch, WorkerDispatch};
use super::forward::ForwardResults;
use super::lifecycle::{Combine, Intake as IntakePolicy, Prepare};
use super::{
    AttachStream, Cancellation, Connection, CooperativeReads, Drain, ForwardStop, Forwarded,
    OwnedConnection, PreparedCancellation, PreparedMap, PreparedParallel, PreparedSelection,
    Propagate, StageInput, StreamCancellationComponent, StreamLifecycle, connect, dispatch_bounded,
    selected,
};
use crate::executor::BranchContext;
use crate::runtime::{CanSpawnLocalTask, CanSpawnTask, TaskFailure, TaskHandle};
use crate::{HasAsyncExecutor, InlineExecution, LocalExecution, SendHandler, WorkerExecution};

/// Put a bounded FIFO queue between two tagged stream stages.
///
/// For `Queue<Map<Decode>, Map<Report>>`, `Report` receives each complete
/// `Result` from `Decode`. Both stages use the caller's tag. Item errors
/// are data, just as with [`connect`]. Each map retains its own limit.
/// If a spawned handler panics, its map raises the task failure as an
/// application error for that item. Later items can still be processed.
/// An inline handler panic unwinds on the caller.
///
/// **End of stream does not confirm success.** A panic while reading the
/// source unwinds inline. If a spawned stage fails, the result stream ends
/// without an item for that failure. To check for success, use [`Self::start`],
/// read to the end and match [`Connection::wait`] against
/// `Some(ConnectionOutcome::Drained)`.
///
/// Derive `HasField` for an application with `queue_capacity: NonZeroUsize`,
/// select another field with `UseField<Symbol!("log_capacity")>`, or use
/// `UseContext` with `HasField` keyed by the full queue type. Setup reads
/// the capacity once. The application's [`crate::AsyncExecutorComponent`]
/// selects borrowed inline stages or owned local or worker stages.
///
/// Use [`Self::start`] for the connection owner, including cancellation
/// and a resumable wait. In a [`crate::StreamPipeline`] the queue attaches
/// on the first poll and exposes just the stream of results. Inside
/// [`cgp_handler::PipeHandlers`], the preceding stage feeds `Upstream`
/// and the following stage receives `Downstream`'s complete results.
/// Two queues can follow each other in a pipe. Each has its own capacity
/// and the pipe exposes only the final stream of items. To keep one owner
/// for all stages, nest a queue inside another and call [`Self::start`].
/// A spawned stage failure in either queue reaches the same wait.
///
/// A graph job in either map or a following stage stops reads at the source.
/// Both sides drain accepted items and skip queued calls, preserving earlier
/// errors. The FIFO itself stays open until the producer finishes.
///
/// Inline stages can borrow and use ordinary [`AttachStream`] inputs or
/// a [`crate::ParallelHandlers`] group on either side of the queue.
/// Local and worker tasks own the source and stages up to the last queue.
/// Each [`crate::Map`], [`crate::Filter`] or [`crate::FilterMap`] there clones
/// the application once. Worker handlers require [`SendHandler`].
/// Poll the pipe to drive stages after the last queue.
/// For a custom owned stream or separate contexts, use [`connect`].
///
/// ```rust
#[doc = include_str!("../../examples/queue.rs")]
/// ```
pub struct Queue<Upstream, Downstream, Capacity = UseField<Symbol!("queue_capacity")>>(
    PhantomData<(Upstream, Downstream, Capacity)>,
);

impl<Upstream, Downstream, Capacity> Queue<Upstream, Downstream, Capacity> {
    /// Start both stages on the application's executor. Inline work runs
    /// when the caller reads or waits. Local and worker stages can advance
    /// immediately. Their owner can outlive the application used for setup
    /// as long as the executor keeps running.
    // Capture the setup borrow only through Run. Inline stages need it,
    // but spawned stages already own their application.
    pub fn start<'a, App, Code, S, Run, Via>(
        app: &'a App,
        tag: PhantomData<Code>,
        source: S,
    ) -> impl Connection<Item = Run::Item, Error = Infallible>
    + use<Upstream, Downstream, Capacity, App, Code, S, Run, Via>
    where
        S: Stream,
        Self: Computer<&'a App, Code, (), Output: StartQueue<S, Via, Run = Run>>,
        Run: QueueRun,
    {
        Self::compute(&app, tag, ())
            .start_queue(source)
            .into_owner()
    }
}

/// A queue and its two configured stages, before the source is attached.
pub struct PreparedQueue<'a, App, Upstream, Downstream, Executor> {
    app: &'a App,
    upstream: Upstream,
    downstream: Downstream,
    capacity: NonZeroUsize,
    executor: PhantomData<Executor>,
}

// A queue binds the same prepared cancellation policy across two drivers.
pub struct Fifo;

#[cgp_impl(Queue<Upstream, Downstream, Capacity>)]
impl<'a, App, Code, Previous, Upstream, Downstream, Capacity, P, C, Policy> Computer<Code, Previous>
    for &'a App
where
    App: HasAsyncExecutor + HasErrorType,
    Capacity: FieldGetter<App, Queue<Upstream, Downstream, Capacity>, Value = NonZeroUsize>,
    Upstream: Computer<&'a App, Code, Previous, Output = P>,
    Downstream: Computer<&'a App, Code, (), Output = C>,
    P: StreamLifecycle<App>,
    C: StreamLifecycle<App>,
    P::Lifecycle: IntakePolicy<App>,
    C::Lifecycle: IntakePolicy<App>,
    <P::Lifecycle as IntakePolicy<App>>::Policy:
        Combine<<C::Lifecycle as IntakePolicy<App>>::Policy, Policy = Policy>,
    Policy: Prepare<App, PreparedQueue<'a, App, P, C, App::Executor>, Fifo>,
{
    type Output = Policy::Output;

    fn compute(&self, tag: PhantomData<Code>, previous: Previous) -> Self::Output {
        Policy::prepare(
            *self,
            PreparedQueue {
                app: self,
                upstream: Upstream::compute(self, tag, previous),
                downstream: Downstream::compute(self, tag, ()),
                capacity: *Capacity::get_field(self, PhantomData),
                executor: PhantomData,
            },
        )
    }
}

// Only the first input owns intake. Items in each FIFO already belong to
// this pipeline. Read them to completion, even when dispatch is closed.
delegate_components! {
    <'a, App, P, C, Exec> PreparedQueue<'a, App, P, C, Exec> {
        StreamCancellationComponent: Propagate
    }
}

impl<S: Stream, App: HasErrorType, P, C, Exec, Via> ForwardStop<S, App::Error, Via>
    for PreparedQueue<'_, App, P, C, Exec>
where
    Self: AttachStream<S, (), Via> + BindStop<App::Error, Intake>,
    <Self as BindStop<App::Error, Intake>>::Bound: AttachStream<S, Item = Self::Item>,
{
    fn forward_stop(
        self,
        source: S,
        stop: Option<Cancellation<App::Error>>,
    ) -> impl Stream<Item = Self::Item> {
        self.bind_stop(stop).attach(source)
    }
}

pub struct Intake;
pub struct Accepted;

trait BindStop<E, Input> {
    type Bound;
    type Output;
    fn bind_stop(self, stop: Option<Cancellation<E>>) -> Self::Bound;
}

pub struct Source<E, Input>(Option<Cancellation<E>>, PhantomData<fn() -> Input>);

impl<E, Input> BindStop<E, Input> for () {
    type Bound = Source<E, Input>;
    type Output = Input;
    fn bind_stop(self, stop: Option<Cancellation<E>>) -> Self::Bound {
        Source(stop, PhantomData)
    }
}

impl<E> BindStop<E, Intake> for super::DrainResults {
    type Bound = Source<E, Accepted>;
    type Output = Accepted;
    fn bind_stop(self, stop: Option<Cancellation<E>>) -> Self::Bound {
        Source(stop, PhantomData)
    }
}

impl<E, Input> Source<E, Input> {
    fn open<S: Stream>(self, source: S) -> impl Stream<Item = S::Item>
    where
        Input: Origin,
    {
        super::cancellation::intake(source, self.0.filter(|_| Input::READ))
    }
}

trait Origin {
    const READ: bool;
}
impl Origin for Intake {
    const READ: bool = true;
}
impl Origin for Accepted {
    const READ: bool = false;
}

impl<S: Stream, E, Input: Origin> AttachStream<S> for Source<E, Input> {
    type Item = S::Item;
    fn attach(self, source: S) -> impl Stream<Item = S::Item> {
        self.open(source)
    }
}

pub(super) trait Gate<T, E> {
    fn stop(&self) -> Option<Cancellation<E>> {
        None
    }
    fn check(&self, item: T) -> Result<T, E>;
}
impl<T, E> Gate<T, E> for () {
    fn check(&self, item: T) -> Result<T, E> {
        Ok(item)
    }
}

impl<T, E> Gate<T, E> for Source<E, Intake> {
    fn stop(&self) -> Option<Cancellation<E>> {
        self.0.clone()
    }
    fn check(&self, item: T) -> Result<T, E> {
        admit_input(self.0.as_ref(), item)
    }
}
impl<T, E> Gate<Result<T, E>, E> for Source<E, Accepted> {
    fn stop(&self) -> Option<Cancellation<E>> {
        self.0.clone()
    }
    fn check(&self, item: Result<T, E>) -> Result<Result<T, E>, E> {
        admit_result(self.0.as_ref(), item)
    }
}
impl<E, Input> Clone for Source<E, Input> {
    fn clone(&self) -> Self {
        Self(self.0.clone(), PhantomData)
    }
}

impl<'a, App, Code, Job, P: BindStop<E, Input>, E, Input> BindStop<E, Input>
    for PreparedMap<'a, App, Code, Job, P>
{
    type Bound = PreparedMap<'a, App, Code, Job, P::Bound, Source<E, P::Output>>;
    type Output = Accepted;
    fn bind_stop(self, stop: Option<Cancellation<E>>) -> Self::Bound {
        PreparedMap {
            app: self.app,
            previous: self.previous.bind_stop(stop.clone()),
            limit: self.limit,
            handler: self.handler,
            gate: Source(stop, PhantomData),
        }
    }
}
impl<P: BindStop<E, Input>, E, Input> BindStop<E, Input> for PreparedSelection<P> {
    type Bound = PreparedSelection<P::Bound>;
    type Output = Accepted;
    fn bind_stop(self, stop: Option<Cancellation<E>>) -> Self::Bound {
        PreparedSelection(self.0.bind_stop(stop))
    }
}
impl<'a, App, P: BindStop<E, Input>, C: BindStop<E, Accepted>, Exec, E, Input> BindStop<E, Input>
    for PreparedQueue<'a, App, P, C, Exec>
{
    type Bound = PreparedQueue<'a, App, P::Bound, C::Bound, Exec>;
    type Output = Accepted;
    fn bind_stop(self, stop: Option<Cancellation<E>>) -> Self::Bound {
        PreparedQueue {
            app: self.app,
            upstream: self.upstream.bind_stop(stop.clone()),
            downstream: self.downstream.bind_stop(stop),
            capacity: self.capacity,
            executor: PhantomData,
        }
    }
}

// Traverse forwarding wrappers only while binding the complete queue.
// The downstream input is already accepted, so never interrupt its read.
impl<P: BindStop<E, I>, E, I> BindStop<E, I> for ForwardResults<P> {
    type Bound = P::Bound;
    type Output = P::Output;
    fn bind_stop(self, stop: Option<Cancellation<E>>) -> Self::Bound {
        self.0.bind_stop(stop)
    }
}
impl<P: BindStop<E, I>, A: HasErrorType<Error = E>, E, I, D> BindStop<E, I>
    for PreparedCancellation<P, A, D>
{
    type Bound = P::Bound;
    type Output = P::Output;
    fn bind_stop(self, stop: Option<Cancellation<E>>) -> Self::Bound {
        self.stage.bind_stop(stop.or(Some(self.stop)))
    }
}
// A direct group occupies one slot. Reuse map admission on either side of the FIFO.
impl<'a, A, C, J, P: BindStop<E, I>, E, I> BindStop<E, I> for PreparedParallel<'a, A, C, J, P> {
    type Bound = <PreparedMap<'a, A, C, J, P> as BindStop<E, I>>::Bound;
    type Output = Accepted;
    fn bind_stop(self, stop: Option<Cancellation<E>>) -> Self::Bound {
        PreparedMap::<'a, A, C, J, P>::new(self.app, self.previous, NonZeroUsize::MIN)
            .bind_stop(stop)
    }
}

impl<S: Stream, Q: BindStop<E, Intake, Bound = B>, E, B, App: HasErrorType<Error = E>> StartQueue<S>
    for ForwardResults<PreparedCancellation<Q, App, Fifo>>
where
    B: StartQueue<S>,
{
    type Run = <B as StartQueue<S>>::Run;
    fn start_queue(self, source: S) -> Self::Run {
        self.0.bind_stop(None).start_queue(source)
    }
}

impl<S: Stream, Q: BindStop<E, Intake, Bound = B>, E, B, App: HasErrorType<Error = E>>
    AttachStream<S, Drain<E>> for PreparedCancellation<Q, App, Fifo>
where
    B: StartQueue<S>,
{
    type Item = <<B as StartQueue<S>>::Run as QueueRun>::Item;
    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        ForwardResults(self).start_queue(source).into_owner()
    }
}

/// Bind a prepared queue to its source on the selected executor.
pub trait StartQueue<S: Stream, Via = ()> {
    /// Inline work can borrow. Spawned work retains only the task handles.
    type Run: QueueRun;

    /// Take ownership of the input and both stages.
    fn start_queue(self, source: S) -> Self::Run;
}

/// Produce the connection owner without retaining a borrow of the spawner.
pub trait QueueRun {
    /// Outputs of the downstream stage, including item errors.
    type Item;

    /// Return the owner for reading, cancellation and shutdown.
    fn into_owner(self) -> impl Connection<Item = Self::Item, Error = Infallible>;
}

impl<S: Stream, App, P, C, Exec, Via> AttachStream<S, (), Via>
    for PreparedQueue<'_, App, P, C, Exec>
where
    Self: StartQueue<S, Via>,
    Via: QueuePath,
{
    type Item = <<Self as StartQueue<S, Via>>::Run as QueueRun>::Item;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        self.start_queue(source).into_owner()
    }
}

// Keep the default path for ordinary stages. An inline queue connects
// each side independently, so unwrap a group's forwarding tag at the FIFO.
trait QueuePath {}
impl QueuePath for () {}
impl<L, R> QueuePath for (L, R) {}

type Plain = ((), ());
type Group<E> = (super::GroupMode<E>, Forwarded);

macro_rules! inline_queue {
    ($path:ty, $input:ty, $output:ty $(, $bound:ident)?) => {
        impl<S, App, P, C> StartQueue<S, $path> for PreparedQueue<'_, App, P, C, InlineExecution>
        where
            S: Stream,
            $(App: $bound,)?
            (Self, S, PhantomData<($input, $output)>): QueueRun,
        {
            type Run = (Self, S, PhantomData<($input, $output)>);

            fn start_queue(self, source: S) -> Self::Run {
                (self, source, PhantomData)
            }
        }
    };
}

inline_queue!((), Plain, Plain);
inline_queue!((Forwarded, ()), Group<App::Error>, Plain, HasErrorType);
inline_queue!(((), Forwarded), Plain, Group<App::Error>, HasErrorType);
inline_queue!(
    (Forwarded, Forwarded),
    Group<App::Error>,
    Group<App::Error>,
    HasErrorType
);

impl<S, App, P, C, M, V, N, W> QueueRun
    for (
        PreparedQueue<'_, App, P, C, InlineExecution>,
        S,
        PhantomData<((M, V), (N, W))>,
    )
where
    App: HasAsyncExecutor<Executor = InlineExecution>,
    S: Stream,
    P: AttachStream<S, M, V>,
    C: AttachStream<StageInput<P::Item>, N, W>,
{
    type Item = C::Item;

    fn into_owner(self) -> impl Connection<Item = Self::Item, Error = Infallible> {
        let (plan, source, _) = self;
        connect(plan.capacity, plan.upstream.attach(source))
            .start(plan.app, |input| plan.downstream.attach(input))
    }
}

impl<T, H: TaskHandle<bool>> QueueRun for OwnedConnection<T, H> {
    type Item = T;

    fn into_owner(self) -> impl Connection<Item = T, Error = Infallible> {
        self
    }
}

trait SpawnQueue<S, H> {
    type Item;
    fn spawn_queue(self, source: S, scope: &mut QueueScope<H>) -> QueuePair<Self::Item, H>;
}

// AttachStream deliberately permits borrowed and thread-local streams.
// Recover 'static for owned stages and Send only at the worker boundary.
macro_rules! owned_queue {
    ($attach:ident, $exec:ident, $spawn:ident, $submit:ident, $handle:ident, $handler:ident, $dispatch:ident $(, $bound:ident)?) => {
        trait $attach<S: Stream, H> {
            type Item;
            fn attach_owned(self, source: S, scope: &mut QueueScope<H>) -> impl Stream<Item = Self::Item> + 'static $(+ $bound)?;
        }

        impl<H, S: Stream + 'static $(+ $bound)?> $attach<S, H> for () {
            type Item = S::Item;

            fn attach_owned(self, source: S, _: &mut QueueScope<H>) -> impl Stream<Item = Self::Item> + 'static $(+ $bound)? {
                source
            }
        }

        impl<H, E: 'static, Input: Origin + 'static, S: Stream + 'static $(+ $bound)?> $attach<S, H>
            for Source<E, Input>
        {
            type Item = S::Item;
            fn attach_owned(self, source: S, _: &mut QueueScope<H>) -> impl Stream<Item = S::Item> + 'static $(+ $bound)? {
                self.open(source)
            }
        }

        impl<App, Code, Job, Previous, S, H, G> $attach<S, H> for PreparedMap<'_, App, Code, Job, Previous, G>
        where
            S: Stream,
            Previous: $attach<S, H>,
            G: Gate<Previous::Item, App::Error> + Clone + 'static $(+ $bound)?,
            Previous::Item: 'static $(+ $bound)?,
            App: HasAsyncExecutor<Executor = $exec> + HasErrorType + Clone + $spawn
                + CanRaiseError<TaskFailure> + 'static $(+ $bound + Sync)?,
            App::Error: 'static $(+ $bound)?,
            Job: $handler<App, Code, Previous::Item> + StreamLifecycle<App> + 'static,
            Job::Dispatch: $dispatch<App, Code, Job, Previous::Item>,
            Job::Output: 'static $(+ $bound)?,
            Code: 'static,
        {
            type Item = Result<Job::Output, App::Error>;

            fn attach_owned(self, source: S, scope: &mut QueueScope<H>) -> impl Stream<Item = Self::Item> + 'static $(+ $bound)? {
                let (previous, map, gate) = self.into_owned();
                let intake = scope.intake();
                let inputs = previous.attach_owned(source, scope);
                CooperativeReads.attach(dispatch_bounded(
                    $exec::own(map.app), intake.attach(inputs), map.limit,
                    move |bound, item| {
                        let gate = gate.clone();
                        async move {
                            let input = gate.check(item)?;
                            Job::Dispatch::start(bound, input, gate.stop()).await
                        }
                    },
                ))
            }
        }

        impl<S, Stage, T, E, H> $attach<S, H> for PreparedSelection<Stage>
        where
            S: Stream,
            Stage: $attach<S, H, Item = Result<Option<T>, E>>,
            T: 'static $(+ $bound)?,
            E: 'static $(+ $bound)?,
        {
            type Item = Result<T, E>;

            fn attach_owned(self, source: S, scope: &mut QueueScope<H>) -> impl Stream<Item = Self::Item> + 'static $(+ $bound)? {
                selected(self.0.attach_owned(source, scope))
            }
        }

        impl<S, App, P, C, H, T> $attach<S, H> for PreparedQueue<'_, App, P, C, $exec>
        where
            S: Stream,
            H: 'static $(+ $bound)?,
            T: 'static $(+ $bound)?,
            Self: SpawnQueue<S, H, Item = T>,
        {
            type Item = T;

            fn attach_owned(self, source: S, scope: &mut QueueScope<H>) -> impl Stream<Item = T> + 'static $(+ $bound)? {
                let pair = self.spawn_queue(source, scope);
                scope.link(pair)
            }
        }

        impl<S, App, P, C, T, U> SpawnQueue<S, App::$handle<bool>> for PreparedQueue<'_, App, P, C, $exec>
        where
            S: Stream,
            App: HasAsyncExecutor<Executor = $exec> + $spawn,
            P: $attach<S, App::$handle<bool>, Item = T>,
            T: 'static $(+ $bound)?,
            C: $attach<StageInput<T>, App::$handle<bool>, Item = U>,
            U: 'static $(+ $bound)?,
        {
            type Item = U;

            fn spawn_queue(self, source: S, scope: &mut QueueScope<App::$handle<bool>>) -> QueuePair<U, App::$handle<bool>> {
                let upstream = self.upstream.attach_owned(source, scope);
                let (produce, consume, delivery) = scope.prepare(self.capacity, upstream, |input, scope| {
                    self.downstream.attach_owned(input, scope)
                });
                (delivery, [self.app.$submit(produce), self.app.$submit(consume)])
            }
        }

        impl<S, App, P, C, U> StartQueue<S> for PreparedQueue<'_, App, P, C, $exec>
        where
            S: Stream,
            App: $spawn,
            Self: SpawnQueue<S, App::$handle<bool>, Item = U>,
        {
            type Run = OwnedConnection<U, App::$handle<bool>>;

            fn start_queue(self, source: S) -> Self::Run {
                let mut scope = QueueScope::new();
                let pair = self.spawn_queue(source, &mut scope);
                scope.finish(pair)
            }
        }
    };
}

owned_queue!(
    AttachLocal,
    LocalExecution,
    CanSpawnLocalTask,
    spawn_local_task,
    LocalJoinHandle,
    Handler,
    Dispatch
);
owned_queue!(
    AttachWorker,
    WorkerExecution,
    CanSpawnTask,
    spawn_task,
    JoinHandle,
    SendHandler,
    WorkerDispatch,
    Send
);
