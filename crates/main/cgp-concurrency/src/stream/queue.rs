use core::convert::Infallible;
use core::num::NonZeroUsize;

use cgp::field::impls::UseField;
use cgp::field::traits::FieldGetter;
use cgp::prelude::*;
use cgp_handler::{Computer, ComputerComponent, Handler};
use futures_util::Stream;

use super::connection::{QueuePair, QueueScope};
use super::{
    AttachStream, Connection, OwnedConnection, PreparedMap, PreparedSelection, StageInput, connect,
    selected,
};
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
/// Inline stages can borrow and use any [`AttachStream`] implementation.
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
    pub fn start<'a, App, Code, S, Run>(
        app: &'a App,
        tag: PhantomData<Code>,
        source: S,
    ) -> impl Connection<Item = Run::Item, Error = Infallible>
    + use<Upstream, Downstream, Capacity, App, Code, S, Run>
    where
        S: Stream,
        Self: Computer<&'a App, Code, (), Output: StartQueue<S, Run = Run>>,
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

#[cgp_impl(Queue<Upstream, Downstream, Capacity>)]
impl<'a, App, Code, Previous, Upstream, Downstream, Capacity> Computer<Code, Previous> for &'a App
where
    App: HasAsyncExecutor,
    Capacity: FieldGetter<App, Queue<Upstream, Downstream, Capacity>, Value = NonZeroUsize>,
    Upstream: Computer<&'a App, Code, Previous>,
    Downstream: Computer<&'a App, Code, ()>,
{
    type Output = PreparedQueue<'a, App, Upstream::Output, Downstream::Output, App::Executor>;

    fn compute(&self, tag: PhantomData<Code>, previous: Previous) -> Self::Output {
        PreparedQueue {
            app: self,
            upstream: Upstream::compute(self, tag, previous),
            downstream: Downstream::compute(self, tag, ()),
            capacity: *Capacity::get_field(self, PhantomData),
            executor: PhantomData,
        }
    }
}

/// Bind a prepared queue to its source on the selected executor.
pub trait StartQueue<S: Stream> {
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

impl<S: Stream, App, P, C, Exec> AttachStream<S> for PreparedQueue<'_, App, P, C, Exec>
where
    Self: StartQueue<S>,
{
    type Item = <<Self as StartQueue<S>>::Run as QueueRun>::Item;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        self.start_queue(source).into_owner()
    }
}

impl<S, App, P, C> StartQueue<S> for PreparedQueue<'_, App, P, C, InlineExecution>
where
    S: Stream,
    (Self, S): QueueRun,
{
    type Run = (Self, S);

    fn start_queue(self, source: S) -> Self::Run {
        (self, source)
    }
}

impl<S, App, P, C> QueueRun for (PreparedQueue<'_, App, P, C, InlineExecution>, S)
where
    App: HasAsyncExecutor<Executor = InlineExecution>,
    S: Stream,
    P: AttachStream<S>,
    C: AttachStream<StageInput<P::Item>>,
{
    type Item = C::Item;

    fn into_owner(self) -> impl Connection<Item = Self::Item, Error = Infallible> {
        let (plan, source) = self;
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
    ($attach:ident, $exec:ident, $spawn:ident, $submit:ident, $handle:ident, $handler:ident $(, $bound:ident)?) => {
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

        impl<App, Code, Job, Previous, S, H> $attach<S, H> for PreparedMap<'_, App, Code, Job, Previous>
        where
            S: Stream,
            Previous: $attach<S, H>,
            Previous::Item: 'static $(+ $bound)?,
            App: HasAsyncExecutor<Executor = $exec> + HasErrorType + Clone + $spawn
                + CanRaiseError<TaskFailure> + 'static $(+ $bound + Sync)?,
            App::Error: 'static $(+ $bound)?,
            Job: $handler<App, Code, Previous::Item> + 'static,
            Job::Output: 'static $(+ $bound)?,
            Code: 'static,
        {
            type Item = Result<Job::Output, App::Error>;

            fn attach_owned(self, source: S, scope: &mut QueueScope<H>) -> impl Stream<Item = Self::Item> + 'static $(+ $bound)? {
                let (previous, map) = self.into_owned();
                let intake = scope.intake();
                let inputs = previous.attach_owned(source, scope);
                map.dispatch(intake.attach(inputs))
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
    Handler
);
owned_queue!(
    AttachWorker,
    WorkerExecution,
    CanSpawnTask,
    spawn_task,
    JoinHandle,
    SendHandler,
    Send
);
