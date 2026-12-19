use core::convert::Infallible;
use core::num::NonZeroUsize;

use futures_util::{Stream, StreamExt, TryStream};

use super::{Connection, ConnectionBuilder, ConnectionStages, InlineConnection, StageInput};
use crate::{HasAsyncExecutor, InlineExecution};

/// Execution capability selected by the application's [executor](HasAsyncExecutor).
///
/// For a generic application, take the builder returned by [`connect`] so Rust
/// infers the producer future `P`. Use [`ConnectionItems<C>`](ConnectionItems)
/// for a consumer stream `C` that treats every item as data. The executor
/// supplies the ownership and transfer bounds. For [`crate::stream::connect_with`],
/// use the fallible consumer stream `C` directly in place of `ConnectionItems<C>`.
///
/// ```rust
/// use core::{num::NonZeroUsize, pin::pin};
/// use cgp_concurrency::prelude::*;
/// use stream::{ConnectionBuilder, ConnectionItems, StageInput, StartConnection};
/// use futures_lite::{StreamExt, future::block_on};
///
/// fn reader<App, P, T, Owner>(app: &App, source: ConnectionBuilder<P, T>) -> Owner
/// where
///     App: HasAsyncExecutor,
///     App::Executor: StartConnection<App, P, ConnectionItems<StageInput<T>>, T, Owner = Owner>,
///     P: Future<Output = ()>,
/// {
///     source.start(app, |input| input)
/// }
///
/// let feed = stream::connect(NonZeroUsize::MIN, stream::once("ready"));
/// let mut output = pin!(reader(&ErrorOnly::<()>::default(), feed));
/// assert_eq!(block_on(output.next()), Some("ready"));
/// assert_eq!(block_on(output.wait()), Some(ConnectionOutcome::Drained));
/// ```
pub trait StartConnection<App, P, C: TryStream, T> {
    /// Owns both stages until completion or drop.
    type Owner: Connection<Item = C::Ok, Error = C::Error>;

    // The builder owns stage construction and passes the pair to the executor.
    #[doc(hidden)]
    fn start(app: &App, stages: ConnectionStages<P, C, T>) -> Self::Owner;
}

impl<App, P: Future<Output = ()>, C: TryStream, T> StartConnection<App, P, C, T>
    for InlineExecution
{
    type Owner = InlineConnection<P, C, T>;

    fn start(_: &App, stages: ConnectionStages<P, C, T>) -> Self::Owner {
        InlineConnection {
            producer: Some(stages.producer),
            consumer: Some(stages.consumer),
            producer_closed: false,
            unread: None,
            report: stages.shutdown.report,
            cause: stages.shutdown.cause.peekable(),
        }
    }
}

/// Prepare a source with a bounded queue. Supply the application and
/// consumer to [`start`](ConnectionBuilder::start).
///
/// The consumer factory runs once on the caller. A queue slot counts from
/// enqueue until the consumer takes the item. One additional item can wait
/// to enter. The producer is not polled again until that send succeeds.
/// All output items are data, including errors. Use [`crate::stream::connect_with`] for stage errors.
///
/// - [`InlineExecution`] drives both stages on reads and waits. They can borrow
///   local data. Dropping the owner releases both immediately.
/// - [`crate::LocalExecution`] uses [`crate::runtime::CanSpawnLocalTask`] for
///   owned, possibly non-`Send` stages.
/// - [`crate::WorkerExecution`] uses [`crate::runtime::CanSpawnTask`]. Only submitted
///   stages and the values crossing task boundaries must be `Send`.
///
/// Owned stages can progress while the reader pauses. One unread output
/// holds the consumer until the reader takes it. Dropping the owner requests
/// abort of both tasks. Drive the executor to finish cleanup.
///
/// ```rust
#[doc = include_str!("../../../examples/connect_inline.rs")]
/// ```
#[cfg_attr(feature = "smol", doc = concat!("\n\n```rust\n", include_str!("../../../examples/connect_owned.rs"), "\n```"))]
pub fn connect<T>(
    capacity: NonZeroUsize,
    producer: impl Stream<Item = T>,
) -> ConnectionBuilder<impl Future<Output = ()>, T> {
    ConnectionBuilder {
        producer: super::connect_with(capacity, |mut output| async move {
            let _ = output.forward(producer).await;
        }),
    }
}

/// Consumer type for a generic [`StartConnection`] bound with [`connect`].
/// The builder wraps every item, including an item error, as a successful delivery.
pub type ConnectionItems<C> = futures_util::stream::Map<
    C,
    fn(<C as Stream>::Item) -> Result<<C as Stream>::Item, Infallible>,
>;

impl<P: Future<Output = ()>, T> ConnectionBuilder<P, T> {
    /// Build the consumer on the caller and start both stages on the
    /// executor wired on `app`. Only the resulting stream crosses task boundaries.
    ///
    /// Local tasks cannot retain an input borrowed from the caller.
    ///
    /// ```compile_fail,E0521
    /// use core::num::NonZeroUsize;
    /// use cgp_concurrency::prelude::*;
    ///
    /// fn start<App>(app: &App, line: &str)
    /// where
    ///     App: HasAsyncExecutor<Executor = LocalExecution> + CanSpawnLocalTask,
    /// {
    ///     let _owner = stream::connect(NonZeroUsize::MIN, stream::once(line))
    ///         .start(app, |input| input);
    /// }
    /// ```
    ///
    /// A worker cannot take ownership of a thread-local value.
    ///
    /// ```compile_fail,E0277
    /// use core::num::NonZeroUsize;
    /// use std::rc::Rc;
    /// use cgp_concurrency::prelude::*;
    ///
    /// fn start<App>(app: &App)
    /// where
    ///     App: HasAsyncExecutor<Executor = WorkerExecution> + CanSpawnTask,
    /// {
    ///     let _owner = stream::connect(NonZeroUsize::MIN, stream::once(Rc::new(1)))
    ///         .start(app, |input| input);
    /// }
    /// ```
    pub fn start<App, C>(
        self,
        app: &App,
        consumer: impl FnOnce(StageInput<T>) -> C,
    ) -> <App::Executor as StartConnection<App, P, ConnectionItems<C>, T>>::Owner
    where
        App: HasAsyncExecutor,
        C: Stream,
        App::Executor: StartConnection<App, P, ConnectionItems<C>, T>,
    {
        self.producer.start(app, |input| -> ConnectionItems<C> {
            consumer(input).map(Ok)
        })
    }
}
