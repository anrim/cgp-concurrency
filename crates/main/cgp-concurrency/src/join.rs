use core::borrow::Borrow;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};

use cgp::base::types::{Cons, Nil};
use cgp::prelude::*;
use cgp_handler::{AsyncComputer, AsyncComputerComponent, Handler};
use futures_util::future::{MaybeDone, maybe_done};
use pin_project_lite::pin_project;

use crate::executor::{BindBranches, BoundApp, StartBranch};
use crate::runtime::TaskOutcome;
use crate::{ExecutesHandlers, HasAsyncExecutor};

/// Join a fixed `Product!` of CGP [`Handler`] providers.
///
/// Wire to [`AsyncComputerComponent`] and pass one input per handler. The
/// [application executor](crate::AsyncExecutorComponent) starts every branch
/// on first poll. [`InlineExecution`](crate::InlineExecution) supports borrowed inputs and non-`Send` futures.
/// [`LocalExecution`](crate::LocalExecution) spawns owned local tasks.
/// [`WorkerExecution`](crate::WorkerExecution) spawns transferable tasks.
/// Both convert task failures into application errors. All return results in declaration
/// order. An empty product is ready immediately. Dropping a join releases
/// inline futures and requests abort for pending tasks.
///
/// To apply one handler to a finite iterable with a concurrency limit, use [`crate::Map`].
///
/// ## Summarize a borrowed document
///
/// ```rust
#[doc = include_str!("../examples/join.rs")]
/// ```
///
/// ## Compose a join with a reporting handler
///
/// The reporting handler keeps the borrowed label even when parsing the port fails.
///
/// ```rust
/// extern crate cgp_core as cgp;
///
/// use core::num::ParseIntError;
/// use cgp::prelude::*;
/// use cgp_concurrency::prelude::Join;
/// use cgp_handler::{CanHandle, Handler, HandlerComponent, PipeHandlers, Promote, ReturnInput};
///
/// struct App;
/// impl HasErrorType for App {
///     type Error = ParseIntError;
/// }
///
/// #[cgp_impl(new ParsePort)]
/// #[use_type(HasErrorType.Error = ParseIntError)]
/// impl<'a> Handler<(), &'a str> {
///     type Output = u16;
///
///     async fn handle(&self, _: PhantomData<()>, port: &'a str) -> Result<u16, Error> {
///         port.parse()
///     }
/// }
///
/// type Joined<'a> = Product![Result<&'a str, ParseIntError>, Result<u16, ParseIntError>];
///
/// #[cgp_impl(new MakeReport)]
/// #[use_type(HasErrorType.Error = ParseIntError)]
/// impl<'a> Handler<(), Joined<'a>> {
///     type Output = (&'a str, Option<u16>);
///
///     async fn handle(&self, _: PhantomData<()>, results: Joined<'a>) -> Result<Self::Output, Error> {
///         let product![label, port] = results;
///         Ok((label?, port.ok()))
///     }
/// }
///
/// type ReadEndpoint = Join<Product![ReturnInput, ParsePort]>;
///
/// delegate_and_check_components! {
///     App {
///         cgp_concurrency::AsyncExecutorComponent: cgp_concurrency::InlineExecution,
///         #[check_params(((), Product![&'static str, &'static str]))]
///         HandlerComponent: PipeHandlers<Product![Promote<ReadEndpoint>, MakeReport]>,
///     }
/// }
///
/// futures_lite::future::block_on(async {
///     let label = String::from("server");
///     for (port, expected) in [("443", Some(443)), ("invalid", None)] {
///         let inputs = product![label.as_str(), port];
///         let report = App.handle(PhantomData::<()>, inputs).await.unwrap();
///         assert_eq!(report, (label.as_str(), expected));
///     }
/// });
/// ```
///
/// ## Input arity
///
/// A join with one handler rejects an input product with two elements.
///
/// ```compile_fail
/// extern crate cgp_core as cgp;
///
/// use cgp::prelude::*;
/// use cgp_concurrency::prelude::{Join, ReturnInput};
///
/// async fn surplus_input(app: &cgp_concurrency::prelude::ErrorOnly<()>) {
///     type One = Join<Product![ReturnInput]>;
///     One::join(app, product![42_u8, true]).await;
/// }
/// ```
pub struct Join<Handlers>(PhantomData<Handlers>);

impl<Jobs> ExecutesHandlers<Jobs> for Join<Jobs> {}

impl<Handlers> Join<Handlers> {
    /// Join these handlers directly with the unit code tag.
    pub fn join<App, Inputs>(
        app: &App,
        inputs: Inputs,
    ) -> impl Future<Output = <Self as AsyncComputer<App, (), Inputs>>::Output>
    where
        Self: AsyncComputer<App, (), Inputs>,
    {
        Self::compute_async(app, PhantomData, inputs)
    }
}

#[cgp_impl(Join<Handlers>)]
impl<Handlers, Code, Inputs, Outputs> AsyncComputer<Code, Inputs>
where
    Self: HasAsyncExecutor,
    Self::Executor: BindBranches<Self>,
    Handlers: StartList<Self, Code, Inputs, Output = Outputs>,
{
    type Output = Outputs;

    #[expect(
        clippy::manual_async_fn,
        reason = "An async fn captures the command tag and would require Code: Send"
    )]
    fn compute_async(&self, _: PhantomData<Code>, inputs: Inputs) -> impl Future<Output = Outputs> {
        async move {
            let bound = Self::Executor::bind(self);
            let branches = Handlers::branches(bound.borrow(), inputs);
            join_branches(branches).await
        }
    }
}

pub(crate) trait HandlerList<App, Code, Inputs> {
    type Output;
    type TaskOutcomes;
}

impl<App, Code> HandlerList<App, Code, Nil> for Nil {
    type Output = Nil;
    type TaskOutcomes = Nil;
}

impl<App, Code, Head, Tail, Input, Inputs> HandlerList<App, Code, Cons<Input, Inputs>>
    for Cons<Head, Tail>
where
    App: HasErrorType,
    Head: Handler<App, Code, Input>,
    Tail: HandlerList<App, Code, Inputs>,
{
    type Output = Cons<Result<Head::Output, App::Error>, Tail::Output>;
    type TaskOutcomes = Cons<TaskOutcome<Result<Head::Output, App::Error>>, Tail::TaskOutcomes>;
}

// Fork also checks the list shape, but owns its child and selects its own spawner.
trait StartList<App: HasAsyncExecutor, Code, Inputs>: HandlerList<App, Code, Inputs> {
    fn branches(app: &BoundApp<App>, inputs: Inputs) -> impl BranchList<Output = Self::Output>;
}

impl<App: HasAsyncExecutor, Code> StartList<App, Code, Nil> for Nil {
    fn branches(_: &BoundApp<App>, _: Nil) -> impl BranchList<Output = Nil> {
        Nil
    }
}

impl<App, Code, Head, Tail, Input, Inputs> StartList<App, Code, Cons<Input, Inputs>>
    for Cons<Head, Tail>
where
    App: HasErrorType + HasAsyncExecutor,
    Head: Handler<App, Code, Input>,
    App::Executor: StartBranch<App, Code, Head, Input>,
    Tail: StartList<App, Code, Inputs>,
{
    fn branches(
        app: &BoundApp<App>,
        inputs: Cons<Input, Inputs>,
    ) -> impl BranchList<Output = Self::Output> {
        let head = <App::Executor as StartBranch<App, Code, Head, Input>>::start(app, inputs.0);
        Branches::new(head, Tail::branches(app, inputs.1))
    }
}

// The tail contains only its branch slots. Assemble the product once, after all are ready.
pub(crate) trait BranchList {
    type Output;

    fn poll_all(self: Pin<&mut Self>, cx: &mut Context<'_>) -> bool;
    fn take_outputs(self: Pin<&mut Self>) -> Self::Output;
}

pin_project! {
    pub struct JoinBranches<B> {
        #[pin]
        branches: B,
    }
}

pub(crate) fn join_branches<B: BranchList>(branches: B) -> JoinBranches<B> {
    JoinBranches { branches }
}

impl<B: BranchList<Output = Outputs>, Outputs> Future for JoinBranches<B> {
    type Output = Outputs;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut branches = self.project().branches;
        if branches.as_mut().poll_all(cx) {
            Poll::Ready(branches.take_outputs())
        } else {
            Poll::Pending
        }
    }
}

impl BranchList for Nil {
    type Output = Nil;

    fn poll_all(self: Pin<&mut Self>, _: &mut Context<'_>) -> bool {
        true
    }

    fn take_outputs(self: Pin<&mut Self>) -> Nil {
        Nil
    }
}

pin_project! {
    pub struct Branches<Head: Future, Tail> {
        #[pin]
        head: MaybeDone<Head>,
        #[pin]
        tail: Tail,
    }
}

impl<Head: Future, Tail> Branches<Head, Tail> {
    pub(crate) fn new(head: Head, tail: Tail) -> Self {
        Self {
            head: maybe_done(head),
            tail,
        }
    }
}

impl<Head: Future, Tail: BranchList> BranchList for Branches<Head, Tail> {
    type Output = Cons<Head::Output, Tail::Output>;

    fn poll_all(self: Pin<&mut Self>, cx: &mut Context<'_>) -> bool {
        let branches = self.project();
        let head_ready = branches.head.poll(cx).is_ready();
        let tail_ready = branches.tail.poll_all(cx);
        head_ready && tail_ready
    }

    fn take_outputs(self: Pin<&mut Self>) -> Self::Output {
        let branches = self.project();
        let head = branches.head.take_output().expect("all branches are ready");
        Cons(head, branches.tail.take_outputs())
    }
}

// A fork owns a completed task outcome until the entire product is handed to the caller.
pin_project! {
    pub struct TaskBranches<Head: Future, Tail> {
        #[pin]
        inner: Branches<Head, Tail>,
    }

    impl<Head: Future, Tail> PinnedDrop for TaskBranches<Head, Tail> {
        fn drop(this: Pin<&mut Self>) {
            if let Some(outcome) = this.project().inner.project().head.take_output() {
                crate::runtime::discard(outcome);
            }
        }
    }
}

impl<Head: Future, Tail> TaskBranches<Head, Tail> {
    pub(crate) fn new(head: Head, tail: Tail) -> Self {
        Self {
            inner: Branches::new(head, tail),
        }
    }
}

impl<Head: Future, Tail: BranchList> BranchList for TaskBranches<Head, Tail> {
    type Output = Cons<Head::Output, Tail::Output>;

    fn poll_all(self: Pin<&mut Self>, cx: &mut Context<'_>) -> bool {
        self.project().inner.poll_all(cx)
    }

    fn take_outputs(self: Pin<&mut Self>) -> Self::Output {
        self.project().inner.take_outputs()
    }
}

#[cfg(test)]
mod tests {
    use core::mem::size_of_val;

    use cgp::base::types::{Cons, Nil};
    use cgp::prelude::*;
    use cgp_handler::{
        AsyncComputer, AsyncComputerComponent, CanComputeAsync, Handler, HandlerComponent,
        ReturnInput,
    };
    use futures_lite::future::{block_on, poll_once};

    use super::Join;
    use crate::{AsyncExecutorComponent, InlineExecution};
    delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

    struct App;

    impl HasErrorType for App {
        type Error = ();
    }

    struct EmptyApp;
    struct Read;

    delegate_and_check_components! {
        EmptyApp {
            AsyncExecutorComponent: InlineExecution,
            #[check_params((Read, Nil))]
            AsyncComputerComponent: Join<Nil>,
        }
    }

    #[test]
    fn empty_join_is_ready_on_first_poll_without_an_error_type() {
        let join = EmptyApp.compute_async(PhantomData::<Read>, Nil);
        assert_eq!(block_on(poll_once(join)), Some(Nil));
    }

    #[test]
    fn joins_singleton_product() {
        type One = Join<Product![ReturnInput]>;
        let join = One::compute_async(&App, PhantomData::<Read>, product![42]);
        assert_eq!(block_on(join), product![Ok(42)]);
    }

    #[cgp_impl(new Block)]
    #[use_type(HasErrorType.Error)]
    impl Handler<(), ()> {
        type Output = [u8; 1024];

        async fn handle(&self, _: PhantomData<()>, _: ()) -> Result<Self::Output, Error> {
            Ok([0; 1024])
        }
    }

    type Four<T, Rest = Nil> = Cons<T, Cons<T, Cons<T, Cons<T, Rest>>>>;
    type Eight<T, Rest = Nil> = Four<T, Four<T, Rest>>;
    type Sixteen<T> = Eight<T, Eight<T>>;

    fn future_bytes<Handlers, Inputs: Default>() -> usize
    where
        Join<Handlers>: AsyncComputer<App, (), Inputs>,
    {
        size_of_val(&Join::<Handlers>::compute_async(
            &App,
            PhantomData,
            Inputs::default(),
        ))
    }

    #[test]
    fn doubling_branches_keeps_storage_near_linear() {
        let four = future_bytes::<Four<Block>, Four<()>>();
        let eight = future_bytes::<Eight<Block>, Eight<()>>();
        let sixteen = future_bytes::<Sixteen<Block>, Sixteen<()>>();
        // Allow for alignment and compiler layout differences while catching repeated tail buffers.
        assert!(
            eight <= four * 5 / 2 && sixteen <= eight * 5 / 2,
            "join future bytes for 4, 8, 16 branches: {four}, {eight}, {sixteen}"
        );
    }
}
