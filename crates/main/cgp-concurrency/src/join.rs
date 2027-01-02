use core::borrow::Borrow;
use core::future::Future;

use cgp::base::types::{Cons, Nil};
use cgp::prelude::*;
use cgp_handler::{AsyncComputer, AsyncComputerComponent, Handler};

use crate::executor::{BindBranches, BranchContext, StartBranch};
use crate::group::{BranchList, Branches, HandlerList, JoinBranches};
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
    Handlers: StartList<Self::Executor, Self, Code, Inputs, Output = Outputs>,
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
            JoinBranches::new(branches).await
        }
    }
}

// Only the default selection observes individual branch slots. Keep the
// empty and nonempty products disjoint from external execution providers.
pub struct ObservedJoin;

impl<App, Code> crate::parallel::RunGroup<App, Code, Nil, Nil, Nil> for ObservedJoin
where
    App: HasAsyncExecutor,
    App::Executor: BindBranches<App>,
{
    type Provider = Join<Nil>;
}

impl<App, Code, Head, Tail, Inputs, Results>
    crate::parallel::RunGroup<App, Code, Cons<Head, Tail>, Inputs, Results> for ObservedJoin
where
    App: HasAsyncExecutor,
    App::Executor: BindBranches<App>,
    Cons<Head, Tail>: StartList<App::Executor, App, Code, Inputs, Output = Results>,
{
    type Provider = Join<Cons<Head, Tail>>;
}

// Fork also checks the list shape, but owns its child and selects its own spawner.
trait StartList<Exec: BranchContext, App, Code, Inputs>: HandlerList<App, Code, Inputs> {
    fn branches(app: &Exec::Context<App>, inputs: Inputs)
    -> impl BranchList<Output = Self::Output>;
}

impl<Exec: BranchContext, App, Code> StartList<Exec, App, Code, Nil> for Nil {
    fn branches(_: &Exec::Context<App>, _: Nil) -> impl BranchList<Output = Nil> {
        Nil
    }
}

impl<Exec, App, Code, Head, Tail, Input, Inputs> StartList<Exec, App, Code, Cons<Input, Inputs>>
    for Cons<Head, Tail>
where
    App: HasErrorType,
    Head: Handler<App, Code, Input>,
    Exec: StartBranch<App, Code, Head, Input>,
    Tail: StartList<Exec, App, Code, Inputs>,
{
    fn branches(
        app: &Exec::Context<App>,
        inputs: Cons<Input, Inputs>,
    ) -> impl BranchList<Output = Self::Output> {
        let head = Exec::start(app, inputs.0);
        Branches::new(head, Tail::branches(app, inputs.1))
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
