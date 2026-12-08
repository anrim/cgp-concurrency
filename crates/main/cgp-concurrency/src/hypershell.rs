//! Hypershell syntax for composing application commands with [`GraphHandlers`](crate::GraphHandlers).
//!
//! Annotate a `hypershell! { Graph[...] }` type alias with `#[graph(limit = 2)]`.
//! Alternatively, use `#[graph(limit_from = Provider)]` with a CGP field getter
//! keyed by the graph alias. Each invocation reads one `NonZeroUsize` before
//! scheduling. The example below selects a named field on the application.
//!
//! Roots receive `()`. `Apply<H, Inputs[A]>` passes A's value to command H.
//! Multiple inputs form a CGP product in the listed order. Use `Shared<A>` to
//! pass an `Arc` to every reader. References name earlier registrations. When a
//! command appears more than once, `At<N>` selects its zero-based registration.
//! The handler returns the terminal nodes in declaration order, unwrapping a single result.
//!
//! Each command is a CGP code tag. Wire the commands to their providers and the
//! graph tag to its generated handler. Bind `Endpoint: Endpoint` on each application.
//! The application's [`AsyncExecutorComponent`](crate::AsyncExecutorComponent) selects
//! how each command starts. All providers use `Endpoint` for the limit lookup.
//! Command outputs must be `'static`. Inline and local commands may hold `Rc` across awaits.
//!
//! For each worker command, use [`impl_send_handler!`](crate::impl_send_handler)
//! on `UseContext` with the application, command tag and input type. This checks
//! the future returned by the application's binding, including nested graph stages.
//!
//! ```rust
#![doc = include_str!("../examples/hypershell.rs")]
//! ```
//!
//! Reading an owned registration twice is a Rust move error.
//!
//! ```compile_fail,E0382
//! extern crate cgp_core as cgp;
//! use cgp::prelude::*;
//! use cgp_concurrency::hypershell::*;
//! struct Fetch;
//! struct Index;
//! struct Store;
//! #[graph(limit = 2)]
//! type Catalog = hypershell! {
//!     Graph[Fetch, Apply<Index, Inputs[Fetch]>, Apply<Store, Inputs[Fetch]>]
//! };
//! ```

use core::marker::PhantomData;

use cgp::component::UseContext;
use cgp::prelude::*;
pub use cgp_concurrency_macros::graph;
use cgp_handler::{CanHandle, Handler, HandlerComponent};
pub use hypershell_macro::hypershell;

use crate::SendHandler;

/// Share the output of this registration with its readers.
pub struct Shared<Node>(PhantomData<Node>);
/// Call a command with the values from its input registrations.
pub struct Apply<Command, Sources>(PhantomData<(Command, Sources)>);
/// Ordered input registrations of an `Apply` command.
pub struct Inputs<Sources>(PhantomData<Sources>);
/// Select a registration by its zero-based position in the graph declaration.
pub struct At<const N: usize>;

/// Forward a graph node to the application's handler for its Hypershell command.
#[doc(hidden)]
pub struct Call<Command>(PhantomData<Command>);

#[cgp_impl(Call<Command>)]
#[use_type(HasErrorType.Error)]
#[uses(CanHandle<Command, Input, Output = Output>)]
impl<Code, Command, Input, Output> Handler<Code, Input> {
    type Output = Output;

    async fn handle(&self, _: PhantomData<Code>, input: Input) -> Result<Output, Error> {
        self.handle(PhantomData::<Command>, input).await
    }
}

impl<App, Code, Command, Input> SendHandler<App, Code, Input> for Call<Command>
where
    App: CanHandle<Command, Input>,
    UseContext:
        SendHandler<App, Command, Input, Output = <App as CanHandle<Command, Input>>::Output>,
{
    fn handle_send(
        app: &App,
        _: PhantomData<Code>,
        input: Input,
    ) -> impl Future<Output = Result<Self::Output, App::Error>> + Send {
        UseContext::handle_send(app, PhantomData::<Command>, input)
    }
}
