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
//! graph tag to its own generated handler (for example, `Endpoint: Endpoint` in a
//! `UseDelegate` table). Commands can return owned, non-`Send` values. Their
//! output types must be `'static` for these unit-input definitions.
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

use cgp::prelude::*;
pub use cgp_concurrency_macros::graph;
use cgp_handler::{CanHandle, Handler, HandlerComponent};
pub use hypershell_macro::hypershell;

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
