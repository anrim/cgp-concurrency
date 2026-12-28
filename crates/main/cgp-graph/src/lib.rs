#![no_std]
#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]
#![cfg_attr(feature = "execution", doc = concat!(
    "\n## Check a revision or an open feed\n\n```rust\n",
    include_str!("../examples/revisions.rs"),
    "\n```\n\n",
    include_str!("contracts.md")
))]

extern crate cgp_core as cgp;

#[cfg(feature = "execution")]
mod execution;
mod plan;

use core::marker::PhantomData;

use cgp::prelude::HasErrorType;

/// A nonempty product of handlers. The last handler supplies the result.
///
/// With `execution` enabled, call `handle` or `stream` on this declaration.
/// In a generic CGP pipe with several jobs, use `Dag<Handlers, P>` and let
/// Rust infer `P` at attachment. The command tag stays unchanged.
///
/// # Example
///
/// The application delegates its first job to `Build`. `LoadPolicy` also
/// takes the request. `Approve` asks for the two outputs in reverse order.
///
/// ```rust
#[doc = include_str!("../examples/publish.rs")]
/// ```
///
/// # Compile-time checks
///
/// Each check below changes the example above. An empty graph has no result.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # mod contract {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// const _: () = Dag::<Product![]>::check::<App, Publish, Revision, Receipt, _>();
/// # }
/// ```
///
/// Removing the build leaves the second input of `Approve` without an image.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # mod contract {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// type Missing = Dag<Product![LoadPolicy, Approve]>;
/// const _: () = Missing::check::<App, Publish, Revision, Receipt, _>();
/// # }
/// ```
///
/// Declaring the policy after its consumer is too late.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # mod contract {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// type Forward = Dag<Product![UseContext, Approve, LoadPolicy]>;
/// const _: () = Forward::check::<App, Publish, Revision, Policy, _>();
/// # }
/// ```
///
/// Two policies leave the source of `Approve` ambiguous.
///
/// ```compile_fail,E0282
/// # extern crate cgp_core as cgp;
/// # mod contract {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// type Ambiguous = Dag<Product![UseContext, LoadPolicy, LoadPolicy, Approve]>;
/// const _: () = Ambiguous::check::<App, Publish, Revision, Receipt, _>();
/// # }
/// ```
///
/// `Bundle` supplies the entire `Product![Policy, Image]`. If both parts
/// are also available separately, `Approve` has two valid input sources.
///
/// ```compile_fail,E0282
/// # extern crate cgp_core as cgp;
/// # mod contract {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// # #[cgp_impl(new Bundle)]
/// # impl Handler<Publish, Revision> for App {
/// #     type Output = Product![Policy, Image];
/// #     async fn handle(&self, _: PhantomData<Publish>, _: Revision) -> Result<Self::Output, ()> {
/// #         Ok(product![Policy, Image(1)])
/// #     }
/// # }
/// type Both = Dag<Product![UseContext, LoadPolicy, Bundle, Approve]>;
/// const _: () = Both::check::<App, Publish, Revision, Receipt, _>();
/// # }
/// ```
///
/// An earlier output can go unused. The last job still selects the result.
///
/// ```rust
/// # extern crate cgp_core as cgp;
/// # mod contract {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// type Policies = Dag<Product![UseContext, LoadPolicy]>;
/// const _: () = Policies::check::<App, Publish, Revision, Policy, _>();
/// # }
/// ```
///
/// Replacing `UseContext` with `ReturnInput` creates a second possible
/// input for `LoadPolicy`.
///
/// ```compile_fail,E0282
/// # extern crate cgp_core as cgp;
/// # mod contract {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// # use cgp_handler::ReturnInput;
/// type Collision = Dag<Product![ReturnInput, LoadPolicy]>;
/// const _: () = Collision::check::<App, Publish, Revision, Policy, _>();
/// # }
/// ```
///
/// A second approval would move the same owned outputs twice.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # mod contract {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// type Twice = Dag<Product![UseContext, LoadPolicy, Approve, Approve]>;
/// const _: () = Twice::check::<App, Publish, Revision, Receipt, _>();
/// # }
/// ```
///
/// The application delegates to `Build`, which handles `Publish` only.
/// Changing the command to `Preview` leaves `UseContext` without a provider.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # mod contract {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// struct Preview;
/// type BuildImage = Dag<Product![UseContext]>;
/// const _: () = BuildImage::check::<App, Preview, Revision, Image, _>();
/// # }
/// ```
///
/// The result is a `Receipt` even though an earlier job produces an `Image`.
///
/// ```compile_fail,E0271
/// # extern crate cgp_core as cgp;
/// # mod contract {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// const _: () = Release::check::<App, Publish, Revision, Image, _>();
/// # }
/// ```
pub struct Dag<Handlers, Proof = ()>(PhantomData<(Handlers, Proof)>);

impl<Handlers> Dag<Handlers> {
    /// Check the handler signatures and owned inputs without running any jobs.
    /// Leave the final type argument as `_` so Rust can infer the unique plan.
    pub const fn check<App, Code, Input, Output, Proof>()
    where
        App: HasErrorType,
        Self: DagPlan<App, Code, Input, Proof, Output = Output>,
    {
    }
}

/// A graph whose handlers can be wired for this application and command.
///
/// Use this bound in generic code or [`Dag::check`] for a concrete declaration.
/// `Proof` is inferred from handler signatures and their input sources.
/// The planner derives this sealed trait. An application cannot supply
/// its own proof to give an empty graph a result.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # mod contract {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// use cgp_graph::DagPlan;
/// impl DagPlan<App, Publish, Revision, ()> for Dag<Product![]> {
///     type Output = Receipt;
/// }
/// # }
/// ```
///
/// Use a separate proof parameter for each graph, application, command
/// and request type. The proof for `Policies` cannot resolve the ambiguous
/// request in `Collision`.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # mod contract {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// use cgp_graph::DagPlan;
/// use cgp_handler::ReturnInput;
/// type Policies = Dag<Product![UseContext, LoadPolicy]>;
/// type Collision = Dag<Product![ReturnInput, LoadPolicy]>;
/// const fn check_both<P>()
/// where
///     Policies: DagPlan<App, Publish, Revision, P, Output = Policy>,
///     Collision: DagPlan<App, Publish, Revision, P, Output = Policy>,
/// {}
/// const _: () = check_both::<_>();
/// # }
/// ```
#[diagnostic::on_unimplemented(
    message = "cannot check this DAG for `{App}` with command `{Code}`",
    note = "the first handler must accept `{Input}` and every handler must support this command"
)]
pub trait DagPlan<App: HasErrorType, Code, Input, Proof>:
    plan::Checked<App, Code, Input, Proof>
{
    /// The output of the final handler.
    type Output;
}
