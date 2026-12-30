#![no_std]
#![forbid(unsafe_code)]
// Resolve the README's example links to sections in the generated docs.
#![doc = "
[publish]: crate::Dag#publish-a-revision
[revisions]: #check-an-open-feed

"]
#![doc = include_str!("../README.md")]
#![doc = "
## Check an open feed

`Check` rejects a draft and accepts the next revision on the same feed.

Run the example from the workspace with
`cargo run -p cgp-graph --features execution --example revisions`.
"]
#![cfg_attr(feature = "execution", doc = concat!(
    r#"
```rust
# extern crate cgp_core as cgp;
# mod example {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/revisions.rs"));
# pub async fn run() {
# let app = App { cancel: CancellationToken::new() };
type Check = Dag<Product![Validate]>;
const _: () = Check::check::<App, Publish, u32, u32, _>();

let (feed, input) = bounded(1);
let mut results = pin!(Check::stream(&app, TAG, input));

feed.try_send(0).unwrap();
assert_eq!(results.next().await, Some(Err("draft")));

feed.try_send(2).unwrap();
assert_eq!(results.next().await, Some(Ok(2)));

drop(feed);
assert_eq!(results.next().await, None);
# }
# }
# futures_lite::future::block_on(example::run());
```

<details>
<summary>Show the full example with an interrupted read</summary>

```rust
"#,
    include_str!("../examples/revisions.rs"),
    "\n```\n\n</details>\n\n",
    include_str!("contracts.md")
))]

extern crate cgp_core as cgp;

mod dependencies;
#[cfg(feature = "execution")]
mod execution;
mod index;
mod plan;
mod topology;

pub use dependencies::DagHandlers;
pub use index::{IndexOf, Items, cgp_index};

#[doc(hidden)]
pub mod __private {
    pub use cgp::base::types::{Cons, Nil};
    pub use cgp::component::DelegateComponent;
    pub use cgp::types::{HasType, TypeOf};
    pub use cgp_graph_macros::resolve;

    pub use crate::index::{IndexTable, Indexed};
    pub use crate::plan::{Here, There};
    pub use crate::topology::{Digit, Resolved, Topology, edge, validate};
}

use core::marker::PhantomData;

use cgp::prelude::HasErrorType;

/// A directed acyclic graph of handlers. The last handler supplies the result.
///
/// List producers before their consumers. Each handler can start when
/// its inputs and a job slot are available.
///
/// # Publish a revision
///
/// With two job slots, `Inspect` can check the image from `Build` while
/// `LoadPolicy` runs. `Approve` waits for the report and policy.
///
/// `check_components!` verifies that `UseContext` can call the application's
/// handler for `(Publish, Revision)`. `Release::check` verifies the graph
/// and its `Receipt` result.
///
/// ```rust
/// # extern crate cgp_core as cgp;
/// # mod example {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// check_components! {
///     App { HandlerComponent: (Publish, Revision) }
/// }
///
/// # const _: () = {
/// type Release = Dag<Product![UseContext, LoadPolicy, Inspect, Approve]>;
/// const _: () = Release::check::<App, Publish, Revision, Receipt, _>();
/// # };
/// # }
/// ```
///
/// Both checks work without an executor. Enable `execution` to call
/// `Release::handle` or `Release::stream`.
/// In a pipe with several jobs, write `Dag<Handlers, P>` and let Rust
/// infer `P` when you attach the source.
///
/// <details>
/// <summary>Show the complete publishing example</summary>
///
/// ```rust
#[doc = include_str!("../examples/publish.rs")]
/// ```
///
/// </details>
///
/// # Compile-time checks
///
/// Rust rejects missing or ambiguous inputs, repeated moves and mismatched
/// commands or results.
///
/// <details>
/// <summary>Show valid and invalid graphs</summary>
///
/// An empty graph has no handler to produce a result.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # mod contract {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// const _: () = Dag::<Product![]>::check::<App, Publish, Revision, Receipt, _>();
/// # }
/// ```
///
/// Without `Inspect`, no job produces the `Report` that `Approve` needs.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # mod contract {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// type Missing = Dag<Product![UseContext, LoadPolicy, Approve]>;
/// const _: () = Missing::check::<App, Publish, Revision, Receipt, _>();
/// # }
/// ```
///
/// `Approve` cannot use a policy produced by a later job.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # mod contract {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// type Forward = Dag<Product![UseContext, Inspect, Approve, LoadPolicy]>;
/// const _: () = Forward::check::<App, Publish, Revision, Policy, _>();
/// # }
/// ```
///
/// With two `LoadPolicy` jobs, Rust cannot choose which policy to approve.
///
/// ```compile_fail,E0283
/// # extern crate cgp_core as cgp;
/// # mod contract {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// type Ambiguous = Dag<Product![UseContext, LoadPolicy, LoadPolicy, Inspect, Approve]>;
/// const _: () = Ambiguous::check::<App, Publish, Revision, Receipt, _>();
/// # }
/// ```
///
/// `Bundle` supplies the entire `Product![Report, Policy]`. If both parts
/// are also available separately, `Approve` has two valid input sources.
///
/// ```compile_fail,E0282
/// # extern crate cgp_core as cgp;
/// # mod contract {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// # #[cgp_impl(new Bundle)]
/// # impl Handler<Publish, Revision> for App {
/// #     type Output = Product![Report, Policy];
/// #     async fn handle(&self, _: PhantomData<Publish>, _: Revision) -> Result<Self::Output, &'static str> {
/// #         Ok(product![Report(1), Policy])
/// #     }
/// # }
/// type Both = Dag<Product![UseContext, LoadPolicy, Inspect, Bundle, Approve]>;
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
/// type Twice = Dag<Product![UseContext, LoadPolicy, Inspect, Approve, Approve]>;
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
///
/// </details>
pub struct Dag<Handlers, Proof = ()>(PhantomData<(Handlers, Proof)>);

impl<Handlers> Dag<Handlers> {
    /// Check the graph without running any jobs.
    ///
    /// Pass the application, command, input and expected output types.
    /// Use `_` to infer each input's source, as in the
    /// [publishing example](Dag#publish-a-revision).
    pub const fn check<App, Code, Input, Output, Proof>()
    where
        App: HasErrorType,
        Self: DagPlan<App, Code, Input, Proof, Output = Output>,
    {
    }
}

/// A graph with valid inputs and a known output for one application and command.
///
/// Use this bound to accept any graph that produces a `Receipt`.
/// For a specific graph, use [`Dag::check`].
///
/// ```rust
/// # extern crate cgp_core as cgp;
/// # mod example {
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
/// use cgp_graph::DagPlan;
///
/// const fn accepts_release<G, P>()
/// where
///     G: DagPlan<App, Publish, Revision, P, Output = Receipt>,
/// {}
///
/// const _: () = accepts_release::<Release, _>();
/// # }
/// ```
///
/// Rust infers `P` from the handler signatures. This trait is sealed.
/// An application cannot supply its own proof to give an empty graph a result.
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
