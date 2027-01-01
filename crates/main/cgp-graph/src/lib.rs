#![no_std]
#![forbid(unsafe_code)]
// Resolve the README's example links to sections in the generated docs.
#![doc = "
[publish]: #publish-a-revision
[revisions]: #check-an-open-feed

"]
#![doc = include_str!("../README.md")]
#![doc = concat!(
    "\n## Publish a revision\n\n",
    "<details>\n<summary>Show the full publishing example</summary>\n\n```rust\n",
    include_str!("../examples/publish.rs"),
    "```\n\n</details>\n\n",
    "Bind `HandlerComponent: Release` to handle `Publish` on one revision or a feed."
)]
#![cfg_attr(feature = "execution", doc = concat!(
    include_str!("docs/examples.md"),
    "\n<details>\n<summary>Show the full example with an interrupted read</summary>\n\n```rust\n",
    include_str!("../examples/revisions.rs"),
    "\n```\n\n</details>\n\n",
    include_str!("docs/contracts.md")
))]
#![cfg_attr(
    not(feature = "execution"),
    doc = "
## Check an open feed

Run `cargo run -p cgp-graph --features execution --example revisions`
to check a draft and the next revision before the feed closes.
"
)]

extern crate cgp_core as cgp;

#[cfg(feature = "execution")]
mod execution;
mod handlers;
mod index;
mod topology;

pub use handlers::DagHandlers;
pub use index::{IndexOf, Items, cgp_index};

#[doc(hidden)]
pub mod __private {
    pub use cgp::base::types::{Cons, Nil};
    pub use cgp::component::DelegateComponent;
    pub use cgp::field::traits::HasFields;
    pub use cgp::macros::delegate_components;
    pub use cgp::types::{HasType, TypeOf, TypeProviderComponent, UseDelegatedType};
    pub use cgp_graph_macros::resolve;

    pub use crate::index::{IndexTable, Indexed};
    pub use crate::topology::{
        Digit, Here, IndexedGraph, NodesOf, PathsOf, There, Topology, edge, validate,
    };
}
