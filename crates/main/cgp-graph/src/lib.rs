#![no_std]
#![forbid(unsafe_code)]
// Resolve the README's example links to sections in the generated docs.
#![doc = "
[publish]: #publish-a-revision
[revisions]: #check-an-open-feed

"]
#![doc = include_str!("../README.md")]
#![doc = "
## Publish a revision

Bind `HandlerComponent: Release` to handle `Publish` on one revision or a feed.
"]
#![cfg_attr(
    feature = "execution",
    doc = r#"
```rust
# extern crate cgp_core as cgp;
# mod example {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
# use cgp_concurrency::prelude::{CancellationToken, StreamPipeline, stream};
# use cgp_handler::CanHandle;
# use futures_lite::StreamExt;
# pub async fn run() {
# let app = App {
#     cancel: CancellationToken::new(),
#     max_parallelism: core::num::NonZeroUsize::new(2).unwrap(),
# };
const _: () = Release::check::<App, Publish, Revision, Receipt>();

let tag = PhantomData::<Publish>;
assert_eq!(app.handle(tag, Revision(1)).await, Ok(Receipt(1)));

let revisions = stream::iter([Revision(0), Revision(2)]);
let mut results = core::pin::pin!(Release::stream(&app, tag, revisions));
assert_eq!(results.next().await, Some(Err("missing policy")));
assert_eq!(results.next().await, Some(Ok(Receipt(2))));
# }
# }
# futures_lite::future::block_on(example::run());
```
"#
)]
#![doc = "
<details>
<summary>Show the full publishing example</summary>

```rust
"]
#![doc = include_str!("../examples/publish.rs")]
#![doc = "
```

</details>

## Check an open feed

`Check` rejects a draft and accepts the next revision before the feed closes.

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
type Check = DagHandlers<Graph![Product![Validate], Product![]]>;
const _: () = Check::check::<App, Publish, u32, u32>();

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
mod topology;

pub use dependencies::DagHandlers;
pub use index::{IndexOf, Items, cgp_index};

#[doc(hidden)]
pub mod __private {
    pub use cgp::base::types::{Cons, Nil};
    pub use cgp::component::DelegateComponent;
    pub use cgp::field::traits::HasFields;
    pub use cgp::macros::delegate_components;
    pub use cgp::types::{HasType, TypeOf, TypeProviderComponent, UseDelegatedType};
    pub use cgp_graph_macros::resolve;

    pub use crate::dependencies::{Here, There};
    pub use crate::index::{IndexTable, Indexed};
    pub use crate::topology::{Digit, IndexedGraph, NodesOf, PathsOf, Topology, edge, validate};
}
