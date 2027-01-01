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

### Cancel overlapping requests

`Map::<Echo>::stream` watches the graph’s cancellation token. Once work
starts, keep reading until admitted requests finish. Here we cancel
before the first poll, so all three revision numbers stay unread.

```rust
# extern crate cgp_core as cgp;
# use cgp::prelude::*;
# use cgp_concurrency::prelude::*;
# use cgp_graph::{DagHandlers, Graph};
# use core::num::NonZeroUsize;
# #[derive(HasField)]
# struct App { cancel: CancellationToken, map_limit: NonZeroUsize }
# impl HasErrorType for App { type Error = (); }
# impl CanRaiseError<Cancelled> for App { fn raise_error(_: Cancelled) {} }
# delegate_components! { App { AsyncExecutorComponent: InlineExecution } }
# futures_lite::future::block_on(async {
# let app = App { cancel: CancellationToken::new(), map_limit: NonZeroUsize::new(2).unwrap() };
# let tag = PhantomData::<()>;
# use futures_lite::StreamExt;

type Echo = DagHandlers<Graph![Product![ReturnInput], Product![]]>;
const _: () = Echo::check::<App, (), u32, u32>();

let mut revisions = stream::iter([1u32, 2, 3]);
let results = Map::<Echo>::stream(&app, tag, &mut revisions);

app.cancel.request_cancel();
assert_eq!(results.count().await, 0);
assert_eq!(revisions.collect::<Vec<_>>().await, [1, 2, 3]);
# });
```

## Check an open feed

`Check` rejects a draft and accepts the next revision before the feed closes.

Run the example from the workspace with
`cargo run -p cgp-graph --features execution --example revisions`.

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
