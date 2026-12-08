# cgp-handler-extra

This crate extends upstream `cgp-handler` with reusable providers for
`Handler`. They use CGP contracts directly and are candidates for upstream
contribution. Each runs in the calling task, forwards the code tag and needs
no executor binding. The only library dependencies are `cgp-core` and
`cgp-handler`.

Import these providers from `cgp_handler_extra`. For bounded batches, parallel
groups or task ownership, use `cgp-concurrency`. It builds on this crate.

## Keep one item

`Keep<P>` owns an item and lends it to a boolean `HandlerRef` predicate.
Use `PromoteRef` for an ordinary handler taking `&T`. A match returns
`Ok(Some(item))` without cloning. Rejection returns `Ok(None)`. An error
passes through unchanged.

The concurrency facade re-exports the same `Keep<P>` and uses it for each
item in `Filter<P>`. The batch chooses how many calls can run together.

The predicate below borrows the draft across an await. The caller gets the
original draft back when the title is ready for publication.

```rust
extern crate cgp_core as cgp;
use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent, PromoteRef};
use cgp_handler_extra::Keep;
use futures_lite::future::{block_on, yield_now};

struct App;
struct Publish;
#[derive(Debug, PartialEq)]
struct Draft<'a>(&'a str);

impl HasErrorType for App {
    type Error = &'static str;
}

#[cgp_impl(new Ready)]
impl Handler<Publish, &Draft<'_>> for App {
    type Output = bool;
    async fn handle(&self, _: PhantomData<Publish>, draft: &Draft<'_>) -> Result<bool, &'static str> {
        yield_now().await;
        match draft.0 {
            "" => Err("missing title"),
            "private" => Ok(false),
            _ => Ok(true),
        }
    }
}

fn main() {
    type Select = Keep<PromoteRef<Ready>>;
    let select = |draft| block_on(Select::handle(&App, PhantomData::<Publish>, draft));
    let title = String::from("Release notes");
    assert_eq!(select(Draft(&title)), Ok(Some(Draft(&title))));
    assert_eq!(select(Draft("private")), Ok(None));
    assert_eq!(select(Draft("")), Err("missing title"));
}
```
