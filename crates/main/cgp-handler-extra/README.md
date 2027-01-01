# cgp-handler-extra

This crate extends upstream `cgp-handler` with reusable handler providers
and stream construction for `Computer` pipelines. The providers use CGP
contracts directly and are candidates for upstream contribution. Each runs
in the calling task, forwards the code tag and needs no executor binding.
The library uses `cgp-core`, `cgp-handler` and the native stream
adapters in `futures-lite` with default features disabled.

Import these providers from `cgp_handler_extra`. For bounded batches, parallel
groups or task ownership, use `cgp-concurrency`. It builds on this crate.

## Reuse a borrowed check

Use [`borrowed`] to adapt an existing provider while keeping the input.
For a `ComputerRef` predicate, either `borrowed::PromoteAsync<borrowed::Promote<P>>`
or `borrowed::Promote<borrowed::PromoteAsync<P>>` supplies the `HandlerRef`
that `Keep` and `BranchHandlers` expect. For a `TryComputerRef`, use
`borrowed::PromoteAsync<P>` directly.

When a computer returns a `Result`, [`borrowed::Promote`] wraps the entire
value in `Ok`. [`borrowed::TryPromote`] propagates the context's error.
In reverse it exposes a fallible call's result for inspection. The
[gateway example](examples/borrowed.rs) uses a producer as a fallback
only after inspecting the error, then retries the original request.

## Choose the first matching handler

Use [`MatchHandlers`] to check [`Case`] arms in order. End the
`Product!` with exactly one [`Wildcard`] for the default. The
[rollout example](examples/match_handlers.rs) gives rollback priority
over preview. Both guards can match, but rollback skips the preview check.
Each guard is a `HandlerRef` returning `bool`. If an enum variant
determines the handler, use `cgp_dispatch::MatchWithHandlers` to check
variant coverage at compile time.

```rust
extern crate cgp_core as cgp;
use cgp::prelude::Product;
use cgp_handler_extra::{Case, MatchHandlers, Wildcard};

type Rollout<Rollback, Preview, Blue, Green> = MatchHandlers<Product![
    Case<Rollback, Blue>,
    Case<Preview, Green>,
    Wildcard<Blue>,
]>;
```

Call `Rollout::handle_ref` on a borrowed request. Only a false guard
advances to the next arm. If none match, the default runs once.
For an unconditional policy use `MatchHandlers<Product![Wildcard<Blue>]>`.
An error ends the call immediately. Dropping a pending call releases
the borrow and drops the active provider future. A policy returning
`bool` can itself guard another match, [`Keep`] or [`BranchHandlers`].

## Keep one item

`Keep<P>` owns an item and lends it to a boolean `HandlerRef` predicate.
Use `PromoteRef` for an ordinary handler taking `&T`. A match returns
`Ok(Some(item))` without cloning. Rejection returns `Ok(None)`. An error
passes through unchanged.

The concurrency facade re-exports the same `Keep<P>` and uses it for each
item in `Filter<P>`. The stream stage chooses how many calls can run together.

The predicate below borrows the draft across an await. The caller gets the
original draft back when the title is ready for publication.

```rust
extern crate cgp_core as cgp;
use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent, PromoteRef};
use cgp_handler_extra::{Keep, stream};
use futures_lite::StreamExt;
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
    let title = String::from("Release notes");
    let selected = stream::iter([Draft(&title), Draft("private"), Draft("")])
        .then(|draft| Select::handle(&App, PhantomData::<Publish>, draft));
    assert_eq!(block_on(selected.collect::<Vec<_>>()),
        [Ok(Some(Draft(&title))), Ok(None), Err("missing title")]);
}
```

## Choose one branch

`BranchHandlers<P, Yes, No>` awaits a boolean `HandlerRef` predicate once.
Use `PromoteRef` to adapt a handler on `&T`. The predicate can borrow across
an await. A true result moves the original `T` into `Yes`. A false result
moves it into `No`. Both branches must produce the same output type.
A predicate error skips both branches. A branch error ends the call.

For example, `BranchHandlers<PromoteRef<Ready>, Publish, Review>` publishes
each approved document from the [input stream](examples/branch.rs) and sends
a draft for review. If the title is missing,
`Ready` returns an error and neither collection changes.

## Validate before starting work

Use `Validate<P, MakeError>` as a stage in `PipeHandlers`. Supply the same
borrowed predicate as for `BranchHandlers`. The original code tag selects
both the predicate and the synchronous `Computer` that builds a rejection.
Implement `CanRaiseError<Source>` on the context for the computer's output.

| Predicate result | What happens to the input | Pipe outcome |
| --- | --- | --- |
| `Ok(true)` | Moves to the next stage unchanged | Continue |
| `Ok(false)` | Moves into `MakeError` | Stop with the raised error |
| `Err(e)` | Drops without calling `MakeError` | Stop with `e` |

The [validation example](examples/validate.rs) checks one article per stream
item. A rejection returns the oversized article so the caller can retry it
with a larger limit. A missing size limit is a predicate
error. If you need the input back in that case too, keep ownership outside
the call and validate a reference or a shared owner.

## Build a native stream

Implement `IntoStream` on a named source and convert it once at entry.
Import `StreamPipeline` to call `Pipeline::stream` with the native stream.
Here `ReturnInput` passes through slices of the caller's text.

```rust
use core::marker::PhantomData;
use core::pin::pin;

use cgp_handler::ReturnInput;
use cgp_handler_extra::StreamPipeline;
use cgp_handler_extra::stream::IntoStream;
use futures_lite::future::block_on;
use futures_lite::stream::{self, Stream, StreamExt};

struct Lines<'a>(&'a str);

impl<'a> IntoStream for Lines<'a> {
    type Item = &'a str;

    fn into_stream(self) -> impl Stream<Item = Self::Item> {
        stream::iter(self.0.lines())
    }
}

let text = String::from("first\nsecond");
let source = Lines(&text).into_stream();
let lines = ReturnInput::stream(&(), PhantomData::<()>, source);
assert_eq!(block_on(pin!(lines).next()), Some("first"));
```

The [log preview](examples/log_preview.rs) composes `ParseLines` and `SelectLevel`
with `PipeHandlers`. All three queued lines remain unread at construction.
A native `take(1)` reads through the first warning and leaves one line queued.
The same stream then delivers a warning sent after the preview.

This crate provides `AttachStream` and `StreamPipeline` to connect CGP
computers to native Rust streams. Implement `AttachStream<S>` on a
prepared stage for interruptible reads. A stage that stops its own
intake and finishes active work uses `AttachStream<S, Drain<E>>` to
report a final `Result<T, E>`. The pipeline infers the mode.

A generic stage that forwards each graph result can keep
`Previous: AttachStream<S>` and `type Item = Previous::Item`.
The pipe infers the graph's cancellation mode. A typed adapter that
carries a downstream stop signal implements `AttachWithMode` and calls
`previous.attach_mode(source, mode)` as shown in the `AttachStream` example. This lets a downstream signal
stop intake while the upstream stage finishes work it has accepted.

Use `cgp_handler::PipeHandlers` for nested pipes. With `cgp_handler::Computer`
and `AttachStream` in scope, call `Feed::compute(&&app, tag, ()).attach(source)`
to attach immediately. `Feed::stream` attaches the same plan on first poll.
Maps and filters in `cgp-concurrency` forward the cancellation mode.
Use `stream::Forwarded<Log>` when a result-only logger feeds an adapter
that accepts any item via `AttachStream<S>`.

For a custom stage with an always-ready source, import
`cgp_handler_extra::stream::{AttachStream, CooperativeReads}` and call
`CooperativeReads.attach(source)`. It yields periodically before the next
read. Folds and searches already do this. Each adapter has its own budget.

## Accumulate in order

Use `Fold::<H>::fold_stream(&app, tag, seed, source)` or
`Reduce::<H>::reduce_stream(&app, tag, source)`.

| Provider | Input in a handler pipe | Step | Empty stream |
| --- | --- | --- | --- |
| `stream::Fold<H>` | `(seed, source)` | `H` takes `(A, T)` and returns the next `A` | `Ok(seed)` |
| `stream::Reduce<H>` | `source` | `H` takes `(T, T)` and returns the next `T` | `Ok(None)` |

Each step consumes its arguments. The next item stays unread until the step
succeeds. An error stops the operation and becomes the caller's error.
Dropping the future releases its source and pending step.

Iterable handler inputs adapt on first poll. Both paths can yield between completed steps.

`Reduce` starts with the first item. A singleton returns `Ok(Some(item))`
without invoking the handler. For subtraction, reducing `[20, 5, 3]` gives
`Some(12)` because the steps compute `(20 - 5) - 3`.

## Search in order

Pass a native stream to `find_stream`, `any_stream` or `all_stream`. In a
handler pipe, wire `stream::Find`, `stream::Any` or `stream::All` and pass the source directly. Supply a boolean
`cgp_handler::HandlerRef` predicate
or use `cgp_handler::PromoteRef` to adapt a handler that takes `&T`. The
predicate may borrow the current item across an await.

| Provider | When it stops early | On exhaustion, including empty input |
| --- | --- | --- |
| `Find<P>` | Move the first match into `Ok(Some(item))` without cloning it | `Ok(None)` |
| `Any<P>` | Return `Ok(true)` on the first match | `Ok(false)` |
| `All<P>` | Return `Ok(false)` on the first rejection | `Ok(true)` |

The first decisive answer or predicate error ends the call. For example, if
the second document matches and the third has an invalid title, `Find` returns
the second document without reading the third. An invalid title before the
match returns an error instead. Pass a pinned borrow to resume from the
next unread item. Finite handler calls can take an iterator directly.

## Examples

Run these from the workspace root.

```sh
cargo run --locked -p cgp-handler-extra --example branch
cargo run --locked -p cgp-handler-extra --example validate
cargo run --locked -p cgp-handler-extra --example accumulate
cargo run --locked -p cgp-handler-extra --example search
cargo run --locked -p cgp-handler-extra --example log_preview
```
