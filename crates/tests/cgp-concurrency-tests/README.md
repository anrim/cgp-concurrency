# cgp-concurrency-tests

Downstream tests exercise the facade on Tokio and Smol. Shared executor and wake fixtures
live in `src/`. Keep scenario-specific gates and handlers beside their tests.

## Publish without a runtime

`publish_summary` combines bounded filtering from `cgp-concurrency` with
accumulation from `cgp-handler-extra` under one tag. `publish_site` adds
per-section limits, revision selection, validation and a choice of renderers.

```sh
cargo run --locked -p cgp-concurrency-tests --no-default-features --example publish_summary
cargo run --locked -p cgp-concurrency-tests --no-default-features --example publish_site
cargo test --locked -p cgp-concurrency-tests --no-default-features --example publish_site
```

## Run the integration tests

```sh
cargo nextest run --locked -p cgp-concurrency-tests --all-features
cargo nextest run --locked -p cgp-concurrency-tests --all-features --test fork_handlers
```

The parallel tests check when a mapped group releases its slot.
The composition tests run one pipe in a batch,
a dependency graph and owned tasks. Other targets cover public imports, task
ownership, typed joins, forked groups and blocking. Run the portable blocking tests with
`cargo test --locked -p cgp-concurrency-tests --no-default-features --test blocking`.
[Testing strategy](../../../TESTING.md) · [Benchmark commands and baselines](benches/README.md)

## Check native stream conversion

Converting an owned native stream, preparing a `ReturnInput` pipeline and
polling it for its first item use zero heap allocations. An owned array also
fits in the pipeline without reserving a second array-sized slot.
This doctest runs in its own process so the allocator counts only this caller.

```rust,standalone_crate
use core::marker::PhantomData;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::hint::black_box;

use cgp_handler::ReturnInput;
use cgp_handler_extra::StreamPipeline;
use cgp_handler_extra::stream::IntoStream;
use futures_lite::stream::{self, Stream};
use mod_alloc::ModAlloc;

#[global_allocator]
static HEAP: ModAlloc = ModAlloc::new();

fn main() {
    let items = [40u32; 4096];
    let source = stream::iter(items);
    let before = HEAP.snapshot().alloc_count;
    let native = black_box(IntoStream::into_stream(source));
    let output = black_box(ReturnInput::stream(&(), PhantomData::<()>, native));
    assert!(size_of_val(&output) < 2 * size_of_val(&items));
    let output = pin!(output);
    assert_eq!(output.poll_next(&mut Context::from_waker(Waker::noop())), Poll::Ready(Some(40)));
    assert_eq!(HEAP.snapshot().alloc_count, before);
}
```

## Check fold transfer

The [local fold test](tests/acceptance/accumulate/local_step.rs) sums a stream
of integers. The only `Rc` lives inside the step across an await. The fold
runs on the calling thread, and Rust rejects moving its future between threads.

```compile_fail
# extern crate cgp_core as cgp;
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/acceptance/accumulate/local_step.rs"));
fn require_send(_: impl Send) {}
fn main() { require_send(local_fold(&ErrorOnly::default())); }
```

## Check the `ForkOutcomes` boundary

Generic callers can name `Jobs::Outcomes`. They cannot use that bound to
construct join branches or name the join result type.

```compile_fail,E0599
use cgp_concurrency::ForkOutcomes;
use core::marker::PhantomData;

fn branches<Jobs: ForkOutcomes<App, (), Inputs>, App, Inputs>(app: &App, inputs: Inputs) {
    let _ = Jobs::branches(app, PhantomData, inputs);
}
```

```compile_fail,E0220
use cgp_concurrency::ForkOutcomes;

fn join_result<Jobs: ForkOutcomes<App, (), Inputs>, App, Inputs>(_: Jobs::Output) {}
```

Only the facade can derive the outcome product for a job list.

```compile_fail,E0277
use cgp_concurrency::ForkOutcomes;

struct InventedJobs;
impl ForkOutcomes<(), (), ()> for InventedJobs {
    type Outcomes = ();
}
```

## Check the `unblock` bounds

The [portable facade test](tests/blocking.rs) submits an owned closure and drains its typed
result. These doctests check each `Send + 'static` bound independently.

A closure that borrows its caller's string can outlive the borrow.

```compile_fail,E0521
use cgp_concurrency::prelude::CanUnblock;

async fn submit(app: &impl CanUnblock, text: &str) {
    app.unblock(move || text.len()).await;
}
```

Moving an `Rc` into the closure would send it to the worker.

```compile_fail,E0277
use cgp_concurrency::prelude::CanUnblock;
use std::rc::Rc;

async fn submit(app: &impl CanUnblock, text: Rc<String>) {
    app.unblock(move || text.len()).await;
}
```

Returning an `Rc` created on the worker would send it back to the caller.

```compile_fail,E0277
use cgp_concurrency::prelude::CanUnblock;
use std::rc::Rc;

async fn submit(app: &impl CanUnblock) {
    app.unblock(|| Rc::new(42)).await;
}
```

A generic caller must also require `T: 'static` on the result.

```compile_fail,E0310
use cgp_concurrency::prelude::CanUnblock;

async fn submit<T: Send>(app: &impl CanUnblock, work: impl FnOnce() -> T + Send + 'static) {
    app.unblock(work).await;
}
```

## Implement a test handler

Use a channel to control when the handler finishes. This test checks that the join stays
pending until the test sends the value.

```rust
extern crate cgp_core as cgp;
use async_channel::{bounded, Receiver};
use cgp::prelude::*;
use cgp_concurrency::{AsyncExecutorComponent, Join, InlineExecution};
use cgp_handler::{AsyncComputerComponent, CanComputeAsync, Handler, HandlerComponent};

struct App;
impl HasErrorType for App { type Error = async_channel::RecvError; }

#[cgp_impl(new ReadValue)]
impl Handler<(), Receiver<u32>> for App {
    type Output = u32;

    async fn handle(&self, _: PhantomData<()>, input: Receiver<u32>)
        -> Result<u32, async_channel::RecvError> {
        input.recv().await
    }
}

delegate_and_check_components! {
    App {
        AsyncExecutorComponent: InlineExecution,
        #[check_params(((), Product![Receiver<u32>]))]
        AsyncComputerComponent: Join<Product![ReadValue]>,
    }
}

futures_lite::future::block_on(async {
    let (send, recv) = bounded(1);
    let join = App.compute_async(PhantomData::<()>, product![recv]);
    let mut join = core::pin::pin!(join);
    assert!(futures_lite::future::poll_once(&mut join).await.is_none());
    send.try_send(42).unwrap();
    assert_eq!(join.await, product![Ok(42)]);
});
```
