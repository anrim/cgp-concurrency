# cgp-concurrency-tests

Downstream tests exercise the facade on Tokio and Smol. Shared executor and wake fixtures
live in `src/`. Keep scenario-specific gates and handlers beside their tests.

The v0.10 acceptance tests exercise the three-source caller, the live HTTP
preview, the finite report and agreement on the optional leading header. The `dispatch`, `graphs` and other feature suites
cover scheduling, ownership, cancellation and compatibility. List the release cases with
`cargo test --locked -p cgp-concurrency-tests --all-features --test acceptance -- --list`.
The [coverage guide](../../../docs/TESTING.md#caller-coverage) links each workflow
to its requirements, execution modes and checks.

## Publish without a runtime

`publish_summary` combines bounded filtering from `cgp-concurrency` with
accumulation from `cgp-handler-extra` under one tag. `publish_site` adds
per-section limits, revision selection, validation and a choice of renderers.

```sh
cargo run --locked -p cgp-concurrency-tests --no-default-features --example publish_summary
cargo run --locked -p cgp-concurrency-tests --no-default-features --example publish_site
cargo test --locked -p cgp-concurrency-tests --no-default-features --example publish_site
```

## Run the caller workflows

The log collector retries a rejected entry and groups file contents in source
order. The graph examples share a parsed record and reuse an endpoint lookup.
Both examples run inline. The file service keeps answering requests during a
blocked read on Tokio and Smol.

```rust
# extern crate cgp_core as cgp;
# mod log_collector { include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/log_collector.rs")); }
# mod graph_workflows { include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/graph_workflows.rs")); }
log_collector::main();
graph_workflows::main();
```

```rust
# #[cfg(all(feature = "tokio", feature = "smol"))]
# {
# mod file_service { include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/file_service.rs")); }
file_service::main();
# }
```

## Summarize HTTP logs

```sh
cargo run --locked -p cgp-concurrency-tests --example http_logs
cargo test --locked -p cgp-concurrency-tests --example http_logs
```

Each source record supplies an asynchronous read of one line, for example
`125 GET /cart 200 40` (event time in Unix seconds, method, route, HTTP
status, latency in milliseconds). The example runs inline. A finite map, a
single stream map and a named two-map pipe drain the same 120-record file.
The command returns the same 12 buckets and counts two malformed records.
The deterministic tests keep a six-record window for checking exact bucket totals.
[Sample log](examples/http_logs/requests.log) · [Report handlers](examples/http_logs/report.rs)

To change the size of the example, run its seeded Python generator from the
workspace root, then rerun the example.

```sh
dir=crates/tests/cgp-concurrency-tests/examples/http_logs
python3 "$dir/generate.py" --rows 240 > "$dir/requests.log"
```

The fold returns a completed report at EOF or when the source window ends
and the maps finish delivering its records. A delivered read error ends the
fold immediately. The example retains one bucket per distinct event minute,
method and route for the entire window, so late completions update their
original minute. A finite window retains at most one bucket per record. On an
uncapped open feed the bucket table can grow as new keys arrive.

The live preview takes one **output** while the feed is open. The 160 ms
sample completes ahead of a stalled read. The preview succeeds, and resuming
the map reveals the earlier read error. Taking one **source record** instead
selects that failing read. [Runnable example](examples/http_logs/main.rs) ·
[Cutoff and completion-order tests](examples/http_logs/tests.rs)

### Dispatch a raw log command

The application wires `Ingest` to a handler that opens the borrowed text
once, under `Measure`. The source computer skips an optional column header.
The map receives the resulting reads, and the fold receives the seed.
[Application wiring](examples/http_logs/app.rs) · [Command](examples/http_logs/command.rs)

```rust
# extern crate cgp_core as cgp;
# mod app { include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/http_logs/app.rs")); }
use core::{marker::PhantomData, num::NonZeroUsize};
use app::{App, command::Ingest, report::Summary};
use cgp_handler::CanHandle;

let app = App { runtime: (), map_limit: NonZeroUsize::MIN };
let raw = String::from("125 GET /cart 200 40");
let run = app.handle(PhantomData::<Ingest>, (Summary::default(), raw.as_str()));
let report = futures_lite::future::block_on(run).unwrap();
assert_eq!(report.buckets.len(), 1);
```

Forwarding the outer tag directly to the parser fails to type-check. The
item handlers implement `Measure`, so the command selects that tag explicitly.

```compile_fail,E0308
# extern crate cgp_core as cgp;
# mod app { include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/http_logs/app.rs")); }
use core::{marker::PhantomData, num::NonZeroUsize};
use app::{App, command::Ingest, report::Parse};
use cgp_handler::Handler;

let app = App { runtime: (), map_limit: NonZeroUsize::MIN };
let _run = Parse::handle(&app, PhantomData::<Ingest>, "125 GET /cart 200 40");
```

With the correct tag, the command still requires text as input.

```compile_fail,E0308
# extern crate cgp_core as cgp;
# mod app { include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/http_logs/app.rs")); }
# use core::{marker::PhantomData, num::NonZeroUsize};
# use app::{App, command::Ingest, report::Summary};
# use cgp_handler::CanHandle;
# let app = App { runtime: (), map_limit: NonZeroUsize::MIN };
let _run = app.handle(PhantomData::<Ingest>, (Summary::default(), 125_u32));
```

The successful result must also match the selected command's `Summary` type.

```compile_fail,E0308
# extern crate cgp_core as cgp;
# mod app { include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/http_logs/app.rs")); }
# use core::{marker::PhantomData, num::NonZeroUsize};
# use app::{App, command::Ingest, report::Summary};
# use cgp_handler::CanHandle;
# let app = App { runtime: (), map_limit: NonZeroUsize::MIN };
let run = app.handle(PhantomData::<Ingest>, (Summary::default(), "125 GET /cart 200 40"));
let _report: u32 = futures_lite::future::block_on(run).unwrap();
```

### Run the report across executors

```sh
cargo test --locked -p cgp-concurrency-tests --features tokio,smol --example http_logs tests::executors
```

The same `Ingest` command runs inline with `App<()>`, on a local executor
with `App<Rc<R>>`, and on workers with `App<Arc<R>>`. The map submits
`ParseSample` as one job, so the worker application declares
`impl_send_handler!` once for the composed pipe. The source and fold run
where the caller polls the report. The source can borrow local state because
only the admitted reads cross the task boundary. Spawned reads own their
input, which in this example refers to static log lines.
[Application wiring](examples/http_logs/app.rs) · [Placement and report transfer tests](examples/http_logs/tests/executors.rs)

Splitting the job into two worker maps changes what the application submits.
The single declaration for `ParseSample` leaves the first map's `Decode`
pipe without its own `SendHandler` implementation.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod app { include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/http_logs/app.rs")); }
use app::{App, report::{Decode, Measure}};
use cgp_concurrency::prelude::*;
use core::{future::ready, marker::PhantomData};
use std::{io, sync::Arc};

fn decode<R: CanSpawnTask + Send + Sync + 'static>(app: &App<Arc<R>>) {
    let reads = futures_util::stream::iter([ready(io::Result::Ok("125 GET /cart 200 40"))]);
    let _ = Map::<Decode>::stream(app, PhantomData::<Measure>, reads);
}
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
[Testing strategy](../../../docs/TESTING.md) · [Benchmark commands and baselines](benches/README.md)

## Check borrowed promotions

The [eligibility example](examples/eligible.rs) reuses one ordered policy
in `Keep`, `BranchHandlers` and another match. The [allocation test](tests/borrowed_allocations.rs)
measures direct calls, all nine promotions and an ordered match separately.
Each group finishes in one poll on success and failure. Run it in its own process with
`cargo nextest run --locked -p cgp-concurrency-tests --test borrowed_allocations`.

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

The [local fold test](tests/facade/accumulate/local_step.rs) sums a stream
of integers. The only `Rc` lives inside the step across an await. The fold
runs on the calling thread, and Rust rejects moving its future between threads.

```compile_fail
# extern crate cgp_core as cgp;
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/facade/accumulate/local_step.rs"));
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
