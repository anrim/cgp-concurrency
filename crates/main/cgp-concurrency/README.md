# cgp-concurrency

CGP already runs `ComposeHandlers` and `PipeHandlers` inline. These providers
from `cgp-handler` await successive stages in the calling task and need no
executor binding.

This crate lets independent branches make progress together. Use
`InlineExecution` to poll them in the calling task, `LocalExecution` to
spawn tasks that stay on the thread driving the local executor, or
`WorkerExecution` to spawn tasks that can move between threads. Tokio and
Smol support both spawning modes. You can also fork a whole pipeline or
offload blocking work.

The facade prelude supplies stream-native `Fold`, `Reduce`, `Find`, `Any`, `All`,
`Map`, `Filter` and `FilterMap`. Bind `Fold<Step>` for a tagged report over
`(seed, source)`. Use `source` directly for the other providers. For older pipes
that accept an iterable, import the corresponding provider from the crate root.
With `UseContext`, implement `HasField<Stage>` for the exact stage in the pipe.
The prelude’s `CollectMap` and `Map` share that key. A crate-root
`CollectMap` continues to use the corresponding crate-root `Map` key.

## Stream inputs

Use `cgp_concurrency::stream::once(request)` for one invocation, or
`stream::iter(requests)` for a finite iterable. A native stream can supply
requests as they arrive. One item can be a whole article’s revision history.
Import `StreamPipeline` and call `Map::<Job>::stream(&app, tag, source)`
for bounded, ready-order results. `Map::<Job>::map(&app, requests)` collects
finite results in input order. Both use the same executor and admission limit.

### Route files while the feed stays open

In the [file example][route_files], a borrowed check chooses
Markdown or plain text. Import `StartRoute` from the prelude and call
`stream::Route::<Selector>::start(&app, tag, files)`. The selector is a
`HandlerRef` returning a nonempty enum with unit or CGP `Nil` variants.
Derive `HasFields` and `FromVariant` for the enum and `HasField` for the
application with a `route_capacity: NonZeroUsize` field.

Take each receiver once with `outputs.take(destination)`. Poll the pinned
owner's `wait()` alongside the readers to drive the feed. A full queue
pauses intake. If selection fails, `RouteOutcome::SelectionFailed` returns
the original file and error. The readers can still drain accepted files.

To resume, pin the feed once and pass `files.as_mut()` to each run.
In the example, selection fails on the third file. Once the owner leaves
scope, start the same route with fresh receivers. The fourth file arrives
while the feed is still open. To retry the rejected file, submit it again.

The second scenario closes the feed with Markdown files waiting. A queue
can fill before you take its receiver. Read one file to free a slot. The waiting file
keeps its destination even if the policy changes. If you close the receiver
instead, the owner returns the unsent file and its destination in
`RouteOutcome::DestinationClosed`. On normal completion, `Exhausted`
means every file reached its queue. Each reader can still drain its
remaining files in arrival order.

The third scenario stops a send while `b.md` waits behind `a.md`.
Dropping a pending wait lets you resume it or call
`owner.as_mut().request_cancel()`. Cancellation releases `b.md` and
closes the senders immediately. Drain `a.md` and the queued text file
before collecting `Some(RouteOutcome::Cancelled)`. Further waits return
`None`. Dropping the owner performs the same cleanup without returning
an outcome. A fresh route on the borrowed feed starts at `c.md`.

When Build, Test and Publish all carry a revision, use
[`MatchWithFieldHandlersRef` from `cgp-dispatch`][route_events].
Each arm receives the variant name as a type tag and borrows the revision.
The same `Route` delivers the whole event to the selected reader.
For fallible async arms supplied by `H`, use
`PromoteRef<TryPromote<MatchWithFieldHandlersRef<TryPromote<H>>>>` as
the selector. Both adapters come from `cgp-handler`. A failed arm returns
the event with its error and leaves the next input unread.

The example closes each reader after its event. When the last reader
closes or drops, an idle owner wakes and reports `RouteOutcome::OutputsClosed`
without waiting for another event or EOF. If every output closes before
the first poll, the route skips upstream attachment. An item already
read still gets one decision. The owner returns it with the selection
error or the destination that refused it.

### Keep revisions of an article together

The [article example][partition_articles] uses
`Partition<Articles, ByKey<ArticleId, StableHash>>` with the same
`StartRoute` and owner as named routing. Provide a `layout: stream::Layout`
with a positive `count` and a `u64` seed, plus a separate positive
`route_capacity` per reader. Both settings are captured once per run.
Use `partitions.ids()` to enumerate positions and `partitions.take(id)`
to take each reader once. A smaller run rejects old positions outside its range.

The extractor can borrow a string from the revision, even across an await.
`StableHash` maps text and its UTF-8 bytes to the same index. Different
keys can share a reader. A full reader pauses the feed, so keep driving
the owner and draining the readers together. Revisions arrive in order
at each reader. Changing the layout can move a key on the next run.

A failed assignment returns the revision in `RouteOutcome::SelectionFailed`.
`PartitionError::Extraction` carries the extractor error.
`PartitionError::InvalidIndex` reports the attempted index and count
when a custom mapper returns an out-of-range position.

### Publish approved revisions by article

The [publisher][publish_revisions] uses one `MatchHandlers` policy directly
and in `Route`. Its first case sends approved revisions to publishing.
The wildcard sends drafts to review. A second owner borrows the
publishing receiver and partitions approved revisions by article.
Poll both owners alongside the readers. Otherwise a full output can leave
the first owner waiting for a reader that never runs.

Use `StartRoute::start` on a `PipeHandlers` chain ending in `Route` or
`Partition`. After a map, the selector sees the full `Result`. If it
rejects an error, `SelectionFailed` returns the input and the selection
error separately. A concurrent map may already have read ahead. To resume
at the next mapped item, keep the map alive and lend its pinned stream.

If an upstream queue can fail, start it separately with `Queue::start`.
Lend its stream and check its own `wait` after the route finishes. The
route can report `Exhausted` when a spawned queue task failed. On early
exit, cancel the queue if you no longer need its remaining work.

### Direct pipe or bounded queue?

With `PipeHandlers<Product![Map<Decode>, Map<Report>]>`, the second map
pulls a result directly from the first when it has room. Use a
[`stream::Queue`][queue] to let the first map send results ahead.

```rust
# use cgp_concurrency::prelude::*;
# struct Decode;
# struct Report;
type Logs = stream::Queue<Map<Decode>, Map<Report>>;
```

Call `Logs::stream(&app, PhantomData::<Log>, lines)` to run both maps
under the `Log` tag. `Report` receives the whole result of `Decode`,
including item errors. Give `app` a `queue_capacity: NonZeroUsize` field
and derive `HasField`. With one slot and the second map busy, A can wait
in the queue and B can wait at the sender. Each map keeps its own limit.
To choose a different field, pass `UseField<Symbol!("log_capacity")>` as
the third type argument. For a lookup keyed by the full queue type, pass
`UseContext` and implement `HasField<Logs>`. Setup reads the capacity once.

The first poll attaches both stages. Inline stages can borrow. Local
and worker stages own their inputs and clone the application once per map.
If a spawned map handler panics, its map returns an item error and can
process the next record. If the task reading the feed fails, the stream
ends just as it does on a clean drain.
Collecting the items alone can leave a truncated feed undetected.

To [check for a clean drain][queue], use `Logs::start(&app, tag, lines)`.
Read to the end and check that `owner.wait().await` returns
`Some(ConnectionOutcome::Drained)`. A spawned stage failure returns
`TaskFailed` instead. The owner also supports cancellation. On local and
worker executors it can outlive the original application. Keep the
executor running until the stages exit.

To feed the queue from another stage and continue processing its output,
put `Logs` in a `PipeHandlers` list. Each stage receives the complete
result of the preceding stage, including any item error. Two compatible
queues can run in sequence as `PipeHandlers<Product![First, Second]>`.
Each uses its own capacity. Dropping the pipe stops both queues.
For one outcome across both queues, define
`type Reports = stream::Queue<Logs, Map<Publish>>;` and call
`Reports::start(&app, tag, lines)`. The owner waits for every stage
and reports a task failure even when it happens inside `Logs`.

### Connect custom streams

Use [`stream::connect(capacity, source).start(&app, consumer)`][connect_inline]
to put a bounded queue between two stages. The consumer factory runs once
on the caller. Pin the owner and call `next()` to read. Import `Connection`
from the prelude for `wait()`. Both operations can be interrupted and resumed.

The application's `AsyncExecutorComponent` selects where the stages run.
`InlineExecution` drives borrowed stages during reads and waits. It needs
no runtime. [`LocalExecution`][connect_owned] uses `CanSpawnLocalTask` and
accepts owned non-`Send` streams. `WorkerExecution` uses `CanSpawnTask` and
requires `Send` streams and items. Keep the executor running for either
owned mode. One unread output pauses the consumer and a full queue can
hold back one pending send from the producer.

To [run a live map in either stage][connect_map], use
`AttachStream` from the prelude. Prepare
`let map = Map::<Job>::owned(app, tag);` and pass `|input| map.attach(input)`
as the consumer or `map.attach(source)` as the producer. The calls share
one application. The map uses its own context, so a local connection can
run inline handlers. Set `map_limit` separately from queue capacity. Results
arrive as they finish, including item errors. A blocked upstream send can
hold one result outside the map limit.

After the source closes, read to EOF, then call `owner.wait().await`
for `Some(ConnectionOutcome::Drained)`.
An unread result keeps this wait pending. If you may need to read again,
use `owner.as_mut().wait()` and drop the pending wait before reading.
Unread output pauses both inline stages. Read it to let the producer run
again. A spawned producer can still report failure while the reader pauses.
To [merge two feeds][drain_feeds], pass pinned borrows to
`futures_util::stream::select`. Release the merged reader before waiting
on each owner.

To [stop without draining][cancel_connection], call `owner.cancel().await`.
To signal now and wait later, call `owner.as_mut().request_cancel()`.
Both calls signal immediately. If you interrupt `owner.as_mut().cancel()`,
resume with `owner.wait().await` to collect the outcome once.
If cancellation wins, both stages stop and unread work is released.
Records already delivered or accepted elsewhere stay with the recipient.
An earlier failure or early consumer exit keeps its original outcome.

Use [`stream::connect_with(capacity, producer)`][recover_send] when
the producer needs the unsent item. Pass the consumer to
`.start(&app, consumer)`. The producer gets a `StageSender`. Await
`output.send(item)` to recover `Err(item)` on closure. Dropping the send
releases the item. Use `output.forward(source)` to stop at the first
failed send or when the consumer leaves an idle source.
If both stages are infallible, write `|mut output: stream::StageSender<_>|`
to select the default error type. The consumer can then use `input.map(Ok)`.
For a custom source, `output.closed().await` signals queue closure.
The consumer can still produce a final result before it exits.

If the source fails, call [`output.fail(error)`][producer_failure] before
finishing producer cleanup. This consumes the sender, stops the consumer
and releases any queued or undelivered work. Readers and external
destinations keep records already received. The wait reports
`ProducerFailed(error)` after both stages exit. Both stages use the
same error type.

The consumer yields `Ok(item)` for delivery and `Err(error)` to stop.
Use `Ok(Err(item_error))` to deliver a recoverable error. Early success
with work outstanding reports `ConsumerEndedEarly`. Failure reports
`ConsumerFailed(error)`. Both close the queue and wake the producer.
The wait stays pending until the producer finishes cleanup.

Dropping an owned connection requests abort of both tasks. The executor
finishes cleanup. If a task panics or loses its runtime, polling the reader
or wait observes the failure, requests abort of the other task and discards
any unread output. `wait()` reports `ConnectionOutcome::TaskFailed` after
both exits.

Use `CollectMap<H>::compute_async(&app, tag, source)` when a caller needs
all results in input order. A later completion frees its slot while an earlier
job waits. Closing the source lets the collector finish once all jobs drain.
The [zip example](examples/zip/main.rs) collects endpoints in pair order.

For a live selection, use `FilterMap::<Job>::stream(&app, tag, source)`
to skip successful `None` values, or `Filter::<Predicate>::stream` for
a borrowing predicate. Both deliver matches and errors in readiness order.
To collect matches and errors in input order, bind `stream::FilterMap<Job>` or
`stream::Filter<Predicate>` as the async computer and pass the source directly.
For one-at-a-time search use `Find::<Predicate>::find_stream`, which can
return before EOF and leave the borrowed source ready for its next reader.

## Installation

From an application next to this checkout, add the facade with the runtime you use.

```sh
cargo add --path ../cgp-concurrency/crates/main/cgp-concurrency --features smol
```

Enable `smol`, `tokio`, or both for native executors. `Join`, `ParallelHandlers`,
`Map`, `FilterMap`, `Filter` and `stream::connect` work
without either feature. The examples use `cgp-core` for macros, `futures-lite`
to drive futures and `futures-util` for stream adapters.
Several examples import traits or providers such as `PromoteRef` from `cgp-handler`.
Some use `async-channel` to pass inputs, publish results or coordinate tasks.

```sh
cargo add cgp-core@0.8 cgp-handler@0.8 futures-lite@2 futures-util@0.3 async-channel@2
```

## Usage

Use `cgp_concurrency::prelude` for portable operations and provider selection. It
re-exports common `cgp-handler` traits and component markers alongside the concurrency
providers. Import runtime-specific providers from `cgp_concurrency::smol` or
`cgp_concurrency::tokio` with the corresponding feature enabled.

### Choose a concurrency operation

Start with the inputs and the result the next stage needs.

| Work | Operation | What the caller receives |
| --- | --- | --- |
| Pass each success to the next handler | [`PipeHandlers`](#compose-branches-in-a-pipe) | Final output or the error that stopped the pipe |
| Give several branches the same input | [`ParallelHandlers`](#run-parallel-branches-in-a-pipe) | After all finish, a product of outputs or the first error in declaration order |
| Give each handler its own input | [`Join::join`][join] | One `Result` per handler in declaration order |
| Collect one ordered result per stream item | [`CollectMap::compute_async`][map] | A complete vector when the source closes and outstanding calls finish |
| Apply a tagged handler to an open source | [`Map::<Job>::stream(&app, tag, source)`][map] | One `Result` per admitted item, delivered as it becomes ready |
| Select transformed values from a stream | [`FilterMap::stream`][filter_map] | Selected values and every error as they become ready |
| Keep matching inputs | [`Filter::stream`][filter] | Original matches and predicate errors as they become ready |
| Start owned jobs and await them later | [`Fork::fork`](#fork-handlers) | A group owner that yields one task outcome per job |

### Choose how branches run

Bind `AsyncExecutorComponent` on the application. `Join`, `Map`, `FilterMap`,
`Filter` and default `ParallelHandlers` use this provider, even
inside a pipe. For a map, each admitted item is one branch. The map limit
controls how many branches can be active. The binding controls where they run.

| Binding | Who polls each branch | Example input |
| --- | --- | --- |
| `InlineExecution` | The calling task polls all branches. They can overlap while waiting. No runtime feature is required. | A `&str` borrowed from a local `String` |
| `LocalExecution` | A separate task on the local executor's thread. Tasks take turns on that thread. | An owned `Rc<String>` held across an await |
| `WorkerExecution` | A separate task that can move between threads. With multiple threads, ready branches can run simultaneously. | An owned `String` or a shared `Arc<String>` |

Start inline when a branch borrows from the caller. Inline execution adds no
`Send` bound of its own. If you later spawn the **whole operation** on a worker,
its future must be `Send`, including any inline state it carries across awaits.

#### Spawn local or worker tasks

Spawned branches share a `'static` application that implements
`CanRaiseError<TaskFailure>`. When the caller lends the application, each
invocation clones it once for all branches. [`Map::owned`][connect_map]
moves the application into the map and needs no `Clone` implementation.
Branch inputs, outputs and errors must be `'static`. This means
they can outlive the caller's stack frame. They can still be dropped promptly,
and a handler can borrow from data its task owns. A map's input iterator stays
with the caller. Only the admitted items enter the branch tasks.

A reported task panic becomes a branch error. Dropping the operation requests
abort for unfinished tasks. Keep the executor running for cleanup.

When using Tokio or Smol, expose the adapter’s executor through `HasRuntime`.
Wire the matching spawner
to `UseRuntime`, which forwards each submission to that executor. The types
below come from `cgp_concurrency::tokio` and `cgp_concurrency::smol`.

| Branch provider | Application wiring | Tokio | Smol |
| --- | --- | --- | --- |
| `LocalExecution` | `LocalTaskSpawnerComponent: UseRuntime` | `tokio::LocalExecutor` | `smol::LocalExecutor` |
| `WorkerExecution` | `TaskSpawnerComponent: UseRuntime` | `tokio::Executor` | `smol::Executor` |

With either adapter, local tasks stay on the thread that calls
`LocalExecutor::block_on`, even across awaits. For parallel work, configure multiple
Tokio threads or drive the same Smol executor on multiple threads.

#### Check what crosses threads

- `Send` means ownership can move to another thread. Workers require it for
  the task future, each input and each returned value or error. An `Rc` held
  across an await makes that future non-`Send`. Keep such work local. A worker
  can still create and drop a temporary `Rc` entirely between awaits.
- `Sync` means a shared reference can cross threads. The shared worker context
  needs `Send + Sync`. A worker can own a `Cell<u8>` because it is `Send`.
  A filter predicate can read the byte before constructing its future and
  carry the byte across an await. Carrying `&Cell<u8>` instead would fail
  because `Cell<u8>` lacks `Sync`. For shared ownership across threads,
  use `Arc<T>` with `T: Send + Sync`.

For workers, check the handler that actually runs in the task. The
`impl_send_handler!` macro implements `SendHandler` when Rust can prove the
handler future is `Send`. For `Map<H>` and `FilterMap<H>`, check `H`. For
[`Filter<P>`](#keep-matching-inputs-with-filter), check `Keep<P>`, which owns
the item while the predicate borrows it. If the compiler rejects the future,
inspect the values it captures and the locals it keeps across each await.

### Compose branches in a pipe

In `ComposeHandlers<Promote<CollectMap<Read>>, Report>`, CGP awaits the map and
passes its ordered results to `Report` in the same task. The map looks up
`AsyncExecutorComponent` to decide where each `Read` runs. With
`InlineExecution`, reads can overlap while waiting. With local or worker
execution, each admitted read gets a separate task. In every mode, the
report starts after all reads finish.

A custom parallel provider controls its own execution. You can also
[fork the whole pipe](#run-a-whole-pipeline-as-one-task).

`PipeHandlers` from `cgp-handler` and `ParallelHandlers` implement `Handler`.
You can nest them or map them over a batch.
`Join`, `Map`, `FilterMap` and `Filter` implement `AsyncComputer` and keep individual errors.
Wrap any of them in `cgp_handler::Promote` to pass all results to the next pipe stage.
That stage decides which errors to propagate. `Fork` returns an owned task group.

Custom parallel providers and fork spawners implement `ExecutesHandlers<Jobs>`
for each ordered job list they support. Import it from the facade or prelude.
Both built-in spawners and `Join` already declare their jobs.

### Drive a future from synchronous code

An `Executor` or `LocalExecutor` can drive a future that borrows local data. Import the
executor from the adapter you use.

```rust
# #[cfg(feature = "smol")] {
use cgp_concurrency::smol::Executor;

let text = String::from("borrowed");
let executor = Executor::new();
assert_eq!(executor.block_on(async { text.as_str() }), "borrowed");
# }
```

For Tokio, construct the executor with `Executor::new()?`. Call `block_on` from
synchronous code outside a Tokio async context. Use `LocalExecutor` to drive local
children on the same thread.

### Offload a blocking closure

Call `with_blocking(slots)?` on either adapter’s `Executor` or `LocalExecutor`.
Zero slots returns `io::ErrorKind::InvalidInput`.

```rust
# #[cfg(feature = "smol")] {
use cgp_concurrency::prelude::TaskOutcome;
use cgp_concurrency::smol::Executor;

let app = Executor::new().with_blocking(2)?;
assert_eq!(app.block_on(app.unblock(|| 42)), TaskOutcome::Completed(42));
# }
# Ok::<(), std::io::Error>(())
```

Move `app.blocking_pool()` into a spawned task to submit work under the same limit.
For an existing native runtime, use the adapter’s `Blocking::new(runtime, slots)`.

`unblock` returns an owner immediately. Keep it or await it directly. Dropping it requests
cancellation. The closure and result must be `Send + 'static`.
Pool clones share one limit on queued and running closures. Each closure releases its slot
at exit, even if the caller has dropped the owner. Cancellation can prevent startup.
Once the closure starts, `owner.cancel().await` waits for its outcome. For offload alone, use
`TokioBlockingPool::new(handle, slots)` or `SmolBlockingPool::new(slots)`.
Run the file reader from the workspace root with
`cargo run --locked -p cgp-concurrency --features smol --example unblock -- Cargo.toml`.

**Custom wiring.** Select `BlockingProvider` for either component. The driver uses
`HasRuntime`. Offload reads a shared `blocking_limit: BlockingLimit` field exposed by
`#[derive(HasField)]`. Tokio also reads its blocking handle from the selected runtime.
If the runtime already implements the operation, select `UseRuntime` to forward it.
Fork contexts forward both operations when available.

### Join typed handlers

`Join` returns each handler's `Result` in declaration order. The `ErrorOnly`
context below uses `InlineExecution` and accepts borrowed inputs. With either
spawning provider the same join submits one task per handler.

```rust
extern crate cgp_core as cgp;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;

type Endpoint = Join<Product![ReturnInput, ReturnInput]>;

futures_lite::future::block_on(async {
    let name = String::from("server");
    let inputs = product![name.as_str(), 443_u16];
    let app = ErrorOnly::<core::convert::Infallible>::default();
    let product![label, port] = Endpoint::join(&app, inputs).await;
    assert_eq!(label, Ok("server"));
    assert_eq!(port, Ok(443));
});
```

The handler and input products must have the same length. Dropping a pending
join releases inline futures and retained results and requests abort for pending
spawned tasks. To feed the results into another handler, use
`Promote<Join<Jobs>>` in a `PipeHandlers` pipeline. The `Join` type documentation
includes a complete example with a fallible branch.

### Run parallel branches in a pipe

Use `ParallelHandlers<Product![A, B]>` when two branches need the same input.
Either branch can be a pipe. The stage clones the input for A and moves the
original into B. The default `Join` runs both through the configured executor.

```text
          +--> A --+                    +--> (a, b) --> next stage
input ----+        +--> wait for both --+
          +--> B --+                    +--> error ---> stop the pipe
```

If both branches fail, A's error wins even when B finishes first. Use
[`Join`](#join-typed-handlers) when the caller needs both errors.

#### Run checks on a feed

In the [document example][provider_selection], each document is one request.
`Checks` runs two branches, `CheckBytes` and `CheckLines`. Import `StreamPipeline`
from the prelude.

| Stream | Documents in progress | Delivery order |
| --- | --- | --- |
| `Checks::stream(&limits, tag, stream::iter(documents))` | One | Input order |
| `Map::<Checks>::stream(&limits, tag, stream::iter(documents))` | Up to `map_limit` | Ready order |

The direct stream needs no map limit. It yields one `Result` per document,
then waits for the next read. An error leaves the feed open. A following
stream stage receives the whole `Result`.

In `PipeHandlers<Product![Read, Checks, Save]>`, `Read` and `Save` can be
graphs. Each check receives the whole result of `Read`. If you cancel
while `Read` drains, the pipe skips `Checks` and keeps the first error.
If the checks have started, the pipe waits for both. The default join
preserves a branch error observed before cancellation. This also applies
when `Checks` feeds the first graph. If a map or filter comes first,
it stops pulling at the source, skips queued calls and drains started
calls. Keep polling to receive their outcomes.

The same first-cause rule applies to `Map<Checks>` in a graph pipe.
For a separately attached producer that owns intake and drains on the
same token, start the next pipe with `stream::DrainResults`.

Declare the lifecycle once for a custom `Map` or `FilterMap` job or
parallel branch. The binding also covers `Map::owned`.
A graph already selects `WatchCancellation`. An ordinary job needs no token.

```rust
extern crate cgp_core as cgp;
use cgp::prelude::*;
use cgp_concurrency::stream::{FromStage, Inherit, StreamLifecycleComponent};

struct Read;
struct Logged<P>(P);
delegate_components! { Read { StreamLifecycleComponent: Inherit } }
delegate_components! { <P> Logged<P> { StreamLifecycleComponent: FromStage<P> } }
```

`Logged<P>` forwards its predecessor’s items unchanged. A graph inside a
map or group stops intake on `app.cancel` and drains active work.

A generic adapter after
`Checks` can keep its `Previous: AttachStream<S>` bound on both paths.
A [custom input](../cgp-graph/README.md#compose-stages) before the group
binds `stream::StreamCancellationComponent` on its prepared type.

With `map_limit` set to two, up to four checks can run. The second document
can finish first. Its result still lists bytes before lines. A worker map
also needs `impl_send_handler!` for the whole group.

For nested pipes, see `examples/build/README.md`. Two container tests run
alongside an upload. The next stage checks all three digests before the pipe
signs and publishes the image.

#### Choose how parallel branches run

| Select the provider | Stage |
| --- | --- |
| Use the default join | `ParallelHandlers<Jobs>` |
| Name a provider in the pipe | `ParallelHandlers<Jobs, UseType<Provider>>` |
| Let each application choose | `ParallelHandlers<Jobs, UseContext>` |

For context selection, import `cgp::component::UseContext` and implement
`cgp::types::HasType<Stage>` on each context, using the full stage type as
the key. The [parallel example][parallel] runs one borrowed pipe on two editors.
One selects `Join<Jobs>`. The other counts each group before delegating to it.

Rust checks the provider's ordered job list and result types. A stage declaring
A then B rejects a join for B then A, even if the signatures match. A custom
provider implements `AsyncComputer` and `ExecutesHandlers<Jobs>`. It must
forward the original code tag and return results in declaration order.

### Map collections

Use `CollectMap<Branch>` for an ordered report over a native stream.
Its finite compatibility entry is `Map::<Branch>::map(&app, inputs)`. By default each invocation
reads `map_limit` from the context once. Each item uses the application’s executor.
Inline inputs may borrow caller data. Here the map drives up to two `ParsePort`
calls at once and returns every result in input order, including parse errors.
Wrapping the map in `Promote` makes it a handler that passes those same results
to the next stage, including the failed parse.

```rust
extern crate cgp_core as cgp;
use core::num::{NonZeroUsize, ParseIntError};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;

#[derive(HasField)]
struct App {
    map_limit: NonZeroUsize,
}

delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for App {
    type Error = ParseIntError;
}

#[cgp_impl(new ParsePort)]
#[use_type(HasErrorType.Error = ParseIntError)]
impl<'a> Handler<(), &'a str> {
    type Output = u16;

    async fn handle(&self, _: PhantomData<()>, port: &'a str) -> Result<u16, Error> {
        port.parse()
    }
}

futures_lite::future::block_on(async {
    let app = App { map_limit: NonZeroUsize::new(2).unwrap() };
    type Ports = CollectMap<ParsePort>;
    let inputs = ["80", "invalid", "443"];
    let source = || cgp_concurrency::stream::iter(inputs);
    let ports = Ports::compute_async(&app, PhantomData::<()>, source()).await;
    assert!(matches!(ports.as_slice(), [Ok(80), Err(_), Ok(443)]));

    let stage = cgp_handler::Promote::<Ports>::handle(&app, PhantomData::<()>, source()).await;
    assert_eq!(stage, Ok(ports));
});
```

Dropping a map releases inline futures and completed results and requests abort for pending tasks. If a
handler launches a subprocess, the task runner owns the policy for terminating and reaping it.

#### Choose a limit per stage

Keep `Map<H>` for the default field. When two stages need different limits on
one context, select a named field with `cgp::field::impls::UseField`. For
example, `Map<Fetch, UseField<Symbol!("fetch_limit")>>` and
`Map<Resize, UseField<Symbol!("resize_limit")>>` can read 32 and 4 respectively.
Both fields hold `NonZeroUsize`. You can also use the same handler with two
different fields. Direct calls and component bindings honor the same selection.

To let the application decide where the limit lives, define
`type Stage = Map<Fetch, UseContext>` with `cgp::component::UseContext`.
Implement `cgp::field::traits::HasField<Stage, Value = NonZeroUsize>` on the
context. More generally, the selector implements CGP's `FieldGetter` with
the full stage type as its key. A custom selector needs no `map_limit` field.

Each call has independent slots, even when two calls read the same field.
The [nested map example][map_limits] allows two batches with up to three readers
each. A disconnected sensor leaves an error in its original batch position.
For a shared service quota, acquire a shared permit at the operation that uses it.

#### Who chooses the provider?

The example defines `Review = CollectMap<Checks>`. Call
`Review::compute_async(&limits, tag, stream::iter(documents))` to name the
checks directly. To select them on the application, bind `AsyncComputerComponent`
to `Review` and call `limits.compute_async(tag, stream::iter(documents))`.

Both calls read the same fields in the [provider selection example][provider_selection].
`map_limit` controls how many documents can be active. The checks use `max_bytes`
and `max_lines` to decide whether each document passes.

```sh
cargo run --locked -p cgp-concurrency --no-default-features --example provider_selection
```

### Choose a batch operation

For input-order results, bind these stages from `cgp_concurrency::stream` and pass
the source to `compute_async`. The crate-root bindings also accept iterables. Use
`Map::stream`, `FilterMap::stream` or `Filter::stream` for ready-order delivery.

| Operation | What the application supplies | What a success contributes |
| --- | --- | --- |
| [`Map<H>`][map] | A handler that consumes `T` and returns `U` | One `Ok(U)` at the original position |
| [`FilterMap<H>`][filter_map] | A handler that consumes `T` and returns `Option<U>` | `Ok(U)` for `Some`, no entry for `None` |
| [`Filter<P>`][filter] | A predicate that borrows `T` and returns `bool` | The original `Ok(T)` for a match, no entry otherwise |

### Pair inputs and expand batches

For [Zip][zip], pair two streams with `hosts.zip(ports)` and pass the pairs
to `CollectMap` for an ordered endpoint report. Pairing stops at the shorter
source. For exact-size iterators, `zip_exact` can reject unequal lengths before
reading either input.

For [FlatMap][flat_map], `Map<ReadLog>::stream` delivers each borrowed log as
its read finishes. A stream `flat_map` emits its lines, skips empty logs and
passes through read errors. For a report in source order, `CollectMap<ReadLog>`
waits for EOF and drain before expanding the logs with the same adapter.

### Group decisions and report effects

For [Partition][partition], pass a stream of owned items to `CollectMap<Classify<P>>`.
Each call borrows its item for one predicate check, then returns the item and
decision together. On drain, move successes into two input-ordered groups and
record each failure's original index.

For [ForEach][for_each], map a handler that returns
`Result<(), E>`. The example sends notifications to inboxes. Each pending
send occupies one `map_limit` slot. Delivery order can vary, and a closed
inbox frees a slot for another recipient.

Both examples finish the batch even when individual calls fail. Enumerate
the complete result vector before separating outcomes to report each error
at its original zero-based input position.

### Select results with FilterMap

Use `FilterMap<H>` when a successful handler can skip an input. In the
[port reader][filter_map], blank lines and comments return `Ok(None)`.
The source enumerates lines before dispatch. A valid port carries its original
line number and a parse error identifies the offending line.
Call `FilterMap::<H>::stream(&app, tag, source)` to receive each selected port
or error as soon as it is ready. Call `compute_async` on the same stage for
an input-ordered report. Each skip releases a slot. Pausing the consumer pauses
intake and dropping the stream releases outstanding work. The iterable
`filter_map` compatibility call retains the selected results in input order.

```sh
cargo run --locked -p cgp-concurrency --no-default-features --example filter_map
```

### Keep matching inputs with Filter

In the [document example][filter], `Ready` borrows each document. A published
document is skipped, a missing title produces an error and an unpublished
document with a title moves into the output. The document needs no `Clone`.

Supply a boolean `cgp_handler::HandlerRef` directly. For an ordinary handler
on `&Document`, adapt it with `cgp_handler::PromoteRef` and call
`Filter::<PromoteRef<Ready>>::stream(&app, tag, source)`. The stage reads
its limit at construction and binds the executor on first poll. With
`UseContext`, supply the field keyed by `Filter<PromoteRef<Ready>, UseContext>`.

Import `Keep` from `cgp_concurrency` or its prelude. Both re-export the
same adapter from `cgp-handler-extra`. It owns the document while the
predicate borrows it.
Rejection or failure releases it even if an earlier call is pending. Dropping
the stream follows the same cleanup rules as `Map`. Inline predicates can borrow
caller data. Local tasks can hold an owned `Rc` across an await.

For workers, check the owned operation with `impl_send_handler!`. For the
example's unit tag and a document with a static title, the declaration is
`impl_send_handler!((App, (), Document<'static>) for Keep<PromoteRef<Ready>>);`.
This checks the entire item future, including the predicate's borrow. To
submit items, also [wire worker execution](#spawn-local-or-worker-tasks). For a non-`Send` tag, implement `HandlerRef`
directly and leave the marker out of the future. `PromoteRef` captures it.

```sh
cargo run --locked -p cgp-concurrency --no-default-features --example filter
```

### Fork handlers

Call `Fork::<Jobs>::fork(&app, inputs)` to submit one owned task per handler.
Wire `ForkConfigProviderComponent` to select the spawner and build the child
context for each job list. Each task owns its input and a clone of that context.

```text
fork(app, inputs) --> HandlerTasks --> await --> one outcome per job
try_fork(...)     --> await admission --+--> Ok(HandlerTasks)
                                        +--> Err(SpawnError) after cleanup
```

Both `tasks.await` and `tasks.join().await` yield one `TaskOutcome<Result<Output, Error>>`
per job in declaration order. Use `outcome.into_result()?` to propagate a task
failure and keep the handler's result. Dropping the group or a pending join
requests abort for unfinished children.

Run the example from the workspace root to join two workers, stop two groups with one
token and reject a late submission.

```sh
cargo run --locked -p cgp-concurrency --features smol --example fork
```

#### Run a whole pipeline as one task

In the [runnable example][fork_pipeline], the caller supplies a port as text.
The pipe parses it, checks the value and produces a report.

```text
type Checks = ParallelHandlers<Product![Validate, Analyze]>;
type Pipeline = PipeHandlers<Product![Parse, Checks, Report]>;
type Jobs = Product![Pipeline];
```

Awaiting `Pipeline::handle(&app, PhantomData, input)` runs the pipe in the
current task. A fork moves the pipe into a new task. In either case, `Parse`
and `Report` stay in the task running the pipe. The context passed to the pipe
selects where the checks run through `AsyncExecutorComponent`.

| Binding inside the pipe | Where `Validate` and `Analyze` run |
| --- | --- |
| `InlineExecution` | The pipe's task polls both checks. |
| `LocalExecution` | Two additional tasks run on the local executor thread. |
| `WorkerExecution` | Two additional tasks can run on separate worker threads. |

The example keeps `InlineExecution` on the child. Each fork therefore creates
exactly one task. Choose the outer spawner on the parent.

- **Local task.** Use `SpawnLocalTasks<Jobs>`. The pipe can hold owned
  non-`Send` values across awaits. Drive the local executor while waiting.
- **Worker task.** Use `SpawnWorkerTasks<Jobs>`. Check the entire pipe with
  `impl_send_handler!((Child, (), String) for Pipeline);`. Even inline stages
  must leave the enclosing worker future `Send`.

Implement `HasForkConfig<Jobs>` on
the parent to select the spawner and construct the child context. Both
choices use the same call, `Fork::<Jobs>::fork(&parent, product![input])`.
Await the group to receive `product![outcome]`. A failed check gives
`TaskOutcome::Completed(Err(error))` because the task completed normally.

Both spawners require owned `'static` work. A pipe that borrows from the
caller can run directly. The example drives each runtime with `block_on`
from synchronous code. You can also [bind a spawner directly](#bind-a-spawner-directly).

```sh
cargo run --locked -p cgp-concurrency --features tokio,smol --example fork_pipeline
```

#### Local handlers

A pipe containing `ParallelHandlers` can be a local fork job. Give it owned input
and keep the returned group. You can drop the submitting context and await the
group while its executor is running. If a branch returns an application error,
the job finishes with `TaskOutcome::Completed(Err(error))`.

A local task can own an `Rc`. Here one application starts two different job lists on
the same Smol executor. The same wiring works with a Tokio local executor.

```rust
extern crate cgp_core as cgp;
# #[cfg(feature = "smol")] {
use std::rc::Rc;
use cgp::component::UseFields;
use cgp::prelude::*;
use cgp_concurrency::{prelude::*, smol::LocalExecutor};

#[derive(HasField)]
struct App { runtime: LocalExecutor }

delegate_components! {
    App {
        RuntimeTypeProviderComponent: UseType<LocalExecutor>,
        RuntimeGetterComponent: UseFields,
        ForkConfigProviderComponent: ConfigureFork,
    }
}

#[derive(Clone)]
struct Child;
impl HasErrorType for Child { type Error = (); }

#[cgp_impl(new ConfigureFork)]
impl<Jobs> ForkConfigProvider<Jobs> for App {
    type Spawner = SpawnLocalTasks<Jobs>;
    type Child = Child;

    fn fork_child(&self) -> Child { Child }
}

let app = App { runtime: LocalExecutor::new() };
let label = Rc::new(String::from("release"));
let one = Fork::<Product![ReturnInput]>::fork(&app, product![label.clone()]);
let pair = Fork::<Product![ReturnInput, ReturnInput]>::fork(&app, product![7, true]);

let product![name] = app.runtime.block_on(one);
assert_eq!(name, TaskOutcome::Completed(Ok(label)));
let product![number, ready] = app.runtime.block_on(pair);
assert_eq!(number, TaskOutcome::Completed(Ok(7)));
assert_eq!(ready, TaskOutcome::Completed(Ok(true)));
# }
```

#### Worker handlers

Workers require a `SendHandler` because their futures may move between threads.
For a composed job, check the complete concrete pipeline with `impl_send_handler!`,
including its child context, code tag and owned input. A local fork
only requires `Handler` and can keep an `Rc` across an await.
`ReturnInput` already implements it. For a custom handler, `impl_send_handler!`
forwards the existing method and checks its `Send` bound. Here the application
copies just the multiplier into the child context.

```rust
extern crate cgp_core as cgp;
# #[cfg(feature = "smol")] {
use cgp::component::UseFields;
use cgp::prelude::*;
use cgp_concurrency::{prelude::*, smol::Executor};

#[derive(HasField)]
struct App { runtime: Executor, factor: u32 }

delegate_components! {
    App {
        RuntimeTypeProviderComponent: UseType<Executor>,
        RuntimeGetterComponent: UseFields,
        ForkConfigProviderComponent: ConfigureFork,
    }
}

#[derive(Clone)]
struct Child { factor: u32 }
impl HasErrorType for Child { type Error = (); }

#[cgp_impl(new ConfigureFork)]
impl<Jobs> ForkConfigProvider<Jobs> for App {
    type Spawner = SpawnWorkerTasks<Jobs>;
    type Child = Child;

    fn fork_child(&self) -> Child { Child { factor: self.factor } }
}

#[cgp_impl(new Multiply)]
impl Handler<(), u32> for Child {
    type Output = u32;
    async fn handle(&self, _: PhantomData<()>, value: u32) -> Result<u32, ()> {
        Ok(value * self.factor)
    }
}

impl_send_handler!((Child, (), u32) for Multiply);

type Jobs = Product![Multiply];
let app = App { runtime: Executor::new(), factor: 2 };
let tasks = Fork::<Jobs>::fork(&app, product![3]);
assert_eq!(app.runtime.block_on(tasks), product![TaskOutcome::Completed(Ok(6))]);

let tasks = Fork::<Jobs>::fork_with(
    &app, PhantomData::<()>, Child { factor: 5 }, product![3],
);
assert_eq!(app.runtime.block_on(tasks), product![TaskOutcome::Completed(Ok(15))]);

let token = CancellationToken::new();
let admission = Fork::<Jobs>::try_fork(&app, &token, product![4]);
let tasks = app.runtime.block_on(admission).unwrap();
assert_eq!(app.runtime.block_on(tasks), product![TaskOutcome::Completed(Ok(8))]);
# }
```

#### Bind a spawner directly

Use `fork_with(&app, code, child, inputs)` to supply the tag and child explicitly.
To build a parent around a runtime, choose `SpawnLocalTasks::<Jobs>::on(runtime)`
or `SpawnWorkerTasks::<Jobs>::on(runtime)`. Both constructors work on Tokio and Smol.

```rust
extern crate cgp_core as cgp;
# #[cfg(feature = "smol")] {
use cgp::prelude::*;
use cgp_concurrency::{prelude::*, smol::Executor};

#[derive(Clone)]
struct Child;
impl HasErrorType for Child { type Error = (); }

struct BuildNumber;
let parent = SpawnWorkerTasks::<Product![ReturnInput]>::on(Executor::new());
let tasks = parent.spawn(PhantomData::<BuildNumber>, Child, product![42_u32]);
assert_eq!(parent.block_on(tasks), product![TaskOutcome::Completed(Ok(42))]);
# }
```

#### Fallible submission

Call `Fork::<Jobs>::try_fork(&app, &token, inputs).await?` to obtain an owned
group. The call builds the default child immediately. To supply your own code tag
and context, use `try_fork_with(&app, &token, code, child, inputs)`.

The first poll starts admission. Dropping the unpolled future starts no work. The
built-in spawners admit children in declaration order. On refusal they stop, abort
all accepted children and drain them before returning `SpawnError`. Dropping that
wait releases the handles so the executor can finish cleanup.

On success, await the group separately for the handler outcomes. An empty group
succeeds even if the token is already cancelled. To let running handlers observe
the admission token, pass a clone in the child context or inputs.

#### Cancel and drain a group

Use `Fork::<Jobs>::fork_cancellable(&app, make_child, inputs)` for a fresh
token and the unit code tag. The call passes the token to `make_child` once and
submits immediately. For example, `|cancel| Child { cancel }` lets each handler
await `cancel.cancelled()` and finish its cleanup.

To share a shutdown request, call
`fork_cancellable_with(&app, token.clone(), code, make_child, inputs)` for each group.
Both forms use the supplied builder in place of `fork_child`. An already-signalled
token still allows submission here. Handlers can observe the request immediately.
Use `try_fork` or `try_fork_with` to reject new work after shutdown.

- `tasks.await` collects outcomes without requesting cancellation.
- `tasks.cancel()` signals the token immediately and returns this group's join.
  Other groups sharing the token receive the same request. Await each group separately.
- Dropping a group or pending join requests abort for its unfinished children.
  The executor must run to reclaim them. The shared token stays unchanged.

### Spawn owned tasks

In a Tokio async context, `cgp_concurrency::tokio::spawn(future)` submits to the current
runtime. From synchronous code, select an executor and drive its tasks directly.

```rust
# #[cfg(feature = "tokio")] {
use cgp_concurrency::{prelude::TaskOutcome, tokio::Executor};

let executor = Executor::new()?;
let task = executor.spawn(async { 42 });
assert_eq!(executor.block_on(task), TaskOutcome::Completed(42));
# }
# Ok::<(), std::io::Error>(())
```

Smol uses the same calls with `smol::Executor::new()`. Tokio's constructor returns an
`io::Result` and selects a current-thread runtime. Use `tokio::Executor::from(runtime)`
for an existing Tokio configuration. Both modules also provide `LocalExecutor` with
the same methods for owned futures and results that can hold `Rc`.

The prelude re-exports `CanSpawnLocalTask` and `CanSpawnTask` for individual futures.
Both operations submit immediately and return a handle implementing `TaskHandle<T>`.
Await it for its `TaskOutcome<T>`, or call `drain().await` to wait through a mutable borrow.

If your application stores a spawn adapter as its runtime, wire `LocalTaskSpawnerComponent`
or `TaskSpawnerComponent` to `UseRuntime` to spawn through the application. [Checked wiring example][forward_spawn]

```rust
use cgp_concurrency::prelude::*;
use std::{future::Future, rc::Rc};

async fn local(runtime: &impl CanSpawnLocalTask, gate: impl Future<Output = ()> + 'static)
    -> TaskOutcome<Rc<str>>
{
    let value: Rc<str> = Rc::from("local");
    let mut task = runtime.spawn_local_task(async move {
        gate.await;
        value
    });
    task.drain().await
}
```

<details>
<summary>Which futures can run on a worker?</summary>

The worker future and its output must be `Send + 'static`. Rust checks the values the
future holds across suspension, even when its output is a plain integer.

```rust
use cgp_concurrency::prelude::*;
use std::{future::Future, sync::Arc};

async fn read(runtime: &impl CanSpawnTask, gate: impl Future<Output = ()> + Send + 'static) {
    runtime.spawn_task(async move {
        let value = Arc::new(42);
        gate.await;
        *value
    }).await;
}
```

Changing the captured value to an `Rc` fails the same check.

```compile_fail
use cgp_concurrency::prelude::*;
use std::{future::Future, rc::Rc};

async fn read(runtime: &impl CanSpawnTask, gate: impl Future<Output = ()> + Send + 'static) {
    runtime.spawn_task(async move {
        let value = Rc::new(42);
        gate.await;
        *value
    }).await;
}
```

</details>

#### Cancellation and failure

For cooperative cancellation, pass a token to `try_spawn_task` or `try_spawn_local_task`
and give the future a clone.

```rust
use cgp_concurrency::prelude::*;

async fn stop_worker(runtime: &impl CanSpawnTask) -> Result<TaskOutcome<()>, SpawnError> {
    let token = CancellationToken::new();
    let worker = token.clone();
    let mut owner = runtime.try_spawn_task(&token, async move {
        let cancelled = worker.cancelled().await;
        // Finish asynchronous cleanup here before acknowledging the request.
        Err::<(), _>(cancelled)
    })?;
    Ok(owner.cancel().await)
}
```

A prior cancellation returns `Err(SpawnError::Cancelled)` at admission. Once accepted,
work that returns `Err(Cancelled)` yields `TaskOutcome::Cancelled`. A value or application
error yields `Completed`, an unwind yields `Panicked`, and executor loss before completion
yields `RuntimeFailure`. Calling `abort()` stops pending work at a poll boundary. Dropping
a pending owner also requests abort. Keep the executor running to reclaim the task.

## API reference

Import `cgp_concurrency::prelude::*` for handler groups and portable task operations.
The `runtime` module re-exports the full `cgp-concurrency-runtime` API.

### Handler traits

| Operation | Component | Provider |
| --- | --- | --- |
| `CanHandle::handle` | `HandlerComponent` | `PipeHandlers<Stages>` or `ParallelHandlers<Jobs>` |
| `CanCompute::compute` on `&App` | `ComputerComponent` | Prepare `ParallelHandlers<Jobs>` or a stream pipe, then call `attach(source)` |
| `HasAsyncExecutor::Executor` | `AsyncExecutorComponent` | `InlineExecution`, `LocalExecution` or `WorkerExecution` |
| `CanComputeAsync::compute_async` | `AsyncComputerComponent` | `Join<Jobs>`, `CollectMap<Branch, Limit>`, `Map<Branch, Limit>`, `FilterMap<Branch, Limit>` or `Filter<P, Limit>` |
| `HasForkConfig::fork_child` | `ForkConfigProviderComponent` | Application choice of group spawner and child context |
| `CanSpawnHandlerTasks::spawn` | `HandlerTaskSpawnerComponent` | `SpawnLocalTasks<Jobs>` or `SpawnWorkerTasks<Jobs>` |
| `CanTrySpawnHandlerTasks::try_spawn` | `TryHandlerTaskSpawnerComponent` | Same local or worker provider |

For application forks, `HasForkConfig<Jobs>::Spawner` implements `ExecutesHandlers<Jobs>`.
This ties the selected spawner to the caller's job list even when several lists
accept identical inputs. Both built-in spawners already declare their jobs.
For a custom group spawner, implement the marker for the product it submits,
for example `impl<Jobs> ExecutesHandlers<Jobs> for MySpawner<Jobs> {}`. Implement
`HandlerTaskSpawner` for immediate submission or `TryHandlerTaskSpawner` for
fallible admission. Both built-in spawners support both paths.

For either path, `Fork` checks one `TaskOutcome<Result<Output, Child::Error>>`
per handler in declaration order. Generic callers can use
`<Jobs as ForkOutcomes<Child, Code, Inputs>>::Outcomes` for the expected product.
The spawner remains responsible for preserving order when two outcomes have the same type.

For parent methods, wiring `spawn` also supplies `CanSpawnCancellableHandlerTasks::spawn_cancellable`.
To expose `try_spawn`, wire `TryHandlerTaskSpawnerComponent` as well. Forked child contexts, inputs, outputs,
and errors must be `'static`. Worker tasks also require them and the handler future to be `Send`.

### Forward a handler group

A wrapper can forward `spawn` to its inner provider. Reuse its `Join` and `Outcomes` types
so the caller can await the group after the wrapper goes out of scope. Here the wrapper
also selects the forwarding provider for a single worker job on Smol.

```rust
extern crate cgp_core as cgp;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;

# #[cfg(feature = "smol")] {
struct App<P>(P);

#[cgp_impl(new ForwardTasks)]
impl<P, Code, Child, Inputs> HandlerTaskSpawner<Code, Child, Inputs> for App<P>
where
    P: CanSpawnHandlerTasks<Code, Child, Inputs>,
{
    type Outcomes = P::Outcomes;
    type Join = P::Join;

    fn spawn(&self, code: PhantomData<Code>, child: Child, inputs: Inputs)
        -> HandlerTasks<Self::Join>
    {
        self.0.spawn(code, child, inputs)
    }
}

#[derive(Clone)]
struct Child;
impl HasErrorType for Child { type Error = (); }

type Jobs = Product![ReturnInput];
type Parent = cgp_concurrency::ForkContext<cgp_concurrency::smol::Executor, SpawnWorkerTasks<Jobs>>;

impl ExecutesHandlers<Jobs> for ForwardTasks {}

impl HasForkConfig<Jobs> for App<Parent> {
    type Spawner = ForwardTasks;
    type Child = Child;

    fn fork_child(&self) -> Child { Child }
}

let runtime = cgp_concurrency::smol::Executor::new();
let app = App(SpawnWorkerTasks::<Jobs>::on(runtime));
let tasks = Fork::<Jobs>::fork(&app, product![443_u16]);
let App(parent) = app;
let product![outcome] = parent.block_on(tasks);
assert_eq!(outcome, TaskOutcome::Completed(Ok(443)));
# }
```

A provider that submits its own tasks can wrap their join future with `HandlerTasks::new(join)`.

[join]: examples/join.rs
[filter]: examples/filter.rs
[filter_map]: examples/filter_map.rs
[map]: examples/map.rs
[map_limits]: examples/map_limits.rs
[queue]: examples/queue.rs
[route_files]: examples/route_files.rs
[route_events]: examples/route_events.rs
[partition_articles]: examples/partition_articles.rs
[publish_revisions]: examples/publish_revisions.rs
[connect_inline]: examples/connect_inline.rs
[connect_owned]: examples/connect_owned.rs
[connect_map]: examples/connect_map.rs
[recover_send]: examples/recover_send.rs
[producer_failure]: examples/producer_failure.rs
[cancel_connection]: examples/cancel_connection.rs
[drain_feeds]: examples/drain_feeds.rs
[zip]: examples/zip/main.rs
[flat_map]: examples/flat_map/main.rs
[partition]: examples/partition/main.rs
[for_each]: examples/for_each/main.rs
[parallel]: examples/parallel.rs
[fork_pipeline]: examples/fork_pipeline.rs
[provider_selection]: examples/provider_selection.rs
[forward_spawn]: ../../rtes/cgp-concurrency-runtime/README.md#forward-spawn-to-the-selected-runtime
