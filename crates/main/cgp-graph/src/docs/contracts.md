## Execution checks

Check the handler under its command, then attach the prepared pipe to a
source. Attachment checks the branch inputs and the stream’s output type.

<details>
<summary>Check a graph and bind roles in one declaration</summary>

`delegate_and_check_components!` normally checks each entry as a component.
A role is a lookup key, so put `#[skip_check]` on the role only. Checking
`HandlerComponent` still checks the handler selected for each role.

```rust
# extern crate cgp_core as cgp;
# use cgp::prelude::*;
# use cgp_concurrency::prelude::*;
# use cgp_graph::{DagHandlers, Graph};
# #[derive(HasField)]
# struct App { cancel: CancellationToken }
# impl HasErrorType for App { type Error = (); }
# impl CanRaiseError<Cancelled> for App { fn raise_error(_: Cancelled) {} }
use cgp::component::UseContext;

struct Read;
type Echo = DagHandlers<Graph![Product![Read], Product![]], UseContext>;

delegate_and_check_components! {
    App {
        AsyncExecutorComponent: InlineExecution,
        #[skip_check]
        Read: ReturnInput,
        #[check_params(((), u32))]
        HandlerComponent: Echo,
    }
}
const _: () = Echo::check::<App, (), u32, u32>();
```

</details>

<details>
<summary>A role needs a compatible binding</summary>

`Validate` handles `Publish` directly. If Rust reports a missing
`UseContext: TypeProvider<UseDelegatedType<App>, Validate>` bound, add
`Validate: Validate` to the application's `delegate_components!` table
or bind the role to another compatible handler.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/revisions.rs"));
use cgp::component::UseContext;
type ByRole = DagHandlers<Graph![Product![Validate], Product![]], UseContext>;
check_components! {
    #[check_providers(Check, ByRole)]
    App { HandlerComponent: (Publish, u32) }
}
# }
```

`Build` produces an `Image`. Binding `Scan` to `LoadPolicy` fails because
that handler takes a `Revision`. Binding it to `Inspect` would work.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
use cgp::component::UseContext;
struct Compile;
struct Scan;
type Roles = Product![Compile, Scan];
type Verify = DagHandlers<Graph![Roles, Product![(Compile, Scan)]], UseContext>;
delegate_components! {
    App {
        Compile: Build,
        Scan: LoadPolicy,
    }
}
check_components! {
    #[check_providers(Verify)]
    App { HandlerComponent: (Publish, Revision) }
}
# }
```

</details>

<details>
<summary>Check two graphs that have the same edges</summary>

Check both graphs and their parallel composition under the same command.

```rust
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
use cgp_concurrency::ParallelHandlers;
type ImageJob = DagHandlers<Graph![Product![Build], Product![]]>;
type PolicyJob = DagHandlers<Graph![Product![LoadPolicy], Product![]]>;
type Both = ParallelHandlers<Product![ImageJob, PolicyJob]>;

check_components! {
    #[check_providers(ImageJob, PolicyJob, Both)]
    App { HandlerComponent: (Publish, Revision) }
}
# }
```

For local indexes, keep the same provider check and change the declarations.

```rust
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
# use cgp_concurrency::ParallelHandlers;
use cgp_graph::cgp_index;

#[cgp_index]
type ImageNodes = Product![Build];
#[cgp_index]
type PolicyNodes = Product![LoadPolicy];
type NoEdges = Product![];
type ImageJob = DagHandlers<Graph![ImageNodes, NoEdges]>;
type PolicyJob = DagHandlers<Graph![PolicyNodes, NoEdges]>;
# type Both = ParallelHandlers<Product![ImageJob, PolicyJob]>;
# check_components! {
#     #[check_providers(ImageJob, PolicyJob, Both)]
#     App { HandlerComponent: (Publish, Revision) }
# }
# }
```

With plain aliases or indexes from another crate, Rust may see overlapping
implementations (`E0119`). Give one graph a distinct type-level name.

```rust
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
# use cgp_concurrency::ParallelHandlers;
type ImageNodes = Product![Build];
type PolicyNodes = Product![LoadPolicy];
type NoEdges = Product![];
type ImageJob = DagHandlers<Graph![ImageNodes, NoEdges; name = Symbol!("image")]>;
type PolicyJob = DagHandlers<Graph![PolicyNodes, NoEdges]>;
# type Both = ParallelHandlers<Product![ImageJob, PolicyJob]>;
# check_components! {
#     #[check_providers(ImageJob, PolicyJob, Both)]
#     App { HandlerComponent: (Publish, Revision) }
# }
# }
```

</details>

<details>
<summary>Wrong command or input type</summary>

`Validate` handles only `Publish`. `Preview` needs its own handler.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/revisions.rs"));
struct Preview;
check_components! {
    #[check_providers(Check)]
    App { HandlerComponent: (Preview, u32) }
}
# }
```

The first graph is valid. The second fails because without `(Build, Inspect)`,
`Inspect` receives the original `Revision` instead of an `Image`.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
use cgp_graph::cgp_index;
#[cgp_index]
type BuildNodes = Product![Build];
#[cgp_index]
type InspectNodes = Product![Build, Inspect];
type BuildJob = DagHandlers<Graph![BuildNodes, Product![]]>;
type Missing = DagHandlers<Graph![InspectNodes, Product![]; name = Symbol!("inspect")]>;
check_components! {
    #[check_providers(BuildJob, Missing)]
    App { HandlerComponent: (Publish, Revision) }
}
# }
```

In this pipe, the second `Check` expects a `u32` but receives the first
stage's `Result`.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/revisions.rs"));
use cgp_handler::{Computer, PipeHandlers};

type Twice = PipeHandlers<Product![Check, Check]>;
fn require_input<S: stream::Stream, Mode, Via>(_: S, _: impl AttachStream<S, Mode, Via>) {}

fn attach(app: &App) {
    let prepared = Twice::compute(&app, TAG, ());
    require_input(stream::once(1_u32), prepared);
}
# }
```

</details>

<details>
<summary>Pass the graph result to a parallel group or map</summary>

Under `Publish`, each branch receives the whole `Result`.

```rust
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/revisions.rs"));
use cgp_handler::{Computer, ComputerComponent, PipeHandlers};

type Revision = Result<u32, &'static str>;
type Copies = ParallelHandlers<Product![ReturnInput, ReturnInput]>;
type Feed = PipeHandlers<Product![Check, Copies]>;
check_components! {
    #[check_trait(CheckCopies)]
    #[check_providers(Copies)]
    App { HandlerComponent: (Publish, Revision) }
    #[check_trait(CheckFeed)]
    #[check_providers(Feed)]
    <'a> &'a App { ComputerComponent: (Publish, ()) }
}

type Row = Result<Product![Revision, Revision], &'static str>;
fn attach(app: &App) -> impl stream::Stream<Item = Row> {
    Feed::compute(&app, TAG, ()).attach(stream::once(1_u32))
}
# }
```

`Validate` accepts a bare `u32`. It cannot consume `Check`'s output
as a parallel branch or a map handler.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/revisions.rs"));
# use cgp_handler::{Computer, PipeHandlers};
type Checks = ParallelHandlers<Product![ReturnInput, Validate]>;
type Feed = PipeHandlers<Product![Check, Checks]>;
# fn require_input<S: stream::Stream, Mode, Via>(_: S, _: impl AttachStream<S, Mode, Via>) {}
fn attach(app: &App) {
    let prepared = Feed::compute(&app, TAG, ());
    require_input(stream::once(1_u32), prepared);
}
# }
```

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/revisions.rs"));
# use cgp::field::traits::FieldGetter;
# use cgp_handler::{Computer, PipeHandlers};
# use core::num::NonZeroUsize;
# struct One;
# impl<Job> FieldGetter<App, Map<Job, One>> for One {
#     type Value = NonZeroUsize;
#     fn get_field(_: &App, _: PhantomData<Map<Job, One>>) -> &NonZeroUsize {
#         &NonZeroUsize::MIN
#     }
# }
type Recheck = PipeHandlers<Product![Check, Map<Validate, One>]>;
# fn require_input<S: stream::Stream, Mode, Via>(_: S, _: impl AttachStream<S, Mode, Via>) {}

fn attach(app: &App) {
    let prepared = Recheck::compute(&app, TAG, ());
    require_input(stream::once(1_u32), prepared);
}
# }
```

</details>

<details>
<summary>Declare how a source or adapter handles cancellation</summary>

Before a graph or group, bind the source to `Interruptible` only when a
pending read can be dropped safely. The stream type stays unchanged.

```rust
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/revisions.rs"));
use cgp_handler::Computer;
struct Input;
impl<S: stream::Stream> AttachStream<S> for Input {
    type Item = S::Item;
    fn attach(self, source: S) -> impl stream::Stream<Item = Self::Item> { source }
}
delegate_and_check_components! {
    Input {
        #[check_params((futures_lite::stream::Once<u32>, &'static str, ()))]
        stream::StreamCancellationComponent: stream::Interruptible,
    }
}
fn attach(app: &App) -> impl stream::Stream<Item = Result<u32, &'static str>> {
    Check::compute(&app, TAG, Input).attach(stream::once(1_u32))
}
# }
```

Without a cancellation provider, setup can succeed but attaching the
same source must fail.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/revisions.rs"));
# use cgp_handler::Computer;
struct Input;
impl<S: stream::Stream> AttachStream<S> for Input {
    type Item = S::Item;
    fn attach(self, source: S) -> impl stream::Stream<Item = Self::Item> { source }
}
# fn require_input<S: stream::Stream, Mode, Via>(_: S, _: impl AttachStream<S, Mode, Via>) {}
fn attach(app: &App) {
    let prepared = Check::compute(&app, TAG, Input);
    require_input(stream::once(1_u32), prepared);
}
# }
```

A typed adapter between a group and the first graph must implement
`AttachWithMode` to forward the stop signal. Here `Log` can attach an
ordinary stream but has no way to pass cancellation to the group.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/revisions.rs"));
use cgp_handler::Computer;
struct Log<P>(P);
impl<S: stream::Stream, P, Mode, Via, T, E> AttachStream<S, Mode, Via> for Log<P>
where
    P: AttachStream<S, Mode, Via, Item = Result<T, E>>,
{
    type Item = Result<T, E>;
    fn attach(self, source: S) -> impl stream::Stream<Item = Self::Item> {
        self.0.attach(source)
    }
}
# fn require_input<S: stream::Stream, Mode, Via>(_: S, _: impl AttachStream<S, Mode, Via>) {}
fn attach(app: &App) {
    type Copies = ParallelHandlers<Product![ReturnInput]>;
    type Echo = DagHandlers<Graph![Product![ReturnInput], Product![]]>;
    let group = Copies::compute(&app, TAG, ());
    let prepared = Echo::compute(&app, TAG, Log(group));
    require_input(stream::once(1_u32), prepared);
}
# }
```

An upstream stage that drains on cancellation must report the same error
type as the application. Here the stage reports `u8` and `App` uses `&str`.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/revisions.rs"));
use cgp_handler::{Computer, ReturnInput};

type Echo = DagHandlers<Graph![Product![ReturnInput], Product![]]>;
# fn require_input<S: stream::Stream, Mode, Via>(_: S, _: impl AttachStream<S, Mode, Via>) {}
fn attach<S: stream::Stream>(
    app: &App,
    previous: impl AttachStream<S, stream::Drain<u8>, Item = Result<u32, u8>>,
    source: S,
) {
    let prepared = Echo::compute(&app, TAG, previous);
    require_input(source, prepared);
}
# }
```

</details>

<details>
<summary>A worker job needs SendHandler</summary>

A worker needs a `Send` future as well as a transferable input and output.
Replace the `Job: Handler` bound with `Job: SendHandler`.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# use cgp::field::traits::HasField;
# use cgp::prelude::*;
# use cgp_concurrency::prelude::*;
# use cgp_graph::{DagHandlers, Graph};
# use cgp_handler::Computer;
# fn require_input<S: stream::Stream, Mode, Via>(_: S, _: impl AttachStream<S, Mode, Via>) {}
struct Job;
type Stage = DagHandlers<Graph![Product![Job], Product![]]>;
fn worker<App>(app: &App)
where
    App: HasAsyncExecutor<Executor = WorkerExecution>
        + HasField<Symbol!("cancel"), Value = CancellationToken>
        + CanRaiseError<Cancelled> + CanRaiseError<TaskFailure>
        + CanSpawnTask + Clone + Send + Sync + 'static,
    App::Error: Send + 'static,
    Job: Handler<App, (), u32, Output = u32>,
{
    let prepared = Stage::compute(&app, PhantomData::<()>, ());
    require_input(stream::once(1_u32), prepared);
}
```

</details>

<details>
<summary>Two jobs need the same request</summary>

One root can take `Draft` by move. Adding `ReturnInput` as a second root
requires `Draft: Clone`.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
struct Draft(u32);
#[cgp_impl(new Read)]
impl Handler<Publish, Draft> for App {
    type Output = u32;
    async fn handle(&self, _: PhantomData<Publish>, draft: Draft) -> Result<u32, &'static str> {
        Ok(draft.0)
    }
}
use cgp_concurrency::stream::{self, AttachStream};
use cgp_handler::{Computer, ReturnInput};
# fn require_input<S: stream::Stream, Mode, Via>(_: S, _: impl AttachStream<S, Mode, Via>) {}
type Twice = DagHandlers<Graph![Product![ReturnInput, Read], Product![]]>;
fn attach(app: &App) {
    let prepared = Twice::compute(&app, PhantomData::<Publish>, ());
    require_input(stream::once(Draft(1)), prepared);
}
# }
```

</details>

<details>
<summary>A later job is missing its worker binding</summary>

`Start` and `Finish` both run on workers. `Finish` also needs `SendHandler`.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# use cgp::field::traits::HasField;
# use cgp::prelude::*;
# use cgp_concurrency::prelude::*;
# use cgp_graph::{DagHandlers, Graph};
# use cgp_handler::Computer;
# fn require_input<S: stream::Stream, Mode, Via>(_: S, _: impl AttachStream<S, Mode, Via>) {}
struct Start;
struct Finish;
type Stage = DagHandlers<Graph![Product![Start, Finish], Product![(Start, Finish)]]>;
fn worker<App>(app: &App)
where
    App: HasAsyncExecutor<Executor = WorkerExecution>
        + HasField<Symbol!("cancel"), Value = CancellationToken>
        + HasField<Symbol!("max_parallelism"), Value = core::num::NonZeroUsize>
        + CanRaiseError<Cancelled> + CanRaiseError<TaskFailure>
        + CanSpawnTask + Clone + Send + Sync + 'static,
    App::Error: Send + 'static,
    Start: SendHandler<App, (), u32, Output = u16>,
    Finish: Handler<App, (), u16, Output = bool>,
{
    let prepared = Stage::compute(&app, PhantomData::<()>, ());
    require_input(stream::once(1_u32), prepared);
}
```

</details>

<details>
<summary>Missing cancellation token or invalid job limit</summary>

`check_components!` catches a missing `cancel: CancellationToken` field
before the stream runs.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
use cgp_handler::ComputerComponent;

#[derive(HasField)]
struct MissingCancel {
    max_parallelism: core::num::NonZeroUsize,
}
type Borrowed<'a> = &'a MissingCancel;
check_components! {
    #[check_providers(Release)]
    <'a> Borrowed<'a> { ComputerComponent: (Publish, ()) }
}
# }
```

For multiple jobs, use `NonZeroUsize` for `max_parallelism`. A plain
`usize` could allow zero jobs to run.

```compile_fail,E0271
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
use cgp_handler::ComputerComponent;

#[derive(HasField)]
struct BadLimit {
    cancel: cgp_concurrency::runtime::CancellationToken,
    max_parallelism: usize,
}
type Borrowed<'a> = &'a BadLimit;
check_components! {
    #[check_providers(Release)]
    <'a> Borrowed<'a> { ComputerComponent: (Publish, ()) }
}
# }
```

</details>
