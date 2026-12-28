## Execution checks

Each example shows a graph that Rust rejects and explains why.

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

In this pipe, the second `Check` expects a `u32` but receives the first
stage's `Result`.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/revisions.rs"));
use cgp_handler::{Computer, PipeHandlers};

type Twice = PipeHandlers<Product![Check, Check]>;
fn require_input<S: stream::Stream>(_: impl AttachStream<S>, _: S) {}

fn attach(app: &App) {
    let prepared = Twice::compute(&app, TAG, ());
    require_input(prepared, stream::once(1_u32));
}
# }
```

</details>

<details>
<summary>A worker job needs SendHandler</summary>

The job's future must cross threads along with its input and output.
Use `Job: SendHandler`.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# use cgp::field::traits::HasField;
# use cgp::prelude::*;
# use cgp_concurrency::prelude::*;
# use cgp_graph::Dag;
# use cgp_handler::Computer;
# fn require_input<S: stream::Stream>(_: impl AttachStream<S>, _: S) {}
fn worker<App, Job>(app: &App)
where
    App: HasAsyncExecutor<Executor = WorkerExecution>
        + HasField<Symbol!("cancel"), Value = CancellationToken>
        + CanRaiseError<Cancelled> + CanRaiseError<TaskFailure>
        + CanSpawnTask + Clone + Send + Sync + 'static,
    App::Error: Send + 'static,
    Job: Handler<App, (), u32, Output = u32>,
{
    let prepared = Dag::<Product![Job]>::compute(&app, PhantomData::<()>, ());
    require_input(prepared, stream::once(1_u32));
}
```

</details>

<details>
<summary>Two jobs need the same request</summary>

One job can take `Draft` by move. Running two copies of `Read` requires
`Draft: Clone` so both can receive the request.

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
type Twice = Dag<Product![Read, Read]>;
fn attach(app: &App) {
    let drafts = cgp_concurrency::stream::once(Draft(1));
    let _results = Twice::stream(app, PhantomData::<Publish>, drafts);
}
# }
```

</details>

<details>
<summary>Two jobs produce the same type</summary>

`Approve` needs one `Policy`. Both `LoadPolicy` jobs supply one.

```compile_fail,E0283
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
type Ambiguous = Dag<Product![UseContext, LoadPolicy, LoadPolicy, Inspect, Approve]>;
async fn publish(app: &App) -> Result<Receipt, &'static str> {
    Ambiguous::handle(app, PhantomData::<Publish>, Revision(1)).await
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
# use cgp_graph::Dag;
fn worker<App, Start, Finish>(app: &App)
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
    let input = stream::once(1_u32);
    let _results = Dag::<Product![Start, Finish]>::stream(app, PhantomData::<()>, input);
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
type Pipeline<P> = Dag<Product![Build, LoadPolicy, Inspect, Approve], P>;
check_components! {
    #[check_providers(Pipeline<P>)]
    <'a, P> Borrowed<'a> { ComputerComponent: (Publish, ()) }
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
type Pipeline<P> = Dag<Product![Build, LoadPolicy, Inspect, Approve], P>;
check_components! {
    #[check_providers(Pipeline<P>)]
    <'a, P> Borrowed<'a> { ComputerComponent: (Publish, ()) }
}
# }
```

</details>
