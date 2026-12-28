### Execution contracts

A graph bound to `Publish` cannot be dispatched under a different command.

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

The next stage must accept the full `Result` from its predecessor.
Repeating `Check` would pass a `Result` to a job that only accepts `u32`.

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

Worker execution needs `SendHandler` on the job even when both the
input and output are `u32`. A plain `Handler` leaves its future unchecked.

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

Only a second consuming root needs `Clone`. The plan itself still checks,
but the executor cannot dispatch the same `Draft` to both jobs.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/revisions.rs"));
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
    let _results = Twice::stream(app, TAG, stream::once(Draft(1)));
}
# }
```

An executable graph must pass the same source checks as `Dag::check`.
Even when a call specifies the result, two policies remain ambiguous.

```compile_fail,E0282
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
type Ambiguous = Dag<Product![UseContext, LoadPolicy, LoadPolicy, Approve]>;
async fn publish(app: &App) -> Result<Receipt, ()> {
    Ambiguous::handle(app, PhantomData::<Publish>, Revision(1)).await
}
# }
```

A transferable first job does not make the consumer transferable.
The worker executor checks the future of `Finish` as well.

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
        + CanRaiseError<Cancelled> + CanRaiseError<TaskFailure>
        + CanSpawnTask + Clone + Send + Sync + 'static,
    App::Error: Send + 'static,
    Start: SendHandler<App, (), u32, Output = u16>,
    Finish: Handler<App, (), u16, Output = bool>,
{
    let _results = Dag::<Product![Start, Finish]>::stream(app, PhantomData::<()>, stream::once(1_u32));
}
```

Preparing a multi-job graph needs the same cancellation field as a
single job. A CGP provider check catches a missing field before attachment.

```compile_fail,E0277
# extern crate cgp_core as cgp;
# mod contract {
# include!(concat!(env!("CARGO_MANIFEST_DIR"), "/examples/publish.rs"));
use cgp_handler::ComputerComponent;

struct MissingCancel;
type Borrowed<'a> = &'a MissingCancel;
type Pipeline<P> = Dag<Product![Build, LoadPolicy, Approve], P>;
check_components! {
    #[check_providers(Pipeline<P>)]
    <'a, P> Borrowed<'a> { ComputerComponent: (Publish, ()) }
}
# }
```
