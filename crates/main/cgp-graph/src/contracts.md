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
