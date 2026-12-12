extern crate cgp_core as cgp;

use core::convert::Infallible;

use cgp::component::UseFields;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::smol::Executor;
use cgp_concurrency::stream;
use futures_lite::StreamExt;

#[derive(HasField)]
struct App {
    runtime: Executor,
}

delegate_components! {
    App {
        RuntimeTypeProviderComponent: UseType<Executor>,
        RuntimeGetterComponent: UseFields,
        ForkConfigProviderComponent: ConfigureWorkers,
    }
}

// Only the child context needs to be cloneable.
#[derive(Clone)]
struct Build;
impl HasErrorType for Build {
    type Error = Infallible;
}

#[cgp_impl(new ConfigureWorkers)]
impl<Jobs> ForkConfigProvider<Jobs> for App {
    type Spawner = SpawnWorkerTasks<Jobs>;
    type Child = Build;

    fn fork_child(&self) -> Build {
        Build
    }
}

#[derive(Clone)]
struct Watch(CancellationToken);

impl HasErrorType for Watch {
    type Error = Infallible;
}

#[cgp_impl(new WatchUntilStopped)]
impl Handler<(), &'static str> for Watch {
    type Output = &'static str;

    async fn handle(
        &self,
        _: PhantomData<()>,
        name: &'static str,
    ) -> Result<Self::Output, Infallible> {
        self.0.cancelled().await;
        Ok(name)
    }
}

impl_send_handler!((Watch, (), &'static str) for WatchUntilStopped);

fn main() {
    let app = App {
        runtime: Executor::new(),
    };

    // Two independent groups observe the same shutdown request.
    let stop = CancellationToken::new();
    let watch = |name| {
        Fork::<Product![WatchUntilStopped]>::fork_cancellable_with(
            &app,
            stop.clone(),
            PhantomData::<()>,
            Watch,
            product![name],
        )
    };
    let mut watches = stream::iter(["logs", "metrics"]).map(watch);
    let logs = app.runtime.block_on(watches.next()).expect("logs request");
    let metrics = app
        .runtime
        .block_on(watches.next())
        .expect("metrics request");

    // The application submits both jobs before returning the group.
    type Jobs = Product![ReturnInput, ReturnInput];
    let tasks = Fork::<Jobs>::fork(&app, product!["release", 42_u32]);

    // Outcomes follow declaration order and contain each handler's Result.
    let product![profile, number] = app.runtime.block_on(tasks);
    assert_eq!(profile, TaskOutcome::Completed(Ok("release")));
    assert_eq!(number, TaskOutcome::Completed(Ok(42)));
    println!("Build profile {profile:?}, build number {number:?}");

    // Cancelling one group signals both. Each group still owns its own join.
    let drain_logs = logs.cancel();
    assert!(stop.is_cancelled());
    let product![metrics] = app.runtime.block_on(metrics);
    let product![logs] = app.runtime.block_on(drain_logs);
    assert_eq!(metrics, TaskOutcome::Completed(Ok("metrics")));
    assert_eq!(logs, TaskOutcome::Completed(Ok("logs")));
    println!("Shared shutdown returned {metrics:?} and {logs:?}");

    // A cooperative job still starts and observes the outstanding request.
    let product![cleanup] = app.runtime.block_on(watch("cleanup"));
    assert_eq!(cleanup, TaskOutcome::Completed(Ok("cleanup")));

    // Fallible admission checks the same token before starting any job.
    let late = Fork::<Jobs>::try_fork(&app, &stop, product!["retry", 43_u32]);
    let Err(error) = app.runtime.block_on(late) else {
        panic!("the cancelled token should prevent admission");
    };
    assert_eq!(error, SpawnError::Cancelled);
    println!("Retry {error}");
}
