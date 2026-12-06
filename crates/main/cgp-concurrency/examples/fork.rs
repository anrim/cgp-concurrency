extern crate cgp_core as cgp;

use core::convert::Infallible;

use cgp::component::UseFields;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::smol::Executor;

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

fn main() {
    let app = App {
        runtime: Executor::new(),
    };

    // The application submits both jobs before returning the group.
    type Jobs = Product![ReturnInput, ReturnInput];
    let tasks = Fork::<Jobs>::fork(&app, product!["release", 42_u32]);

    // Outcomes follow declaration order and contain each handler's Result.
    let product![profile, number] = app.runtime.block_on(tasks);
    assert_eq!(profile, TaskOutcome::Completed(Ok("release")));
    assert_eq!(number, TaskOutcome::Completed(Ok(42)));
    println!("Build profile {profile:?}, build number {number:?}");
}
