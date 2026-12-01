extern crate cgp_core as cgp;

use core::convert::Infallible;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::smol::Executor;

// Each worker owns a context clone and uses an infallible handler.
#[derive(Clone)]
struct Build;
impl HasErrorType for Build {
    type Error = Infallible;
}

type Workers = SpawnWorkerTasks<Product![ReturnInput, ReturnInput]>;

fn main() {
    let parent = Workers::on(Executor::new());

    // Both tasks return their input and can run before the join.
    let tasks = parent.spawn(PhantomData::<()>, Build, product!["release", 42_u32]);

    // Outcomes follow declaration order and contain each handler's Result.
    let product![profile, number] = parent.block_on(tasks);
    assert_eq!(profile, TaskOutcome::Completed(Ok("release")));
    assert_eq!(number, TaskOutcome::Completed(Ok(42)));
    println!("Build profile {profile:?}, build number {number:?}");
}
