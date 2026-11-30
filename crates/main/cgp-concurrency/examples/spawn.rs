use cgp_concurrency::prelude::{
    CanSpawnTask, CancellationToken, SpawnError, TaskHandle, TaskOutcome,
};
use cgp_concurrency::smol::Executor;

fn main() -> Result<(), SpawnError> {
    let executor = Executor::new();
    let stop = CancellationToken::new();
    // The worker acknowledges the shared token with Err(Cancelled).
    let worker_stop = stop.clone();
    let wait_for_stop = async move { Err::<(), _>(worker_stop.cancelled().await) };
    let mut worker = executor.try_spawn_task(&stop, wait_for_stop)?;

    // Signal now, then drive the worker through cleanup.
    let outcome = executor.block_on(worker.cancel());
    assert_eq!(outcome, TaskOutcome::Cancelled);
    println!("Worker stopped: {outcome:?}");
    Ok(())
}
