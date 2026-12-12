use cgp_concurrency::prelude::{
    CanSpawnTask, CancellationToken, SpawnError, TaskHandle, TaskOutcome,
};
use cgp_concurrency::smol::Executor;
use cgp_concurrency::stream;
use futures_lite::StreamExt;

fn main() -> Result<(), SpawnError> {
    let executor = Executor::new();
    let stop = CancellationToken::new();
    // The worker acknowledges the shared token with Err(Cancelled).
    let mut submissions = stream::once(stop).map(|token| {
        let worker_stop = token.clone();
        executor.try_spawn_task(&token, async move {
            Err::<(), _>(worker_stop.cancelled().await)
        })
    });
    let mut worker = executor.block_on(submissions.next()).expect("one worker")?;

    // Signal now, then drive the worker through cleanup.
    let outcome = executor.block_on(worker.cancel());
    assert_eq!(outcome, TaskOutcome::Cancelled);
    println!("Worker stopped: {outcome:?}");
    Ok(())
}
