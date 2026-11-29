use async_channel::bounded;
use cgp_concurrency::prelude::{CanSpawnTask, CancellationToken, TaskHandle, TaskOutcome};
use cgp_concurrency::smol::SmolSpawner;

fn main() {
    let executor = Default::default();
    let runtime = SmolSpawner(&executor);
    futures_lite::future::block_on(executor.run(async {
        let stop = CancellationToken::new();
        let worker_stop = stop.clone();
        let (ready, started) = bounded(1);
        let mut owner = runtime
            .try_spawn_task(&stop, async move {
                ready.send(()).await.unwrap();
                Err::<(), _>(worker_stop.cancelled().await)
            })
            .unwrap();

        started.recv().await.unwrap();
        owner.request_cancel();
        let outcome = owner.drain().await;
        assert_eq!(outcome, TaskOutcome::Cancelled);
        println!("Worker stopped: {outcome:?}");
    }));
}
