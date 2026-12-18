use async_channel::{Receiver, bounded};
use cgp_concurrency::prelude::*;
use futures_lite::future;

async fn file_service<H: TaskHandle<&'static str>>(
    pool: &impl CanUnblock,
    health: impl FnOnce() -> H,
) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("access.log");
    let fixture = b"GET /cart 200\n";
    std::fs::write(&path, fixture).unwrap();
    let read = |path: std::path::PathBuf,
                gate: Option<(async_channel::Sender<()>, Receiver<()>)>| {
        pool.unblock(move || {
            let mut file = std::fs::File::open(path)?;
            if let Some((entered, gate)) = gate {
                entered.try_send(()).unwrap();
                gate.recv_blocking().unwrap();
            }
            std::io::copy(&mut file, &mut std::io::sink())
        })
    };
    let (entered, opened) = bounded(1);
    let (release, gate) = bounded(1);
    let mut first = read(path, Some((entered, gate)));
    opened.recv().await.unwrap();
    assert_eq!(health().await, TaskOutcome::Completed("healthy"));
    assert!(future::poll_once(first.drain()).await.is_none());
    release.try_send(()).unwrap();
    assert_eq!(
        first.await.into_result().unwrap().unwrap(),
        fixture.len() as u64
    );
    let missing = read(directory.path().join("missing.log"), None).await;
    assert_eq!(
        missing.into_result().unwrap().unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
}

#[cfg(feature = "tokio")]
#[cfg_attr(test, test)]
fn tokio_serves_health_during_a_file_read() {
    use cgp_concurrency::tokio::{Executor, LocalExecutor};

    let worker = Executor::new().unwrap().with_blocking(1).unwrap();
    worker.block_on(file_service(&worker.blocking_pool(), || {
        worker.spawn(async { "healthy" })
    }));
    let local = LocalExecutor::new().unwrap().with_blocking(1).unwrap();
    local.block_on(file_service(&local.blocking_pool(), || {
        local.spawn(async { "healthy" })
    }));
}

#[cfg(feature = "smol")]
#[cfg_attr(test, test)]
fn smol_serves_health_during_a_file_read() {
    use cgp_concurrency::smol::{Executor, LocalExecutor};

    let worker = Executor::new().with_blocking(1).unwrap();
    worker.block_on(file_service(&worker.blocking_pool(), || {
        worker.spawn(async { "healthy" })
    }));
    let local = LocalExecutor::new().with_blocking(1).unwrap();
    local.block_on(file_service(&local.blocking_pool(), || {
        local.spawn(async { "healthy" })
    }));
}

#[cfg(not(test))]
pub fn main() {
    tokio_serves_health_during_a_file_read();
    smol_serves_health_during_a_file_read();
}
