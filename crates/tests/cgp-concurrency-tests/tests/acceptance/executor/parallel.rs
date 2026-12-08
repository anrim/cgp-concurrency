use std::sync::mpsc;
use std::time::Duration;

use super::*;

// These commands stay inside a single poll until the observer releases them.
// A timeout only bounds a broken implementation. No timing measurement proves overlap.
pub(super) type Arrival = (ThreadId, mpsc::Sender<()>);

pub(super) struct Branch<const N: u8>;

pub(super) struct Meet;

#[cgp_impl(Meet)]
impl<R, const N: u8> Handler<Branch<N>, Arc<u8>> for App<R> {
    type Output = std::cell::Cell<u8>;

    async fn handle(
        &self,
        _: PhantomData<Branch<N>>,
        seed: Arc<u8>,
    ) -> Result<Self::Output, String> {
        assert!(N != 0, "branch failed");
        if let Some(arrivals) = &self.arrivals {
            let (release, wait) = mpsc::channel();
            arrivals.send((thread::current().id(), release)).unwrap();
            wait.recv_timeout(Duration::from_secs(10))
                .expect("siblings must overlap");
        }
        Ok(std::cell::Cell::new(*seed + N))
    }
}

impl_send_handler!([R: Send + Sync, const N: u8] (Worker<R>, Branch<N>, Arc<u8>) for UseContext);

pub(super) fn overlap<R>(runtime: Arc<R>, run: impl FnOnce(&Worker<R>)) {
    let (arrivals, observed) = mpsc::channel();
    let mut app = Worker::new(runtime);
    app.arrivals = Some(arrivals);
    let caller = thread::current().id();
    thread::scope(|scope| {
        scope.spawn(move || {
            let (a, release_a) = observed.recv_timeout(Duration::from_secs(10)).unwrap();
            let (b, release_b) = observed.recv_timeout(Duration::from_secs(10)).unwrap();
            assert_ne!(a, caller);
            assert_ne!(b, caller);
            assert_ne!(a, b);
            release_a.send(()).unwrap();
            release_b.send(()).unwrap();
        });
        run(&app);
    });
}

#[cfg(feature = "tokio")]
pub(crate) fn tokio_pool() -> Arc<cgp_concurrency::tokio::Executor> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    Arc::new(runtime.into())
}

#[cfg(feature = "smol")]
pub(crate) fn with_smol(run: impl FnOnce(Arc<cgp_concurrency::smol::Executor>)) {
    let executor = Arc::new(cgp_concurrency::smol::Executor::new());
    thread::scope(|scope| {
        let (stop, stopped) = bounded::<()>(1);
        for _ in 0..2 {
            let stopped = stopped.clone();
            let executor = &executor;
            scope.spawn(move || executor.block_on(stopped.recv()));
        }
        run(executor.clone());
        drop(stop);
    });
}
