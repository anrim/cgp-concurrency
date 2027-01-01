mod overlap;

#[cfg(feature = "tokio")]
pub(crate) use cgp_concurrency_tests::executors::tokio_pool;
#[cfg(feature = "smol")]
pub(crate) use cgp_concurrency_tests::executors::with_smol;
pub(crate) use overlap::Peer;

use super::*;

pub(super) struct Branch<const N: u8>;

pub(super) struct Meet;

impl<R> App<R> {
    pub(super) async fn meet(&self) {
        if let Some(peer) = &self.peer {
            peer.meet().await;
        }
    }
}

#[cgp_impl(Meet)]
impl<R, const N: u8> Handler<Branch<N>, Arc<u8>> for App<R> {
    type Output = std::cell::Cell<u8>;

    async fn handle(
        &self,
        _: PhantomData<Branch<N>>,
        seed: Arc<u8>,
    ) -> Result<Self::Output, String> {
        assert!(N != 0, "branch failed");
        self.meet().await;
        Ok(std::cell::Cell::new(*seed + N))
    }
}

impl_send_handler!([R: Send + Sync, const N: u8] (Worker<R>, Branch<N>, Arc<u8>) for UseContext);

pub(super) fn overlap<R>(runtime: Arc<R>, run: impl FnOnce(&Worker<R>)) {
    overlap::check(|peer| {
        let mut app = Worker::new(runtime);
        app.peer = Some(peer);
        run(&app);
    });
}
