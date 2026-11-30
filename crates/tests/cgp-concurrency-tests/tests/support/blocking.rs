use cgp_concurrency::runtime::BlockingLimit;
use futures_lite::future;

// Poll admission directly so a busy native worker cannot mask a free slot.
pub(super) async fn slot_is_occupied(limit: &BlockingLimit) -> bool {
    let mut admission = None;
    let _probe = limit.submit(|| (), |job| admission = Some(job.admit()));
    future::poll_once(admission.unwrap()).await.is_none()
}
