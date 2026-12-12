#![doc = include_str!("../README.md")]

#[cfg(any(feature = "tokio", feature = "smol"))]
pub mod executors;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use async_channel::{Receiver, Sender, TryRecvError, bounded};

/// A single-slot test inbox with one ready item.
pub fn prefilled_inbox<T>(item: T) -> (Sender<T>, Receiver<T>) {
    let (sender, inbox) = bounded(1);
    sender.try_send(item).unwrap();
    (sender, inbox)
}

struct ChannelWaker(Sender<()>);

impl Wake for ChannelWaker {
    fn wake(self: Arc<Self>) {
        let _ = self.0.try_send(());
    }
}

/// Records wakeups in a single-slot channel.
pub fn wake_channel() -> (Waker, Receiver<()>) {
    let (signal, wake) = bounded(1);
    (Waker::from(Arc::new(ChannelWaker(signal))), wake)
}

/// Polls an unfinished join once and returns its wake notifications.
pub fn join_notification(join: &mut (impl Future + Unpin)) -> Receiver<()> {
    let (waker, published) = wake_channel();
    assert!(
        Pin::new(join)
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    published
}

/// Follow self-wakes on the test thread until the future finishes or needs an external wake.
#[track_caller]
pub fn try_finish<F: Future>(mut future: Pin<&mut F>) -> Result<F::Output, PendingWake> {
    let (waker, wake) = wake_channel();
    let mut cx = Context::from_waker(&waker);
    loop {
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(output) => return Ok(output),
            Poll::Pending if wake.try_recv().is_ok() => continue,
            Poll::Pending => break,
        }
    }
    drop(waker);
    assert!(!wake.is_closed(), "pending future dropped its waker");
    Err(PendingWake(wake))
}

/// Wake notifications from a stalled test future.
pub struct PendingWake(Receiver<()>);

impl PendingWake {
    /// Check that releasing a gate wakes the stalled future.
    #[track_caller]
    pub fn assert_triggered_by(self, release_gate: impl FnOnce()) {
        let Self(wake) = self;
        assert_eq!(
            wake.try_recv(),
            Err(TryRecvError::Empty),
            "expected a live waker with no notification before releasing the gate"
        );
        release_gate();
        wake.try_recv()
            .expect("releasing the gate did not wake the future");
    }
}
