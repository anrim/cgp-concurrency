#![doc = include_str!("../README.md")]

#[cfg(any(feature = "tokio", feature = "smol"))]
pub mod executors;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Wake, Waker};

use async_channel::{Receiver, Sender, bounded};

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
