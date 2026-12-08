use core::cell::Cell;
use core::future::Future;
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::task::{Context, Poll};

use async_channel::{Receiver, RecvError, Sender, TryRecvError, bounded};
use cgp::error::ErrorTypeProviderComponent;
use cgp::prelude::*;
use cgp_concurrency::prelude::Map;
use cgp_concurrency_tests::wake_channel;
use cgp_handler::{AsyncComputerComponent, CanComputeAsync, Handler, HandlerComponent};

#[derive(HasField)]
pub(super) struct App {
    map_limit: NonZeroUsize,
    pulled: Cell<usize>,
    started: Cell<usize>,
    completed: Cell<usize>,
    pub(super) panic_on_close: bool,
}

impl App {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            map_limit: NonZeroUsize::new(limit).unwrap(),
            pulled: Cell::new(0),
            started: Cell::new(0),
            completed: Cell::new(0),
            panic_on_close: false,
        }
    }

    pub(super) fn map_inboxes<T>(
        &self,
        inboxes: impl IntoIterator<Item = Receiver<T>>,
    ) -> impl Future<Output = Vec<Result<T, RecvError>>> {
        // Count pulls as well as starts to catch reads ahead of the limit.
        let limit = self.map_limit.get();
        let inputs = inboxes.into_iter().inspect(move |_| {
            let pulled = self.pulled.get() + 1;
            let completed = self.completed.get();
            assert!(
                pulled - completed <= limit,
                "pulled input {pulled} with {completed} handlers completed and a limit of {limit}"
            );
            self.pulled.set(pulled);
        });
        self.compute_async(PhantomData::<ReadInbox>, inputs)
    }

    #[track_caller]
    pub(super) fn assert_admitted_and_completed(&self, admitted: usize, completed: usize) {
        assert_eq!(self.pulled.get(), admitted, "inputs pulled");
        assert_eq!(self.started.get(), admitted, "handlers started");
        assert_eq!(self.completed.get(), completed, "handlers completed");
    }

    /// Drive the map until it stalls and check how many handlers started and completed.
    #[track_caller]
    pub(super) fn expect_pending<T>(
        &self,
        map: Pin<&mut impl Future<Output = Vec<T>>>,
        admitted: usize,
        completed: usize,
    ) -> MapWake {
        let wake = match try_finish(map) {
            Ok(results) => panic!(
                "map returned {} results when only {completed} of {admitted} handlers should have completed",
                results.len()
            ),
            Err(wake) => wake,
        };
        self.assert_admitted_and_completed(admitted, completed);
        wake
    }

    #[must_use = "check the returned map results"]
    #[track_caller]
    pub(super) fn expect_ready<T>(
        &self,
        map: Pin<&mut impl Future<Output = Vec<T>>>,
        admitted: usize,
    ) -> Vec<T> {
        let Ok(results) = try_finish(map) else {
            panic!(
                "expected map to finish (pulled {} of {admitted}, started {}, completed {})",
                self.pulled.get(),
                self.started.get(),
                self.completed.get()
            );
        };
        self.assert_admitted_and_completed(admitted, admitted);
        results
    }
}

pub(super) struct ReadInbox;
pub(super) struct InboxPanic;

pub(super) fn prefilled_inbox<T>(item: T) -> (Sender<T>, Receiver<T>) {
    let (sender, inbox) = bounded(1);
    sender.try_send(item).unwrap();
    (sender, inbox)
}

#[track_caller]
pub(super) fn assert_inbox_released<T>(sender: &Sender<T>) {
    assert_eq!(sender.receiver_count(), 0, "inbox still has a receiver");
}

#[cgp_impl(new ReceiveItem)]
#[use_type(HasErrorType.Error = RecvError)]
impl<Item> Handler<ReadInbox, Receiver<Item>> for App {
    type Output = Item;

    async fn handle(
        &self,
        _: PhantomData<ReadInbox>,
        inbox: Receiver<Item>,
    ) -> Result<Self::Output, Error> {
        let started = self.started.get() + 1;
        let pulled = self.pulled.get();
        assert!(
            started <= pulled,
            "started handler {started} after pulling {pulled} inputs"
        );
        self.started.set(started);
        let result = inbox.recv().await;
        if self.panic_on_close && result.is_err() {
            std::panic::panic_any(InboxPanic);
        }
        self.completed.set(self.completed.get() + 1);
        result
    }
}

delegate_and_check_components! {
    App {
        cgp_concurrency::AsyncExecutorComponent: cgp_concurrency::InlineExecution,
        ErrorTypeProviderComponent: UseType<RecvError>,
        #[check_params((ReadInbox, [Receiver<&'static str>; 4]))]
        AsyncComputerComponent: Map<ReceiveItem>,
    }
}

// Follow self-wakes on the test thread. A stalled map returns the wake receiver for its next gate.
#[track_caller]
pub(super) fn try_finish<F: Future>(mut map: Pin<&mut F>) -> Result<F::Output, MapWake> {
    let (waker, wake) = wake_channel();
    let mut cx = Context::from_waker(&waker);
    loop {
        match map.as_mut().poll(&mut cx) {
            Poll::Ready(output) => return Ok(output),
            Poll::Pending if wake.try_recv().is_ok() => continue,
            Poll::Pending => break,
        }
    }
    drop(waker);
    assert!(!wake.is_closed(), "pending map dropped its waker");
    Err(MapWake(wake))
}

pub(super) struct MapWake(Receiver<()>);

impl MapWake {
    #[track_caller]
    pub(super) fn assert_triggered_by(self, release_gate: impl FnOnce()) {
        let Self(wake) = self;
        assert_eq!(
            wake.try_recv(),
            Err(TryRecvError::Empty),
            "expected a live waker with no notification before releasing the gate"
        );
        release_gate();
        wake.try_recv()
            .expect("releasing the gate did not wake the map");
    }
}
