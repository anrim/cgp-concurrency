mod connected;

use core::cell::Cell;
use core::fmt::Debug;
use core::pin::{Pin, pin};
use std::rc::Rc;

use async_channel::{Receiver, Sender, TryRecvError, bounded};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::{AttachStream, Inherit, StreamLifecycleComponent};
use cgp_concurrency_tests::{join_notification, prefilled_inbox, try_finish};
use cgp_handler::Computer;
use futures_lite::future::block_on;
use futures_util::stream::{self, LocalBoxStream, Stream, StreamExt};

pub(crate) struct GatedItem {
    started: Sender<()>,
    gate: Receiver<()>,
    value: Receiver<u8>,
}

// The gate closes when the job drops. The value closes when its last owner drops.
struct Probe {
    started: Receiver<()>,
    gate: Sender<()>,
    value: Sender<u8>,
}

fn job(id: u8) -> (GatedItem, Probe) {
    let (start, started) = bounded(1);
    let (release, gate) = bounded(1);
    let (watch, value) = prefilled_inbox(id);
    (
        GatedItem {
            started: start,
            gate,
            value,
        },
        Probe {
            started,
            gate: release,
            value: watch,
        },
    )
}

delegate_components! { WaitForRelease { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new WaitForRelease)]
impl Handler<(), GatedItem>
where
    Self: HasErrorType,
{
    type Output = Receiver<u8>;

    async fn handle(
        &self,
        _: PhantomData<()>,
        input: GatedItem,
    ) -> Result<Self::Output, Self::Error> {
        input.started.try_send(()).unwrap();
        input.gate.recv().await.unwrap();
        Ok(input.value)
    }
}

delegate_components! { SelectReleased { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new SelectReleased)]
impl Handler<(), GatedItem>
where
    Self: HasErrorType,
{
    type Output = Option<Receiver<u8>>;
    async fn handle(
        &self,
        tag: PhantomData<()>,
        input: GatedItem,
    ) -> Result<Self::Output, Self::Error> {
        WaitForRelease::handle(self, tag, input).await.map(Some)
    }
}

type Source = LocalBoxStream<'static, GatedItem>;

impl Probe {
    async fn assert_released(&self, spawned: bool) {
        if !spawned {
            assert!(
                self.gate.is_closed(),
                "the inline future survived owner drop"
            );
            assert!(
                self.value.is_closed(),
                "the inline value survived owner drop"
            );
        }
        self.gate.closed().await;
        self.value.closed().await;
    }
}

async fn check_owner_drop<S, E: Debug>(map: &impl Fn(Source) -> S, spawned: bool)
where
    S: Stream<Item = Result<Receiver<u8>, E>>,
{
    let [(a, pending), (b, delivered), (c, retained), (d, unread)] = [1, 2, 3, 4].map(job);
    let reads = Rc::new(Cell::new(0));
    let count = reads.clone();
    let source = stream::iter([a, b, c, d]).inspect(move |_| count.set(count.get() + 1));
    let mut owner = Box::pin(map(source.boxed_local()));

    // Drop the stalled next() at the end of the statement, keeping the map alive.
    try_finish(pin!(owner.next())).expect_err("A and B are gated");
    pending.started.recv().await.unwrap();
    delivered.started.recv().await.unwrap();
    delivered.gate.try_send(()).unwrap();
    let value = owner.next().await.unwrap().unwrap();
    assert_eq!(delivered.started.try_recv(), Err(TryRecvError::Closed));
    assert_eq!(reads.get(), 2, "resuming must deliver B before refilling");

    try_finish(pin!(owner.next())).expect_err("A and C are gated");
    retained.started.recv().await.unwrap();
    if spawned {
        // A is gated and the map is full. Only C's task can publish a result.
        let mut next = owner.next();
        let ready = join_notification(&mut next);
        assert!(ready.is_empty());
        retained.gate.try_send(()).unwrap();
        ready.recv().await.unwrap();
        assert!(retained.gate.is_closed());
    }
    assert!(!retained.value.is_closed());
    assert!(!pending.gate.is_closed());
    assert!(!unread.value.is_closed());
    assert_eq!(reads.get(), 3);
    drop(owner);

    assert!(unread.value.is_closed(), "the owner held the unread source");
    assert_eq!(unread.started.try_recv(), Err(TryRecvError::Closed));
    pending.assert_released(spawned).await;
    retained.assert_released(spawned).await;
    assert_eq!(reads.get(), 3);
    assert_eq!(value.try_recv(), Ok(2));
    drop(value);
    assert!(delivered.value.is_closed());
}

async fn exhaust_preview<E: Debug>(
    mut preview: Pin<&mut impl Stream<Item = Result<Receiver<u8>, E>>>,
    pending: &Probe,
    first: &Probe,
) {
    try_finish(pin!(preview.next())).expect_err("both preview jobs are gated");
    pending.started.recv().await.unwrap();
    first.started.recv().await.unwrap();
    first.gate.try_send(()).unwrap();
    let value = preview.next().await.unwrap().unwrap();
    assert_eq!(value.try_recv(), Ok(2));
    assert!(preview.next().await.is_none());
    assert!(
        !pending.gate.is_closed(),
        "adapter EOF released the gated job"
    );
}

pub(crate) async fn check<App: HasErrorType<Error: Debug>>(app: &App, spawned: bool)
where
    for<'a> Map<WaitForRelease>: Computer<
            &'a App,
            (),
            (),
            Output: AttachStream<Source, Item = Result<Receiver<u8>, App::Error>>,
        >,
    for<'a> FilterMap<SelectReleased>: Computer<
            &'a App,
            (),
            (),
            Output: AttachStream<Source, Item = Result<Receiver<u8>, App::Error>>,
        >,
{
    let map = |source| Map::<WaitForRelease>::stream(app, PhantomData, source);
    check_owner_drop(&map, spawned).await;
    let selected = |source| FilterMap::<SelectReleased>::stream(app, PhantomData, source);
    check_owner_drop(&selected, spawned).await;

    let [(a, pending), (b, first), (c, unread)] = [1, 2, 3].map(job);
    {
        let mut preview = pin!(map(stream::iter([a, b, c]).boxed_local()).take(1));
        exhaust_preview(preview.as_mut(), &pending, &first).await;
        assert!(
            !unread.value.is_closed(),
            "the exhausted adapter still owns the source"
        );
    }
    assert!(unread.value.is_closed());
    assert_eq!(unread.started.try_recv(), Err(TryRecvError::Closed));
    pending.assert_released(spawned).await;

    for resume in [true, false] {
        let [(a, pending), (b, first)] = [1, 2].map(job);
        {
            let mut owner = pin!(map(stream::iter([a, b]).boxed_local()));
            {
                let mut preview = pin!(owner.as_mut().take(1));
                exhaust_preview(preview.as_mut(), &pending, &first).await;
            }
            assert!(!pending.gate.is_closed(), "the original map still owns A");
            if resume {
                pending.gate.try_send(()).unwrap();
                assert_eq!(owner.next().await.unwrap().unwrap().try_recv(), Ok(1));
                assert!(owner.next().await.is_none());
                assert_eq!(pending.started.try_recv(), Err(TryRecvError::Closed));
            }
        }
        pending.assert_released(spawned).await;
    }
}

#[test]
fn inline_stream_work_follows_the_map_owner() {
    block_on(check(&super::App::new(2), false));
}
