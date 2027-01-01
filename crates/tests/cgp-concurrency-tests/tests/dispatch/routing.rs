//! Terminal routes with real upstream executor bindings. Selection stays on the caller.
mod closure;
mod files;

use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::{self, ThreadId};

use async_channel::bounded;
use cgp::field::traits::FieldGetter;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::{Inherit, StreamLifecycleComponent};
use cgp_handler::{HandlerRef, HandlerRefComponent, PipeHandlers, TryPromote};
use futures_lite::future::{poll_once, zip};
use futures_util::StreamExt;
use futures_util::future::{Either, select};

#[path = "../../../../main/cgp-concurrency/examples/publish_revisions.rs"]
mod publisher;
use publisher::Revision;

struct Submit;
const TAG: PhantomData<Submit> = PhantomData;

struct One;
impl<App, Stage> FieldGetter<App, Stage> for One {
    type Value = NonZeroUsize;
    fn get_field(_: &App, _: PhantomData<Stage>) -> &NonZeroUsize {
        &NonZeroUsize::MIN
    }
}

struct Layout;
impl<App, Stage> FieldGetter<App, Stage> for Layout {
    type Value = stream::Layout;
    fn get_field(_: &App, _: PhantomData<Stage>) -> &stream::Layout {
        &stream::Layout {
            count: NonZeroUsize::MIN,
            seed: 11,
        }
    }
}

#[derive(Debug, HasFields, FromVariant)]
enum Desk {
    Inbox,
}

#[cgp_impl(new Select)]
impl<T> HandlerRef<Submit, Result<T, String>>
where
    Self: HasErrorType<Error = String>,
{
    type Output = Desk;

    async fn handle_ref(
        &self,
        _: PhantomData<Submit>,
        _: &Result<T, String>,
    ) -> Result<Desk, String> {
        Ok(Desk::Inbox)
    }
}

delegate_components! { Locate { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new Locate)]
impl Handler<Submit, Revision>
where
    Self: HasErrorType<Error = String>,
{
    type Output = (Revision, ThreadId);

    async fn handle(
        &self,
        _: PhantomData<Submit>,
        revision: Revision,
    ) -> Result<Self::Output, String> {
        Ok((revision, thread::current().id()))
    }
}

delegate_components! { Nonzero { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new Nonzero)]
impl HandlerRef<Submit, usize>
where
    Self: HasErrorType<Error = String>,
{
    type Output = bool;

    async fn handle_ref(&self, _: PhantomData<Submit>, row: &usize) -> Result<bool, String> {
        Ok(*row != 0)
    }
}

#[cgp_impl(new Key)]
impl<T: AsRef<u8>> HandlerRef<Submit, Result<T, String>>
where
    Self: HasErrorType<Error = String>,
{
    type Output = [u8; 1];

    async fn handle_ref(
        &self,
        _: PhantomData<Submit>,
        row: &Result<T, String>,
    ) -> Result<Self::Output, String> {
        row.as_ref()
            .map(|byte| [*byte.as_ref()])
            .map_err(Clone::clone)
    }
}

type Indexed = Partition<(), ByKey<cgp_handler::PromoteRef<Key>, StableHash>, Layout, One>;
type Forward = TryPromote<ReturnInput>;
type Named = Route<Select, One>;
type Terminal<Stage, End = Named> = PipeHandlers<Product![Stage, End]>;
type Queued = Queue<Map<ReturnInput>, Map<Forward>>;

#[cfg(any(feature = "tokio", feature = "smol"))]
mod transfer {
    use super::*;
    use crate::executor::App;
    impl_send_handler!([R: Send + Sync] (App<Arc<R>>, Submit, Revision) for Locate);
    impl_send_handler!([R: Send + Sync] (App<Arc<R>>, Submit, usize) for Keep<Nonzero>);
    impl_send_handler!([R: Send + Sync, T: Send] (App<Arc<R>>, Submit, Result<T, String>) for Forward);
}

// Pause the owner as soon as the event arrives. Finishing before the event
// is a failure, even if a channel in the test still has a live sender.
async fn drive_until(wait: Pin<&mut impl Future>, event: impl Future<Output = ()>) {
    assert!(
        matches!(select(wait, pin!(event)).await, Either::Right(_)),
        "route finished before the expected event"
    );
}

type Row = Result<usize, String>;

async fn drained<F>((owner, mut outputs): (stream::RouteOwner<F>, stream::RouteOutputs<Row, Desk>))
where
    F: Future<Output = RouteOutcome<Row, Desk, String>>,
{
    let reader = outputs.take(Desk::Inbox).unwrap();
    let (outcome, items) = zip(pin!(owner).as_mut().wait(), reader.collect::<Vec<_>>()).await;
    assert!(matches!(outcome, Some(RouteOutcome::Exhausted)));
    assert_eq!(items, [Ok(1), Ok(2)]);
}

macro_rules! cases {
    ($spawned:tt, $worker:tt) => {
        #[test]
        fn terminal_stages_accept_a_mapped_graph_and_stop_before_the_tail() {
            type GraphMap =
                Map<cgp_graph::DagHandlers<cgp_graph::Graph![Product![ReturnInput], Product![]]>>;
            run(1, async |app| {
                let app = &*app;
                drained(Terminal::<GraphMap>::start(app, TAG, stream::iter([1usize, 2]))).await;
                let (tx, source) = bounded(1);
                let mut source = pin!(source);
                tx.try_send(Arc::new(1u8)).unwrap();
                {
                    let (owner, mut outputs) =
                        Terminal::<GraphMap, Indexed>::start(app, TAG, &mut source);
                    let mut reader = pin!(outputs.take(outputs.ids().next().unwrap()).unwrap());
                    let mut owner = pin!(owner);
                    let mut wait = pin!(owner.as_mut().wait());
                    drive_until(wait.as_mut(), async {
                        assert_eq!(reader.next().await, Some(Ok(Arc::new(1))));
                    }).await;
                    app.cancel.request_cancel();
                    tx.try_send(Arc::new(2)).unwrap();
                    assert!(matches!(wait.await, Some(RouteOutcome::Exhausted)));
                }
                assert_eq!(source.next().await, Some(Arc::new(2)));
            });
        }

        #[test]
        fn publisher_receives_upstream_work_on_the_configured_executor() {
            run(1, async |app| {
                let caller = thread::current().id();
                let (feed, input) = bounded(1);
                let revisions = Map::<Locate>::stream(&*app, TAG, input).map(|result| {
                    let (revision, handler) = result.unwrap();
                    assert_eq!(thread::current().id(), caller);
                    assert_eq!(handler != caller, $worker);
                    revision
                });
                publisher::publish_revisions(feed, revisions).await;
            });
        }

        #[test]
        fn a_filtered_receiver_feeds_a_native_adapter_and_another_map() {
            run(1, async |app| {
                let (owner, mut outputs) =
                    Terminal::<Filter<Nonzero>>::start(&*app, TAG, stream::iter([0usize, 7]));
                let reader = outputs.take(Desk::Inbox).unwrap();
                // Consume a native Rust adapter over the receiver with the same tag.
                let mapped =
                    Map::<ReturnInput>::stream(&*app, TAG, reader.map(|row| row.unwrap() + 1));
                let (outcome, values) =
                    zip(pin!(owner).as_mut().wait(), mapped.collect::<Vec<_>>()).await;
                assert!(matches!(outcome, Some(RouteOutcome::Exhausted)));
                assert_eq!(values, [Ok(8)]);
            });
        }

        #[test]
        fn filter_map_skips_none_and_delivers_an_error_then_a_success() {
            run(1, async |app| {
                let source = stream::iter([
                    Ok(None),
                    Err(String::from("read failed")),
                    Ok(Some(9usize)),
                ]);
                let (owner, mut outputs) =
                    Terminal::<FilterMap<Forward>>::start(&*app, TAG, source);
                let reader = outputs.take(Desk::Inbox).unwrap();
                let (outcome, rows) =
                    zip(pin!(owner).as_mut().wait(), reader.collect::<Vec<_>>()).await;
                assert!(matches!(outcome, Some(RouteOutcome::Exhausted)));
                assert_eq!(rows, [Err(String::from("read failed")), Ok(9)]);
            });
        }

        #[test]
        fn last_reader_closure_interrupts_a_long_filter_scan() {
            run(1, async |app| {
                let reads = Cell::new(0);
                let last = Cell::new(None);
                let source = stream::iter(0..=4096).map(|n| {
                    reads.set(n + 1);
                    drop(last.take());
                    (n == 4096).then_some(n)
                });
                let (owner, outputs) =
                    Terminal::<FilterMap<ReturnInput>>::start(&*app, TAG, source);
                last.set(Some(outputs));
                let mut owner = pin!(owner);
                let mut wait = pin!(owner.as_mut().wait());
                let wakes = cgp_concurrency_tests::join_notification(&mut wait);
                assert_eq!(wakes.try_recv(), Ok(()));
                let stopped = reads.get();
                assert!((1..4096).contains(&stopped));
                assert!(matches!(wait.await, Some(RouteOutcome::OutputsClosed)));
                assert_eq!(reads.get(), stopped);
            });
        }

        #[test]
        fn closed_or_unpolled_terminal_queue_never_reads_its_source() {
            run(1, async |app| {
                for close in [true, false] {
                    let reads = Arc::new(AtomicUsize::new(0));
                    let seen = reads.clone();
                    let source = stream::once(7usize).inspect(move |_| {
                        seen.fetch_add(1, Ordering::SeqCst);
                    });
                    let (owner, outputs) = Terminal::<Queued>::start(&*app, TAG, source);
                    if close {
                        drop(outputs);
                        assert!(matches!(
                            pin!(owner).as_mut().wait().await,
                            Some(RouteOutcome::OutputsClosed)
                        ));
                    } else {
                        drop(owner);
                    }
                    assert_eq!(Arc::strong_count(&reads), 1, "source still attached");
                    assert_eq!(reads.load(Ordering::SeqCst), 0);
                }
            });
        }

        #[test]
        fn embedded_and_lent_queues_deliver_the_same_items_but_only_the_owner_reports_drain() {
            run(1, async |app| {
                let source = || stream::iter([1usize, 2]);
                drained(Terminal::<Queued>::start(&*app, TAG, source())).await;
                let mut queue = pin!(Queued::start(&*app, TAG, source()));
                drained(Named::start(&*app, TAG, queue.as_mut())).await;
                assert_eq!(
                    queue.as_mut().wait().await,
                    Some(ConnectionOutcome::Drained)
                );
                assert_eq!(queue.as_mut().wait().await, None);
            });
        }

        #[test]
        fn cancelling_upstream_after_an_early_exit_is_the_queue_owners_responsibility() {
            run(1, async |app| {
                let (feed, input) = bounded(1);
                feed.try_send(7usize).unwrap();
                let mut queue = pin!(Queued::start(&*app, TAG, input));
                {
                    let (owner, mut outputs) = Named::start(&*app, TAG, queue.as_mut());
                    let mut reader = pin!(outputs.take(Desk::Inbox).unwrap());
                    let close = async {
                        assert_eq!(reader.next().await, Some(Ok(7)));
                        reader.close();
                    };
                    let (outcome, ()) = zip(pin!(owner).as_mut().wait(), close).await;
                    assert!(matches!(outcome, Some(RouteOutcome::OutputsClosed)));
                }
                assert!(poll_once(queue.as_mut().wait()).await.is_none());
                queue.as_mut().request_cancel();
                assert_eq!(
                    queue.as_mut().wait().await,
                    Some(ConnectionOutcome::Cancelled)
                );
                assert!(feed.is_closed());
            });
        }

        #[test]
        fn a_queue_can_end_in_a_partition_without_copying_the_payload() {
            type Shared = cases!(@pointer $worker);
            run(1, async |app| {
                let item = Shared::new(7u8);
                let input = stream::once(item.clone());
                let (owner, mut outputs) =
                    Terminal::<Queued, Indexed>::start(&*app, TAG, input);
                let mut reader = pin!(outputs.take(outputs.ids().next().unwrap()).unwrap());
                assert!(matches!(
                    pin!(owner).as_mut().wait().await,
                    Some(RouteOutcome::Exhausted)
                ));
                assert!(Shared::ptr_eq(
                    &item,
                    &reader.next().await.unwrap().unwrap()
                ));
                assert!(reader.next().await.is_none());
            });
        }
        cases!(@failure $spawned);
    };
    (@pointer false) => { std::rc::Rc<u8> };
    (@pointer true) => { std::sync::Arc<u8> };
    (@failure false) => {};
    (@failure true) => {
        #[cfg(panic = "unwind")]
        #[test]
        fn routing_eof_does_not_mask_a_retained_queue_task_failure() {
            run(1, async |app| {
                let (feed, input) = bounded(1);
                let source = input.inspect(|&id| assert!(id != 0usize, "source failed"));
                let mut queue = pin!(Queued::start(&*app, TAG, source));
                {
                    let (owner, mut outputs) = Named::start(&*app, TAG, queue.as_mut());
                    let mut reader = pin!(outputs.take(Desk::Inbox).unwrap());
                    let mut owner = pin!(owner);
                    let mut wait = pin!(owner.as_mut().wait());
                    feed.try_send(7).unwrap();
                    drive_until(wait.as_mut(), async {
                        assert_eq!(reader.next().await, Some(Ok(7)));
                    }).await;
                    feed.try_send(0).unwrap();
                    assert!(matches!(wait.await, Some(RouteOutcome::Exhausted)));
                    assert!(reader.next().await.is_none());
                }
                let failure = TaskFailure::Panicked(Some("source failed".into()));
                assert_eq!(
                    queue.as_mut().wait().await,
                    Some(ConnectionOutcome::TaskFailed(failure))
                );
                assert_eq!(queue.as_mut().wait().await, None);
            });
        }

    };
}

crate::bindings::all_executors!(cases);
