//! Close across an executor boundary with one mapped item held on the caller.
use async_channel::{Receiver, Sender};
use cgp_concurrency_tests::try_finish;
use futures_util::Stream;

use super::*;

#[path = "../../support/route_closure.rs"]
mod orders;

#[derive(Debug, HasFields, FromVariant)]
enum Lane {
    Work,
    Review,
    Archive,
}

#[derive(Debug)]
struct Record {
    id: Arc<u8>,
    selected: Sender<u8>,
    gate: Receiver<Result<(), String>>,
}

type Item = Result<Record, String>;

#[cgp_impl(new Pick)]
impl HandlerRef<Submit, Item>
where
    Self: HasErrorType<Error = String>,
{
    type Output = Lane;

    fn handle_ref(
        &self,
        _: PhantomData<Submit>,
        row: &Item,
    ) -> impl Future<Output = Result<Lane, String>> {
        let row = row.as_ref().unwrap();
        row.selected.try_send(*row.id).unwrap();
        async move {
            if *row.id == 1 {
                row.gate.recv().await.unwrap()?;
            }
            Ok(Lane::Work)
        }
    }
}

type Pipeline = Terminal<Map<ReturnInput>, Route<Pick, One>>;

#[derive(Clone, Copy)]
enum Stop {
    CloseFull,
    DropFull,
    CloseDuringSelection,
    RejectDuringSelection,
}

macro_rules! closure_cases {
    ($spawned:tt, $worker:tt) => {
        #[test]
        fn closing_all_mapped_outputs_wakes_idle_intake_in_any_order() {
            run(1, async |app| {
                let polls = Cell::new(0);
                orders::check_orders(&polls, || {
                    let source = orders::idle::<Record>(&polls);
                    let (owner, mut outputs) = Pipeline::start(&*app, TAG, source);
                    let readers =
                        [Lane::Work, Lane::Review, Lane::Archive].map(|lane| outputs.take(lane));
                    (owner, readers)
                });
            });
        }

        #[test]
        fn closure_during_the_final_map_poll_preserves_the_yielded_result_or_eof() {
            run(1, async |app| {
                for has_item in [false, true] {
                    let (selected, seen) = bounded(1);
                    let (_, gate) = bounded(1);
                    let row = Record {
                        id: Arc::new(0),
                        selected,
                        gate,
                    };
                    let input = stream::iter(has_item.then_some(row));
                    let mut mapped = pin!(Map::<ReturnInput>::stream(&*app, TAG, input));
                    let last = Cell::new(None);
                    let source = futures_util::stream::poll_fn(|cx| {
                        let result = mapped.as_mut().poll_next(cx);
                        if result.is_ready() {
                            drop(last.take().expect("polled after closure"));
                        }
                        result
                    });
                    let (owner, outputs) = Route::<Pick, One>::start(&*app, TAG, source);
                    last.set(Some(outputs));
                    let outcome = pin!(owner).as_mut().wait().await;
                    if has_item {
                        let Some(RouteOutcome::DestinationClosed {
                            item: Ok(row),
                            destination: Lane::Work,
                        }) = outcome
                        else {
                            panic!("lost mapped item: {outcome:?}");
                        };
                        assert_eq!(*row.id, 0);
                        assert_eq!(seen.try_recv(), Ok(0));
                    } else {
                        assert!(matches!(outcome, Some(RouteOutcome::Exhausted)));
                    }
                    assert!(seen.is_empty());
                }
            });
        }

        #[test]
        fn closing_after_mapping_settles_the_held_item_without_admitting_another() {
            run(1, async |app| {
                for stop in [
                    Stop::CloseFull,
                    Stop::DropFull,
                    Stop::CloseDuringSelection,
                    Stop::RejectDuringSelection,
                ] {
                    let (resume, gate) = bounded(1);
                    let (selected, seen) = bounded(3);
                    let ids = [0, 1, 2].map(Arc::new);
                    let raw = Cell::new(0);
                    let source = stream::iter(ids.iter().map(|id| Record {
                        id: id.clone(),
                        selected: selected.clone(),
                        gate: gate.clone(),
                    }))
                    .inspect(|_| raw.set(raw.get() + 1));
                    let (owner, mut outputs) = Pipeline::start(&*app, TAG, source);
                    let mut reader = outputs.take(Lane::Work);
                    let suspend = matches!(
                        stop,
                        Stop::CloseDuringSelection | Stop::RejectDuringSelection
                    );
                    if !suspend {
                        resume.try_send(Ok(())).unwrap();
                    }
                    let mut owner = pin!(owner);
                    let mut wait = pin!(owner.as_mut().wait());
                    drive_until(wait.as_mut(), async {
                        assert_eq!(seen.recv().await, Ok(0));
                        assert_eq!(seen.recv().await, Ok(1));
                    })
                    .await;
                    assert_eq!(raw.get(), 2);

                    if suspend {
                        reader.as_ref().unwrap().close();
                        drop(outputs);
                        // Let the owner observe closure while the gate is still shut.
                        let held = try_finish(wait.as_mut()).expect_err("B is still in selection");
                        let decision = if matches!(stop, Stop::RejectDuringSelection) {
                            Err("rejected".to_owned())
                        } else {
                            Ok(())
                        };
                        held.assert_triggered_by(|| resume.try_send(decision).unwrap());
                    } else {
                        // Peers stay open. The blocked send itself must wake.
                        let full = try_finish(wait.as_mut()).expect_err("B is waiting behind A");
                        full.assert_triggered_by(|| {
                            if matches!(stop, Stop::DropFull) {
                                drop(reader.take());
                                assert_eq!(Arc::strong_count(&ids[0]), 1);
                            } else {
                                reader.as_ref().unwrap().close();
                            }
                        });
                    }
                    let outcome = wait.await;
                    let returned = match outcome {
                        Some(RouteOutcome::SelectionFailed {
                            item: Ok(row),
                            error,
                        }) if matches!(stop, Stop::RejectDuringSelection) => {
                            assert_eq!(error, "rejected");
                            row
                        }
                        Some(RouteOutcome::DestinationClosed {
                            item: Ok(row),
                            destination: Lane::Work,
                        }) if !matches!(stop, Stop::RejectDuringSelection) => row,
                        other => panic!("unexpected routing outcome: {other:?}"),
                    };
                    assert!(Arc::ptr_eq(&returned.id, &ids[1]));
                    assert!(seen.is_empty());
                    assert_eq!(raw.get(), 2);
                    if let Some(reader) = reader {
                        let mut reader = pin!(reader);
                        assert!(Arc::ptr_eq(
                            &reader.next().await.unwrap().unwrap().id,
                            &ids[0]
                        ));
                        assert!(reader.next().await.is_none());
                    }
                }
            });
        }
    };
}

crate::graph_executors::graph_executors!(closure_cases);
