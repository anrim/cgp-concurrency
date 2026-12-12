extern crate cgp_core as cgp;

#[path = "map_collections/admission.rs"]
mod admission;

#[path = "support/map_collections.rs"]
mod fixture;

use core::pin::pin;
use std::rc::Rc;

use async_channel::{RecvError, bounded};
use cgp_concurrency_tests::prefilled_inbox;
use fixture::{App, assert_inbox_released};

#[test]
fn pending_singleton_wakes_and_returns_one_result_with_capacity_to_spare() {
    let app = App::new(2);
    let (sender, inbox) = bounded(1);
    let (submit, requests) = bounded(1);
    submit.try_send(inbox).unwrap();
    let mut map = pin!(app.map_inboxes(requests));
    let wake = app.expect_pending(map.as_mut(), 1, 0);
    wake.assert_triggered_by(|| sender.try_send("only").unwrap());
    let wake = app.expect_pending(map.as_mut(), 1, 1);
    wake.assert_triggered_by(|| drop(submit));
    assert_eq!(app.expect_ready(map, 1), [Ok("only")]);
}

#[test]
fn three_pending_items_preserve_their_results_in_every_completion_order() {
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    for order in orders {
        for failures in 0..8 {
            let expected = [0, 1, 2].map(|i| {
                if failures & (1 << i) == 0 {
                    Ok(i)
                } else {
                    Err(RecvError)
                }
            });
            let app = App::new(3);
            let (senders, inputs): (Vec<_>, Vec<_>) = (0..3).map(|_| bounded(1)).unzip();
            let mut map = pin!(app.map_inboxes(cgp_concurrency::stream::iter(inputs)));

            for (completed, i) in order.into_iter().enumerate() {
                let wake = app.expect_pending(map.as_mut(), 3, completed);
                wake.assert_triggered_by(|| match expected[i] {
                    Ok(value) => senders[i].try_send(value).unwrap(),
                    Err(_) => assert!(senders[i].close()),
                });
            }
            assert_eq!(
                app.expect_ready(map, 3),
                expected,
                "completion order {order:?}"
            );
        }
    }
}

#[test]
fn serial_map_returns_a_mutable_borrow_after_an_error() {
    let app = App::new(1);
    let mut local = String::from("borrowed");
    let (first, first_inbox) = bounded(1);
    let (_, borrowed_inbox) = prefilled_inbox(local.as_mut_str());
    let mut results: Vec<Result<&mut str, RecvError>> = {
        let mut map =
            pin!(app.map_inboxes(cgp_concurrency::stream::iter([first_inbox, borrowed_inbox])));
        let wake = app.expect_pending(map.as_mut(), 1, 0);
        wake.assert_triggered_by(|| drop(first));
        app.expect_ready(map, 2)
    };

    let [Err(RecvError), Ok(label)] = results.as_mut_slice() else {
        panic!("unexpected map results {results:?}");
    };
    label.make_ascii_uppercase();
    assert_eq!(local, "BORROWED");
}

#[test]
fn dropping_map_releases_retained_results_and_unfinished_inputs() {
    struct OpaqueOutput;

    let app = App::new(2);
    let result = Rc::new(OpaqueOutput);
    let retained = Rc::downgrade(&result);
    let (ready, ready_inbox) = prefilled_inbox(result);
    let (second, second_inbox) = bounded(1);
    let (third, third_inbox) = bounded(1);
    let (unread, unread_inbox) = bounded(1);
    let mut map = Box::pin(app.map_inboxes(cgp_concurrency::stream::iter([
        ready_inbox,
        second_inbox,
        third_inbox,
        unread_inbox,
    ])));
    app.assert_admitted_and_completed(0, 0);
    app.expect_pending(map.as_mut(), 3, 1);
    assert_inbox_released(&ready);
    assert!(
        retained.upgrade().is_some(),
        "completed result dropped early"
    );
    assert!(!second.is_closed());
    assert!(!third.is_closed());
    assert!(!unread.is_closed());

    drop(map);

    assert!(
        retained.upgrade().is_none(),
        "completed result survived the map"
    );
    assert_inbox_released(&second);
    assert_inbox_released(&third);
    assert_inbox_released(&unread);
    app.assert_admitted_and_completed(3, 1);
}

#[cfg(panic = "unwind")]
#[test]
fn handler_panic_reaches_the_caller_and_releases_map_resources_on_drop() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use fixture::{InboxPanic, try_finish};

    let mut app = App::new(2);
    app.panic_on_close = true;
    let output = Rc::new(());
    let retained = Rc::downgrade(&output);
    let (ready, ready_inbox) = prefilled_inbox(output);
    let (pending, pending_inbox) = bounded(1);
    let (panicking, panic_inbox) = bounded(1);
    let (unread, unread_inbox) = bounded(1);
    let mut map = Box::pin(app.map_inboxes(cgp_concurrency::stream::iter([
        ready_inbox,
        pending_inbox,
        panic_inbox,
        unread_inbox,
    ])));

    let wake = app.expect_pending(map.as_mut(), 3, 1);
    assert_inbox_released(&ready);
    assert!(retained.upgrade().is_some());
    assert!(!pending.is_closed());
    assert!(!unread.is_closed());

    wake.assert_triggered_by(|| assert!(panicking.close()));
    let Err(payload) = catch_unwind(AssertUnwindSafe(|| try_finish(map.as_mut()))) else {
        panic!("expected the handler panic to reach the caller");
    };
    assert!(payload.is::<InboxPanic>(), "unexpected panic payload");
    drop(map);

    assert!(retained.upgrade().is_none());
    assert_inbox_released(&pending);
    assert_inbox_released(&panicking);
    assert_inbox_released(&unread);
    app.assert_admitted_and_completed(3, 1);
}

#[test]
fn cancelling_a_long_ready_collection_leaves_a_borrowed_tail() {
    use core::task::Context;

    use cgp::prelude::*;
    use cgp_concurrency::prelude::*;
    use cgp_concurrency_tests::wake_channel;
    use futures_lite::stream::{self, StreamExt};
    const COUNT: usize = 16_384;
    for limit in [1, COUNT] {
        let app = App::new(limit);
        let read = core::cell::Cell::new(0);
        let mut items = stream::iter(0..COUNT).inspect(|_| read.set(read.get() + 1));
        {
            let mut run = pin!(CollectMap::<ReturnInput>::compute_async(
                &app,
                PhantomData::<()>,
                &mut items
            ));
            let (waker, wakes) = wake_channel();
            assert!(
                run.as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending(),
                "collector finished {COUNT} ready items in one poll"
            );
            wakes
                .try_recv()
                .expect("ready work must wake the collector");
        }
        assert!(
            (1..COUNT).contains(&read.get()),
            "read the whole source before cancellation"
        );
        let next = read.get();
        assert_eq!(futures_lite::future::block_on(items.next()), Some(next));
    }
}
