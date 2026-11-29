extern crate cgp_core as cgp;

#[path = "support/map_collections.rs"]
mod fixture;

use core::pin::pin;
use std::rc::Rc;

use async_channel::bounded;
use fixture::{App, assert_inbox_released, prefilled_inbox};

#[test]
fn pending_singleton_wakes_and_returns_one_result_with_capacity_to_spare() {
    let app = App::<2>::default();
    let (sender, inbox) = bounded(1);
    let mut map = pin!(app.map_inboxes([inbox]));
    let wake = app.expect_pending(map.as_mut(), 1, 0);
    wake.assert_triggered_by(|| sender.try_send("only").unwrap());
    assert_eq!(app.expect_ready(map, 1), [Ok("only")]);
}

#[test]
fn two_pending_handlers_leave_the_third_input_unread() {
    let app = App::<2>::default();
    let (_first, first_inbox) = bounded::<()>(1);
    let (_second, second_inbox) = bounded(1);
    let (_third, third_inbox) = bounded(1);
    let map = pin!(app.map_inboxes([first_inbox, second_inbox, third_inbox]));
    app.expect_pending(map, 2, 0);
}

#[test]
fn dropping_map_releases_retained_results_and_unfinished_inputs() {
    struct OpaqueOutput;

    let app = App::<2>::default();
    let result = Rc::new(OpaqueOutput);
    let retained = Rc::downgrade(&result);
    let (ready, ready_inbox) = prefilled_inbox(result);
    let (second, second_inbox) = bounded(1);
    let (third, third_inbox) = bounded(1);
    let (unread, unread_inbox) = bounded(1);
    let mut map = Box::pin(app.map_inboxes([ready_inbox, second_inbox, third_inbox, unread_inbox]));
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

    let mut app = App::<2>::default();
    app.panic_on_close = true;
    let output = Rc::new(());
    let retained = Rc::downgrade(&output);
    let (ready, ready_inbox) = prefilled_inbox(output);
    let (pending, pending_inbox) = bounded(1);
    let (panicking, panic_inbox) = bounded(1);
    let (unread, unread_inbox) = bounded(1);
    let mut map =
        Box::pin(app.map_inboxes([ready_inbox, pending_inbox, panic_inbox, unread_inbox]));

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
