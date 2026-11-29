use core::iter::from_fn;
use core::pin::pin;

use async_channel::{RecvError, bounded};

use crate::fixture::{App, assert_inbox_released, prefilled_inbox};

#[test]
fn refills_after_error_and_success_while_first_item_is_pending() {
    let app = App::<2>::default();
    let (first, first_inbox) = bounded(1);
    let (second, second_inbox) = bounded(1);
    let (third, third_inbox) = bounded(1);
    let (fourth, fourth_inbox) = prefilled_inbox("fourth");

    let mut inboxes = [first_inbox, second_inbox, third_inbox, fourth_inbox].into_iter();
    // Discover the input length during admission.
    let inputs = from_fn(move || inboxes.next());
    let mut map = pin!(app.map_inboxes(inputs));
    let wake = app.expect_pending(map.as_mut(), 2, 0);

    wake.assert_triggered_by(|| assert!(second.close()));
    let wake = app.expect_pending(map.as_mut(), 3, 1);
    assert_inbox_released(&second);

    wake.assert_triggered_by(|| third.try_send("third").unwrap());
    let wake = app.expect_pending(map.as_mut(), 4, 3);
    assert_inbox_released(&third);
    assert_inbox_released(&fourth);

    wake.assert_triggered_by(|| first.try_send("first").unwrap());
    let results = app.expect_ready(map, 4);
    assert_eq!(
        results,
        [Ok("first"), Err(RecvError), Ok("third"), Ok("fourth")]
    );
}
