extern crate cgp_core as cgp;

use core::cell::{Cell, RefCell};
use core::pin::pin;

use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent};
use cgp_handler_extra::{Fold, Reduce};
use futures_lite::future::{block_on, poll_once, yield_now};

#[derive(Default)]
struct Ledger {
    steps: RefCell<Vec<(i32, i32)>>,
}

impl HasErrorType for Ledger {
    type Error = &'static str;
}

struct Debit;

#[cgp_impl(new Subtract)]
impl Handler<Debit, (i32, i32)> for Ledger {
    type Output = i32;

    async fn handle(
        &self,
        _: PhantomData<Debit>,
        (balance, charge): (i32, i32),
    ) -> Result<i32, &'static str> {
        self.steps.borrow_mut().push((balance, charge));
        yield_now().await;
        balance.checked_sub(charge).ok_or("overflow")
    }
}

#[test]
fn empty_inputs_return_the_seed_or_none_without_a_step() {
    let app = Ledger::default();
    let tag = PhantomData::<Debit>;
    assert_eq!(
        block_on(Fold::<Subtract>::handle(&app, tag, (17, []))),
        Ok(17)
    );
    assert_eq!(
        block_on(Reduce::<Subtract>::handle(&app, tag, [])),
        Ok(None)
    );
    assert!(app.steps.borrow().is_empty());
}

#[test]
fn singleton_reduction_returns_the_item_without_a_step() {
    let app = Ledger::default();
    let run = Reduce::<Subtract>::handle(&app, PhantomData::<Debit>, [17]);
    assert_eq!(block_on(run), Ok(Some(17)));
    assert!(app.steps.borrow().is_empty());
}

#[test]
fn fold_starts_with_the_seed_and_visits_each_item_in_order() {
    let app = Ledger::default();
    let run = Fold::<Subtract>::handle(&app, PhantomData::<Debit>, (50, [20, 5, 3]));
    assert_eq!(block_on(run), Ok(22));
    assert_eq!(app.steps.into_inner(), [(50, 20), (30, 5), (25, 3)]);
}

#[test]
fn reduce_starts_with_the_first_item_and_visits_the_rest_in_order() {
    let app = Ledger::default();
    let run = Reduce::<Subtract>::handle(&app, PhantomData::<Debit>, [20, 5, 3]);
    assert_eq!(block_on(run), Ok(Some(12)));
    assert_eq!(app.steps.into_inner(), [(20, 5), (15, 3)]);
}

#[test]
fn fold_waits_for_the_step_before_reading_again() {
    let app = Ledger::default();
    let reads = Cell::new(0);
    let items = [2, 3].into_iter().inspect(|_| reads.set(reads.get() + 1));
    let mut run = pin!(Fold::<Subtract>::handle(
        &app,
        PhantomData::<Debit>,
        (9, items)
    ));
    assert_eq!(reads.get(), 0);
    assert!(block_on(poll_once(run.as_mut())).is_none());
    assert_eq!(reads.get(), 1);
    assert_eq!(app.steps.borrow().as_slice(), [(9, 2)]);
    assert_eq!(block_on(run), Ok(4));
}

#[test]
fn dropping_a_pending_reduction_leaves_the_tail_unread() {
    let app = Ledger::default();
    let mut items = [20, 5, 3].into_iter();
    let run = Reduce::<Subtract>::handle(&app, PhantomData::<Debit>, &mut items);
    // poll_once owns and drops the reduction when its first step suspends.
    assert!(block_on(poll_once(run)).is_none());
    assert_eq!(app.steps.into_inner(), [(20, 5)]);
    assert_eq!(items.as_slice(), [3]);
}

#[test]
fn fold_step_error_leaves_the_tail_unread() {
    let app = Ledger::default();
    let mut items = [1, 2, 7].into_iter();
    let result = block_on(Fold::<Subtract>::handle(
        &app,
        PhantomData::<Debit>,
        (i32::MIN + 1, &mut items),
    ));
    assert_eq!(result, Err("overflow"));
    assert_eq!(items.next(), Some(7));
}

#[test]
fn reduce_step_error_leaves_the_tail_unread() {
    let app = Ledger::default();
    let mut items = [i32::MIN + 1, 1, 2, 7].into_iter();
    let result = block_on(Reduce::<Subtract>::handle(
        &app,
        PhantomData::<Debit>,
        &mut items,
    ));
    assert_eq!(result, Err("overflow"));
    assert_eq!(items.next(), Some(7));
}
