extern crate cgp_core as cgp;

use core::cell::{Cell, RefCell};
use core::pin::pin;

use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent};
use cgp_handler_extra::{Fold, Reduce, StreamInput};
use futures_lite::future::{block_on, poll_once, yield_now};
use futures_lite::stream::{self, StreamExt};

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
    let run =
        Fold::<Subtract>::fold_stream(&app, PhantomData::<Debit>, 50, stream::iter([20, 5, 3]));
    assert_eq!(block_on(run), Ok(22));
    assert_eq!(app.steps.into_inner(), [(50, 20), (30, 5), (25, 3)]);
}

#[test]
fn reduce_starts_with_the_first_item_and_visits_the_rest_in_order() {
    let app = Ledger::default();
    let statements = stream::once([20, 5, 3])
        .then(|charges| Reduce::<Subtract>::handle(&app, PhantomData::<Debit>, charges));
    assert_eq!(block_on(pin!(statements).next()), Some(Ok(Some(12))));
    assert_eq!(app.steps.into_inner(), [(20, 5), (15, 3)]);
}

#[test]
fn finite_fold_adapts_an_owned_array_without_an_extra_array_sized_slot() {
    let app = Ledger::default();
    let tag = PhantomData::<Debit>;
    let charges = [1i32; 4096];
    let native = Fold::<Subtract>::fold_stream(&app, tag, 0, stream::iter(charges));
    let finite = Fold::<Subtract>::handle(&app, tag, (0, charges));

    assert!(size_of_val(&finite) < size_of_val(&native) + size_of_val(&charges) / 2);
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

    let app = Ledger::default();
    let mut source = stream::iter([20, 5, 3]);
    let run = Reduce::<Subtract>::reduce_stream(&app, PhantomData::<Debit>, &mut source);
    assert!(block_on(poll_once(run)).is_none());
    assert_eq!(app.steps.into_inner(), [(20, 5)]);
    assert_eq!(block_on(source.next()), Some(3));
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
fn stream_fold_waits_for_each_step_and_leaves_the_tail_after_failure() {
    let app = Ledger::default();
    let reads = Cell::new(0);
    let mut charges = stream::iter([1, 2, 7]).inspect(|_| reads.set(reads.get() + 1));
    {
        let mut run = pin!(Fold::<Subtract>::handle(
            &app,
            PhantomData::<Debit>,
            (i32::MIN + 1, StreamInput(&mut charges)),
        ));
        assert_eq!(reads.get(), 0);
        assert!(block_on(poll_once(run.as_mut())).is_none());
        assert_eq!(reads.get(), 1);
        assert_eq!(block_on(run), Err("overflow"));
    }
    assert_eq!(reads.get(), 2);
    assert_eq!(block_on(charges.next()), Some(7));
}

struct Statement {
    balance: i32,
    errors: usize,
}

#[cgp_impl(new RecordCharge)]
impl Handler<Debit, (Statement, Result<i32, &'static str>)> for Ledger {
    type Output = Statement;

    async fn handle(
        &self,
        _: PhantomData<Debit>,
        (mut statement, charge): (Statement, Result<i32, &'static str>),
    ) -> Result<Statement, &'static str> {
        match charge {
            Ok(amount) => statement.balance -= amount,
            Err(_) => statement.errors += 1,
        }
        Ok(statement)
    }
}

#[test]
fn empty_stream_returns_the_non_cloneable_seed() {
    let app = Ledger::default();
    let tag = PhantomData::<Debit>;
    let seed = Statement {
        balance: 20,
        errors: 1,
    };
    let empty = (seed, StreamInput(stream::empty()));
    let seed = block_on(Fold::<RecordCharge>::handle(&app, tag, empty)).unwrap();
    assert_eq!((seed.balance, seed.errors), (20, 1));
}

#[test]
fn stream_fold_counts_an_item_error_and_continues_to_the_next_charge() {
    // The async block makes this stream non-Unpin and suspends each read.
    let charges = [Ok(5), Err("invalid"), Ok(3)];
    let stream = stream::unfold(charges.into_iter(), |mut items| async move {
        yield_now().await;
        items.next().map(|item| (item, items))
    });
    let seed = Statement {
        balance: 20,
        errors: 0,
    };
    let app = Ledger::default();
    let run = Fold::<RecordCharge>::handle(&app, PhantomData::<Debit>, (seed, StreamInput(stream)));
    let statement = block_on(run).unwrap();
    assert_eq!((statement.balance, statement.errors), (12, 1));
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
