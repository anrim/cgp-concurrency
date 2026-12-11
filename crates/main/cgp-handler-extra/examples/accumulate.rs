extern crate cgp_core as cgp;

use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent, PipeHandlers};
use cgp_handler_extra::{Fold, Reduce, StreamInput};
use futures_lite::future::block_on;
use futures_lite::stream;

struct Ledger;
struct Debit;

impl HasErrorType for Ledger {
    type Error = &'static str;
}

#[cgp_impl(new Subtract)]
impl Handler<Debit, (i32, i32)> for Ledger {
    type Output = i32;

    async fn handle(
        &self,
        _: PhantomData<Debit>,
        (balance, charge): (i32, i32),
    ) -> Result<i32, &'static str> {
        balance.checked_sub(charge).ok_or("balance overflow")
    }
}

#[cgp_impl(new ReadAmounts)]
impl Handler<Debit, &str> for Ledger {
    type Output = Vec<i32>;

    async fn handle(&self, _: PhantomData<Debit>, line: &str) -> Result<Vec<i32>, &'static str> {
        line.split_whitespace()
            .map(|s| s.parse().map_err(|_| "invalid amount"))
            .collect()
    }
}

fn main() {
    let tag = PhantomData::<Debit>;
    let opening = 20;
    let charges = [5, 3];
    let balance = block_on(Fold::<Subtract>::handle(&Ledger, tag, (opening, charges)));
    assert_eq!(balance, Ok(12));

    let input = StreamInput(stream::iter(charges));
    let streamed = block_on(Fold::<Subtract>::handle(&Ledger, tag, (opening, input)));
    assert_eq!(streamed, balance);

    // The first amount is the starting balance. An empty line has no balance.
    type Statement = PipeHandlers<Product![ReadAmounts, Reduce<Subtract>]>;
    let statement = block_on(Statement::handle(&Ledger, tag, "20 5 3"));
    assert_eq!(statement, Ok(Some(12)));
    assert_eq!(block_on(Statement::handle(&Ledger, tag, "")), Ok(None));
    println!("Opening balance {opening}, charges {charges:?}");
    println!("Iterable fold   {balance:?}");
    println!("Stream fold     {streamed:?}");
    println!("Reduce          {statement:?}");
}
