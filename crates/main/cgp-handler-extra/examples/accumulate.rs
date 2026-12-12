extern crate cgp_core as cgp;

use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent, PipeHandlers};
use cgp_handler_extra::{Fold, Reduce, stream};
use futures_lite::StreamExt;
use futures_lite::future::block_on;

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
    let streamed = block_on(Fold::<Subtract>::fold_stream(
        &Ledger,
        tag,
        opening,
        stream::iter(charges),
    ));
    assert_eq!(streamed, Ok(12));
    let balance = block_on(Fold::<Subtract>::handle(&Ledger, tag, (opening, charges)));
    assert_eq!(balance, streamed);

    // Each statement is one request. Reduce uses the first amount on that line.
    type Statement = PipeHandlers<Product![ReadAmounts, Reduce<Subtract>]>;
    let statements =
        stream::iter(["20 5 3", ""]).then(|line| Statement::handle(&Ledger, tag, line));
    let balances = block_on(statements.collect::<Vec<_>>());
    assert_eq!(balances, [Ok(Some(12)), Ok(None)]);
    println!("Opening balance {opening}, charges {charges:?}");
    println!("Iterable fold   {balance:?}");
    println!("Stream fold     {streamed:?}");
    println!("Reduce          {:?}", balances[0]);
}
