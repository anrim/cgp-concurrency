extern crate cgp_core as cgp;

use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent};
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

type Amount = Result<i32, &'static str>;

// Parse errors are stream items. Return the first error from the step.
#[cgp_impl(Subtract)]
impl Handler<Debit, (Amount, Amount)> for Ledger {
    type Output = Amount;

    async fn handle(
        &self,
        tag: PhantomData<Debit>,
        (balance, charge): (Amount, Amount),
    ) -> Result<Amount, &'static str> {
        Subtract::handle(self, tag, (balance?, charge?))
            .await
            .map(Ok)
    }
}

#[cgp_impl(new Statement)]
impl Handler<Debit, &str> for Ledger {
    type Output = Option<i32>;

    async fn handle(
        &self,
        tag: PhantomData<Debit>,
        line: &str,
    ) -> Result<Self::Output, &'static str> {
        let amounts = line
            .split_whitespace()
            .map(|s| s.parse::<i32>().map_err(|_| "invalid amount"));
        // A singleton supplies the seed directly, including its parse result.
        Reduce::<Subtract>::reduce_stream(self, tag, stream::iter(amounts))
            .await?
            .transpose()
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

    // Each statement is one request. Reduce uses the first amount on that line.
    let statements = stream::iter(["20 5 3", "", "invalid", "20 invalid"])
        .then(|line| Statement::handle(&Ledger, tag, line));
    let balances = block_on(statements.collect::<Vec<_>>());
    assert_eq!(
        balances,
        [
            Ok(Some(12)),
            Ok(None),
            Err("invalid amount"),
            Err("invalid amount")
        ]
    );
    println!("Opening balance {opening}, charges {charges:?}");
    println!("Stream fold     {streamed:?}");
    println!("Reduce          {:?}", balances[0]);
}
