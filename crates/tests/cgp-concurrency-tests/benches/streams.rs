//! Fold a lazy integer stream into a checksum.
extern crate cgp_core as cgp;

#[path = "support/stream_cost.rs"]
mod cost;

use core::hint::black_box;
use core::num::NonZeroUsize;
use core::pin::pin;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use futures_lite::future::{block_on, yield_now};
use futures_util::stream::{self, Stream, StreamExt};

struct App;
impl HasErrorType for App {
    type Error = ();
}

#[cgp_impl(new Add)]
impl Handler<(), (u64, u64)> for App {
    type Output = u64;
    async fn handle(&self, _: PhantomData<()>, (a, b): (u64, u64)) -> Result<u64, ()> {
        Ok(a + b)
    }
}

fn inputs(n: u64) -> impl Stream<Item = u64> {
    stream::iter(0..n).map(black_box)
}

async fn native_fold(app: &App, n: u64, budget: Option<NonZeroUsize>) -> u64 {
    let mut items = pin!(inputs(n));
    let mut sum = 0;
    let mut steps = 0;
    loop {
        if budget.is_some_and(|b| steps == b.get()) {
            yield_now().await;
            steps = 0;
        }
        let Some(value) = items.next().await else {
            return sum;
        };
        sum = Add::handle(app, PhantomData, (sum, value)).await.unwrap();
        steps += 1;
    }
}

fn main() {
    cost::header();
    for n in [4096, 1_048_576] {
        let check = |sum| assert_eq!(sum, n * (n - 1) / 2);
        let app = App;
        cost::measure(
            "native_fold",
            0,
            n,
            || block_on(native_fold(&app, n, None)),
            check,
        );
        // Match the current private stream-fold budget for the yield-cost comparison.
        cost::measure(
            "native_fold_yield_64",
            0,
            n,
            || block_on(native_fold(&app, n, NonZeroUsize::new(64))),
            check,
        );
        cost::measure(
            "stream_fold",
            0,
            n,
            || {
                block_on(Fold::<Add>::handle(
                    &app,
                    PhantomData,
                    (0, StreamInput(inputs(n))),
                ))
                .unwrap()
            },
            check,
        );
    }
}
