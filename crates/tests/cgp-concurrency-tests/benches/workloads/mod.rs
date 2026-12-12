//! Run the same inputs and checks for elapsed time and heap measurements.
use core::hint::black_box;
use core::num::NonZeroUsize;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::{All, Any, Filter, FilterMap, Find, Fold, Map, Reduce, iter};
use cgp_handler::{PromoteRef, ReturnInput};
use cgp_handler_extra::BranchHandlers;

mod examples;

pub trait Measure {
    fn run<F: Future>(&mut self, name: &str, work: impl FnMut() -> F, check: impl FnMut(F::Output));
}

// Compare small, just-grown, nearly full and full result vectors.
pub const SIZES: [usize; 4] = [4_096, 65_537, 131_071, 131_072];
pub const LIMIT: NonZeroUsize = NonZeroUsize::new(8).unwrap();

#[derive(HasField)]
struct App {
    map_limit: NonZeroUsize,
    stride: u64,
}

delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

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

#[cgp_impl(new Multiple)]
impl Handler<(), &u64> for App {
    type Output = bool;

    async fn handle(&self, _: PhantomData<()>, item: &u64) -> Result<bool, ()> {
        Ok(item.is_multiple_of(self.stride))
    }
}

type Predicate = PromoteRef<Multiple>;

#[cgp_impl(new Zero)]
impl Handler<(), u64> for App {
    type Output = u64;

    async fn handle(&self, _: PhantomData<()>, _: u64) -> Result<u64, ()> {
        Ok(0)
    }
}

pub fn run(m: &mut impl Measure, n: usize) {
    batches(m, n as u64);
    sequential(m, n as u64);
    examples::run(m, n);
}

fn batches(m: &mut impl Measure, n: u64) {
    let mut app = App {
        map_limit: LIMIT,
        stride: 1,
    };
    let check = |items: Vec<Result<u64, ()>>| assert!(items.into_iter().eq((0..n).map(Ok)));
    m.run("Map", || Map::<ReturnInput>::map(&app, iter(0..n)), check);
    // Model an opt-in trim at the caller without changing Map's allocation policy.
    m.run(
        "Map shrink",
        || async {
            let mut items = Map::<ReturnInput>::map(&app, iter(0..n)).await;
            items.shrink_to_fit();
            items
        },
        check,
    );

    for (selection, stride) in [("all", 1), ("half", 2), ("one", n)] {
        app.stride = stride;
        let check = |items: Vec<Result<u64, ()>>| {
            assert!(
                items
                    .into_iter()
                    .eq((0..n).step_by(stride as usize).map(Ok))
            );
        };
        m.run(
            &format!("FilterMap {selection}"),
            || {
                let decisions = (0..n).map(|i| i.is_multiple_of(stride).then_some(i));
                FilterMap::<ReturnInput>::filter_map(&app, iter(decisions))
            },
            check,
        );
        m.run(
            &format!("Filter {selection}"),
            || Filter::<Predicate>::filter(&app, iter(0..n)),
            check,
        );
    }
}

fn sequential(m: &mut impl Measure, n: u64) {
    // Every search visits the whole range. Keep values opaque to the optimizer.
    let inputs = || (1..=n).map(black_box);
    let mut app = App {
        map_limit: LIMIT,
        stride: n,
    };
    let tag = PhantomData;
    let sum = n * (n + 1) / 2;
    m.run(
        "Fold",
        || Fold::<Add>::handle(&app, tag, (0, iter(inputs()))),
        |v| assert_eq!(v, Ok(sum)),
    );
    m.run(
        "Reduce",
        || Reduce::<Add>::handle(&app, tag, iter(inputs())),
        |v| assert_eq!(v, Ok(Some(sum))),
    );
    m.run(
        "Find last",
        || Find::<Predicate>::handle(&app, tag, iter(inputs())),
        |v| assert_eq!(v, Ok(Some(n))),
    );
    m.run(
        "Any last",
        || Any::<Predicate>::handle(&app, tag, iter(inputs())),
        |v| assert_eq!(v, Ok(true)),
    );
    app.stride = 1;
    m.run(
        "All match",
        || All::<Predicate>::handle(&app, tag, iter(inputs())),
        |v| assert_eq!(v, Ok(true)),
    );
    app.stride = 2;
    type EvenOrZero = BranchHandlers<Predicate, ReturnInput, Zero>;
    m.run(
        "BranchHandlers",
        || async {
            let mut total = 0;
            for item in inputs() {
                total += EvenOrZero::handle(&app, tag, item).await.unwrap();
            }
            total
        },
        |total| assert_eq!(total, (n / 2) * (n / 2 + 1)),
    );
}
