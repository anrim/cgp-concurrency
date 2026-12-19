//! Stream setup, folds, bounded maps and forwarding over a lazy integer source.
extern crate cgp_core as cgp;

#[path = "support/stream_cost.rs"]
mod cost;

use core::cell::Cell;
use core::future::ready;
use core::hint::black_box;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::fmt::Debug;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use futures_lite::future::{block_on, yield_now};
use futures_util::stream::{self, Stream, StreamExt};

#[derive(HasField)]
struct App {
    map_limit: NonZeroUsize,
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

#[cgp_impl(new IsOne)]
impl Handler<u64, &u64> for App {
    type Output = bool;
    async fn handle(&self, _: PhantomData<u64>, item: &u64) -> Result<bool, ()> {
        Ok(*item == 1)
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

async fn drain(samples: impl Stream<Item = Result<u64, ()>>) -> u64 {
    samples
        .fold(0, |sum, item| ready(sum + item.unwrap()))
        .await
}

// Stop the first-poll measurement before dropping the paused stream. Compare
// construction and first poll separately, including attachment on Pending.
fn phases<S: Stream<Item: Debug + Eq>>(
    case: &str,
    build: impl Fn() -> S,
    expected: Poll<Option<S::Item>>,
    reads: &Cell<usize>,
    admitted: usize,
) {
    let mut cx = Context::from_waker(Waker::noop());
    #[cfg(not(feature = "heap-profile"))]
    let mut elapsed = (std::time::Duration::ZERO, std::time::Duration::ZERO);
    #[cfg(feature = "heap-profile")]
    let runs = 1;
    #[cfg(not(feature = "heap-profile"))]
    let runs = 4096;
    for _ in 0..runs {
        reads.set(0);
        #[cfg(feature = "heap-profile")]
        let idle = {
            cost::HEAP.reset();
            cost::HEAP.snapshot()
        };
        #[cfg(not(feature = "heap-profile"))]
        let start = std::time::Instant::now();
        let mut output = pin!(black_box(build()));
        #[cfg(not(feature = "heap-profile"))]
        {
            elapsed.0 += start.elapsed();
        }
        assert_eq!(reads.get(), 0);
        #[cfg(feature = "heap-profile")]
        let prepared = cost::HEAP.snapshot();
        #[cfg(not(feature = "heap-profile"))]
        let start = std::time::Instant::now();
        let result = black_box(output.as_mut().poll_next(&mut cx));
        #[cfg(not(feature = "heap-profile"))]
        {
            elapsed.1 += start.elapsed();
        }
        assert_eq!(result, expected);
        assert_eq!(reads.get(), admitted);
        #[cfg(feature = "heap-profile")]
        {
            let paused = cost::HEAP.snapshot();
            eprintln!(
                "{case}: setup_allocs={} first_poll_allocs={} paused_bytes={} admitted={} delivered={}",
                prepared.alloc_count,
                paused.alloc_count - prepared.alloc_count,
                paused.current_bytes - idle.current_bytes,
                admitted,
                usize::from(matches!(result, Poll::Ready(Some(_))))
            );
        }
    }
    #[cfg(not(feature = "heap-profile"))]
    eprintln!(
        "{case}: setup_ns={} first_poll_ns={} ({runs} runs)",
        elapsed.0.as_nanos() / runs,
        elapsed.1.as_nanos() / runs
    );
}

// Keep the connection sink constant in size. The ordered map retains its report.
#[cfg(feature = "heap-profile")]
fn bounded_processing() {
    let app = App {
        map_limit: NonZeroUsize::new(8).unwrap(),
    };
    for n in [64_u64, 4096] {
        for capacity in [1, 16] {
            let slots = NonZeroUsize::new(capacity).unwrap();
            cost::measure(
                "connection",
                capacity,
                n,
                || {
                    block_on(async {
                        let owner = cgp_concurrency::stream::connect(slots, inputs(n))
                            .start(&app, |input| input);
                        let mut owner = pin!(owner);
                        let mut next = 0;
                        while let Some(item) = owner.next().await {
                            assert_eq!(item, next);
                            next += 1;
                        }
                        (next, owner.wait().await)
                    })
                },
                |result| assert_eq!(result, (n, Some(ConnectionOutcome::Drained))),
            );
        }
        cost::measure(
            "ordered_map",
            app.map_limit.get(),
            n,
            || block_on(Map::<ReturnInput>::map(&app, inputs(n))),
            |report| assert!(report.into_iter().eq((0..n).map(Ok))),
        );
    }
}

fn main() {
    cost::header();
    #[cfg(feature = "heap-profile")]
    bounded_processing();
    for n in [1, 4096, 1_048_576] {
        let check = |sum| assert_eq!(sum, n * (n - 1) / 2);
        let app = App {
            map_limit: NonZeroUsize::MIN,
        };
        cost::measure(
            "native_fold",
            0,
            n,
            || block_on(native_fold(&app, n, None)),
            check,
        );
        cost::measure(
            "stream_reduce",
            0,
            n,
            || {
                block_on(Reduce::<Add>::reduce_stream(
                    &app,
                    PhantomData::<()>,
                    inputs(n),
                ))
                .unwrap()
                .unwrap()
            },
            check,
        );
        cost::measure(
            "stream_find_last",
            0,
            n,
            || {
                block_on(Find::<cgp_handler::PromoteRef<IsOne>>::find_stream(
                    &app,
                    PhantomData::<u64>,
                    stream::iter((1..=n).rev().map(black_box)),
                ))
                .unwrap()
            },
            |found| assert_eq!(found, Some(1)),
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
                block_on(cgp_concurrency::stream::Fold::<Add>::handle(
                    &app,
                    PhantomData,
                    (0, inputs(n)),
                ))
                .unwrap()
            },
            check,
        );
        cost::measure(
            "iterable_fold",
            0,
            n,
            || {
                block_on(cgp_concurrency::Fold::<Add>::handle(
                    &app,
                    PhantomData,
                    (0, (0..n).map(black_box)),
                ))
                .unwrap()
            },
            check,
        );
        cost::measure(
            "native_map",
            1,
            n,
            || block_on(drain(inputs(n).map(Ok))),
            check,
        );
        for limit in [1, 8, 64] {
            let app = App {
                map_limit: NonZeroUsize::new(limit).unwrap(),
            };
            cost::measure(
                "native_buffer",
                limit,
                n,
                || {
                    block_on(drain(
                        inputs(n)
                            .map(|i| ReturnInput::handle(&app, PhantomData::<()>, i))
                            .buffer_unordered(limit),
                    ))
                },
                check,
            );
            cost::measure(
                "stream_map",
                limit,
                n,
                || {
                    block_on(drain(Map::<ReturnInput>::stream(
                        &app,
                        PhantomData::<()>,
                        inputs(n),
                    )))
                },
                check,
            );
            cost::measure(
                "owned_map",
                limit,
                n,
                || {
                    let owned = App {
                        map_limit: app.map_limit,
                    };
                    let map = Map::<ReturnInput>::owned(owned, PhantomData::<()>);
                    block_on(drain(map.attach(inputs(n))))
                },
                check,
            );
        }
    }

    let app = App {
        map_limit: NonZeroUsize::new(8).unwrap(),
    };
    let reads = Cell::new(0);
    let source = || inputs(1_048_576).inspect(|_| reads.set(reads.get() + 1));
    phases("native/ready", source, Poll::Ready(Some(0)), &reads, 1);
    phases(
        "return_input/ready",
        || ReturnInput::stream(&app, PhantomData::<()>, source()),
        Poll::Ready(Some(0)),
        &reads,
        1,
    );
    phases(
        "map/ready",
        || Map::<ReturnInput>::stream(&app, PhantomData::<()>, source()),
        Poll::Ready(Some(Ok(0))),
        &reads,
        8,
    );
    phases(
        "map/pending",
        || Map::<ReturnInput>::stream(&app, PhantomData::<()>, stream::pending::<u64>()),
        Poll::Pending,
        &reads,
        0,
    );
}
