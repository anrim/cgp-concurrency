extern crate cgp_core as cgp;

#[path = "support/parent.rs"]
mod parent;

use core::convert::Infallible;
use core::fmt::Debug;
use std::hint::black_box;
use std::time::{Duration, Instant};

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency_tests::executors;
use cgp_handler::ReturnInput;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use parent::Parent;

#[derive(Clone)]
struct Child;

impl HasErrorType for Child {
    type Error = Infallible;
}

async fn time_groups<I, F, O>(
    iterations: u64,
    input: impl Fn() -> I,
    spawn_and_join: impl Fn(I) -> F,
    expected: O,
) -> Duration
where
    F: Future<Output = O>,
    O: Debug + PartialEq,
{
    // Bring the executor up and check that every child returned before starting the clock.
    use futures_lite::StreamExt;
    assert_eq!(spawn_and_join(input()).await, expected);
    let start = Instant::now();
    let requests = cgp_concurrency::stream::iter((0..iterations).map(|_| input()));
    let mut results = core::pin::pin!(requests.then(spawn_and_join));
    while let Some(outcome) = results.next().await {
        black_box(outcome);
    }
    start.elapsed()
}

fn spawn_join(c: &mut Criterion) {
    type One = Product![ReturnInput];
    type Eight = Product![
        ReturnInput,
        ReturnInput,
        ReturnInput,
        ReturnInput,
        ReturnInput,
        ReturnInput,
        ReturnInput,
        ReturnInput
    ];
    let mut group = c.benchmark_group("spawn_join");

    macro_rules! bench_case {
        ($executor:ident, $provider:ty, $($value:literal),+) => {{
            let width = [$($value),+].len() as u64;
            group.throughput(Throughput::Elements(width));
            group.bench_function(BenchmarkId::new(stringify!($executor), width), |b| {
                b.iter_custom(|iterations| {
                    executors::$executor(async |runtime| {
                        let parent = Parent { runtime, provider: PhantomData::<$provider> };
                        let input = || black_box(product![$($value),+]);
                        let spawn_and_join = |inputs| {
                            parent.spawn(PhantomData::<()>, Child, inputs).join()
                        };
                        let expected = product![$(TaskOutcome::Completed(Ok::<u64, Infallible>($value))),+];
                        time_groups(iterations, input, spawn_and_join, expected).await
                    })
                });
            });
        }};
    }

    bench_case!(tokio_local, SpawnLocalTasks<One>, 1);
    bench_case!(tokio_local, SpawnLocalTasks<Eight>, 1, 2, 3, 4, 5, 6, 7, 8);
    bench_case!(tokio_worker, SpawnWorkerTasks<One>, 1);
    bench_case!(
        tokio_worker,
        SpawnWorkerTasks<Eight>,
        1,
        2,
        3,
        4,
        5,
        6,
        7,
        8
    );
    bench_case!(smol_local, SpawnLocalTasks<One>, 1);
    bench_case!(smol_local, SpawnLocalTasks<Eight>, 1, 2, 3, 4, 5, 6, 7, 8);
    bench_case!(smol_worker, SpawnWorkerTasks<One>, 1);
    bench_case!(smol_worker, SpawnWorkerTasks<Eight>, 1, 2, 3, 4, 5, 6, 7, 8);
    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(2))
        .sample_size(50);
    targets = spawn_join
}
criterion_main!(benches);
