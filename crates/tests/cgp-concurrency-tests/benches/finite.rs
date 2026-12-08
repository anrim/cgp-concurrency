//! Time complete finite batches with the normal allocator.
extern crate cgp_core as cgp;

use std::hint::black_box;
use std::time::{Duration, Instant};

use criterion::measurement::WallTime;
use criterion::{
    BenchmarkGroup, Criterion, SamplingMode, Throughput, criterion_group, criterion_main,
};
use futures_lite::future::block_on;
use workloads::{Measure, SIZES};

mod workloads;

impl Measure for BenchmarkGroup<'_, WallTime> {
    fn run<F: Future>(
        &mut self,
        name: &str,
        mut work: impl FnMut() -> F,
        mut check: impl FnMut(F::Output),
    ) {
        self.bench_function(name, |b| {
            // Stop at delivery. Checking and dropping the output and draining
            // the notification inbox happen between timed batches.
            b.iter_custom(|iterations| {
                let mut elapsed = Duration::ZERO;
                for _ in 0..iterations {
                    let start = Instant::now();
                    let output = black_box(block_on(work()));
                    elapsed += start.elapsed();
                    check(output);
                }
                elapsed
            });
        });
    }
}

fn finite(c: &mut Criterion) {
    for n in SIZES {
        let mut group = c.benchmark_group(format!("finite/{n}"));
        group.throughput(Throughput::Elements(n as u64));
        group.sampling_mode(SamplingMode::Flat);
        workloads::run(&mut group, n);
        group.finish();
    }
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(2))
        .sample_size(30);
    targets = finite
}
criterion_main!(benches);
