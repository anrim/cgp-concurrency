//! Measure one inline release-check graph from invocation to approval.
extern crate cgp_core as cgp;

#[cfg(not(feature = "heap-profile"))]
use std::time::{Duration, Instant};

#[cfg(feature = "heap-profile")]
#[global_allocator]
static HEAP: mod_alloc::ModAlloc = mod_alloc::ModAlloc::new();

#[cfg(feature = "heap-profile")]
type Sample = mod_alloc::AllocStats;
#[cfg(not(feature = "heap-profile"))]
type Sample = Duration;

#[cfg(feature = "heap-profile")]
fn begin() -> impl FnOnce() -> Sample {
    HEAP.reset();
    || HEAP.snapshot()
}

#[cfg(not(feature = "heap-profile"))]
fn begin() -> impl FnOnce() -> Sample {
    let start = Instant::now();
    move || start.elapsed()
}

#[expect(
    dead_code,
    reason = "the benchmark uses the example graph and ready request"
)]
mod release_checks {
    include!("../../../main/cgp-concurrency/examples/graph_checks.rs");

    pub(super) fn workload(mapped: bool) -> impl Fn() -> super::Sample {
        let app = App::new(NonZeroUsize::MIN);
        move || {
            app.trace.borrow_mut().clear();
            let request = std::hint::black_box(ready_request("demo"));
            let tag = PhantomData::<()>;
            block_on(async {
                let finish = super::begin();
                let (sample, approval) = if mapped {
                    let mut approvals = pin!(Map::<GraphHandlers<Checks>>::stream(
                        &app,
                        tag,
                        stream::once(request),
                    ));
                    let first = approvals.next().await;
                    // Stop at first delivery while the stream and approval are still alive.
                    (finish(), first.expect("one approval"))
                } else {
                    let approval = GraphHandlers::<Checks>::handle(&app, tag, request).await;
                    (finish(), approval)
                };
                assert_eq!(approval.unwrap().0.name, "demo:candidate");
                sample
            })
        }
    }
}

fn main() {
    #[cfg(not(feature = "heap-profile"))]
    let mut criterion = criterion::Criterion::default()
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(2))
        .sample_size(30)
        .configure_from_args();

    for (name, mapped) in [("direct", false), ("singleton_map", true)] {
        let run = release_checks::workload(mapped);
        run(); // Warm the executor and the example's trace buffer.
        #[cfg(not(feature = "heap-profile"))]
        criterion.bench_function(&format!("mapped_graphs/{name}"), |b| {
            b.iter_custom(|iterations| (0..iterations).map(|_| run()).sum());
        });
        #[cfg(feature = "heap-profile")]
        {
            let sample = run();
            println!(
                "{name}: {} allocations, {} allocated bytes",
                sample.alloc_count, sample.total_bytes
            );
        }
    }
}
