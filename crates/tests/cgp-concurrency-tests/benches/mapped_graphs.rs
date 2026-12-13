//! Measure singleton approval costs and throughput for overlapping inline graphs.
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

    #[cfg(not(feature = "heap-profile"))]
    pub(super) fn batch_workload(
        batch_size: usize,
        request_limit: NonZeroUsize,
        responses_per_stall: usize,
    ) -> impl Fn() -> super::Duration {
        use std::collections::VecDeque;

        let app = App::new(request_limit);
        let sources: Vec<_> = (0..batch_size).map(|id| id.to_string()).collect();
        let mut expected: Vec<_> = sources
            .iter()
            .map(|source| format!("{source}:candidate"))
            .collect();
        expected.sort_unstable();

        move || {
            app.trace.borrow_mut().clear();
            let inputs: Vec<_> = sources
                .iter()
                .map(|source| {
                    let (request, policy, smoke) = request(source);
                    policy.try_send(format!("{source}:candidate")).unwrap();
                    (request, smoke)
                })
                .collect();
            let waiting = RefCell::new(VecDeque::with_capacity(request_limit.get()));
            let source = stream::iter(inputs).map(|(request, smoke)| {
                waiting.borrow_mut().push_back(smoke);
                request
            });
            let mut output = Vec::with_capacity(batch_size);
            let mut release_rounds = 0;

            let start = super::Instant::now();
            {
                let mut drain = pin!(async {
                    let mut approvals = pin!(Map::<GraphHandlers<Checks>>::stream(
                        &app,
                        PhantomData::<()>,
                        source,
                    ));
                    while let Some(approval) = approvals.next().await {
                        output.push(approval.unwrap());
                    }
                });
                while drive(drain.as_mut()).is_err() {
                    let mut gates = waiting.borrow_mut();
                    assert!(!gates.is_empty(), "map stalled without a smoke check");
                    let count = responses_per_stall.min(gates.len());
                    for gate in gates.drain(..count) {
                        gate.try_send(true).unwrap();
                    }
                    release_rounds += 1;
                }
            }
            let elapsed = start.elapsed();

            let initially_blocked = app
                .trace
                .borrow()
                .iter()
                .take_while(|&&event| event != "smoke passed")
                .filter(|&&event| event == "smoke started")
                .count();
            assert_eq!(initially_blocked, request_limit.get());
            assert_eq!(
                release_rounds,
                batch_size.div_ceil(responses_per_stall.min(request_limit.get()))
            );
            output.sort_unstable_by(|a, b| a.0.name.cmp(&b.0.name));
            assert!(output.iter().map(|approved| &approved.0.name).eq(&expected));
            elapsed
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
    #[cfg(not(feature = "heap-profile"))]
    {
        const BATCH_SIZE: usize = 256;
        let mut group = criterion.benchmark_group("mapped_graphs/overlap");
        group.throughput(criterion::Throughput::Elements(BATCH_SIZE as u64));
        for (name, limit, responses_per_stall) in [
            ("request_limit_1", 1, 1),
            ("request_limit_2", 2, 2),
            ("request_limit_2_one_per_stall", 2, 1),
        ] {
            let run = release_checks::batch_workload(
                BATCH_SIZE,
                limit.try_into().unwrap(),
                responses_per_stall,
            );
            run(); // Verify the approvals and overlap before Criterion samples this case.
            group.bench_function(name, |b| {
                b.iter_custom(|iterations| (0..iterations).map(|_| run()).sum());
            });
        }
    }
}
