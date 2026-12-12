//! Check each workload outside its measurement window. Warm the executor before sampling.
use std::hint::black_box;
#[cfg(not(feature = "heap-profile"))]
use std::time::Instant;

#[cfg(feature = "heap-profile")]
#[global_allocator]
pub(crate) static HEAP: mod_alloc::ModAlloc = mod_alloc::ModAlloc::new();

pub(crate) fn header() {
    #[cfg(feature = "heap-profile")]
    println!("case,limit,inputs,allocs,allocated_bytes,peak_above_idle,live_at_delivery_delta");
    #[cfg(not(feature = "heap-profile"))]
    println!("case,limit,inputs,sample,elapsed_ns,cpu_ns");
}

pub(crate) fn measure<T>(
    case: &str,
    limit: usize,
    inputs: u64,
    mut run: impl FnMut() -> T,
    check: impl Fn(T),
) {
    check(run());
    #[cfg(feature = "heap-profile")]
    {
        HEAP.reset();
        let idle = HEAP.snapshot().current_bytes;
        let output = black_box(run());
        let stats = HEAP.snapshot();
        check(output);
        println!(
            "{case},{limit},{inputs},{},{},{},{}",
            stats.alloc_count,
            stats.total_bytes,
            stats.peak_bytes.saturating_sub(idle),
            i128::from(stats.current_bytes) - i128::from(idle)
        );
    }
    #[cfg(not(feature = "heap-profile"))]
    for sample in 1..=5 {
        let cpu = cpu_time::ProcessTime::now();
        let start = Instant::now();
        let output = black_box(run());
        let elapsed = start.elapsed();
        let cpu = cpu.elapsed();
        check(output);
        println!(
            "{case},{limit},{inputs},{sample},{},{}",
            elapsed.as_nanos(),
            cpu.as_nanos()
        );
    }
}
