//! Measure heap use without timing or Criterion's own allocations.
extern crate cgp_core as cgp;

use futures_lite::future::block_on;
use workloads::{LIMIT, Measure, SIZES};

mod workloads;

#[global_allocator]
static HEAP: mod_alloc::ModAlloc = mod_alloc::ModAlloc::new();

struct Heap;

impl Measure for Heap {
    fn run<F: Future>(
        &mut self,
        name: &str,
        mut work: impl FnMut() -> F,
        mut check: impl FnMut(F::Output),
    ) {
        HEAP.reset();
        let idle = HEAP.snapshot().current_bytes;
        let result = std::hint::black_box(block_on(work()));
        let stats = HEAP.snapshot();
        println!(
            "{name:22} {:>10} {:>14} {:>12} {:>12}",
            stats.alloc_count,
            stats.total_bytes,
            stats.peak_bytes - idle,
            stats.current_bytes - idle,
        );
        check(result);
    }
}

fn main() {
    block_on(core::future::ready(()));
    for n in SIZES {
        println!("\n{n} inputs, {LIMIT} inline slots (bytes above idle for peak and retained)");
        println!(
            "{:22} {:>10} {:>14} {:>12} {:>12}",
            "operation", "allocs", "allocated", "peak", "retained"
        );
        workloads::run(&mut Heap, n);
    }
}
