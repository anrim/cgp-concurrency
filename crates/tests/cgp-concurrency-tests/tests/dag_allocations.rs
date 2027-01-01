//! Run this binary alone. ModAlloc observes allocations across the process.
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_graph::{DagHandlers, Graph};
use futures_lite::future::block_on;
use mod_alloc::ModAlloc;

#[global_allocator]
static HEAP: ModAlloc = ModAlloc::new();

#[derive(HasField)]
struct App {
    cancel: CancellationToken,
}

impl HasErrorType for App {
    type Error = String;
}

impl CanRaiseError<Cancelled> for App {
    fn raise_error(_: Cancelled) -> String {
        "cancelled".into()
    }
}

delegate_components! {
    App { AsyncExecutorComponent: InlineExecution }
}

#[test]
fn direct_identity_stays_within_the_v013_allocation_budget() {
    type Identity = DagHandlers<Graph![Product![ReturnInput], Product![]]>;
    let app = App {
        cancel: CancellationToken::new(),
    };
    let run = |n: u32| {
        let value = block_on(Identity::handle(&app, PhantomData::<()>, n));
        assert_eq!(value.unwrap(), n);
    };
    run(0);
    let before = HEAP.snapshot().alloc_count;
    (0..1024).for_each(run);
    let count = HEAP.snapshot().alloc_count - before;
    println!("{count} allocations");
    assert!(
        count <= 19_456,
        "v0.13.0 used 19,456 allocations for 1,024 calls"
    );
}
