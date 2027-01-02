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
fn ready_identity_calls_keep_the_singleton_allocation_count() {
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
    // The ready source never needs to allocate a cancellation waiter.
    assert!(count <= 3_072, "{count} allocations for 1,024 ready calls");
}
