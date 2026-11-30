# cgp-concurrency-tests

This unpublished crate exercises the public facade as a downstream application. Local and
worker fixtures drive the same scenarios on Tokio and Smol. Keep reusable executor and wake
fixtures in `src/` and scenario-specific gates and handlers beside their integration tests.

## Run the integration tests

```sh
cargo nextest run --locked -p cgp-concurrency-tests --all-features
cargo nextest run --locked -p cgp-concurrency-tests --all-features --test fork_handlers
```

The integration targets cover public imports, task ownership, typed joins, forked groups,
and bounded maps. For performance comparisons, run the benchmarks separately.
[Testing strategy](../../../TESTING.md) · [Benchmark commands and baselines](benches/README.md)

## Implement a test handler

Use a channel to control when the handler finishes. This test checks that the join stays
pending until the test sends the value.

```rust
extern crate cgp_core as cgp;
use async_channel::{bounded, Receiver};
use cgp::prelude::*;
use cgp_concurrency::JoinHandlers;
use cgp_handler::{AsyncComputerComponent, CanComputeAsync, Handler, HandlerComponent};

struct App;
impl HasErrorType for App { type Error = async_channel::RecvError; }

#[cgp_impl(new ReadValue)]
impl Handler<(), Receiver<u32>> for App {
    type Output = u32;

    async fn handle(&self, _: PhantomData<()>, input: Receiver<u32>)
        -> Result<u32, async_channel::RecvError> {
        input.recv().await
    }
}

delegate_and_check_components! {
    App {
        #[check_params(((), Product![Receiver<u32>]))]
        AsyncComputerComponent: JoinHandlers<Product![ReadValue]>,
    }
}

futures_lite::future::block_on(async {
    let (send, recv) = bounded(1);
    let join = App.compute_async(PhantomData::<()>, product![recv]);
    let mut join = core::pin::pin!(join);
    assert!(futures_lite::future::poll_once(&mut join).await.is_none());
    send.try_send(42).unwrap();
    assert_eq!(join.await, product![Ok(42)]);
});
```
