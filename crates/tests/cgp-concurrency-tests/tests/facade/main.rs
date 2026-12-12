extern crate cgp_core as cgp;

#[path = "../support/requests.rs"]
mod requests;
use requests::first_response;

mod accumulate;
mod composition;
mod handler_streams;
mod sequential;

#[test]
fn overlapping_maps_each_use_the_context_limit() {
    use core::cell::Cell;
    use core::future::pending;
    use core::num::NonZeroUsize;

    use cgp::component::UseContext;
    use cgp::field::impls::UseField;
    use cgp::prelude::*;
    use cgp_concurrency::prelude::*;
    use futures_lite::future::{block_on, poll_once};

    struct Read;

    #[derive(HasField)]
    struct App {
        map_limit: NonZeroUsize,
        retry_limit: NonZeroUsize,
        started: Cell<usize>,
    }

    impl HasErrorType for App {
        type Error = ();
    }

    #[cgp_impl(new Wait)]
    impl<Code> Handler<Code, ()> for App {
        type Output = ();

        async fn handle(&self, _: PhantomData<Code>, _: ()) -> Result<(), ()> {
            self.started.set(self.started.get() + 1);
            pending().await
        }
    }

    delegate_components! {
        App {
            AsyncExecutorComponent: InlineExecution,
            AsyncComputerComponent: CollectMap<Wait>,
        }
    }

    type Finite = cgp_concurrency::Map<Wait, UseContext>;
    impl cgp::field::traits::HasField<Finite> for App {
        type Value = NonZeroUsize;

        fn get_field(&self, _: PhantomData<Finite>) -> &NonZeroUsize {
            &self.map_limit
        }
    }

    block_on(async {
        for limit in [1, 3] {
            let app = App {
                map_limit: NonZeroUsize::new(limit).unwrap(),
                retry_limit: NonZeroUsize::new(2).unwrap(),
                started: Cell::new(0),
            };
            let mut tagged = core::pin::pin!(
                app.compute_async(PhantomData::<Read>, cgp_concurrency::stream::iter([(); 4]))
            );
            assert!(poll_once(&mut tagged).await.is_none());
            assert_eq!(app.started.get(), limit);

            // Keep the first call pending. The second has its own admission slots.
            let direct = Finite::map(&app, [(); 4]);
            assert!(poll_once(direct).await.is_none());
            assert_eq!(app.started.get(), 2 * limit);

            // The same handler can use a separate limit for retries on this context.
            type Retry = Map<Wait, UseField<Symbol!("retry_limit")>>;
            assert!(
                poll_once(Retry::map(&app, cgp_concurrency::stream::iter([(); 4])))
                    .await
                    .is_none()
            );
            assert_eq!(app.started.get(), 2 * limit + 2);

            // The crate-root ordered collector shares the finite map's typed limit.
            let ordered = cgp_concurrency::CollectMap::<Wait, UseContext>::compute_async(
                &app,
                PhantomData::<Read>,
                stream::iter([(); 4]),
            );
            assert!(poll_once(ordered).await.is_none());
            assert_eq!(app.started.get(), 3 * limit + 2);
        }
    });
}

use cgp_concurrency::runtime::{HasRuntimeType, RuntimeOf};

struct TestContext;
struct TestRuntime;

impl HasRuntimeType for TestContext {
    type Runtime = TestRuntime;
}

#[test]
fn runtime_reexports_resolve_to_the_selected_type() {
    let _: RuntimeOf<TestContext> = TestRuntime;
    #[cfg(feature = "tokio")]
    let _: cgp_concurrency::tokio::runtime::RuntimeOf<TestContext> = TestRuntime;
    #[cfg(feature = "smol")]
    let _: cgp_concurrency::smol::runtime::RuntimeOf<TestContext> = TestRuntime;
}
