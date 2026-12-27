//! Reuse one pipeline while changing who owns the work and how errors reach the caller.

mod validation;

use core::num::NonZeroUsize;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::PipeHandlers;
use futures_lite::future::block_on;

#[derive(Clone, HasField)]
struct App {
    map_limit: NonZeroUsize,
}

impl Default for App {
    fn default() -> Self {
        Self {
            map_limit: NonZeroUsize::new(2).unwrap(),
        }
    }
}

impl HasErrorType for App {
    type Error = &'static str;
}

delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

// Keep the original spelling alongside the parsed value, even for borrowed input.
type ReadPort = PipeHandlers<Product![ParallelHandlers<Product![ReturnInput, ParsePort]>, Pair]>;

#[cgp_impl(new ParsePort)]
impl<T: AsRef<str>> Handler<(), T> for App {
    type Output = u16;

    async fn handle(&self, _: PhantomData<()>, text: T) -> Result<u16, &'static str> {
        text.as_ref().parse().map_err(|_| "invalid port")
    }
}

#[cgp_impl(new Pair)]
impl<T> Handler<(), Product![T, u16]> for App {
    type Output = (T, u16);

    async fn handle(
        &self,
        _: PhantomData<()>,
        product![text, port]: Product![T, u16],
    ) -> Result<Self::Output, &'static str> {
        Ok((text, port))
    }
}

#[test]
fn a_batch_keeps_borrowed_inputs_and_errors_in_source_order() {
    let config = String::from("0443 invalid 8080");
    let results = block_on(CollectMap::<ReadPort>::compute_async(
        &App::default(),
        PhantomData::<()>,
        cgp_concurrency::stream::iter(config.split_whitespace()),
    ));
    assert_eq!(
        results,
        [Ok(("0443", 443)), Err("invalid port"), Ok(("8080", 8080))]
    );
}

#[cfg(any(feature = "tokio", feature = "smol"))]
mod owned {
    use std::rc::Rc;

    use cgp::component::UseFields;
    use cgp_concurrency_tests::executors;

    use super::*;

    #[derive(HasField)]
    struct Parent<R> {
        runtime: R,
    }

    delegate_components! {
        <R> Parent<R> {
            RuntimeTypeProviderComponent: UseType<R>,
            RuntimeGetterComponent: UseFields,
            ForkConfigProviderComponent: Local,
        }
    }

    #[cgp_impl(new Local)]
    impl<R, Jobs> ForkConfigProvider<Jobs> for Parent<R> {
        type Spawner = SpawnLocalTasks<Jobs>;
        type Child = App;

        fn fork_child(&self) -> App {
            App::default()
        }
    }

    async fn check(runtime: impl CanSpawnLocalTask) {
        let tasks = {
            let parent = Parent { runtime };
            let inputs = product![Rc::<str>::from("0443"), Rc::<str>::from("invalid")];
            {
                use futures_lite::StreamExt;
                cgp_concurrency::stream::once(inputs)
                    .map(|pair| Fork::<Product![ReadPort, ReadPort]>::fork(&parent, pair))
                    .next()
                    .await
                    .unwrap()
            }
        };
        let product![valid, invalid] = tasks.await;
        assert_eq!(valid, TaskOutcome::Completed(Ok((Rc::from("0443"), 443))));
        assert_eq!(invalid, TaskOutcome::Completed(Err("invalid port")));
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn tokio_pipeline_jobs_outlive_the_parent() {
        executors::tokio_local(async |runtime| check(runtime).await);
    }

    #[cfg(feature = "smol")]
    #[test]
    fn smol_pipeline_jobs_outlive_the_parent() {
        executors::smol_local(async |runtime| check(runtime).await);
    }
}
