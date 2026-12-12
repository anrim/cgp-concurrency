//! Reuse one pipeline while changing who owns the work and how errors reach the caller.

mod validation;

use core::num::NonZeroUsize;
use std::cell::Cell;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::PipeHandlers;
use futures_lite::future::block_on;

#[derive(Clone, HasField)]
struct App {
    map_limit: NonZeroUsize,
    published: Cell<Option<u16>>,
}

impl Default for App {
    fn default() -> Self {
        Self {
            map_limit: NonZeroUsize::new(2).unwrap(),
            published: Cell::new(None),
        }
    }
}

impl HasErrorType for App {
    type Error = &'static str;
}

delegate_components! { App { AsyncExecutorComponent: InlineExecution, HandlerGraphRunnerComponent: RunDependencyGraph } }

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

#[cgp_impl(new Publish)]
impl<T> Handler<(), (T, u16)> for App {
    type Output = (T, u16);

    async fn handle(
        &self,
        _: PhantomData<()>,
        input: (T, u16),
    ) -> Result<Self::Output, &'static str> {
        self.published.set(Some(input.1));
        Ok(input)
    }
}

#[test]
fn a_batch_keeps_each_result_while_a_graph_skips_dependents_on_error() {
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

    let requests = cgp_concurrency::stream::iter(config.split_whitespace().zip(results));
    block_on(futures_util::StreamExt::for_each(
        requests,
        |(text, expected)| async move {
            let app = App::default();
            let mut graph = HandlerGraph::new();
            let parsed = graph.root::<ReadPort, _>(text);
            let published = graph.then::<Publish, _>(parsed);
            let actual = graph.run(&app, 1, published).await;
            assert_eq!(app.published.get(), expected.ok().map(|(_, port)| port));
            assert_eq!(actual, expected.map_err(GraphRunError::Handler));
        },
    ));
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
