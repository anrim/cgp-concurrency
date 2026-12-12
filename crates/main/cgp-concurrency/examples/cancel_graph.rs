extern crate cgp_core as cgp;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use futures_lite::StreamExt;
use futures_lite::future::{block_on, poll_once};

struct App;

impl HasErrorType for App {
    type Error = &'static str;
}

delegate_components! { App { AsyncExecutorComponent: InlineExecution, HandlerGraphRunnerComponent: RunDependencyGraph } }

#[cgp_impl(new Check)]
impl<F: Future<Output = Result<(), &'static str>>> Handler<(), F> for App {
    type Output = ();

    async fn handle(&self, _: PhantomData<()>, check: F) -> Result<(), &'static str> {
        check.await
    }
}

fn main() {
    block_on(async {
        let mut checks = stream::once(Err("invalid configuration"));
        while let Some(check) = checks.next().await {
            let mut graph = HandlerGraph::new();
            let stop = graph.cancellation_token();
            graph.root::<Check, _>(std::future::ready(check));
            let shutdown = stop.clone();
            graph.root::<Check, _>(async move {
                shutdown.cancelled().await;
                Ok(())
            });

            let mut run = graph.run(&App, 2, product![]);
            // The first check fails immediately. The runner waits for its sibling.
            assert!(poll_once(&mut run).await.is_none());
            assert!(!stop.is_cancelled());

            // Signal the waiting check and recover the original failure.
            assert_eq!(
                run.cancel().await,
                Err(GraphRunError::Handler("invalid configuration"))
            );
        }
    });
}
