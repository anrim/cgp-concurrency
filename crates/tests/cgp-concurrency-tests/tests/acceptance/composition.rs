//! Reuse one pipeline in a batch and a graph with borrowed inputs.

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

delegate_components! { App { HandlerGraphRunnerComponent: RunDependencyGraph } }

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
    let results = block_on(Map::<ReadPort>::map(
        &App::default(),
        config.split_whitespace(),
    ));
    assert_eq!(
        results,
        [Ok(("0443", 443)), Err("invalid port"), Ok(("8080", 8080))]
    );

    for (text, expected) in config.split_whitespace().zip(results) {
        let app = App::default();
        let mut graph = HandlerGraph::new();
        let parsed = graph.root::<ReadPort, _>(text);
        let published = graph.then::<Publish, _>(parsed);
        let actual = block_on(graph.run(&app, 1, published));
        assert_eq!(app.published.get(), expected.ok().map(|(_, port)| port));
        assert_eq!(actual, expected.map_err(GraphRunError::Handler));
    }
}
