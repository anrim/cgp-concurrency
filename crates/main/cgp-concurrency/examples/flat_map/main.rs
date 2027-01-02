extern crate cgp_core as cgp;

use core::future::ready;
use core::num::NonZeroUsize;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_concurrency::stream::{Inherit, StreamLifecycleComponent};
use cgp_handler::{ComposeHandlers, Promote};
use futures_lite::future::block_on;
use futures_util::StreamExt;

#[derive(HasField)]
struct App {
    map_limit: NonZeroUsize,
}

delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for App {
    type Error = &'static str;
}

// Keep the borrowed log intact until its lines can go straight into the output.
delegate_components! { ReadLog { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new ReadLog)]
impl<'a, Read: Future<Output = Result<&'a str, &'static str>>> Handler<(), Read> for App {
    type Output = &'a str;

    async fn handle(&self, _: PhantomData<()>, read: Read) -> Result<Self::Output, &'static str> {
        read.await
    }
}

type Entry<'a> = Result<&'a str, &'static str>;
type Entries<'a> = Vec<Entry<'a>>;

fn lines(log: Entry<'_>) -> impl stream::Stream<Item = Entry<'_>> {
    match log {
        Ok(text) => stream::iter(text.lines().map(Ok)).left_stream(),
        Err(error) => stream::once(Err(error)).right_stream(),
    }
}

fn ready_lines<'a, F: Future<Output = Entry<'a>>>(
    app: &App,
    reads: impl stream::Stream<Item = F>,
) -> impl stream::Stream<Item = Entry<'a>> {
    Map::<ReadLog>::stream(app, PhantomData::<()>, reads).flat_map(lines)
}

#[cgp_impl(new ExpandLines)]
impl<'a> Handler<(), Entries<'a>> for App {
    type Output = Entries<'a>;

    async fn handle(
        &self,
        _: PhantomData<()>,
        logs: Entries<'a>,
    ) -> Result<Self::Output, &'static str> {
        let mut lines: Vec<_> = stream::iter(logs).flat_map(lines).collect().await;
        lines.shrink_to_fit();
        Ok(lines)
    }
}

// Promote passes the entire ordered result vector to ExpandLines, including errors.
type Logs = ComposeHandlers<Promote<CollectMap<ReadLog>>, ExpandLines>;

fn main() {
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let logs = [
        Ok("build\ncheck"),
        Ok(""),
        Err("missing log"),
        Ok("publish"),
    ];
    let preview = block_on(ready_lines(&app, stream::iter(logs.map(ready))).collect::<Vec<_>>());
    println!("As ready: {preview:?}");

    let lines = block_on(Logs::handle(
        &app,
        PhantomData,
        stream::iter(logs.map(ready)),
    ))
    .unwrap();
    assert_eq!(
        lines,
        [Ok("build"), Ok("check"), Err("missing log"), Ok("publish")]
    );
    println!("{lines:?}");
}

#[cfg(test)]
mod tests;
