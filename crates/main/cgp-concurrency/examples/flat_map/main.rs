extern crate cgp_core as cgp;

use core::future::ready;
use core::num::NonZeroUsize;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_handler::{ComposeHandlers, Promote};
use futures_lite::future::block_on;

#[derive(HasField)]
struct App {
    map_limit: NonZeroUsize,
}

delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for App {
    type Error = &'static str;
}

// Keep the borrowed log intact until its lines can go straight into the output.
#[cgp_impl(new ReadLog)]
impl<'a, Read: Future<Output = Result<&'a str, &'static str>>> Handler<(), Read> for App {
    type Output = &'a str;

    async fn handle(&self, _: PhantomData<()>, read: Read) -> Result<Self::Output, &'static str> {
        read.await
    }
}

type Entries<'a> = Vec<Result<&'a str, &'static str>>;

#[cgp_impl(new ExpandLines)]
impl<'a> Handler<(), Entries<'a>> for App {
    type Output = Entries<'a>;

    async fn handle(
        &self,
        _: PhantomData<()>,
        logs: Entries<'a>,
    ) -> Result<Self::Output, &'static str> {
        let mut lines = Vec::new();
        for log in logs {
            match log {
                Ok(text) => lines.extend(text.lines().map(Ok)),
                Err(error) => lines.push(Err(error)),
            }
        }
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
