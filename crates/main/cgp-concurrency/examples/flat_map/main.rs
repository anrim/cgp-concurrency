extern crate cgp_core as cgp;

use core::future::ready;
use core::num::NonZeroUsize;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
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

// Each read supplies one log or one error. Lines borrow the original text.
#[cgp_impl(new ReadLines)]
impl<'a, Read: Future<Output = Result<&'a str, &'static str>>> Handler<(), Read> for App {
    type Output = Vec<&'a str>;

    async fn handle(&self, _: PhantomData<()>, read: Read) -> Result<Self::Output, &'static str> {
        Ok(read.await?.lines().collect())
    }
}

#[cgp_impl(new Flatten)]
impl<T> Handler<(), Vec<Result<Vec<T>, &'static str>>> for App {
    type Output = Vec<Result<T, &'static str>>;

    async fn handle(
        &self,
        _: PhantomData<()>,
        batches: Vec<Result<Vec<T>, &'static str>>,
    ) -> Result<Self::Output, &'static str> {
        let mut items = Vec::new();
        for batch in batches {
            match batch {
                Ok(values) => items.extend(values.into_iter().map(Ok)),
                Err(error) => items.push(Err(error)),
            }
        }
        Ok(items)
    }
}

// Promote passes the entire ordered result vector to Flatten, including errors.
type Logs = ComposeHandlers<Promote<Map<ReadLines>>, Flatten>;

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
    let lines = block_on(Logs::handle(&app, PhantomData, logs.map(ready))).unwrap();
    assert_eq!(
        lines,
        [Ok("build"), Ok("check"), Err("missing log"), Ok("publish")]
    );
    println!("{lines:?}");
}

#[cfg(test)]
mod tests;
