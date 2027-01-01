extern crate cgp_core as cgp;

use core::num::NonZeroUsize;
use std::io::ErrorKind;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_concurrency::stream::{Inherit, StreamLifecycleComponent};
use futures_lite::StreamExt;
use futures_lite::future::block_on;
use futures_lite::io::{AsyncRead, AsyncReadExt};

#[derive(HasField)]
struct Runner {
    map_limit: NonZeroUsize,
}

delegate_components! { Runner { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for Runner {
    type Error = ErrorKind;
}

delegate_components! { CountLogLines { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new CountLogLines)]
impl<R: AsyncRead + Unpin> Handler<(), R> for Runner {
    type Output = usize;

    async fn handle(&self, _: PhantomData<()>, mut log: R) -> Result<usize, ErrorKind> {
        let mut text = String::new();
        log.read_to_string(&mut text).await.map_err(|e| e.kind())?;
        Ok(text.lines().count())
    }
}

fn main() {
    let build_log = String::from("build\ncheck\n");
    // Borrow the local log alongside a malformed log and a final valid one.
    let logs: [&[u8]; 3] = [build_log.as_bytes(), b"\xff", b"done\n"];
    let runner = Runner {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let reads = Map::<CountLogLines>::stream(&runner, PhantomData::<()>, stream::iter(logs));
    let ready = block_on(reads.collect::<Vec<_>>());

    // Each input delivers one result, including the malformed log.
    let expected = [Ok(2), Err(ErrorKind::InvalidData), Ok(1)];
    assert_eq!(ready.len(), expected.len());
    assert!(expected.iter().all(|result| ready.contains(result)));

    // The ordered collector places each result at its input position.
    let ordered = block_on(CollectMap::<CountLogLines>::compute_async(
        &runner,
        PhantomData::<()>,
        stream::iter(logs),
    ));
    assert_eq!(ordered, expected);
    println!("{ordered:?}");
}
