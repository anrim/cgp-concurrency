extern crate cgp_core as cgp;

use core::num::NonZeroUsize;
use std::io::ErrorKind;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use futures_lite::io::{AsyncRead, AsyncReadExt};

#[derive(HasField)]
struct Runner {
    map_limit: NonZeroUsize,
}

delegate_components! { Runner { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for Runner {
    type Error = ErrorKind;
}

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
    // The caller drives up to two reads at a time.
    let batch = Map::<CountLogLines>::map(&runner, logs);
    let counts = futures_lite::future::block_on(batch);

    // The error keeps its input slot, as do both successful counts.
    assert_eq!(counts, [Ok(2), Err(ErrorKind::InvalidData), Ok(1)]);
    println!("{counts:?}");
}
