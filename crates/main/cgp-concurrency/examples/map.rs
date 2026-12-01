extern crate cgp_core as cgp;

use std::io::ErrorKind;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use futures_lite::io::{AsyncRead, AsyncReadExt};

type Runner = ErrorOnly<ErrorKind>;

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
    // Invalid UTF-8 makes the middle read fail.
    let logs: [&[u8]; 3] = [b"build\ncheck\n", b"\xff", b"done\n"];
    let runner = Runner::default();
    // The caller drives up to two reads at a time.
    let batch = BoundedParallel::<CountLogLines, 2>::map(&runner, logs);
    let counts = futures_lite::future::block_on(batch);

    // The error keeps its input slot, as do both successful counts.
    assert_eq!(counts, [Ok(2), Err(ErrorKind::InvalidData), Ok(1)]);
    println!("{counts:?}");
}
