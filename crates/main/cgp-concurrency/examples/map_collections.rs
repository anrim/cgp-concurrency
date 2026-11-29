extern crate cgp_core as cgp;

use std::io::ErrorKind;

use cgp::prelude::*;
use cgp_concurrency::BoundedParallel;
use cgp_handler::{AsyncComputerComponent, CanComputeAsync, Handler, HandlerComponent};
use futures_lite::io::{AsyncRead, AsyncReadExt};

struct Runner;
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

delegate_and_check_components! {
    Runner {
        #[check_params(((), [&'static [u8]; 3]))]
        AsyncComputerComponent: BoundedParallel<CountLogLines, 2>,
    }
}

fn main() {
    let logs: [&[u8]; 3] = [b"build\ncheck\n", b"\xff", b"done\n"];
    let batch = Runner.compute_async(PhantomData::<()>, logs);
    let counts = futures_lite::future::block_on(batch);

    assert_eq!(counts, [Ok(2), Err(ErrorKind::InvalidData), Ok(1)]);
    println!("{counts:?}");
}
