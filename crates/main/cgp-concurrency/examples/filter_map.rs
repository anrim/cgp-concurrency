extern crate cgp_core as cgp;

use core::num::NonZeroUsize;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use futures_lite::StreamExt;
use futures_lite::future::block_on;

#[derive(HasField)]
struct App {
    map_limit: NonZeroUsize,
}

delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

#[derive(Debug, PartialEq, Eq)]
struct InvalidPort {
    line: usize,
}

impl HasErrorType for App {
    type Error = InvalidPort;
}

delegate_components! { ReadPort { stream::StreamLifecycleComponent: stream::Inherit } }

#[cgp_impl(new ReadPort)]
impl Handler<(), (usize, &str)> for App {
    type Output = Option<(usize, u16)>;

    async fn handle(
        &self,
        _: PhantomData<()>,
        (index, line): (usize, &str),
    ) -> Result<Self::Output, InvalidPort> {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            return Ok(None);
        }
        let number = index + 1;
        let port = line.parse().map_err(|_| InvalidPort { line: number })?;
        Ok(Some((number, port)))
    }
}

fn main() {
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let config = String::from("# ports\n443\n\ninvalid\n8080");
    // Assign positions before dispatch so skips and ready-order delivery preserve source lines.
    let lines = || stream::iter(config.lines().enumerate());
    type Ports = FilterMap<ReadPort>;
    let tag = PhantomData::<()>;
    let ready = Ports::stream(&app, tag, lines());
    let ports = block_on(ready.collect::<Vec<_>>());
    let expected = [Ok((2, 443)), Err(InvalidPort { line: 4 }), Ok((5, 8080))];
    assert_eq!(ports.len(), expected.len());
    assert!(expected.iter().all(|port| ports.contains(port)));

    let ordered = block_on(Ports::compute_async(&app, tag, lines()));
    assert_eq!(ordered, expected);
    println!("{ports:?}");
}
