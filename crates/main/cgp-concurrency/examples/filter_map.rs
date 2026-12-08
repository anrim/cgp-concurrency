extern crate cgp_core as cgp;

use core::num::NonZeroUsize;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use futures_lite::future::block_on;

#[derive(HasField)]
struct App {
    map_limit: NonZeroUsize,
}

delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for App {
    type Error = &'static str;
}

#[cgp_impl(new ReadPort)]
impl Handler<(), &str> for App {
    type Output = Option<u16>;

    async fn handle(&self, _: PhantomData<()>, line: &str) -> Result<Option<u16>, &'static str> {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            return Ok(None);
        }
        line.parse().map(Some).map_err(|_| "invalid port")
    }
}

fn main() {
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let config = String::from("# ports\n443\n\ninvalid\n8080");
    let ports = block_on(FilterMap::<ReadPort>::filter_map(&app, config.lines()));
    assert_eq!(ports, [Ok(443), Err("invalid port"), Ok(8080)]);
    println!("{ports:?}");
}
