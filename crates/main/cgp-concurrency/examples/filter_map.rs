extern crate cgp_core as cgp;

use core::num::NonZeroUsize;
use core::pin::pin;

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
    let configs = stream::once(config.as_str())
        .then(|text| FilterMap::<ReadPort>::filter_map(&app, text.lines()));
    let ports = block_on(pin!(configs).next()).expect("one configuration");
    assert_eq!(ports, [Ok(443), Err("invalid port"), Ok(8080)]);
    println!("{ports:?}");
}
