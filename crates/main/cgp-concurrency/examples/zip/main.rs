extern crate cgp_core as cgp;

use core::iter::Zip;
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

impl HasErrorType for App {
    type Error = &'static str;
}

#[cgp_impl(new Endpoint)]
impl Handler<(), (&str, u16)> for App {
    type Output = String;

    async fn handle(
        &self,
        _: PhantomData<()>,
        (host, port): (&str, u16),
    ) -> Result<String, &'static str> {
        if host.is_empty() {
            return Err("missing host");
        }
        Ok(format!("{host}:{port}"))
    }
}

// For exact-size inputs we can reject a mismatch before starting any work.
fn zip_exact<A: ExactSizeIterator, B: ExactSizeIterator>(
    a: A,
    b: B,
) -> Result<Zip<A, B>, &'static str> {
    if a.len() != b.len() {
        return Err("different input lengths");
    }
    Ok(a.zip(b))
}

fn main() {
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let hosts = ["api", "docs", "unused"];
    let ports = [443, 8080];

    // Ordinary zip stops at the shorter input. Map pulls pairs as slots open.
    let pairs = stream::iter(hosts).zip(stream::iter(ports));
    let endpoints = block_on(CollectMap::<Endpoint>::compute_async(
        &app,
        PhantomData::<()>,
        pairs,
    ));
    assert_eq!(endpoints, [Ok("api:443".into()), Ok("docs:8080".into())]);
    println!("{endpoints:?}");

    let no_pairs = stream::iter(hosts).zip(stream::iter([]));
    assert!(
        block_on(CollectMap::<Endpoint>::compute_async(
            &app,
            PhantomData::<()>,
            no_pairs
        ))
        .is_empty()
    );

    let checked = zip_exact(hosts.into_iter(), ports.into_iter());
    assert_eq!(checked.unwrap_err(), "different input lengths");
}

#[cfg(test)]
mod tests;
