extern crate cgp_core as cgp;

use core::num::NonZeroUsize;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_concurrency::stream::{Inherit, StreamLifecycleComponent};
use futures_lite::StreamExt;
use futures_lite::future::block_on;

#[derive(HasField)]
struct Limits {
    map_limit: NonZeroUsize,
    max_bytes: usize,
    max_lines: usize,
}

delegate_components! { Limits { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for Limits {
    type Error = &'static str;
}

// Rust checks each implicit field's name and type when the handler is used.
delegate_components! { CheckBytes { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new CheckBytes)]
#[use_type(HasErrorType.Error = &'static str)]
impl Handler<(), &str> {
    type Output = usize;

    async fn handle(
        &self,
        _: PhantomData<()>,
        text: &str,
        #[implicit] max_bytes: usize,
    ) -> Result<usize, Error> {
        let bytes = text.len();
        (bytes <= max_bytes)
            .then_some(bytes)
            .ok_or("too many bytes")
    }
}

delegate_components! { CheckLines { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new CheckLines)]
#[use_type(HasErrorType.Error = &'static str)]
impl Handler<(), &str> {
    type Output = usize;

    async fn handle(
        &self,
        _: PhantomData<()>,
        text: &str,
        #[implicit] max_lines: usize,
    ) -> Result<usize, Error> {
        let lines = text.lines().count();
        (lines <= max_lines)
            .then_some(lines)
            .ok_or("too many lines")
    }
}

// Each map slot holds one document. Two slots can drive up to four checks.
type Checks = ParallelHandlers<Product![CheckBytes, CheckLines]>;
type Review = CollectMap<Checks>;

// The binding chooses the checks. Each context supplies its own map limit.
delegate_and_check_components! {
    Limits {
        #[check_params(((), futures_lite::stream::Iter<core::array::IntoIter<&'static str, 3>>))]
        AsyncComputerComponent: Review,
    }
}

fn main() {
    let limits = Limits {
        map_limit: NonZeroUsize::new(2).unwrap(),
        max_bytes: 12,
        max_lines: 1,
    };
    let documents = ["draft", "first\nsecond", "a longer draft"];
    let tag = PhantomData::<()>;

    // Run both checks on one document at a time, then overlap two documents.
    let one = Checks::stream(&limits, tag, stream::iter(documents));
    let two = Map::<Checks>::stream(&limits, tag, stream::iter(documents));
    let ordered = block_on(one.collect::<Vec<_>>());
    let ready = block_on(two.collect::<Vec<_>>());
    assert_eq!(ready.len(), documents.len());
    assert!(ordered.iter().all(|result| ready.contains(result)));

    // Only the direct caller needs to name Review.
    let direct = block_on(Review::compute_async(
        &limits,
        PhantomData::<()>,
        stream::iter(documents),
    ));
    let delegated = block_on(limits.compute_async(PhantomData::<()>, stream::iter(documents)));
    assert_eq!(
        direct,
        [
            Ok(product![5, 1]),
            Err("too many lines"),
            Err("too many bytes")
        ]
    );
    assert_eq!(delegated, direct);
    assert_eq!(ordered, direct);
    for (text, result) in documents.into_iter().zip(delegated) {
        match result {
            Ok(product![bytes, lines]) => {
                println!("{text:?} passed (bytes = {bytes}, lines = {lines})")
            }
            Err(reason) => println!("{text:?} failed ({reason})"),
        }
    }
}
