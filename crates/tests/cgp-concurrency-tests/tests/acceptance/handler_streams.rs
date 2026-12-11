use core::marker::PhantomData;
use core::pin::pin;
use std::rc::Rc;

use cgp_concurrency::prelude::*;
use cgp_concurrency_tests::try_finish;
use futures_lite::future::block_on;
use futures_util::stream::{self, Stream, StreamExt, TryStreamExt};

const READINGS: [Result<u32, &str>; 3] = [Ok(40), Err("missing reading"), Ok(160)];

#[test]
fn facade_prelude_keeps_try_stream_conversion_unambiguous() {
    fn require_send(_: &impl Send) {}

    let readings = ReturnInput::stream(&(), PhantomData::<Rc<()>>, stream::iter(READINGS));
    require_send(&readings);
    let converted = readings.into_stream();
    assert_eq!(block_on(converted.collect::<Vec<_>>()), READINGS);
}

#[test]
fn facade_stage_supports_pipeline_and_qualified_conversions() {
    use cgp_concurrency::stream::IntoStream;

    struct Readings;

    impl IntoStream for Readings {
        type Item = Result<u32, &'static str>;

        fn into_stream(self) -> impl Stream<Item = Self::Item> {
            stream::iter(READINGS)
        }
    }

    let output = ReturnInput::stream(&(), PhantomData::<()>, Readings);
    let native = IntoStream::into_stream(output);
    let converted = TryStreamExt::into_stream(native);
    assert_eq!(block_on(converted.collect::<Vec<_>>()), READINGS);
}

#[test]
fn open_source_wakes_its_consumer_and_ends_on_close() {
    let (sender, source) = async_channel::bounded(1);
    let mut output = pin!(ReturnInput::stream(&(), PhantomData::<()>, source));

    let mut first = pin!(output.next());
    try_finish(first.as_mut())
        .expect_err("waiting for the first reading")
        .assert_triggered_by(|| sender.try_send(40).unwrap());
    assert!(matches!(try_finish(first), Ok(Some(40))));

    let mut next = pin!(output.next());
    try_finish(next.as_mut())
        .expect_err("the empty source is still open")
        .assert_triggered_by(|| drop(sender));
    assert!(matches!(try_finish(next), Ok(None)));
}
