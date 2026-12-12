use core::cell::Cell;
use core::pin::pin;
use std::rc::Rc;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::AttachStream;
use cgp_concurrency_tests::try_finish;
use cgp_handler::{Computer, ComputerComponent};
use futures_lite::future::block_on;
use futures_util::stream::{self, Stream, StreamExt, TryStreamExt};

const READINGS: [Result<u32, &str>; 3] = [Ok(40), Err("missing reading"), Ok(160)];

#[test]
fn facade_prelude_keeps_try_stream_conversion_unambiguous() {
    fn require_send(_: &impl Send) {}

    let mut readings = ReturnInput::stream(&(), PhantomData::<Rc<()>>, stream::iter(READINGS));
    require_send(&readings);
    assert_eq!(block_on(readings.next()), Some(READINGS[0]));
    let converted = readings.into_stream();
    assert_eq!(block_on(converted.collect::<Vec<_>>()), READINGS[1..]);
}

#[test]
fn a_named_source_feeds_a_custom_stage_through_the_facade() {
    use cgp_concurrency::stream::IntoStream;

    struct Readings<'a>(&'a Cell<usize>);

    impl IntoStream for Readings<'_> {
        type Item = Result<u32, &'static str>;

        fn into_stream(self) -> impl Stream<Item = Self::Item> {
            self.0.set(self.0.get() + 1);
            stream::iter(READINGS)
        }
    }

    let conversions = Cell::new(0);
    let source = Readings(&conversions).into_stream();
    let attachments = Cell::new(0);
    let releases = Cell::new(0);
    let app = SetupCalls {
        builds: Cell::new(0),
        attachments: &attachments,
        releases: &releases,
    };
    let output = CountSetup::stream(&app, PhantomData, source);
    assert_eq!(app.builds.get(), 1);
    assert_eq!(attachments.get(), 0);
    let native = IntoStream::into_stream(output);
    let converted = TryStreamExt::into_stream(native);
    assert_eq!(conversions.get(), 1);
    assert_eq!(block_on(converted.collect::<Vec<_>>()), READINGS);
    assert_eq!(attachments.get(), 1);
    assert_eq!(conversions.get(), 1);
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

struct SetupCalls<'a> {
    builds: Cell<usize>,
    attachments: &'a Cell<usize>,
    releases: &'a Cell<usize>,
}

struct CountAttachment<'a>(&'a Cell<usize>, &'a Cell<usize>);

impl Drop for CountAttachment<'_> {
    fn drop(&mut self) {
        self.1.set(self.1.get() + 1);
    }
}

#[cgp_impl(new CountSetup)]
impl<'a> Computer<(), ()> for &SetupCalls<'a> {
    type Output = CountAttachment<'a>;

    fn compute(&self, _: PhantomData<()>, (): ()) -> Self::Output {
        self.builds.set(self.builds.get() + 1);
        CountAttachment(self.attachments, self.releases)
    }
}

impl<S: Stream> AttachStream<S> for CountAttachment<'_> {
    type Item = S::Item;

    fn attach(self, source: S) -> impl Stream<Item = S::Item> {
        self.0.set(self.0.get() + 1);
        source
    }
}

#[test]
fn prepared_pipeline_attaches_once_on_the_first_poll_even_if_pending() {
    let attachments = Cell::new(0);
    let releases = Cell::new(0);
    let app = SetupCalls {
        builds: Cell::new(0),
        attachments: &attachments,
        releases: &releases,
    };
    let (sender, source) = async_channel::bounded::<u32>(1);

    let unpolled = CountSetup::stream(&app, PhantomData, source);
    assert_eq!(app.builds.get(), 1);
    drop(unpolled);
    assert_eq!(attachments.get(), 0);
    assert!(sender.is_closed());
    assert_eq!(releases.get(), 1);

    let (sender, source) = async_channel::bounded(1);
    let mut output = pin!(CountSetup::stream(&app, PhantomData, source));
    assert_eq!(app.builds.get(), 2);
    assert_eq!(attachments.get(), 0);

    let mut next = pin!(output.next());
    let pending = try_finish(next.as_mut()).expect_err("open source is empty");
    assert_eq!(attachments.get(), 1);
    pending.assert_triggered_by(|| sender.try_send(40).unwrap());
    assert!(matches!(try_finish(next), Ok(Some(40))));
    drop(sender);
    assert_eq!(block_on(output.next()), None);
    assert_eq!(attachments.get(), 1);
}
