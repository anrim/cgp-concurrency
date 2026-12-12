use core::pin::pin;

use cgp::component::UseContext;

use super::*;

#[test]
fn the_same_wired_report_saves_after_each_source_ends() {
    use cgp_concurrency::stream::{iter, once};
    use futures_lite::future::poll_once;

    let saves = Cell::new(0);
    let app = App {
        readings: "40".into(),
        saves: &saves,
    };
    let reading = app.readings.as_str();
    let expected = Summary {
        count: 1,
        total_ms: 40,
    };
    let tag = PhantomData::<Measure>;
    assert_eq!(
        block_on(app.handle(tag, (Summary::default(), once(reading)))).unwrap(),
        expected
    );
    let readings = [reading];
    let source = iter(readings.iter().copied());
    assert_eq!(
        block_on(app.handle(tag, (Summary::default(), source))).unwrap(),
        expected
    );

    let (sender, source) = async_channel::bounded(1);
    let mut report = pin!(app.handle(tag, (Summary::default(), source)));
    sender.try_send(reading).unwrap();
    assert!(block_on(poll_once(report.as_mut())).is_none());
    assert_eq!(saves.get(), 2);
    drop(sender);
    assert_eq!(block_on(report).unwrap(), expected);
    assert_eq!(saves.get(), 3);
}

#[test]
fn wired_report_saves_only_the_first_pipeline_reading() {
    let saves = Cell::new(0);
    let app = App {
        readings: EXAMPLE_READINGS.into(),
        saves: &saves,
    };
    let tag = PhantomData::<Measure>;
    let mut source = stream::iter(app.readings.split_whitespace());
    let readings = SkipHeader::stream(&app, tag, &mut source);
    let input = (Summary::default(), readings.take(1));
    let summary = block_on(<UseContext as Handler<_, _, _>>::handle(&app, tag, input)).unwrap();

    assert_eq!((summary.count, summary.total_ms), (1, 40));
    assert_eq!(saves.get(), 1);
    assert_eq!(block_on(source.next()), Some("160"));
}

#[test]
fn example_saves_two_matching_reports() {
    let saves = Cell::new(0);
    let app = App {
        readings: EXAMPLE_READINGS.into(),
        saves: &saves,
    };
    let (batch, streamed) = block_on(measure_both(&app)).unwrap();
    assert_eq!(batch, streamed);
    assert_eq!((streamed.count, streamed.total_ms), (2, 200));
    assert_eq!(saves.get(), 2);
}

fn check_both_inputs(
    readings: String,
    expected: Result<Summary, &'static str>,
    next: Option<&str>,
) {
    let saves = Cell::new(0);
    let saves_per_run = usize::from(expected.is_ok());
    let (batch, streamed) = {
        let app = App {
            readings,
            saves: &saves,
        };
        let tag = PhantomData::<Measure>;
        let samples = app.readings.split_whitespace();
        let batch = samples.clone().take(1000).collect::<Vec<_>>();
        let batch = block_on(app.handle(tag, (Summary::default(), stream::iter(batch))));
        assert_eq!(saves.get(), saves_per_run);

        // An async adapter makes the source non-Unpin. Its items borrow the app.
        let mut source = pin!(stream::iter(samples).then(|sample| async move { sample }));
        let input = source.as_mut().take(1000);
        let streamed = block_on(app.handle(tag, (Summary::default(), input)));
        assert_eq!(saves.get(), 2 * saves_per_run);
        assert_eq!(block_on(source.next()), next);
        (batch, streamed)
    };
    assert_eq!(batch, expected);
    assert_eq!(streamed, expected);
}

#[test]
fn capped_report_saves_the_first_thousand_readings_and_leaves_the_next_unread() {
    let readings = "2 ".repeat(999) + "7 invalid";
    check_both_inputs(
        readings,
        Ok(Summary {
            count: 1000,
            total_ms: 2005,
        }),
        Some("invalid"),
    );
}

#[test]
fn invalid_reading_stops_the_fold_before_saving() {
    check_both_inputs("2 invalid 7".into(), Err("invalid reading"), Some("7"));
}

#[test]
fn empty_report_fails_validation_before_saving() {
    check_both_inputs(String::new(), Err("empty report"), None);
}

#[test]
fn the_wired_report_iterates_a_dual_input_unless_wrapped() {
    use core::pin::Pin;
    use core::task::{Context, Poll};

    struct Reading(Option<&'static str>);

    impl IntoIterator for Reading {
        type Item = &'static str;
        type IntoIter = core::iter::Once<Self::Item>;

        fn into_iter(self) -> Self::IntoIter {
            core::iter::once("40")
        }
    }

    impl futures_lite::Stream for Reading {
        type Item = &'static str;

        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Ready(self.0.take())
        }
    }

    let saves = Cell::new(0);
    let app = App {
        readings: String::new(),
        saves: &saves,
    };
    let tag = PhantomData::<Measure>;
    type CompatibleReport = PipeHandlers<
        Product![
            cgp_concurrency::Fold<Accumulate>,
            ValidateReport,
            SaveReport
        ],
    >;
    let plain = Reading(Some("160"));
    let wrapped = cgp_concurrency::StreamInput(Reading(Some("160")));
    let iterated = block_on(CompatibleReport::handle(
        &app,
        tag,
        (Summary::default(), plain),
    ))
    .unwrap();
    let polled = block_on(CompatibleReport::handle(
        &app,
        tag,
        (Summary::default(), wrapped),
    ))
    .unwrap();
    let native = block_on(app.handle(tag, (Summary::default(), Reading(Some("160"))))).unwrap();
    assert_eq!(
        (iterated.total_ms, polled.total_ms, native.total_ms),
        (40, 160, 160)
    );
    assert_eq!(saves.get(), 3);
}
