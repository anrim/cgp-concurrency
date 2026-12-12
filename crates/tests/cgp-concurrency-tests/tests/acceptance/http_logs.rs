use core::num::NonZeroUsize;
use core::pin::pin;
use std::io;

use cgp::prelude::*;
use cgp_concurrency_tests::try_finish;
use cgp_handler::CanHandle;
use futures_lite::future::block_on;

use crate::app::App;
use crate::app::command::Ingest;
use crate::app::report::{Issue, Summary};
use crate::workflow::{PREVIEW_LINE, compare_reports, preview_before_close};

fn app(limit: usize) -> App {
    App {
        runtime: (),
        map_limit: NonZeroUsize::new(limit).unwrap(),
    }
}

#[test]
fn live_preview_delivers_a_ready_sample_then_resumes_into_the_read_error() {
    let app = app(2);
    let (preview, remaining) = try_finish(pin!(preview_before_close(&app)))
        .ok()
        .expect("preview before EOF")
        .unwrap();
    assert_eq!(
        preview.buckets[&(2, "GET".into(), "/cart".into())].total_ms,
        160
    );
    assert_eq!(remaining, Err(Issue::Read(io::ErrorKind::BrokenPipe)));
}

#[test]
fn three_drained_windows_have_the_same_event_buckets() {
    const WINDOW: usize = 6;
    const LINES: [&str; WINDOW + 1] = [
        "125 GET /cart 200 40",
        PREVIEW_LINE,
        "122 POST /cart 201 30",
        "123 GET /health 200 5",
        "invalid line",
        "181 GET /cart 200 80",
        "182 GET /outside-window 200 999",
    ];
    let reports = block_on(compare_reports(&app(2), &LINES.join("\n"), Some(WINDOW))).unwrap();
    let expected = [
        ((2, "GET", "/cart"), (2, 200, 1)),
        ((2, "POST", "/cart"), (1, 30, 0)),
        ((2, "GET", "/health"), (1, 5, 0)),
        ((3, "GET", "/cart"), (1, 80, 0)),
    ];
    let window = LINES[..WINDOW].join("\n");
    let command =
        block_on(app(2).handle(PhantomData::<Ingest>, (Summary::default(), window.as_str())))
            .unwrap();
    assert_eq!(command, reports[0]);
    for report in reports {
        assert_eq!(report.malformed, 1);
        assert_eq!(report.buckets.len(), expected.len());
        for ((minute, method, route), totals) in expected {
            let bucket = &report.buckets[&(minute, method.into(), route.into())];
            assert_eq!(
                (bucket.requests, bucket.total_ms, bucket.server_errors),
                totals
            );
        }
    }
}

#[test]
fn only_a_leading_column_header_is_skipped_in_all_four_reports() {
    const HEADER: &str = "seconds method route status latency_ms";
    let app = app(2);
    for (raw, malformed) in [
        (format!("{HEADER}\r\n{PREVIEW_LINE}\r\nbad"), 1),
        (format!("{PREVIEW_LINE}\n{HEADER}"), 1),
        (HEADER.to_owned(), 0),
    ] {
        let command =
            block_on(app.handle(PhantomData::<Ingest>, (Summary::default(), raw.as_str())))
                .unwrap();
        assert_eq!(command.malformed, malformed);
        for report in block_on(compare_reports(&app, &raw, None)).unwrap() {
            assert_eq!(report, command);
        }
    }
}
