extern crate cgp_core as cgp;

use core::num::NonZeroUsize;
use core::pin::pin;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use futures_lite::future::{block_on, poll_once};
use futures_util::{StreamExt, TryStreamExt};

struct Log;
struct App {
    service: String,
}

delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for App {
    type Error = &'static str;
}

#[cgp_impl(new Status)]
impl Handler<Log, &str> for App {
    type Output = u16;

    async fn handle(&self, _: PhantomData<Log>, line: &str) -> Result<u16, &'static str> {
        let (_, status) = line.rsplit_once(' ').ok_or("missing status")?;
        status.parse().map_err(|_| "invalid status")
    }
}

#[cgp_impl(new Report)]
impl Handler<Log, u16> for App {
    type Output = String;

    async fn handle(&self, _: PhantomData<Log>, status: u16) -> Result<String, &'static str> {
        Ok(format!("{} returned {status}", self.service))
    }
}

fn main() {
    let app = App {
        service: "cart".into(),
    };
    let line = String::from("GET /cart 503");
    let (feed, lines) = async_channel::bounded(1);
    let tag = PhantomData::<Log>;
    let statuses = lines.then(|line| Status::handle(&app, tag, line));
    let connection = stream::connect(NonZeroUsize::MIN, statuses).start(&app, |input| {
        input.and_then(|status| Report::handle(&app, tag, status))
    });
    let mut reports = pin!(connection);

    feed.try_send(line.as_str()).unwrap();
    assert_eq!(
        block_on(reports.next()),
        Some(Ok("cart returned 503".into()))
    );
    // The source is still open. The same two stages handle the next record.
    feed.try_send("GET /cart 200").unwrap();
    assert_eq!(
        block_on(reports.next()),
        Some(Ok("cart returned 200".into()))
    );

    feed.try_send("GET /cart 404").unwrap();
    feed.close();
    // The last report is unread. poll_once drops the pending wait, so we
    // can borrow the connection again to read it before collecting success.
    assert!(block_on(poll_once(reports.as_mut().wait())).is_none());
    assert_eq!(
        block_on(reports.next()),
        Some(Ok("cart returned 404".into()))
    );
    assert_eq!(
        block_on(reports.as_mut().wait()),
        Some(stream::ConnectionOutcome::Drained)
    );
}
