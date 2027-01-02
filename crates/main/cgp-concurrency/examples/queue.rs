extern crate cgp_core as cgp;

use core::num::NonZeroUsize;
use core::pin::pin;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::{Inherit, StreamLifecycleComponent};
use cgp_handler::{PipeHandlers, TryPromote};
use futures_lite::StreamExt;
use futures_lite::future::block_on;

struct Log;

type Report = PipeHandlers<Product![TryPromote<ReturnInput>, FormatStatus]>;
type Logs = stream::Queue<Map<Decode>, Map<Report>>;

#[derive(HasField)]
struct App {
    map_limit: NonZeroUsize,
    queue_capacity: NonZeroUsize,
}

delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for App {
    type Error = &'static str;
}

delegate_components! { Decode { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new Decode)]
impl Handler<Log, &str> for App {
    type Output = u16;

    async fn handle(&self, _: PhantomData<Log>, line: &str) -> Result<u16, &'static str> {
        let (_, status) = line.rsplit_once(' ').ok_or("missing status")?;
        status.parse().map_err(|_| "invalid status")
    }
}

delegate_components! { FormatStatus { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new FormatStatus)]
impl Handler<Log, u16> for App {
    type Output = String;

    async fn handle(&self, _: PhantomData<Log>, status: u16) -> Result<String, &'static str> {
        Ok(format!("HTTP {status}"))
    }
}

fn main() {
    block_on(async {
        let app = App {
            map_limit: NonZeroUsize::new(2).unwrap(),
            queue_capacity: NonZeroUsize::MIN,
        };
        let line = String::from("GET /cart 200");
        let (feed, lines) = async_channel::bounded(1);
        let mut logs = pin!(Logs::start(&app, PhantomData::<Log>, lines));

        // A bad line is one item error. The same open feed can still deliver a report.
        feed.try_send("GET /cart ?").unwrap();
        assert_eq!(logs.next().await, Some(Err("invalid status")));
        feed.try_send(line.as_str()).unwrap();
        assert_eq!(logs.next().await, Some(Ok("HTTP 200".into())));

        feed.close();
        assert_eq!(logs.next().await, None);
        assert_eq!(logs.wait().await, Some(ConnectionOutcome::Drained));
    });
}
