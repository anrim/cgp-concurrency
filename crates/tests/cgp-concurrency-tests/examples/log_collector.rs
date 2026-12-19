extern crate cgp_core as cgp;

use core::num::NonZeroUsize;
use core::pin::pin;

use async_channel::{Receiver, Sender, bounded, unbounded};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_concurrency_tests::try_finish;
use cgp_handler::{ComposeHandlers, PromoteRef};
use cgp_handler_extra::{BranchHandlers, Validate};
use futures_lite::future::{block_on, zip};
use futures_util::stream::{LocalBoxStream, StreamExt};

#[derive(HasField)]
struct Collector {
    byte_limit: usize,
    alerts: Sender<String>,
    storage: Sender<String>,
    map_limit: NonZeroUsize,
}

delegate_components! { Collector { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for Collector {
    type Error = String;
}

impl CanRaiseError<String> for Collector {
    fn raise_error(entry: String) -> String {
        entry
    }
}

#[cgp_impl(new Fits)]
impl Handler<(), &String> for Collector {
    type Output = bool;

    async fn handle(&self, _: PhantomData<()>, entry: &String) -> Result<bool, String> {
        Ok(entry.len() <= self.byte_limit)
    }
}

#[cgp_impl(new IsError)]
impl Handler<(), &String> for Collector {
    type Output = bool;

    async fn handle(&self, _: PhantomData<()>, entry: &String) -> Result<bool, String> {
        Ok(entry.starts_with("ERROR "))
    }
}

struct Deliver<const ALERT: bool>;

#[cgp_impl(Deliver<ALERT>)]
impl<const ALERT: bool> Handler<(), String> for Collector {
    type Output = ();

    async fn handle(&self, _: PhantomData<()>, entry: String) -> Result<(), String> {
        let destination = if ALERT { &self.alerts } else { &self.storage };
        destination.send(entry).await.map_err(|error| error.0)
    }
}

type Submit = ComposeHandlers<
    Validate<PromoteRef<Fits>, ReturnInput>,
    BranchHandlers<PromoteRef<IsError>, Deliver<true>, Deliver<false>>,
>;

pub fn main() {
    let (alerts, alerted) = unbounded();
    let (storage, stored) = unbounded();
    let mut app = Collector {
        byte_limit: 12,
        alerts,
        storage,
        map_limit: NonZeroUsize::new(3).unwrap(),
    };
    block_on(async {
        Submit::handle(&app, PhantomData, "ERROR 503".into())
            .await
            .unwrap();
        Submit::handle(&app, PhantomData, "INFO 200".into())
            .await
            .unwrap();
        assert_eq!(alerted.try_recv().unwrap(), "ERROR 503");
        assert_eq!(stored.try_recv().unwrap(), "INFO 200");

        let entry = String::from("ERROR upstream unavailable");
        let original = entry.as_ptr();
        let rejected = Submit::handle(&app, PhantomData, entry).await.unwrap_err();
        assert_eq!(rejected.as_ptr(), original);
        assert!(alerted.is_empty() && stored.is_empty());
        app.byte_limit = rejected.len();
        Submit::handle(&app, PhantomData, rejected).await.unwrap();
        assert_eq!(alerted.try_recv().unwrap(), "ERROR upstream unavailable");
        assert!(alerted.is_empty() && stored.is_empty());
        group_files(&app).await;
    });
}

pub type File = (&'static str, Receiver<Option<&'static str>>);
type Log = (&'static str, &'static str);

#[cgp_impl(new ReadFile)]
impl Handler<(), File>
where
    Self: HasErrorType<Error = String>,
{
    type Output = Log;

    async fn handle(&self, _: PhantomData<()>, (name, read): File) -> Result<Log, String> {
        let text = read.recv().await.unwrap().ok_or_else(|| name.to_owned())?;
        Ok((name, text))
    }
}

pub async fn group_files<App>(app: &App)
where
    CollectMap<ReadFile>:
        AsyncComputer<App, (), LocalBoxStream<'static, File>, Output = Vec<Result<Log, String>>>,
{
    let [(first, a), (middle, b), (last, c)] = [(); 3].map(|()| bounded(1));
    let files = stream::iter(["a.log", "b.log", "c.log"]).zip(stream::iter([a, b, c]));
    let report = CollectMap::<ReadFile>::compute_async(app, PhantomData::<()>, files.boxed_local());
    let (logs, ()) = zip(report, async {
        last.try_send(Some("WARN slow\nINFO done")).unwrap();
        last.closed().await;
        middle.try_send(None).unwrap();
        middle.closed().await;
        first.try_send(Some("INFO start\nWARN busy")).unwrap();
    })
    .await;

    // Keep the file index before expanding any lines.
    let (warnings, inbox) = bounded(1);
    let mut group = pin!(async move {
        let mut others = Vec::new();
        let mut failures = Vec::new();
        for (index, log) in logs.into_iter().enumerate() {
            match log {
                Err(name) => failures.push((index, name)),
                Ok((name, text)) => {
                    for line in text.lines() {
                        if line.starts_with("WARN ") {
                            warnings.send((name, line)).await.unwrap();
                        } else {
                            others.push((name, line));
                        }
                    }
                }
            }
        }
        (others, failures)
    });
    let wake = try_finish(group.as_mut()).expect_err("second warning must wait");
    wake.assert_triggered_by(|| assert_eq!(inbox.try_recv().unwrap(), ("a.log", "WARN busy")));
    let (others, failures) = group.await;
    assert_eq!(inbox.try_recv().unwrap(), ("c.log", "WARN slow"));
    assert!(inbox.is_empty());
    assert_eq!(others, [("a.log", "INFO start"), ("c.log", "INFO done")]);
    assert_eq!(failures, [(1, "b.log".to_owned())]);
}
