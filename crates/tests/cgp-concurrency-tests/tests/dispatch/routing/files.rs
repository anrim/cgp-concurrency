//! The read keeps its input index. The router sees completions in arrival order.
use async_channel::{Receiver, Sender, unbounded};
use cgp_concurrency::stream::{Inherit, StreamLifecycleComponent};
use futures_util::FutureExt;

use super::*;

enum Finish {
    Read,
    Missing,
    Abort,
}

struct File {
    index: usize,
    started: Sender<ThreadId>,
    gate: Receiver<Finish>,
    selected: Sender<usize>,
    caller: ThreadId,
}

struct Gate {
    started: Receiver<ThreadId>,
    release: Sender<Finish>,
}

#[derive(Debug)]
struct Report {
    index: usize,
    read: Result<(), &'static str>,
    selected: Sender<usize>,
    caller: ThreadId,
}

fn files() -> ([File; 3], [Gate; 3], Receiver<usize>) {
    let (selected, seen) = unbounded();
    let [(a, first), (b, second), (c, third)] = [0, 1, 2].map(|index| {
        let (start, started) = bounded(1);
        let (release, gate) = bounded(1);
        (
            File {
                index,
                started: start,
                gate,
                selected: selected.clone(),
                caller: thread::current().id(),
            },
            Gate { started, release },
        )
    });
    ([a, b, c], [first, second, third], seen)
}

impl Gate {
    async fn started(&self, worker: bool) {
        let handler = self.started.recv().await.unwrap();
        assert_eq!(handler != thread::current().id(), worker);
    }

    fn finish(&self, result: Finish) {
        self.release.try_send(result).unwrap();
    }
}

delegate_components! { ReadFile { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new ReadFile)]
impl Handler<Submit, File>
where
    Self: HasErrorType<Error = String>,
{
    type Output = Report;

    async fn handle(&self, _: PhantomData<Submit>, file: File) -> Result<Report, String> {
        file.started.try_send(thread::current().id()).unwrap();
        let read = match file.gate.recv().await.unwrap() {
            Finish::Read => Ok(()),
            Finish::Missing => Err("not found"),
            Finish::Abort => return Err("read aborted".into()),
        };
        Ok(Report {
            index: file.index,
            read,
            caller: file.caller,
            selected: file.selected,
        })
    }
}

#[cfg(any(feature = "tokio", feature = "smol"))]
impl_send_handler!([R: Send + Sync] (crate::executor::App<Arc<R>>, Submit, File) for ReadFile);

#[derive(Debug, HasFields, FromVariant)]
enum Output {
    Files,
    Warnings,
}

#[cgp_impl(new Classify)]
impl HandlerRef<Submit, Result<Report, String>>
where
    Self: HasErrorType<Error = String>,
{
    type Output = Output;

    async fn handle_ref(
        &self,
        _: PhantomData<Submit>,
        result: &Result<Report, String>,
    ) -> Result<Output, String> {
        let report = result.as_ref().map_err(|_| "guard failed".to_owned())?;
        assert_eq!(report.caller, thread::current().id());
        report.selected.try_send(report.index).unwrap();
        Ok(if report.read.is_err() {
            Output::Warnings
        } else {
            Output::Files
        })
    }
}

type Reports = Route<Classify, One>;
type Embedded = Terminal<Map<ReadFile>, Reports>;

type Row = Result<Report, String>;
type Outcome = RouteOutcome<Row, Output, String>;

async fn admit(
    wait: Pin<&mut impl Future<Output = Option<Outcome>>>,
    gates: &[Gate; 3],
    spawned: bool,
    worker: bool,
) {
    assert!(poll_once(wait).await.is_none());
    // Inline handlers have reached their gates. Local tasks need a runtime
    // turn and can then start without another poll of the route.
    if !worker {
        for gate in gates {
            assert_eq!(gate.started.is_empty(), spawned);
        }
    }
    for gate in gates {
        gate.started(worker).await;
    }
}

async fn fail_second(
    owner: stream::RouteOwner<impl Future<Output = Outcome>>,
    mut outputs: stream::RouteOutputs<Row, Output>,
    gates: &[Gate; 3],
    seen: &Receiver<usize>,
    spawned: bool,
    worker: bool,
) {
    let mut owner = pin!(owner);
    let mut wait = pin!(owner.as_mut().wait());
    admit(wait.as_mut(), gates, spawned, worker).await;
    gates[0].finish(Finish::Read);
    drive_until(wait.as_mut(), async {
        assert_eq!(seen.recv().await, Ok(0));
    })
    .await;
    gates[1].finish(Finish::Abort);
    let outcome = wait.await;
    let Some(RouteOutcome::SelectionFailed {
        item: Err(read),
        error,
    }) = outcome
    else {
        panic!("lost one of the errors: {outcome:?}");
    };
    assert_eq!(read, "read aborted");
    assert_eq!(error, "guard failed");
    let mut files = pin!(outputs.take(Output::Files).unwrap());
    assert_eq!(files.next().await.unwrap().unwrap().index, 0);
    assert!(files.next().await.is_none());
    assert!(
        pin!(outputs.take(Output::Warnings).unwrap())
            .next()
            .await
            .is_none()
    );
    assert!(seen.is_empty());
}

macro_rules! file_cases {
    ($spawned:tt, $worker:tt) => {
        #[test]
        fn stalled_warnings_preserve_arrival_order_and_index_even_for_identical_errors() {
            run(3, async |app| {
                let (input, gates, seen) = files();
                let (owner, mut outputs) = Embedded::start(&*app, TAG, stream::iter(input));
                let mut warnings = pin!(outputs.take(Output::Warnings).unwrap());
                let mut files = pin!(outputs.take(Output::Files).unwrap());
                let mut owner = pin!(owner);
                let mut wait = pin!(owner.as_mut().wait());
                admit(wait.as_mut(), &gates, $spawned, $worker).await;
                for index in [1, 0] {
                    gates[index].finish(Finish::Missing);
                    drive_until(wait.as_mut(), async {
                        assert_eq!(seen.recv().await, Ok(index));
                    })
                    .await;
                }

                // Give the driver a turn with C released and both warnings
                // still outstanding. Only reading the first can wake its send.
                gates[2].finish(Finish::Read);
                if $spawned {
                    gates[2].release.closed().await;
                }
                let blocked = cgp_concurrency_tests::try_finish(wait.as_mut())
                    .expect_err("second warning waiting for space");
                assert!(seen.is_empty());
                assert!(poll_once(files.next()).await.is_none());
                blocked.assert_triggered_by(|| {
                    let Some(Some(Ok(first))) = warnings.next().now_or_never() else {
                        panic!("the first warning must already be buffered");
                    };
                    assert_eq!((first.index, first.read), (1, Err("not found")));
                });
                assert!(matches!(wait.await, Some(RouteOutcome::Exhausted)));
                let second = warnings.next().await.unwrap().unwrap();
                assert_eq!((second.index, second.read), (0, Err("not found")));
                assert_eq!(seen.try_recv(), Ok(2));
                let report = files.next().await.unwrap().unwrap();
                assert_eq!((report.index, report.read), (2, Ok(())));
                assert!(warnings.next().await.is_none());
                assert!(files.next().await.is_none());
            });
        }

        #[test]
        fn restarting_a_lent_map_keeps_its_prefetched_third_file_after_both_errors() {
            run(3, async |app| {
                let (input, gates, seen) = files();
                let raw = Cell::new(0);
                let reads = Cell::new(0);
                let source = stream::iter(input).inspect(|_| raw.set(raw.get() + 1));
                let mut mapped = pin!(
                    Map::<ReadFile>::stream(&*app, TAG, source)
                        .inspect(|_| reads.set(reads.get() + 1))
                );
                let (owner, outputs) = Reports::start(&*app, TAG, mapped.as_mut());
                fail_second(owner, outputs, &gates, &seen, $spawned, $worker).await;
                assert_eq!((raw.get(), reads.get()), (3, 2));
                gates[2].finish(Finish::Read);
                let (owner, mut outputs) = Reports::start(&*app, TAG, mapped.as_mut());
                assert!(matches!(
                    pin!(owner).as_mut().wait().await,
                    Some(RouteOutcome::Exhausted)
                ));
                let mut files = pin!(outputs.take(Output::Files).unwrap());
                assert_eq!(files.next().await.unwrap().unwrap().index, 2);
                assert!(files.next().await.is_none());
                assert_eq!((raw.get(), reads.get()), (3, 3));
                assert_eq!(seen.try_recv(), Ok(2));
            });
        }

        #[test]
        fn dropping_an_embedded_map_releases_the_prefetched_third_file() {
            run(3, async |app| {
                let (input, gates, seen) = files();
                let mut source = stream::iter(input);
                let (owner, outputs) = Embedded::start(&*app, TAG, &mut source);
                fail_second(owner, outputs, &gates, &seen, $spawned, $worker).await;
                if !$spawned {
                    assert!(gates[2].release.is_closed());
                }
                gates[2].release.closed().await;
                assert!(source.next().await.is_none());
                assert!(seen.recv().await.is_err());
            });
        }
    };
}

crate::bindings::all_executors!(file_cases);
