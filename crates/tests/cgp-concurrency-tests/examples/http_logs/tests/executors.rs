use core::pin::Pin;
use std::thread;

use cgp_concurrency::stream::AttachStream;
use cgp_handler::Computer;
use futures_lite::future::poll_once;
use futures_util::future::BoxFuture;

use super::*;

type BorrowedReads<'a> =
    Pin<&'a mut dyn Stream<Item = BoxFuture<'static, io::Result<&'static str>>>>;

async fn check_placement<R>(app: &App<R>, spawned_on: Option<thread::ThreadId>)
where
    for<'a> Samples: Computer<
            &'a App<R>,
            Measure,
            (),
            Output: AttachStream<BorrowedReads<'a>, Item = Result<Sample, Issue>>,
        >,
{
    let caller = thread::current().id();
    let admitted = Cell::new(0);
    let (release, gate) = bounded(1);
    let (finished, job_thread) = bounded(1);
    let read = async move {
        gate.recv().await.unwrap();
        finished.try_send(thread::current().id()).unwrap();
        Ok(LINES[0])
    };
    let source = stream::iter([read.boxed()]).inspect(|_| {
        assert_eq!(thread::current().id(), caller);
        admitted.set(admitted.get() + 1);
    });
    let source: BorrowedReads<'_> = pin!(source);
    let tag = PhantomData::<Measure>;
    let samples =
        Samples::stream(app, tag, source).inspect(|_| assert_eq!(thread::current().id(), caller));
    let mut report = pin!(app.handle(tag, (Summary::default(), StreamInput(samples))));
    assert!(poll_once(report.as_mut()).await.is_none());
    assert_eq!(admitted.get(), 1);
    release.try_send(()).unwrap();

    // Spawned reads can finish while the caller leaves the report unpolled.
    if let Some(expected_thread) = spawned_on {
        assert_eq!(job_thread.recv().await.unwrap(), expected_thread);
    } else {
        assert!(job_thread.is_empty());
    }
    let summary = report.await.unwrap();
    if spawned_on.is_none() {
        assert_eq!(job_thread.try_recv().unwrap(), caller);
    }
    assert_eq!(summary, expected());
}

fn expected() -> Summary {
    Summary {
        buckets: [(
            (2, "GET".into(), "/cart".into()),
            report::Stats {
                requests: 1,
                total_ms: 40,
                server_errors: 0,
            },
        )]
        .into(),
        malformed: 0,
    }
}

// Construct the complete command on the caller and move its future across threads.
fn check_transfer(run: impl Future<Output = Result<Summary, Issue>> + Send) {
    let result = thread::scope(|scope| scope.spawn(move || block_on(run)).join().unwrap());
    assert_eq!(result.unwrap(), expected());
}

#[test]
fn inline_report_placement_and_transfer() {
    let app = app(1);
    block_on(check_placement(&app, None));
    let text = String::from(LINES[0]);
    check_transfer(app.handle(PhantomData::<Ingest>, (Summary::default(), text.as_str())));
}

#[cfg(any(feature = "tokio", feature = "smol"))]
fn check_worker<R: CanBlockOn + CanSpawnTask + Send + Sync + 'static>(runtime: R) {
    let app = App {
        runtime: std::sync::Arc::new(runtime),
        map_limit: NonZeroUsize::MIN,
    };
    thread::scope(|scope| {
        // Only this thread drives the selected executor. A global pool would have a different ID.
        let (stop, stopped) = bounded::<()>(1);
        let driver = scope.spawn(|| app.runtime.block_on(async move { stopped.recv().await }));
        block_on(check_placement(&app, Some(driver.thread().id())));
        check_transfer(app.handle(PhantomData::<Ingest>, (Summary::default(), LINES[0])));
        drop(stop);
    });
}

#[cfg(any(feature = "tokio", feature = "smol"))]
fn check_local<R: CanBlockOn + CanSpawnLocalTask + 'static>(runtime: R) {
    let app = App {
        runtime: std::rc::Rc::new(runtime),
        map_limit: NonZeroUsize::MIN,
    };
    app.runtime.block_on(async {
        check_placement(&app, Some(thread::current().id())).await;
        let report = app
            .handle(PhantomData::<Ingest>, (Summary::default(), LINES[0]))
            .await;
        assert_eq!(report.unwrap(), expected());
    });
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_local_report_placement() {
    check_local(cgp_concurrency::tokio::LocalExecutor::new().unwrap());
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_worker_report_placement_and_transfer() {
    check_worker(cgp_concurrency::tokio::Executor::from(
        cgp_concurrency_tests::executors::tokio_current_thread(),
    ));
}

#[cfg(feature = "smol")]
#[test]
fn smol_local_report_placement() {
    check_local(cgp_concurrency::smol::LocalExecutor::new());
}

#[cfg(feature = "smol")]
#[test]
fn smol_worker_report_placement_and_transfer() {
    check_worker(cgp_concurrency::smol::Executor::new());
}

#[cfg(any(feature = "tokio", feature = "smol"))]
async fn check_failed_report<R>(runtime: R)
where
    for<'a> Samples: Computer<
            &'a App<R>,
            Measure,
            (),
            Output: AttachStream<BorrowedReads<'a>, Item = Result<Sample, Issue>>,
        >,
{
    let app = App {
        runtime,
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let (start, started) = bounded(1);
    let (sibling, gate) = bounded::<()>(1);
    let held = async move {
        start.try_send(()).unwrap();
        gate.recv().await.unwrap();
        Ok(LINES[0])
    };
    let failing = async move {
        started.recv().await.unwrap();
        panic!("log reader panicked")
    };
    let source: BorrowedReads<'_> = pin!(stream::iter([held.boxed(), failing.boxed()]));
    let tag = PhantomData::<Measure>;
    let samples = Samples::stream(&app, tag, source);
    let result = app
        .handle(tag, (Summary::default(), StreamInput(samples)))
        .await;
    assert_eq!(
        result,
        Err(Issue::Task(TaskFailure::Panicked(Some(
            "log reader panicked".into()
        ))))
    );
    // The report owned the map. Its early return must release the other read.
    sibling.closed().await;
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_report_propagates_task_panic_and_releases_sibling() {
    let local = std::rc::Rc::new(cgp_concurrency::tokio::LocalExecutor::new().unwrap());
    local.block_on(check_failed_report(local.clone()));
    block_on(check_failed_report(
        cgp_concurrency_tests::executors::tokio_pool(),
    ));
}

#[cfg(feature = "smol")]
#[test]
fn smol_report_propagates_task_panic_and_releases_sibling() {
    let local = std::rc::Rc::new(cgp_concurrency::smol::LocalExecutor::new());
    local.block_on(check_failed_report(local.clone()));
    cgp_concurrency_tests::executors::with_smol(|pool| block_on(check_failed_report(pool)));
}
