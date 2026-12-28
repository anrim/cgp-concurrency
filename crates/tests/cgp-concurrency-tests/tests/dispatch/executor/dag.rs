//! Exercise the DAG through real local and worker executors with a gated job.
use core::pin::pin;

use cgp_graph::Dag;
use cgp_handler::Computer;
use futures_lite::future::poll_once;
use futures_util::StreamExt;

use super::*;

type Stage = Dag<Product![Check]>;

impl<R> CanRaiseError<Cancelled> for App<R> {
    fn raise_error(_: Cancelled) -> String {
        "cancelled".into()
    }
}

async fn check<R: 'static>(app: &App<R>, worker: bool)
where
    Stage: Handler<App<R>, (), CheckInput, Output = char>,
    for<'a> Stage: Computer<
            &'a App<R>,
            (),
            (),
            Output: AttachStream<Receiver<CheckInput>, Item = Result<char, String>>,
        >,
{
    let (notify, events) = unbounded();
    let settle = async |name, result| {
        let (started, release) = start(&events, worker).await;
        assert_eq!(started, name);
        release.try_send(result).unwrap();
        finish(&events, name).await;
    };

    let (feed, input) = bounded(1);
    let mut results = pin!(Stage::stream(app, PhantomData, input));
    assert_eq!(app.clone_count(), 0);
    for n in 0..80 {
        let name = char::from(b'A' + n % 26);
        feed.try_send((name, notify.clone())).unwrap();
        let decision = if n == 1 {
            Err("rejected".into())
        } else {
            Ok(())
        };
        let (outcome, ()) = zip(results.next(), settle(name, decision.clone())).await;
        assert_eq!(outcome, Some(decision.map(|()| name)));
    }
    drop(feed);
    assert_eq!(results.next().await, None);
    assert_eq!(app.clone_count(), 1, "bind the executor once per feed");

    let single = Stage::handle(app, PhantomData, ('S', notify.clone()));
    assert_eq!(zip(single, settle('S', Ok(()))).await.0, Ok('S'));

    // A dropped read preserves the job. Dropping its owner aborts it.
    let release = {
        let (feed, input) = bounded(1);
        feed.try_send(('A', notify.clone())).unwrap();
        let mut results = pin!(Stage::stream(app, PhantomData, input));
        assert!(poll_once(results.next()).await.is_none());
        let (name, release) = start(&events, worker).await;
        assert_eq!(name, 'A');
        assert!(!release.is_closed());
        release
    };
    release.closed().await;
    assert!(!app.cancel.is_cancelled());

    let (feed, input) = bounded(2);
    feed.try_send(('B', notify.clone())).unwrap();
    feed.try_send(('C', notify)).unwrap();
    let mut results = pin!(Stage::stream(app, PhantomData, input));
    assert!(poll_once(results.next()).await.is_none());
    let (name, release) = start(&events, worker).await;
    assert_eq!(name, 'B');
    app.cancel.request_cancel();
    assert!(poll_once(results.next()).await.is_none());
    release.try_send(Err("late".into())).unwrap();
    // A spawned job can finish while the caller leaves the graph unpolled.
    finish(&events, 'B').await;
    assert_eq!(results.next().await, Some(Err("cancelled".into())));
    assert_eq!(results.next().await, None);
    assert_eq!(feed.len(), 1);
    assert!(events.is_empty());
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_local_and_worker_bind_once_and_release_owned_work() {
    local::on_tokio(async |app| check(app, false).await);
    block_on(check(&Worker::new(parallel::tokio_pool()), true));
}

#[cfg(feature = "smol")]
#[test]
fn smol_local_and_worker_bind_once_and_release_owned_work() {
    local::on_smol(async |app| check(app, false).await);
    parallel::with_smol(|pool| block_on(check(&Worker::new(pool), true)));
}
