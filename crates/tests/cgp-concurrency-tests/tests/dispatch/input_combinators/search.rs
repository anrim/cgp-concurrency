//! Reuse the publishing pipe's predicate under the same tag for each ordered search.

use cgp_handler_extra::{All, Any, Find};

use super::*;

type Ready = PromoteRef<Publishable>;

fn app() -> App {
    App {
        map_limit: NonZeroUsize::MIN,
    }
}

#[test]
fn inline_searches_borrow_titles_across_the_predicate_await() {
    let titles = String::from("draft,first,");
    let docs = || titles.split(',').map(Document);
    let tag = PhantomData::<Publish>;
    let app = app();
    assert_eq!(
        block_on(crate::first_response(
            cgp_concurrency::stream::once(docs()),
            |docs| Find::<Ready>::handle(&app, tag, docs)
        )),
        Ok(Some(Document("first")))
    );
    assert_eq!(
        block_on(crate::first_response(
            cgp_concurrency::stream::once(docs()),
            |docs| Any::<Ready>::handle(&app, tag, docs)
        )),
        Ok(true)
    );
    assert_eq!(
        block_on(crate::first_response(
            cgp_concurrency::stream::once(docs()),
            |docs| All::<Ready>::handle(&app, tag, docs)
        )),
        Ok(false)
    );
}

#[cfg(any(feature = "tokio", feature = "smol"))]
mod jobs {
    use std::rc::Rc;

    use cgp_concurrency_tests::executors;

    use super::*;

    type Jobs = Product![Find<Ready>, Any<Ready>, All<Ready>];

    async fn local(runtime: impl CanSpawnLocalTask) {
        let parent = SpawnLocalTasks::<Jobs>::on(runtime);
        let first = Rc::<str>::from("first");
        let docs = || {
            [
                Document(Rc::from("draft")),
                Document(first.clone()),
                Document(Rc::from("")),
            ]
        };
        let tasks = parent.spawn(
            PhantomData::<Publish>,
            app(),
            product![docs(), docs(), docs()],
        );
        let product![found, any, all] = tasks.await;
        let TaskOutcome::Completed(Ok(Some(Document(title)))) = found else {
            panic!("expected the first ready document, got {found:?}");
        };
        assert!(Rc::ptr_eq(&first, &title));
        assert_eq!(any, TaskOutcome::Completed(Ok(true)));
        assert_eq!(all, TaskOutcome::Completed(Ok(false)));
    }

    type Batch = [Document<String>; 3];
    impl_send_handler!((App, Publish, Batch) for Find<Ready>);
    impl_send_handler!((App, Publish, Batch) for Any<Ready>);
    impl_send_handler!((App, Publish, Batch) for All<Ready>);

    async fn worker(runtime: impl CanSpawnTask) {
        let parent = SpawnWorkerTasks::<Jobs>::on(runtime);
        let docs = || ["draft", "first", ""].map(|title| Document(title.to_owned()));
        let tasks = parent.spawn(
            PhantomData::<Publish>,
            app(),
            product![docs(), docs(), docs()],
        );
        let product![found, any, all] = tasks.await;
        assert_eq!(
            found,
            TaskOutcome::Completed(Ok(Some(Document("first".to_owned()))))
        );
        assert_eq!(any, TaskOutcome::Completed(Ok(true)));
        assert_eq!(all, TaskOutcome::Completed(Ok(false)));
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn tokio_local_searches_hold_rc_across_await() {
        executors::tokio_local(async |runtime| local(runtime).await);
    }

    #[cfg(feature = "smol")]
    #[test]
    fn smol_local_searches_hold_rc_across_await() {
        executors::smol_local(async |runtime| local(runtime).await);
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn tokio_workers_run_whole_searches() {
        executors::tokio_worker(async |runtime| worker(runtime).await);
    }

    #[cfg(feature = "smol")]
    #[test]
    fn smol_workers_run_whole_searches() {
        executors::smol_worker(async |runtime| worker(runtime).await);
    }
}
