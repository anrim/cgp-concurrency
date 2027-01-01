//! Check bounded admission, item ownership and the whole predicate pipe.
//! The executor tests cover spawning a separate task per item.

mod publishing;
mod search;

use core::num::NonZeroUsize;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_handler::{PipeHandlers, Promote, PromoteRef};
use futures_lite::future::{block_on, yield_now};

#[derive(Clone, HasField)]
struct App {
    map_limit: NonZeroUsize,
}

delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for App {
    type Error = &'static str;
}

// No Clone bound. The predicate borrows this value across an await.
#[derive(Debug, PartialEq, Eq)]
struct Document<T>(T);

struct Publish;

#[cgp_impl(new Publishable)]
impl<T: AsRef<str>> Handler<Publish, &Document<T>> for App {
    type Output = bool;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        doc: &Document<T>,
    ) -> Result<bool, &'static str> {
        yield_now().await;
        match doc.0.as_ref() {
            "" => Err("missing title"),
            "draft" => Ok(false),
            _ => Ok(true),
        }
    }
}

// Keep the input transferable so only the predicate's temporary state needs
// local execution. The Filter doctest checks the corresponding worker rejection.
#[cgp_impl(new LocalMinimum)]
impl<App: HasErrorType> Handler<(), &u8> for App {
    type Output = bool;

    async fn handle(&self, _: PhantomData<()>, item: &u8) -> Result<bool, App::Error> {
        let minimum = std::rc::Rc::new(1);
        yield_now().await;
        Ok(*item >= *minimum)
    }
}

#[test]
fn filter_allows_an_inline_predicate_to_hold_rc_across_await() {
    let app = App {
        map_limit: NonZeroUsize::MIN,
    };
    let run = stream::Filter::<PromoteRef<LocalMinimum>>::filter(&app, stream::iter([0, 1]));
    assert_eq!(block_on(run), [Ok(1)]);
}

#[cgp_impl(new Titles)]
impl<T> Handler<Publish, Vec<Result<Document<T>, &'static str>>> for App {
    type Output = Vec<Result<T, &'static str>>;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        selected: Vec<Result<Document<T>, &'static str>>,
    ) -> Result<Self::Output, &'static str> {
        Ok(selected
            .into_iter()
            .map(|item| item.map(|doc| doc.0))
            .collect())
    }
}

type Decisions = stream::Filter<PromoteRef<Publishable>>;
type Review = PipeHandlers<Product![Promote<Decisions>, Titles]>;

#[test]
fn borrowed_predicate_moves_matches_and_keeps_errors_in_the_pipe() {
    let titles = String::from("first,draft,,last");
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let docs = titles.split(',').map(Document);
    let selected = block_on(Review::handle(
        &app,
        PhantomData::<Publish>,
        stream::iter(docs),
    ))
    .unwrap();
    assert_eq!(selected, [Ok("first"), Err("missing title"), Ok("last")]);
}

#[cfg(any(feature = "tokio", feature = "smol"))]
mod workers {
    use cgp_concurrency_tests::executors;

    use super::*;

    type Documents = futures_lite::stream::Iter<std::vec::IntoIter<Document<String>>>;
    impl_send_handler!((App, Publish, Documents) for Review);

    async fn check(runtime: impl CanSpawnTask) {
        let parent = SpawnWorkerTasks::<Product![Review]>::on(runtime);
        let child = App {
            map_limit: NonZeroUsize::new(2).unwrap(),
        };
        let docs = vec![
            Document("draft".to_owned()),
            Document(String::new()),
            Document("last".to_owned()),
        ];
        let product![outcome] =
            crate::first_response(stream::once((child, docs)), |(child, docs)| {
                parent.spawn(PhantomData::<Publish>, child, product![stream::iter(docs)])
            })
            .await;
        assert_eq!(
            outcome,
            TaskOutcome::Completed(Ok(vec![Err("missing title"), Ok("last".to_owned())]))
        );
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn tokio_runs_the_owned_pipe() {
        executors::tokio_worker(async |runtime| check(runtime).await);
    }

    #[cfg(feature = "smol")]
    #[test]
    fn smol_runs_the_owned_pipe() {
        executors::smol_worker(async |runtime| check(runtime).await);
    }
}

#[test]
fn filter_reads_the_public_stage_limit_once_and_obeys_it_across_refills() {
    use core::cell::Cell;
    use core::pin::pin;

    use async_channel::{Receiver, bounded};
    use cgp::component::UseContext;
    use cgp::field::traits::HasField;
    use cgp_concurrency_tests::try_finish;

    struct Limits {
        limit: NonZeroUsize,
        lookups: Cell<usize>,
    }
    type Stage = stream::Filter<PromoteRef<Wait>, UseContext>;

    delegate_components! {
        Limits {
            AsyncExecutorComponent: InlineExecution,
            AsyncComputerComponent: Stage,
        }
    }

    impl HasErrorType for Limits {
        type Error = ();
    }

    impl HasField<Stage> for Limits {
        type Value = NonZeroUsize;

        fn get_field(&self, _: PhantomData<Stage>) -> &NonZeroUsize {
            self.lookups.set(self.lookups.get() + 1);
            &self.limit
        }
    }

    delegate_components! { Wait { stream::StreamLifecycleComponent: stream::Inherit } }

    #[cgp_impl(new Wait)]
    impl Handler<Publish, &Receiver<()>> for Limits {
        type Output = bool;

        async fn handle(&self, _: PhantomData<Publish>, gate: &Receiver<()>) -> Result<bool, ()> {
            let _ = gate.recv().await;
            Ok(false)
        }
    }

    for slots in [1, 2] {
        let app = Limits {
            limit: NonZeroUsize::new(slots).unwrap(),
            lookups: Cell::new(0),
        };
        let (release, gate) = bounded(1);
        let reads = Cell::new(0);
        let inputs = (0..4).map(|_| {
            reads.set(reads.get() + 1);
            gate.clone()
        });
        let mut run = pin!(app.compute_async(PhantomData::<Publish>, stream::iter(inputs)));
        assert_eq!((app.lookups.get(), reads.get()), (0, 0));
        let wake = try_finish(run.as_mut()).unwrap_err();
        assert_eq!((app.lookups.get(), reads.get()), (1, slots));

        wake.assert_triggered_by(|| release.try_send(()).unwrap());
        let wake = try_finish(run.as_mut()).unwrap_err();
        assert_eq!((app.lookups.get(), reads.get()), (1, slots + 1));

        wake.assert_triggered_by(|| assert!(release.close()));
        assert!(block_on(run).is_empty());
        assert_eq!((app.lookups.get(), reads.get()), (1, 4));

        let source = futures_lite::stream::empty::<Receiver<()>>();
        let live = Stage::stream(&app, PhantomData::<Publish>, source);
        assert_eq!(app.lookups.get(), 2);
        assert!(block_on(futures_lite::StreamExt::collect::<Vec<_>>(live)).is_empty());
        assert_eq!(app.lookups.get(), 2);
    }
}

#[test]
fn filter_releases_rejections_and_failures_before_the_first_match_finishes() {
    use core::pin::pin;
    use std::rc::Rc;

    use async_channel::{Receiver, bounded};
    use cgp_concurrency_tests::{prefilled_inbox, try_finish};

    #[derive(Debug)]
    struct Item {
        decision: Receiver<Result<bool, &'static str>>,
        identity: Rc<()>,
    }

    #[cgp_impl(new Decide)]
    impl Handler<(), &Item> for App {
        type Output = bool;

        async fn handle(&self, _: PhantomData<()>, item: &Item) -> Result<bool, &'static str> {
            item.decision.recv().await.unwrap()
        }
    }

    let (release, first) = bounded(1);
    let (_, reject) = prefilled_inbox(Ok(false));
    let (_, fail) = prefilled_inbox(Err("invalid"));
    let (_, last) = prefilled_inbox(Ok(true));
    let items = [first, reject, fail, last].map(|decision| Item {
        decision,
        identity: Rc::new(()),
    });
    let [first, rejected, failed, last] =
        items.each_ref().map(|item| Rc::downgrade(&item.identity));
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let (feed, source) = bounded(items.len());
    for item in items {
        feed.try_send(item).unwrap();
    }
    let mut run = pin!(stream::Filter::<PromoteRef<Decide>>::filter(&app, source));
    let wake = try_finish(run.as_mut()).unwrap_err();
    assert!(rejected.upgrade().is_none());
    assert!(failed.upgrade().is_none());

    wake.assert_triggered_by(|| release.try_send(Ok(true)).unwrap());
    // Every decision is ready, but the open source can still add a match.
    let wake = try_finish(run.as_mut()).unwrap_err();
    wake.assert_triggered_by(|| assert!(feed.close()));
    let results = block_on(run);
    let [Ok(a), Err("invalid"), Ok(b)] = results.as_slice() else {
        panic!("expected the predicate error between the original matches");
    };
    assert!(Rc::ptr_eq(&a.identity, &first.upgrade().unwrap()));
    assert!(Rc::ptr_eq(&b.identity, &last.upgrade().unwrap()));
}
