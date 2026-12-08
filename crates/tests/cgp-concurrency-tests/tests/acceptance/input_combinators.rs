//! Run the predicate pipe locally or as one owned worker job. In both cases
//! InlineExecution polls the items inside the pipe. See executor for per-item tasks.

use core::num::NonZeroUsize;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::{HandlerRef, PipeHandlers, Promote, PromoteRef};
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

struct Keep<P>(PhantomData<P>);

#[cgp_impl(Keep<P>)]
#[use_type(HasErrorType.Error)]
impl<P, Code, T> Handler<Code, T>
where
    P: HandlerRef<Self, Code, T, Output = bool>,
{
    type Output = Option<T>;

    async fn handle(&self, code: PhantomData<Code>, item: T) -> Result<Option<T>, Error> {
        Ok(P::handle_ref(self, code, &item).await?.then_some(item))
    }
}

#[cgp_impl(new Selected)]
impl<T> Handler<Publish, Vec<Result<Option<T>, &'static str>>> for App {
    type Output = Vec<Result<T, &'static str>>;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        decisions: Vec<Result<Option<T>, &'static str>>,
    ) -> Result<Self::Output, &'static str> {
        Ok(decisions
            .into_iter()
            .filter_map(Result::transpose)
            .collect())
    }
}

type Decisions = Map<Keep<PromoteRef<Publishable>>>;
type Review = PipeHandlers<Product![Promote<Decisions>, Selected]>;

#[test]
fn borrowed_predicate_moves_matches_and_keeps_errors_in_the_pipe() {
    let titles = String::from("first,draft,,last");
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let docs = titles.split(',').map(Document);
    let selected = block_on(Review::handle(&app, PhantomData::<Publish>, docs)).unwrap();
    assert_eq!(
        selected,
        [
            Ok(Document("first")),
            Err("missing title"),
            Ok(Document("last"))
        ]
    );
}

#[cfg(any(feature = "tokio", feature = "smol"))]
mod workers {
    use cgp_concurrency_tests::executors;

    use super::*;

    impl_send_handler!((App, Publish, Vec<Document<String>>) for Review);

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
        let product![outcome] = parent
            .spawn(PhantomData::<Publish>, child, product![docs])
            .await;
        assert_eq!(
            outcome,
            TaskOutcome::Completed(Ok(vec![
                Err("missing title"),
                Ok(Document("last".to_owned()))
            ]))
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
