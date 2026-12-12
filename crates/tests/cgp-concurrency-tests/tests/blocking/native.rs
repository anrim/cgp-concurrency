use core::num::NonZeroUsize;
use std::rc::Rc;
use std::thread;

use cgp::component::UseFields;
use cgp::prelude::*;
use cgp_concurrency::prelude::{
    CanBlockOn, CanUnblock, LocalTaskSpawnerComponent, RuntimeGetterComponent,
    RuntimeTypeProviderComponent,
};

#[derive(HasField)]
struct LocalApp<R, Spawner> {
    runtime: R,
    spawner: PhantomData<Spawner>,
}

delegate_components! {
    <R, Spawner> LocalApp<R, Spawner> {
        RuntimeTypeProviderComponent: UseType<R>,
        RuntimeGetterComponent: UseFields,
        LocalTaskSpawnerComponent: Spawner,
    }
}

// Only the selected executor can produce the offset. The caller keeps the text local.
fn assert_borrowed_result(app: &impl CanBlockOn, offset: impl Future<Output = usize>) {
    let text = Rc::new(String::from("job:ready"));
    let status = app.block_on(async {
        use futures_lite::StreamExt;
        let offsets = cgp_concurrency::stream::once(offset).then(|offset| offset);
        let start = core::pin::pin!(offsets).next().await.expect("one offset");
        &text[start..]
    });
    assert_eq!(status, "ready");
}

fn assert_blocking_threads(app: impl CanBlockOn + CanUnblock) {
    let caller = thread::current().id();
    let worker = app.block_on(async {
        assert_eq!(thread::current().id(), caller);
        app.unblock(|| thread::current().id())
            .await
            .into_result()
            .unwrap()
    });
    assert_ne!(worker, caller);
}

#[cfg(feature = "tokio")]
#[test]
fn drives_selected_tokio_runtime() {
    use cgp::component::UseFields;
    use cgp::prelude::*;
    use cgp_concurrency::prelude::*;
    use cgp_concurrency::runtime::BlockingLimit;
    use cgp_concurrency::tokio::{Blocking, BlockingProvider, SpawnOnTokio};
    use cgp_concurrency_tests::executors::tokio_current_thread;
    use tokio::runtime::Runtime;

    #[derive(HasField)]
    struct App {
        runtime: Runtime,
        blocking_limit: BlockingLimit,
    }

    delegate_and_check_components! {
        App {
            RuntimeTypeProviderComponent: UseType<Runtime>,
            RuntimeGetterComponent: UseFields,
            TaskSpawnerComponent: SpawnOnTokio,
            [BlockOnComponent, UnblockComponent]: BlockingProvider,
        }
    }

    let app = App {
        runtime: tokio_current_thread(),
        blocking_limit: BlockingLimit::new(NonZeroUsize::MIN),
    };
    let work = app.unblock(|| 4);
    let task = app.spawn_task(async move { work.await.into_result().unwrap() });
    assert_borrowed_result(&app, async { task.await.into_result().unwrap() });
    assert_blocking_threads(Blocking::new(&app.runtime, NonZeroUsize::MIN));
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_local_task_can_await_bounded_offload() {
    use std::sync::Arc;

    use cgp_concurrency::prelude::*;
    use cgp_concurrency::tokio::Blocking;
    use cgp_concurrency_tests::executors::tokio_current_thread;

    let app = Blocking::new(Arc::new(tokio_current_thread()), NonZeroUsize::MIN);
    let local = tokio::task::LocalSet::new();
    let local_app = LocalApp {
        runtime: &local,
        spawner: PhantomData::<cgp_concurrency::tokio::SpawnOnTokio>,
    };
    let name = Rc::new(String::from("local"));
    let jobs = app.clone();
    let child = local_app.spawn_local_task(async move {
        let from_worker = jobs.unblock(|| String::from("worker")).await;
        (name, from_worker)
    });
    let (name, result) = app.block_on(local.run_until(child)).into_result().unwrap();
    assert_eq!(name.as_str(), "local");
    assert_eq!(result, TaskOutcome::Completed(String::from("worker")));
}

#[cfg(feature = "smol")]
#[test]
fn drives_selected_smol_executor() {
    use std::sync::Arc;

    use cgp::component::UseFields;
    use cgp::prelude::*;
    use cgp_concurrency::prelude::*;
    use cgp_concurrency::smol::{Blocking, BlockingProvider, SpawnOnSmol};

    #[derive(HasField)]
    struct App {
        runtime: Arc<smol::Executor<'static>>,
    }

    delegate_and_check_components! {
        App {
            RuntimeTypeProviderComponent: UseType<Arc<smol::Executor<'static>>>,
            RuntimeGetterComponent: UseFields,
            TaskSpawnerComponent: SpawnOnSmol,
            BlockOnComponent: BlockingProvider,
        }
    }

    let app = App {
        runtime: Arc::default(),
    };
    let task = app.spawn_task(async { 4 });
    assert_borrowed_result(&app, async { task.await.into_result().unwrap() });
    assert_blocking_threads(Blocking::new(app.runtime.as_ref(), NonZeroUsize::MIN));
}

#[cfg(feature = "smol")]
#[test]
fn drives_selected_smol_local_executor() {
    use cgp_concurrency::prelude::*;
    use cgp_concurrency::smol::{Blocking, SpawnOnSmol};

    let executor = Rc::new(smol::LocalExecutor::new());
    let pool = Blocking::new(executor.clone(), NonZeroUsize::MIN);
    let app = SpawnLocalTasks::<Product![]>::on(pool);
    let local = LocalApp {
        runtime: executor,
        spawner: PhantomData::<SpawnOnSmol>,
    };
    let read = app.unblock(|| 4);
    let task = local.spawn_local_task(async move { read.await.into_result().unwrap() });
    assert_borrowed_result(&app, async { task.await.into_result().unwrap() });
}
