use std::rc::Rc;

use cgp::component::UseFields;
use cgp::prelude::*;
use cgp_concurrency::prelude::{
    CanBlockOn, LocalTaskSpawnerComponent, RuntimeGetterComponent, RuntimeTypeProviderComponent,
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
        let start = offset.await;
        &text[start..]
    });
    assert_eq!(status, "ready");
}

#[cfg(feature = "tokio")]
#[test]
fn drives_selected_tokio_runtime() {
    use cgp::component::UseFields;
    use cgp::prelude::*;
    use cgp_concurrency::prelude::*;
    use cgp_concurrency::tokio::{BlockingProvider, SpawnOnTokio};
    use cgp_concurrency_tests::executors::tokio_current_thread;
    use tokio::runtime::Runtime;

    #[derive(HasField)]
    struct App {
        runtime: Runtime,
    }

    delegate_and_check_components! {
        App {
            RuntimeTypeProviderComponent: UseType<Runtime>,
            RuntimeGetterComponent: UseFields,
            TaskSpawnerComponent: SpawnOnTokio,
            BlockOnComponent: BlockingProvider,
        }
    }

    let app = App {
        runtime: tokio_current_thread(),
    };
    let task = app.spawn_task(async { 4 });
    assert_borrowed_result(&app, async { task.await.into_result().unwrap() });
}

#[cfg(feature = "tokio")]
#[test]
fn drives_borrowed_tokio_local_set() {
    use cgp_concurrency::prelude::*;
    use cgp_concurrency::tokio::Executor;
    use cgp_concurrency_tests::executors::tokio_current_thread;

    let app = Executor::from(tokio_current_thread());
    let local = tokio::task::LocalSet::new();
    let local_app = LocalApp {
        runtime: &local,
        spawner: PhantomData::<cgp_concurrency::tokio::SpawnOnTokio>,
    };
    let name = Rc::new(String::from("local"));
    let child = local_app.spawn_local_task(async move { name });
    let name = app.block_on(local.run_until(child)).into_result().unwrap();
    assert_eq!(name.as_str(), "local");
}

#[cfg(feature = "smol")]
#[test]
fn drives_selected_smol_executor() {
    use std::sync::Arc;

    use cgp::component::UseFields;
    use cgp::prelude::*;
    use cgp_concurrency::prelude::*;
    use cgp_concurrency::smol::{BlockingProvider, SpawnOnSmol};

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
}

#[cfg(feature = "smol")]
#[test]
fn drives_selected_smol_local_executor() {
    use cgp_concurrency::prelude::*;
    use cgp_concurrency::smol::{SmolLocalSpawner, SpawnOnSmol};

    let executor = Rc::new(smol::LocalExecutor::new());
    let local = LocalApp {
        runtime: executor.clone(),
        spawner: PhantomData::<SpawnOnSmol>,
    };
    let task = local.spawn_local_task(async { 4 });
    assert_borrowed_result(&SmolLocalSpawner(&executor), async {
        task.await.into_result().unwrap()
    });
}
