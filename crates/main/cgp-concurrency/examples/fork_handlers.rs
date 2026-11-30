extern crate cgp_core as cgp;

use core::convert::Infallible;

use async_channel::{Receiver, bounded};
use cgp::component::UseFields;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::{Handler, HandlerComponent, ReturnInput};

#[derive(Clone)]
struct Child;
impl HasErrorType for Child {
    type Error = Infallible;
}

#[cgp_impl(new CountWarnings)]
impl Handler<(), Receiver<&'static str>> for Child {
    type Output = usize;

    async fn handle(
        &self,
        _: PhantomData<()>,
        lines: Receiver<&'static str>,
    ) -> Result<usize, Infallible> {
        let mut warnings = 0;
        while let Ok(line) = lines.recv().await {
            if line.starts_with("warning:") {
                warnings += 1;
            }
        }
        Ok(warnings)
    }
}

impl_send_handler!((Child, (), Receiver<&'static str>) for CountWarnings);

type Workers = SpawnWorkerTasks<Product![ReturnInput, CountWarnings]>;

#[derive(HasField)]
struct Parent<R> {
    runtime: R,
}

delegate_and_check_components! {
    <R: CanSpawnTask> Parent<R> {
        RuntimeTypeProviderComponent: UseType<R>,
        RuntimeGetterComponent: UseFields,
        #[check_params(((), Child, Product![String, Receiver<&'static str>]))]
        HandlerTaskSpawnerComponent: Workers,
    }
}

fn main() {
    let executor = Default::default();
    let parent = Parent {
        runtime: cgp_concurrency::smol::SmolSpawner(&executor),
    };
    futures_lite::future::block_on(executor.run(async {
        let (log, lines) = bounded(1);
        let tasks = parent.spawn(
            PhantomData::<()>,
            Child,
            product![String::from("release"), lines],
        );

        // The one-slot log needs a running reader before the parent can send all three lines.
        for line in ["compiling", "warning: unused import", "finished"] {
            log.send(line).await.unwrap();
        }
        drop(log);

        let product![
            TaskOutcome::Completed(Ok(label)),
            TaskOutcome::Completed(Ok(warnings))
        ] = tasks.join().await
        else {
            panic!("both report tasks should finish");
        };
        assert_eq!((label.as_str(), warnings), ("release", 1));
        println!("{label} build warnings: {warnings}");
    }));
}
