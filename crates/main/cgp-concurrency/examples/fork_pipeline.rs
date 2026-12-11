extern crate cgp_core as cgp;

use core::pin::pin;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_handler::PipeHandlers;
use futures_lite::StreamExt;
use futures_lite::future::block_on;

type Checks = ParallelHandlers<Product![Validate, Analyze]>;
type Pipeline = PipeHandlers<Product![Parse, Checks, Report]>;

const EXPECTED: &str = "Port 443 is below 1024";

#[derive(Clone)]
struct Child;

impl HasErrorType for Child {
    type Error = &'static str;
}

// Both checks stay inside whichever task is running the pipe.
delegate_components! { Child { AsyncExecutorComponent: InlineExecution } }

fn main() {
    let requests =
        stream::once(String::from("443")).then(|port| Pipeline::handle(&Child, PhantomData, port));
    let result = block_on(pin!(requests).next()).expect("one port");
    println!("Direct call: {result:?}");
    assert_eq!(result.unwrap(), EXPECTED);

    #[cfg(feature = "tokio")]
    {
        println!("Tokio");
        spawned::run(
            cgp_concurrency::tokio::LocalExecutor::new().unwrap(),
            cgp_concurrency::tokio::Executor::new().unwrap(),
        );
    }

    #[cfg(feature = "smol")]
    {
        println!("Smol");
        spawned::run(
            cgp_concurrency::smol::LocalExecutor::new(),
            cgp_concurrency::smol::Executor::new(),
        );
    }
}

#[cfg(any(feature = "tokio", feature = "smol"))]
mod spawned {
    use super::*;

    type Jobs = Product![Pipeline];

    // One job owns the whole pipe. Its parent selects where to submit it.
    struct Parent<R, Spawner> {
        runtime: R,
        spawner: PhantomData<Spawner>,
    }

    impl<R, S> HasRuntimeType for Parent<R, S> {
        type Runtime = R;
    }

    impl<R, S> HasRuntime for Parent<R, S> {
        fn runtime(&self) -> &R {
            &self.runtime
        }
    }

    impl<R, S: ExecutesHandlers<Jobs>> HasForkConfig<Jobs> for Parent<R, S> {
        type Spawner = S;
        type Child = Child;

        fn fork_child(&self) -> Child {
            Child
        }
    }

    // The worker receives the whole pipe. Check its concrete future once.
    impl_send_handler!((Child, (), String) for Pipeline);

    pub fn run(local: impl CanSpawnLocalTask + CanBlockOn, worker: impl CanSpawnTask + CanBlockOn) {
        let parent = Parent {
            runtime: local,
            spawner: PhantomData::<SpawnLocalTasks<Jobs>>,
        };
        let requests = stream::once(String::from("443"))
            .then(|port| Fork::<Jobs>::fork(&parent, product![port]));
        let product![outcome] = parent.runtime.block_on(pin!(requests).next()).unwrap();
        assert_eq!(outcome, TaskOutcome::Completed(Ok(EXPECTED.into())));
        println!("Local task: {outcome:?}");

        let parent = Parent {
            runtime: worker,
            spawner: PhantomData::<SpawnWorkerTasks<Jobs>>,
        };
        let requests = stream::iter(["443", "0"].map(String::from))
            .then(|port| Fork::<Jobs>::fork(&parent, product![port]));
        parent.runtime.block_on(async {
            let mut requests = pin!(requests);
            let product![outcome] = requests.next().await.unwrap();
            assert_eq!(outcome, TaskOutcome::Completed(Ok(EXPECTED.into())));
            println!("Worker task: {outcome:?}");

            // A stage error stops the second pipe. Its task still completed.
            assert_eq!(
                requests.next().await,
                Some(product![TaskOutcome::Completed(Err(
                    "expected a fixed port"
                ))])
            );
            assert!(requests.next().await.is_none());
        });
    }
}

#[cgp_impl(new Parse)]
impl Handler<(), String> for Child {
    type Output = u16;

    async fn handle(&self, _: PhantomData<()>, text: String) -> Result<u16, &'static str> {
        text.parse().map_err(|_| "invalid port")
    }
}

#[cgp_impl(new Validate)]
impl Handler<(), u16> for Child {
    type Output = u16;

    async fn handle(&self, _: PhantomData<()>, port: u16) -> Result<u16, &'static str> {
        (port != 0).then_some(port).ok_or("expected a fixed port")
    }
}

#[cgp_impl(new Analyze)]
impl Handler<(), u16> for Child {
    type Output = &'static str;

    async fn handle(&self, _: PhantomData<()>, port: u16) -> Result<Self::Output, &'static str> {
        Ok(if port < 1024 {
            "below 1024"
        } else {
            "1024 or higher"
        })
    }
}

#[cgp_impl(new Report)]
impl Handler<(), Product![u16, &'static str]> for Child {
    type Output = String;

    async fn handle(
        &self,
        _: PhantomData<()>,
        product![port, range]: Product![u16, &'static str],
    ) -> Result<String, &'static str> {
        Ok(format!("Port {port} is {range}"))
    }
}
