extern crate cgp_core as cgp;

use core::num::NonZeroUsize;
use core::pin::pin;

use async_channel::{Receiver, bounded};
use cgp::component::UseFields;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::smol::LocalExecutor;
use futures_lite::StreamExt;

struct Log;

#[derive(HasField)]
struct App {
    map_limit: NonZeroUsize,
    resume: Receiver<()>,
}

// Both handler calls run inside the local consumer task.
delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for App {
    type Error = &'static str;
}

delegate_components! { Status { stream::StreamLifecycleComponent: stream::Inherit } }

#[cgp_impl(new Status)]
impl Handler<Log, &'static str> for App {
    type Output = u16;

    async fn handle(&self, _: PhantomData<Log>, line: &'static str) -> Result<u16, &'static str> {
        if line.starts_with("archive ") {
            self.resume.recv().await.unwrap();
        }
        let (_, status) = line.rsplit_once(' ').ok_or("missing status")?;
        status.parse().map_err(|_| "invalid status")
    }
}

#[derive(HasField)]
struct Reader {
    runtime: LocalExecutor,
}

delegate_components! {
    Reader {
        AsyncExecutorComponent: LocalExecution,
        RuntimeTypeProviderComponent: UseType<LocalExecutor>,
        RuntimeGetterComponent: UseFields,
        LocalTaskSpawnerComponent: UseRuntime,
    }
}

fn main() {
    let reader = Reader {
        runtime: LocalExecutor::new(),
    };
    let (release, resume) = bounded(1);
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
        resume,
    };
    let statuses = Map::<Status>::owned(app, PhantomData::<Log>);
    let lines = stream::iter(["archive 503", "live ?", "live 200"]);
    let owner =
        stream::connect(NonZeroUsize::MIN, lines).start(&reader, |input| statuses.attach(input));

    reader.runtime.block_on(async {
        let mut reports = pin!(owner);
        // The invalid record frees a slot when delivered. The next live
        // record uses it while the archived record is still waiting.
        assert_eq!(reports.next().await, Some(Err("invalid status")));
        assert_eq!(reports.next().await, Some(Ok(200)));
        release.try_send(()).unwrap();
        assert_eq!(reports.next().await, Some(Ok(503)));
        assert_eq!(reports.wait().await, Some(ConnectionOutcome::Drained));
    });
}
