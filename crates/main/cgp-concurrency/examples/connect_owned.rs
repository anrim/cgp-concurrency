extern crate cgp_core as cgp;

use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::pin;
use std::rc::Rc;

use cgp::component::UseFields;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::smol::LocalExecutor;
use futures_lite::StreamExt;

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
    let (ready, started) = async_channel::bounded(1);
    let reports = Rc::new(Cell::new(0));
    let count = reports.clone();
    let statuses = stream::iter([200, 404, 503]);
    let owner = stream::connect(NonZeroUsize::MIN, statuses).start(&reader, |input| {
        input.map(move |status| {
            count.set(count.get() + 1);
            if count.get() == 1 {
                ready.try_send(()).unwrap();
            }
            format!("HTTP {status}")
        })
    });

    reader.runtime.block_on(async {
        // The executor runs both stages before the first read.
        started.recv().await.unwrap();
        assert_eq!(reports.get(), 1);
        let mut owner = pin!(owner);
        while let Some(report) = owner.next().await {
            println!("{report}");
        }
        assert_eq!(reports.get(), 3);
        assert_eq!(owner.wait().await, Some(ConnectionOutcome::Drained));
    });
}
