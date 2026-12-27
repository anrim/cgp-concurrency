//! Run the log collector with inline, local and worker execution.

#[path = "../../examples/log_collector.rs"]
mod logs;

#[test]
fn inline_log_collector() {
    logs::main();
}

#[cfg(any(feature = "tokio", feature = "smol"))]
mod runtimes {
    use std::sync::Arc;

    use cgp_concurrency::prelude::*;

    use super::logs;
    use crate::executor::App;

    type Worker<R> = App<Arc<R>>;

    impl_send_handler!([R: Send + Sync] (Worker<R>, (), logs::File) for logs::ReadFile);

    macro_rules! cases {
        ($_spawned:literal, $_worker:literal) => {
            #[test]
            fn file_order_and_failure_position_survive_backpressure() {
                run(3, async |app| logs::group_files(app).await);
            }
        };
    }

    crate::bindings::spawned_executors!(cases);
}
