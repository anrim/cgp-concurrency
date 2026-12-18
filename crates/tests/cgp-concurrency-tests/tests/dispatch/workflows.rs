//! Run the same caller examples with inline, local and worker execution.

#[path = "../../examples/graph_workflows.rs"]
mod graphs;
#[path = "../../examples/log_collector.rs"]
mod logs;

#[test]
fn inline_log_collector() {
    logs::main();
}

#[test]
fn inline_graph_workflows() {
    graphs::main();
}

#[cfg(any(feature = "tokio", feature = "smol"))]
mod runtimes {
    use std::sync::Arc;

    use async_channel::Sender;
    use cgp_concurrency::prelude::*;

    use super::{graphs, logs};
    use crate::executor::App;

    type Worker<R> = App<Arc<R>>;

    impl_send_handler!([R: Send + Sync] (Worker<R>, (), logs::File) for logs::ReadFile);
    impl_send_handler!([R: Send + Sync] (Worker<R>, (), graphs::Log) for graphs::Parse);
    impl_send_handler!([R: Send + Sync] (Worker<R>, (), Arc<graphs::Record>) for graphs::Count);
    impl_send_handler!([R: Send + Sync] (Worker<R>, (), Arc<graphs::Record>) for graphs::Alert);
    impl_send_handler!([R: Send + Sync] (Worker<R>, (), graphs::Lookup) for graphs::Resolve);
    impl_send_handler!([R: Send + Sync] (Worker<R>, (), graphs::Address) for graphs::FormatEndpoint);
    impl_send_handler!([R: Send + Sync] (Worker<R>, (), Sender<()>) for graphs::Sibling);
    impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (Worker<R>, (), graphs::Lookup) for GraphHandlers<graphs::Endpoint>);

    macro_rules! cases {
        ($_spawned:literal, $_worker:literal) => {
            #[test]
            fn file_order_and_failure_position_survive_backpressure() {
                run(3, async |app| logs::group_files(app).await);
            }

            #[test]
            fn shared_log_returns_alert_before_count() {
                run(2, async |app| graphs::log_report(app).await);
            }

            #[test]
            fn endpoint_pipeline_and_parent_slot() {
                run(1, async |app| graphs::endpoint(app).await);
            }
        };
    }

    crate::graph_executors::spawned_executors!(cases);
}
