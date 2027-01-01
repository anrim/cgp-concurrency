#![no_std]
#![forbid(unsafe_code)]
// Rustdoc uses the first link definition. The README points to the same examples on disk.
#![doc = "
[join]: crate::Join
[filter]: crate::Filter
[filter_map]: crate::FilterMap
[map]: crate::Map
[map_limits]: crate::Map#select-limits-per-stage
[queue]: crate::stream::Queue
[route_files]: crate::stream::Route
[route_events]: crate::stream::Route#route-by-event-variant
[partition_articles]: crate::stream::Partition
[publish_revisions]: crate::stream::StartRoute#route-approved-revisions-by-article
[connect_inline]: crate::stream::connect
[connect_owned]: crate::stream::ConnectionBuilder::start
[connect_map]: crate::Map::owned
[recover_send]: crate::stream::connect_with
[producer_failure]: crate::stream::StageSender::fail
[cancel_connection]: crate::stream::Connection::cancel
[drain_feeds]: crate::stream::Connection::wait
[zip]: crate::Map#pair-inputs-with-zip
[flat_map]: crate::Map#flatten-successful-batches
[partition]: crate::Map#partition-by-a-borrowed-predicate
[for_each]: crate::Map#perform-an-effect-for-each-input
[parallel]: crate::ParallelHandlers#select-execution-on-the-context
[fork_pipeline]: crate::Fork#run-a-whole-pipeline-as-one-task
[provider_selection]: crate::Map#let-the-application-choose-the-provider
[forward_spawn]: crate::runtime#forward-spawn-to-the-selected-runtime

"]
#![doc = include_str!("../README.md")]

extern crate alloc;
extern crate cgp_core as cgp;

mod batch;
mod executor;
mod fork;
mod group;
/// Hypershell syntax for type-level handler and stream composition.
pub mod hypershell {
    pub use hypershell_macro::hypershell;
}
mod join;
mod parallel;
pub mod prelude;
mod send_handler;
pub mod stream;

pub use batch::{CollectMap, Filter, FilterMap, Map};
pub use cgp_concurrency_runtime::{self as runtime, SpawnOnRuntime, UseRuntime};
#[cfg(feature = "smol")]
#[doc = concat!(
    "## Start, cancel, and drain one worker\n\n```rust\n",
    include_str!("../examples/spawn.rs"),
    "```\n\n## Read a file on a blocking worker\n\n```rust\n",
    include_str!("../examples/unblock.rs"),
    "```",
)]
pub use cgp_concurrency_smol as smol;
#[cfg(feature = "tokio")]
pub use cgp_concurrency_tokio as tokio;
/// See [`Filter`] for a batch example that registers `cgp_concurrency::Keep` for workers.
/// This is the same adapter exported by `cgp-handler-extra`.
///
#[doc(inline)]
pub use cgp_handler_extra::Keep;
#[doc(inline)]
pub use cgp_handler_extra::{All, Any, Find, Fold, Reduce, StreamInput, StreamPipeline};
pub use executor::{
    AsyncExecutor, AsyncExecutorComponent, BindHandler, HasAsyncExecutor, InlineExecution,
    LocalExecution, WorkerExecution,
};
pub use fork::{
    CanSpawnCancellableHandlerTasks, CanSpawnHandlerTasks, CanTrySpawnHandlerTasks, Fork,
    ForkConfigProvider, ForkConfigProviderComponent, ForkContext, ForkOutcomes, HandlerTaskSpawner,
    HandlerTaskSpawnerComponent, HandlerTasks, HasForkConfig, SpawnLocalTasks, SpawnWorkerTasks,
    TryHandlerTaskSpawner, TryHandlerTaskSpawnerComponent,
};
pub use group::ExecutesHandlers;
pub use join::Join;
pub use parallel::ParallelHandlers;
pub use send_handler::SendHandler;
pub use stream::Queue;

// Generated code uses these paths even when consumers rename the facade.
#[doc(hidden)]
pub mod __private {
    pub use alloc::sync::Arc;

    pub use cgp::field::traits::FieldGetter;
    pub use cgp::prelude::{HasErrorType, Product, product};
    pub use cgp_handler::{CanHandle, Handler};
}
