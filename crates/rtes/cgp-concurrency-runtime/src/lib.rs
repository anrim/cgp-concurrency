#![no_std]
#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

extern crate alloc;
extern crate cgp_core as cgp;
#[cfg(feature = "std")]
extern crate std;

mod blocking;
#[cfg(feature = "std")]
mod blocking_executor;
mod cancellation;
#[cfg(feature = "std")]
mod completion;
mod control;
#[cfg(feature = "std")]
mod offload;
mod outcome;
mod spawn;

pub use blocking::{BlockOn, BlockOnComponent, CanBlockOn, CanUnblock, Unblock, UnblockComponent};
#[cfg(feature = "std")]
pub use blocking_executor::BlockingExecutor;
pub use cancellation::{CancellationToken, Cancelled};
pub use cgp_runtime::{
    HasRuntime, HasRuntimeType, RuntimeGetter, RuntimeGetterComponent, RuntimeOf,
    RuntimeTypeProvider, RuntimeTypeProviderComponent,
};
#[cfg(feature = "std")]
pub use completion::{TaskCompletion, UnclaimedOutput};
pub use control::{
    CanAbortTask, CanRequestTaskCancellation, TaskAborter, TaskAborterComponent,
    TaskCancellationRequester, TaskCancellationRequesterComponent, TaskControl, TaskHandle,
    UseTaskControl,
};
#[cfg(feature = "std")]
pub use offload::{BlockingLimit, BlockingRuntime, BlockingSubmission, BlockingTask};
#[cfg(feature = "std")]
pub use outcome::panic_message;
pub use outcome::{TaskFailure, TaskOutcome, TaskResult, await_with_cleanup, discard};
pub use spawn::{
    CanSpawnLocalTask, CanSpawnTask, LocalTaskSpawner, LocalTaskSpawnerComponent, SpawnError,
    TaskSpawner, TaskSpawnerComponent,
};

/// Forwards each wired spawn or blocking operation to the adapter selected by [`HasRuntime`].
pub struct UseRuntime;

/// The original name for the runtime forwarding provider.
pub use UseRuntime as SpawnOnRuntime;
