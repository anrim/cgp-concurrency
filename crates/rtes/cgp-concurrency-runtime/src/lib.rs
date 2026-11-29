#![no_std]
#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

extern crate alloc;
extern crate cgp_core as cgp;
#[cfg(feature = "std")]
extern crate std;

mod cancellation;
#[cfg(feature = "std")]
mod completion;
mod control;
mod outcome;
mod spawn;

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
pub use outcome::panic_message;
pub use outcome::{TaskOutcome, TaskResult, await_with_cleanup, discard};
pub use spawn::{
    CanSpawnLocalTask, CanSpawnTask, LocalTaskSpawner, LocalTaskSpawnerComponent, SpawnError,
    SpawnOnRuntime, TaskSpawner, TaskSpawnerComponent,
};
