#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

extern crate cgp_core as cgp;

mod blocking;
mod executor;
mod spawn;
mod task;

pub use blocking::{Blocking, BlockingProvider, SmolBlockingPool};
pub use cgp_concurrency_runtime as runtime;
pub use executor::{Executor, LocalExecutor};
pub use spawn::{SmolLocalSpawner, SmolSpawner, SpawnOnSmol};
pub use task::{SmolLocalTask, SmolTask};
