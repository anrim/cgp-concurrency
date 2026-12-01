#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

extern crate cgp_core as cgp;

mod blocking;
mod executor;
mod runtime_handle;
mod spawn;
mod task;

pub use blocking::{Blocking, BlockingProvider, TokioBlockingPool};
pub use cgp_concurrency_runtime as runtime;
pub use executor::{Executor, LocalExecutor};
pub use spawn::{SpawnOnTokio, TokioLocalSpawner, TokioSpawner, spawn};
pub use task::{TokioLocalTask, TokioTask};
