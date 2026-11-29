#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

extern crate cgp_core as cgp;

mod spawn;
mod task;

pub use cgp_concurrency_runtime as runtime;
pub use spawn::{SpawnOnTokio, TokioLocalSpawner, TokioSpawner};
pub use task::{TokioLocalTask, TokioTask};
