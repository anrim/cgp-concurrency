#![forbid(unsafe_code)]
#![cfg(any(feature = "tokio", feature = "smol"))]

extern crate cgp_core as cgp;

mod app;
mod executor_loss;
mod local_spawn;
#[cfg(feature = "tokio")]
mod native_control;
mod scenarios;

// Each provider runs the same ownership scenarios against its native executor.
#[cfg(feature = "smol")]
mod smol_provider;
#[cfg(feature = "tokio")]
mod tokio_provider;
