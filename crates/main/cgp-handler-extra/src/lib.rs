#![no_std]
#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

extern crate cgp_core as cgp;

mod accumulate;
pub mod borrowed;
mod branch;
mod keep;
mod match_handlers;
mod search;
pub mod stream;
mod validate;

pub use accumulate::{Fold, Reduce, StreamInput};
pub use branch::BranchHandlers;
pub use keep::Keep;
pub use match_handlers::{Case, MatchHandlers, Wildcard};
pub use search::{All, Any, Find};
pub use stream::StreamPipeline;
pub use validate::Validate;
