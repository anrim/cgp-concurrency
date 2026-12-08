#![no_std]
#![forbid(unsafe_code)]
#![doc = include_str!("../README.md")]

extern crate cgp_core as cgp;

mod accumulate;
mod keep;

pub use accumulate::{Fold, Reduce};
pub use keep::Keep;
