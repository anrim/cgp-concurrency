extern crate cgp_core as cgp;

#[cfg(any(feature = "tokio", feature = "smol"))]
mod blocking;
#[path = "../support/map_collections.rs"]
mod fixture;
mod map_collections;
