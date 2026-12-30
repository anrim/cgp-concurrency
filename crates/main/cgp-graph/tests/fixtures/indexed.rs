use cgp::field::types::Index;
use cgp::prelude::*;
use cgp_graph::cgp_index;

macro_rules! nodes {
    ($name:ident, $($n:literal),+) => {
        #[cgp_index]
        pub type $name = Product![$(Index<$n>),+];
    };
}

nodes!(Small, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
// The first two keys of Small are the last two keys of Large.
nodes!(
    Large, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25,
    26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49,
    50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 0, 1
);
