//! Independent fixtures for keyed partitions and future worker affinity.
//! (UTF-8 key, count, seed, expected index)
pub const ASSIGNMENTS: [(&str, usize, u64, usize); 9] = [
    ("", 7, 0, 5),
    ("article", 7, 0, 3),
    ("article", 7, 11, 0),
    ("article", 7, 0x8000_0000_0000_000b, 4),
    ("å", 7, 11, 6),
    ("a\u{30a}", 7, 11, 3),
    ("article", 1, 22, 0),
    ("article", 3, 11, 2),
    ("article", 3, 22, 1),
];
