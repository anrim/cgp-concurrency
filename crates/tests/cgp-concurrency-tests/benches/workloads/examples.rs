//! Exercise the actual example pipelines without exposing their private helpers as library APIs.

// Cargo also compiles the examples' test modules for these harness-free benchmarks.
#![allow(
    dead_code,
    unused_imports,
    reason = "The example mains and test helpers are unused here"
)]

use super::{LIMIT, Measure};

mod zip {
    include!("../../../../main/cgp-concurrency/examples/zip/main.rs");

    pub fn run(m: &mut impl super::Measure, n: usize) {
        let app = App {
            map_limit: super::LIMIT,
        };
        m.run(
            "Zip",
            || {
                let pairs = std::iter::repeat_n("api", n).zip(std::iter::repeat(443));
                CollectMap::<Endpoint>::compute_async(&app, PhantomData::<()>, stream::iter(pairs))
            },
            |endpoints| {
                assert_eq!(endpoints.len(), n);
                assert!(endpoints.iter().all(|r| r.as_deref() == Ok("api:443")));
            },
        );
    }
}

mod flat_map {
    include!("../../../../main/cgp-concurrency/examples/flat_map/main.rs");

    pub fn run(m: &mut impl super::Measure, n: usize) {
        let app = App {
            map_limit: super::LIMIT,
        };
        m.run(
            "FlatMap",
            || {
                let logs = (0..n).map(|_| ready(Ok("a\nb\nc")));
                Logs::handle(&app, PhantomData, stream::iter(logs))
            },
            |lines| {
                assert!(
                    lines
                        .unwrap()
                        .into_iter()
                        .eq([Ok("a"), Ok("b"), Ok("c")].into_iter().cycle().take(3 * n))
                )
            },
        );
    }
}

mod partition {
    include!("../../../../main/cgp-concurrency/examples/partition/main.rs");

    pub fn run(m: &mut impl super::Measure, n: usize) {
        let app = App {
            map_limit: super::LIMIT,
        };
        m.run(
            "Partition",
            || async {
                let inputs = (0..n)
                    .map(|i| Source(if i % 3 == 0 { "a.md" } else { "b.svg" }))
                    .collect();
                partition::<IsMarkdown, _>(&app, inputs).await
            },
            |groups| {
                assert!(groups.failures.is_empty());
                assert_eq!(groups.matches.len(), n.div_ceil(3));
                assert_eq!(groups.others.len(), n - groups.matches.len());
                assert!(groups.matches.iter().all(|item| item.0 == "a.md"));
                assert!(groups.others.iter().all(|item| item.0 == "b.svg"));
            },
        );
    }
}

mod for_each {
    include!("../../../../main/cgp-concurrency/examples/for_each/main.rs");

    pub fn run(m: &mut impl super::Measure, n: usize) {
        let (tx, rx) = bounded(n);
        let (closed, disconnected) = bounded(1);
        drop(disconnected);
        let app = App {
            map_limit: super::LIMIT,
        };
        assert_eq!(
            block_on(notify_all(&app, stream::iter([&tx, &closed]))),
            [(1, "closed inbox")]
        );
        assert_eq!(rx.try_recv(), Ok("published"));
        m.run(
            "ForEach one error",
            || {
                let inputs = (0..n).map(|i| if i == 0 { &closed } else { &tx });
                notify_all(&app, stream::iter(inputs))
            },
            |errors| {
                assert_eq!(errors, [(0, "closed inbox")]);
                assert_eq!(rx.len(), n - 1);
                while rx.try_recv().is_ok() {}
            },
        );
        m.run(
            "ForEach all errors",
            || notify_all(&app, stream::iter(std::iter::repeat_n(&closed, n))),
            |errors| {
                assert!(errors.into_iter().eq((0..n).map(|i| (i, "closed inbox"))));
            },
        );
    }
}

pub fn run(m: &mut impl Measure, n: usize) {
    zip::run(m, n);
    flat_map::run(m, n);
    partition::run(m, n);
    for_each::run(m, n);
}
