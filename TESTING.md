# Testing plan

We plan tests for both functional and non-functional requirements. **Verification** checks
whether the software meets a stated requirement. **Validation** checks whether it meets the
underlying need in a representative workflow or workload. Record the evidence alongside the
requirement in the release plan. [Release requirements](TASKS.md)

## Verification

Write requirements so the team can tell whether they have been met.

- **Functional requirements** specify what the software does. Describe the input or event and
  the expected behavior. For example, when a mapped handler fails, its error occupies the
  corresponding input slot and the remaining jobs can still finish.
- **Non-functional requirements** specify constraints such as compatibility, memory use, or
  throughput. State the conditions and the pass criterion. Verify compiler compatibility by
  building with the minimum supported Rust version. For a memory budget, specify the batch
  size, executor, and limit on peak live bytes per child, then measure that workload.

Choose the smallest check that would catch a plausible regression. When a requirement needs
human judgment, state what the reviewer should examine and record the finding. To check an
assertion’s sensitivity, try the suspected fault in a temporary checkout. For concurrency,
use controlled futures, channels, or barriers to arrange the order of events. To verify a
wakeup, observe `Pending`, release the gate, and require a wake before polling again.

| Test | Where and how |
| --- | --- |
| Unit | Use Rust `#[test]` in the owning module. Drive portable futures with `futures-lite` and keep executor-specific regressions in the adapter crate. |
| Facade integration | Exercise public wiring, types, and lifecycle behavior in the feature’s integration target in `cgp-concurrency-tests`. Use `async-channel` gates to control progress. |
| Release acceptance | Put caller-visible release scenarios in the downstream crate’s `tests/acceptance/` directory and register them in its `main.rs`. [Acceptance suite](crates/tests/cgp-concurrency-tests/tests/acceptance) |
| Provider contract | Run shared assertions on the supported Tokio and Smol executors. Exercise a replacement provider when the requirement promises custom wiring. [Shared scenarios](crates/tests/cgp-concurrency-tests/tests/task_ownership/scenarios.rs) |
| Property | Compare outcomes with an independent rule in the owning unit or integration test. Enumerate small case sets. Consider `proptest` as a dev-dependency when generated inputs and shrinking would improve coverage. [Proptest](https://github.com/proptest-rs/proptest) |
| Doctest | Use rustdoc to compile and run public examples. Pair a `compile_fail` example with a supported use to check a type restriction. |
| Benchmark | Use Criterion for elapsed time and throughput, `cpu-time` for process CPU, and `mod-alloc` for allocations. Compare revisions on the same workload and executor, measuring time and heap use separately. [Benchmark guide](crates/tests/cgp-concurrency-tests/benches/README.md) |

## Validation

Keep the end-to-end workflow and its expected result together in one runnable file in
`crates/main/cgp-concurrency/examples/`. Exercise the public facade and assert the outcome a
caller cares about. Embed that file with `include_str!` in a runnable Rust block on the
relevant API. Callers can run it with `cargo run --example`, and CI exercises the same code
with `cargo test --doc`. [Map doctest wiring](crates/main/cgp-concurrency/src/map.rs) · [Release examples and commands](README.md#run-the-examples)

Have an intended caller try the example or their downstream application when possible. Record
what they tried, whether they could use the result, and any unmet need. Identify whether the
observation came from a local run or from caller feedback. For a resource or performance
target, use a representative workload to judge whether the agreed limit meets the application’s need.

For bounded map, an acceptance test checks that a failed job frees a slot while an earlier
job is still pending. To validate the workflow, run the three-log example and ask a runner
author to identify the log to retry while keeping the two successful results. If the report
doesn’t give them enough information, revisit the requirement. [Acceptance test](crates/tests/cgp-concurrency-tests/tests/acceptance/map_collections.rs) · [Caller example](crates/main/cgp-concurrency/examples/map_collections.rs)

For a supported CLI, try the command as a user would. Once the expected behavior is agreed,
use `assert_cmd` in the CLI crate’s integration tests to check the exit status and relevant
output. [assert_cmd](https://docs.rs/assert_cmd/latest/assert_cmd/)

## Local checks and CI

From the workspace root, run the affected target during development. For bounded map, these
commands run the portable acceptance suite and the caller example respectively.

```sh
cargo nextest run --locked -p cgp-concurrency-tests --no-default-features --test acceptance
cargo run --locked -p cgp-concurrency --example map_collections
```

Nextest runs unit and integration tests in isolated processes. Its timeout bounds a stalled
concurrency test. To run the remaining workspace tests separately, use
`cargo nextest run --locked --workspace --all-features -E 'not binary(=acceptance)'`.
Run doctests with `cargo test --doc` and benchmarks locally with `cargo bench`. [Nextest configuration](.config/nextest.toml)

Before review, run the workflow’s checks from the workspace root with its tool versions and
environment settings. Rustup selects the development compiler from the pinned toolchain.
Linux CI runs on PRs and pushes to `main`. [CI workflow](.github/workflows/tests.yml) · [Rust toolchain](rust-toolchain.toml)

For CGP changes, also check provider wiring locally with
`cargo cgp check --locked --workspace --all-features --all-targets`. [CGP knowledge base](https://github.com/contextgeneric/cgp-knowledge-base)

For dependency updates, check compatibility with the CGP target and minimum Rust version.
`cargo update --dry-run` shows updates within manifest requirements. Cargo-edit’s
`cargo upgrade --dry-run --incompatible allow` shows possible requirement changes.
Verify any cross-target support claim by checking the dependency chain on that target.

## Tracing results to requirements

For each release acceptance scenario, record its nextest target and link its module-qualified
test name to the source under the relevant requirement in `TASKS.md`. For a build check or
benchmark, link the command or report and record the configuration, expected result, and
observed result. Link the validation workflow and its outcome where applicable. Keep the
references current when the evidence moves.

To find the requirement from a local or CI result, search the release plan for the test name
printed by nextest. For example, this finds the v0.4 requirement for ordered reports after an error.

```sh
rg -nF 'map_collections::refills_after_error_and_success_while_first_item_is_pending' TASKS.md
```
