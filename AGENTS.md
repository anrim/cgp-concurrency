# AGENTS.md

## Orient first

Read [the design](DESIGN.md) and the active release in [TASKS.md](TASKS.md).
For feature PRs, follow the [acceptance summary guidance](CONTRIBUTING.md#acceptance-summary-for-feature-prs).

This workspace targets CGP v0.8.0 and versions itself independently. Do not describe manifest
pre-release suffixes in prose.

## Ownership

- Put portable task-lifecycle components in `crates/rtes/cgp-concurrency-runtime`.
  Reuse runtime selection from the published CGP `cgp-runtime` dependency.
- Put reusable extensions to upstream CGP handlers in `cgp-handler-extra`. Keep this
  crate usable without concurrency. Consider general providers for upstream `cgp-handler`.
- Put concurrent branch scheduling, limits, result ordering and task cleanup in
  `cgp-concurrency`. The facade can depend on `cgp-handler-extra` and re-export shared adapters.
- Put Tokio and Smol mechanics only in their provider crates.
- Keep the facade source `no_std`; provider crates may require `std`. Do not claim cross-target
  support until the CGP dependency chain and a bare-metal target check both pass.
- Do not introduce blanket `Send + Sync` bounds. Recover Send on the operations that cross threads.
- Do not expose a detached-task operation unless a later release explicitly designs one.

Document public concurrency components in this workspace and exercise them through the facade.

## Cleanup reviews

On a cleanup request, review the full task diff against its acceptance criteria. Before editing,
identify a defect, a coverage gap, or a concrete maintenance cost. Fix related findings together.
Revisit a prior decision only with new evidence.

When the criteria are met, required checks pass, and no actionable findings remain, report the
task ready and stop. A review can end with zero edits. Start the next task only when requested.

## Commands

```sh
cargo +nightly-2026-10-17 fmt --all
cargo +1.89.0 check --locked --workspace --all-features --all-targets
cargo clippy --locked --all-features --all-targets -- -D warnings
cargo clippy --locked --no-default-features --all-targets -- -D warnings
cargo nextest run --locked --workspace --all-features --no-fail-fast
RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --all-features --no-deps
```

Also check the facade with no runtime, Tokio only, Smol only, and both runtime features. Lifecycle
tests must be deterministic: use controlled futures, barriers, and atomics rather than sleeps.
