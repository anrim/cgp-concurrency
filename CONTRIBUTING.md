# Contributing

## Plan the change

Name the caller’s outcome, the target release, and the crate that owns the change. State the
scope and observable acceptance criteria, including what happens on failure or shutdown.
Add a crate only when the change introduces a public boundary.

Record stable contracts in [DESIGN.md](DESIGN.md) and scope, sequencing, and open questions
in [TASKS.md](TASKS.md). Add a decision record when a choice needs more rationale than fits
in either document.

## Implement one task per commit

Start the feature branch from `main`. Use `<kind>/<short-description>` with `feat`, `fix`,
`docs`, or `chore`. Work through the active release checklist in order.

Include implementation, public documentation, and focused tests in each task commit. Run
those tests, check off the task, and link its evidence in the checklist. Use an imperative
commit summary. A separately listed acceptance task gets its own commit.
[Testing strategy](TESTING.md)

For a user-visible change, add a short entry under `Unreleased` in [CHANGELOG.md](CHANGELOG.md).
Describe what callers can do and any migration they need to make.

## Verification

Rustup selects the development compiler from [rust-toolchain.toml](rust-toolchain.toml). CI
checks library compatibility separately on Rust 1.89. Install the additional verification tools with

```sh
rustup toolchain install 1.89.0 --profile minimal
rustup toolchain install nightly-2026-10-17 --profile minimal --component rustfmt
cargo install cargo-nextest --version 0.9.148 --locked
```

For CGP changes, check the provider against the published v0.8.0 traits. Verify the context,
code tag, output, error, and supported bounds through the facade. Use `cargo-cgp` for local
wiring diagnostics. [CGP knowledge base](https://github.com/contextgeneric/cgp-knowledge-base)

```sh
cargo cgp check --locked --workspace --all-features --all-targets
```

When reviewing dependencies, run `cargo update --dry-run` to see updates within the manifest
requirements. To check direct dependencies outside those ranges, use cargo-edit's
`cargo upgrade --dry-run --incompatible allow`. Review proposed updates against the workspace's
CGP target and minimum Rust version.

For a quick workspace check, run

```sh
cargo +nightly-2026-10-17 fmt --all
cargo clippy --locked --all-features --all-targets -- -D warnings
cargo nextest run --locked --workspace --all-features --no-fail-fast
```

Before review, run the full gate from the workspace root.

```sh
cargo +nightly-2026-10-17 fmt --all -- --check
cargo +1.89.0 check --locked --workspace --all-features --all-targets
cargo clippy --locked --all-features --all-targets -- -D warnings
cargo clippy --locked --no-default-features --all-targets -- -D warnings
cargo clippy --locked -p cgp-concurrency-runtime --no-default-features --lib -- -D warnings

bash scripts/check-facade-features.sh

cargo nextest run --locked --workspace --all-features --no-fail-fast
cargo nextest run --locked -p cgp-concurrency-runtime -p cgp-concurrency --no-default-features --lib
cargo nextest run --locked -p cgp-concurrency-tests --no-default-features
cargo nextest run --locked --workspace --exclude cgp-concurrency-smol --no-default-features --features cgp-concurrency-tests/tokio
cargo nextest run --locked --workspace --exclude cgp-concurrency-tokio --no-default-features --features cgp-concurrency-tests/smol
cargo test --locked -p cgp-concurrency-tests --no-default-features --features tokio,smol --benches --no-run
cargo test --locked -p cgp-concurrency-tests --all-features --benches --no-run

cargo test --locked --workspace --all-features --doc
cargo test --locked -p cgp-concurrency --no-default-features --doc
RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --all-features --no-deps
```

CI runs the feature matrix and doctests. A cross-target support claim also requires checking
the full dependency chain on the promised target. [CI workflow](.github/workflows/tests.yml)

## Review and merge

Review the task against its acceptance criteria. Identify the regression each test would catch.
When an assertion is ambiguous, try the fault in a temporary copy. Fix coverage gaps in the
task under review. Record optional refactors separately and measure performance concerns.

Push reviewed commits to the same branch name on `origin`. Verify that the SHA returned by
`git ls-remote --heads origin refs/heads/feat/typed-join` matches `git rev-parse HEAD`,
substituting the branch being reviewed. If a rebase changed the commit IDs, use `git range-diff`
to compare the reviewed series with the series being pushed.

Open a pull request against `main` with the outcome, risks, and verification results. Hosted CI
runs on pull requests and pushes to `main`. When reporting completion, distinguish local results
from hosted checks on the reviewed commit. Merge after required checks pass and review comments
are resolved. Preserve the separate task commits when merging the feature branch.

## Release

1. Once the planned features have merged and the release is approved, open a release PR
   against `main`. Set the workspace and internal dependency versions, update the lockfile,
   and move the included `Unreleased` entries under `vX.Y.Z — YYYY-MM-DD`. Keep
   `Unreleased` for subsequent changes.
2. Check the [release criteria](TASKS.md), run the full verification gate, and verify the
   package contents and generated documentation.
3. Merge the release PR. After CI passes on its merge commit, create the signed
   `vX.Y.Z` tag on that exact SHA.
4. Publish the portable runtime from the tag, followed by the providers and then the facade.
   Use the dated changelog entry for the release notes and verify the published crates and docs.
