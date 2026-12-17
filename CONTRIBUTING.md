# Contributing

## Features and fixes

1. Define the caller’s expected outcome, owning crate, and acceptance criteria in
   [docs/ROADMAP.md](docs/ROADMAP.md). Record stable contracts in [DESIGN.md](docs/DESIGN.md). Add a crate only
   for a new public boundary. Include a [forward compatibility review](#forward-compatibility-review).
2. Fetch `origin` and start a short-lived `feat/<description>` or `fix/<description>` branch
   from `origin/main`. If a task depends on an open PR, branch from its tip and rebase
   onto `origin/main` after it merges. Use `docs/` or `chore/` for other changes.
3. Work through the checklist in order, one commit per task. Use an imperative subject and
   include the relevant tests and docs. Describe user-visible changes and required provider bindings
   under `Unreleased`, creating the heading with the first entry. Reserve version bumps and
   dated notes for the release PR. [Changelog](CHANGELOG.md)
4. Push with `git push -u origin HEAD` and open a PR against `main`. Keep the description
   short. Explain what changed and why it matters in plain language. Include a small example
   when it helps readers see the change in use. Link the task, report check results, and
   identify risks. If you rebase, compare the series with `git range-diff` and push with
   `--force-with-lease`.
5. Resolve review comments and wait for CI on the reviewed commit to pass. Use a merge
   commit to preserve the task history, then delete the branch.

## Forward compatibility review

Before settling a public API, read the **next two roadmap features**. Revisit the
review before opening the PR. For each feature, sketch one caller using the
proposed API and identify what would force that caller to change.

- Trace the input, output, code tag and errors across the composition. Check
  borrowing, ownership and the exact operation that needs `Send`.
- Identify who chooses execution, what each limit counts and how nested calls,
  queued results, cancellation and drop affect the caller.
- Try the uncertain boundary with a small compiling example or focused test.
  Reuse existing CGP components where they fit. Keep speculative providers private.
- Record stable contracts and extension points in [DESIGN.md](docs/DESIGN.md). Link
  evidence and deferred decisions from [docs/ROADMAP.md](docs/ROADMAP.md). Summarize any
  remaining compatibility risk in the PR. Leave implementation of later features
  with their roadmap tasks.

The composable concurrency review traces [one graph across executor bindings](docs/DESIGN.md#design-goals)
and checks how [handler extensions compose with concurrency](docs/DESIGN.md#planned-packages).
It also exercises a [borrowed predicate](docs/DESIGN.md#borrowing-errors-and-worker-boundaries)
and distinguishes [queue capacity from retained results](docs/DESIGN.md#extending-beyond-finite-batches).

## Verification and validation

Verify acceptance criteria with focused tests, measurements, or review. Validate caller-facing changes
in a representative workflow. Link the results in `docs/ROADMAP.md` before checking off the task.
[Verification](docs/TESTING.md#verification) · [Validation](docs/TESTING.md#validation)

Before review, run the CI checks locally for formatting, linting, compiler and runtime
compatibility, tests, benchmark builds, and documentation.
[Local checks](docs/TESTING.md#local-checks-and-ci) · [CI commands and tool versions](.github/workflows/tests.yml)

## Release

1. When `main` meets the [release criteria](docs/ROADMAP.md), fetch `origin` and create
   `release/vX.Y.Z` from `origin/main`. Keep next-version work on its feature branches until
   the signed tag is pushed. Rebase any such branch that predates the release onto updated
   `origin/main` before merging it.
2. In one `Release vX.Y.Z` commit, bump the workspace and internal dependency versions,
   update `Cargo.lock`, and move the `Unreleased` entries under `vX.Y.Z — YYYY-MM-DD`.
   Remove the empty heading.
3. Push the release branch and open a draft PR against `main`. Build each publishable crate
   from its archive and check the generated docs. Include the
   [handler package](docs/TESTING.md#handler-extension-checks). Mark the PR ready for review and merge
   after approval and passing CI on the final PR head.
4. Wait for CI to pass on the release PR’s **merge commit** on `main`. Set `pr` to that PR’s
   number and `tag` to its `vX.Y.Z` version. Create and verify the signed tag on that SHA.

   ```sh
   git fetch origin main
   merge_sha=$(gh pr view "$pr" --json mergeCommit --jq '.mergeCommit.oid')
   git merge-base --is-ancestor "$merge_sha" origin/main &&
     git tag -s "$tag" "$merge_sha" -m "Release $tag" &&
     git verify-tag "$tag" &&
     git push origin "refs/tags/$tag"
   ```

5. Check out the signed tag with `git switch --detach "$tag"`. Publish
   `cgp-handler-extra`, the portable runtime and `cgp-concurrency-macros`
   before the facade. Publish the runtime providers after the portable runtime.
   Publish the facade last. Wait for dependencies to appear in the registry
   before publishing their consumers.
   Use the dated changelog as the release notes and
   verify the published crates and docs. Ship corrections in a new release.
