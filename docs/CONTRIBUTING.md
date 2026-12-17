# Contributing

## Features and fixes

1. In the [roadmap](ROADMAP.md), name the workflow a release enables, the capability
   each feature adds and the smallest observable outcome each task delivers. Give a
   condition and expected result for each task. Compare the proposed outcome with
   what a caller can already do. Fold setup, failure handling and regression checks
   into the change that needs them.
   In the [requirements](REQUIREMENTS.md), use the caller’s need as the heading. Give one
   acceptance scenario with a condition and an observable outcome. Give each FR or NFR
   its own row with a unique name, type and expected behavior. Split outcomes that can fail
   independently, even when one test exercises both. Order needs by the caller’s workflow.
   Keep decisions in the [design](DESIGN.md), checks and evidence in the
   [testing guide](TESTING.md) and release plans in the roadmap. Link from
   those documents and the changelog back to the need or requirement.
   Use the scenario to decide which execution modes could change the answer.
   If the wording permits different outcomes that matter to the caller,
   settle the difference in the requirement and exercise it in the same feature.
   When events compete, say which outcome wins and who keeps the item. Exercise
   both orders. For a resource or responsiveness limit, specify the workload,
   comparison baseline and observable bound.
   [Link the documents by ID](#linking-requirements) so wording changes preserve the trace.
   Add a crate only for a new public
   boundary. Include a [forward compatibility review](#forward-compatibility-review).
   If the feature has a GitHub issue, use it for the discussion and link the implementing PR.
   A release milestone can group related issues and PRs. [GitHub issue links](https://docs.github.com/en/issues/tracking-your-work-with-issues/using-issues/linking-a-pull-request-to-an-issue) · [Milestones](https://docs.github.com/en/issues/using-labels-and-milestones-to-track-work/about-milestones)
2. Fetch `origin` and start a short-lived `feat/<description>` or `fix/<description>` branch
   from `origin/main`. If a task depends on an open PR, branch from its tip and rebase
   onto `origin/main` after it merges. Use `docs/` or `chore/` for other changes.
3. Work through the checklist in order, one commit per task. Use an imperative subject and
   include the relevant tests and docs. Describe user-visible changes and required provider bindings
   under `Unreleased`, linking the affected requirement under its user need. Create the heading with the first entry. Reserve version bumps and
   dated notes for the release PR. [Changelog](../CHANGELOG.md)
4. Push with `git push -u origin HEAD` and open a PR against `main`. Keep the description
   short. Explain what changed and why it matters in plain language. Include a small example
   when it helps readers see the change in use. Link the task, report check results, and
   identify risks. If you rebase, compare the series with `git range-diff` and push with
   `--force-with-lease`.
5. Resolve review comments and wait for CI on the reviewed commit to pass. Use a merge
   commit to preserve the task history, then delete the branch.

## Linking requirements

Edit [REQUIREMENTS.md](REQUIREMENTS.md) directly. Give each need a stable
Pandoc ID on its heading and each requirement a stable ID on its name in the
table. Keep IDs when rewording either one. The row’s `satisfies` attribute
names the need it belongs to.

- Heading — `### Read results as they become ready {#need-live-results .need}`
- Row label — `[Resume an interrupted stream read]{#req-stream-resume .requirement satisfies="need-live-results"}`
- Test link — `[Resume an interrupted stream read](REQUIREMENTS.md#req-stream-resume "Verifies")`

Use the link title to say how the documents relate. Design rules realize
requirements, tests verify requirements and acceptance scenarios validate
needs. Link each decision and check directly to the applicable rows. A planned
check remains open until it has passing evidence. The roadmap addresses needs
or requirements and the changelog records what a release delivers.

Pandoc renders these IDs as anchors. GitHub shows the attributes as text
and does not resolve the custom fragments. To inspect a linked pair without
writing files, run `cd docs && pandoc --file-scope REQUIREMENTS.md TESTING.md -t html5`.

## Forward compatibility review

Before settling a public API, read the **next two roadmap features**. Revisit the
review before opening the PR. For each feature, sketch one caller using the
proposed API and identify what would force that caller to change.

For every new concurrency feature, answer these six questions from the
caller's perspective. Put each observable promise in the requirements and
check it with the feature that introduces it.

| Question | What to establish |
| --- | --- |
| Who owns the work? | When ownership transfers and who keeps, returns or releases each item. |
| What is bounded? | What uses each limit, including nested work and retained results, and when capacity returns. |
| What order is guaranteed? | Which items can be admitted, started, finished and delivered out of order. |
| What happens on failure? | Which error reaches the caller, which work can continue and what can be recovered. |
| What happens at shutdown? | What drains or stops on normal closure, explicit cancellation and owner drop. |
| What can the caller observe? | How to tell that work is progressing, get the final outcome and confirm cleanup. |

- Trace the input, output, code tag and errors across the composition. Check
  who chooses execution, what can be borrowed and the exact operation that needs `Send`.
- Try the uncertain boundary with a small compiling example or focused test.
  Reuse existing CGP components where they fit. Keep speculative providers private.
- Keep proposed work and its acceptance tasks in the [roadmap](ROADMAP.md#release-roadmap).
  Link the relevant design decision and supporting evidence from the task. Summarize any
  remaining compatibility risk in the PR. Leave implementation of later features
  with their roadmap tasks.

The composable concurrency review traces [one graph across executor bindings](DESIGN.md#design-goals)
and checks how [handler extensions compose with concurrency](DESIGN.md#planned-packages).
It also exercises a [borrowed predicate](DESIGN.md#borrowing-errors-and-worker-boundaries)
and distinguishes [queue capacity from retained results](DESIGN.md#extending-beyond-finite-batches).

## Verification and validation

Validate the user need by running its acceptance scenario and observing the caller’s outcome.
Verify each functional or non-functional requirement with a focused test, measurement or review.
Link the results to the user need and requirements in the [coverage guide](TESTING.md#caller-coverage). In the PR, record what ran,
the commit and the observed result. Use commit permalinks for evidence that must remain
readable after a test moves or a completed roadmap task is retired. When a feature lands, update
the evidence and retire the completed roadmap checklist. Preserve the need and requirement IDs.
[Verification](TESTING.md#verification) · [Validation](TESTING.md#validation)

Before review, run the CI checks locally for formatting, linting, compiler and runtime
compatibility, tests, benchmark builds, and documentation.
[Local checks](TESTING.md#local-checks-and-ci) · [CI commands and tool versions](../.github/workflows/tests.yml)

## Release

1. When `main` meets the [release criteria](ROADMAP.md), fetch `origin` and create
   `release/vX.Y.Z` from `origin/main`. Keep next-version work on its feature branches until
   the signed tag is pushed. Rebase any such branch that predates the release onto updated
   `origin/main` before merging it.
2. In one `Release vX.Y.Z` commit, bump the workspace and internal dependency versions,
   update `Cargo.lock`, and move the `Unreleased` entries under `vX.Y.Z — YYYY-MM-DD`.
   Remove the empty heading. Keep outstanding work on the roadmap and use the dated
   changelog for the shipped caller outcomes.
3. Push the release branch and open a draft PR against `main`. Build each publishable crate
   from its archive and check the generated docs. Include the
   [handler package](TESTING.md#handler-extension-checks). Mark the PR ready for review and merge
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
