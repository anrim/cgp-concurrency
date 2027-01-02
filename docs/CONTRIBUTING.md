# Contributing

[Plan a change](#features-and-fixes) · [Link requirements](#linking-requirements) ·
[Check compatibility](#forward-compatibility-review) · [Verify](#verification-and-validation) ·
[Review](#final-independent-review) · [Approve](#merge-approval) · [Release](#release)

## Features and fixes

**One feature, one branch, one PR. One commit per task.**

### Define the outcome

During grooming, name the release workflow, features and tasks in the
[roadmap](ROADMAP.md#feature-outcomes). Keep distinct features separate
even when they depend on each other. Revisit scope changes in grooming
and update the roadmap before implementing them.

1. Try the smallest caller against the current API, including generic
   composition. Repeat after prerequisites land. Keep a task only for a
   missing outcome. Fold setup, failures, docs and regression checks into
   that task. If a prerequisite already delivers it, move the checks there
   and preserve the links.
2. Write each [need](REQUIREMENTS.md#user-needs-and-requirements) as a
   caller goal in workflow order. Give one acceptance scenario with a
   condition and observable outcome. Give each independent promise a
   unique name, FR or NFR type and expected behavior.
3. Identify the execution modes that can change the outcome. Settle
   ambiguities in the requirement and test them in the same feature.
   For competing events, specify the winner and item owner in both orders.
   For a limit, specify workload, baseline and bound.
4. Put decisions in [design](DESIGN.md#composing-concurrent-handlers),
   checks in [testing](TESTING.md#testing) and [link them by ID](#linking-requirements)
   in the [matrix](TRACEABILITY.md#requirements-traceability). Complete a
   [forward compatibility review](#forward-compatibility-review).
   Add a crate only for a new public boundary.

### Deliver the change

1. Fetch `origin`. Start a short-lived branch from `origin/main` using `feat/`, `fix/`,
   `docs/` or `chore/`. For a dependency on an open PR, branch from its
   tip and rebase onto `origin/main` after it merges.
2. Follow the checklist in order. Use an imperative commit subject.
   Add caller-visible changes, migrations and provider bindings to
   [Unreleased](../CHANGELOG.md#changelog), creating it with the first
   entry. Keep requirement IDs in the matrix. Reserve dates and version bumps for the release PR.
3. Check scope and the one-to-one task and commit mapping. Complete
   [verification and validation](#verification-and-validation), then
   [review the full branch independently](#final-independent-review)
   before pushing or opening a PR.
4. Push with `git push -u origin HEAD`. Open a PR against `main`.
   Keep the description short. Explain the change and its value in plain language.
   Include a small example when useful. Link the feature and tasks.
   Report checks and risks. If an issue tracks the work, keep discussion
   there and [link the PR](https://docs.github.com/en/issues/tracking-your-work-with-issues/using-issues/linking-a-pull-request-to-an-issue).
   A [milestone](https://docs.github.com/en/issues/using-labels-and-milestones-to-track-work/about-milestones)
   can group release work.
5. Resolve comments and fold fixes into the affected commits. After a
   rebase, compare the series with `git range-diff` and push with
   `--force-with-lease`. Obtain [merge approval](#merge-approval), merge
   with a merge commit to preserve task history, then delete the branch.

## Merge approval

For every PR, wait for CI to pass on the final commit. Then present the
following to [`@anrim`](https://github.com/anrim) for review.

- The exact PR title and full description.
- The code review findings and how each was addressed. Say explicitly
  if the review found no issues.
- The reviewed commit SHA and CI results, including any skipped checks.

**Wait for `@anrim` to review these details and explicitly approve the merge.**
If the title, description or PR head changes, present the updates and
obtain fresh approval before merging.

## Linking requirements

Use Pandoc’s generated heading ID when it matches the intended link.
Preserve existing fragments with explicit IDs when renaming headings.
Check suffixes on duplicate headings and retain semantic classes such
as `### Pipeline {.traceability}`.

Keep the same topic order in [requirements](REQUIREMENTS.md#user-needs),
the matrix and caller coverage. Put the need ID on the heading and the
requirement ID on its row label. Set `satisfies` to the original need ID.

- Heading — `### Read results as they become ready {#need-live-results .need}`
- Row label — `[Resume an interrupted stream read]{#req-stream-resume .requirement satisfies="need-live-results"}`
- Matrix row link — `[Resume an interrupted stream read](REQUIREMENTS.md#req-stream-resume)`

Use one [matrix section](TRACEABILITY.md#live-results) with class
`.traceability` per need. Link the need by ID and give its acceptance
workflow link the title `Validates`. Keep one row per requirement in the
same order as the requirements table.

| Column | What to link |
| --- | --- |
| Requirement | The exact name and ID of the `.requirement` that satisfies this section’s `.need`. |
| Design | Use `Realizes` for the `.design` rule that explains the behavior. |
| Task or implementation | Use `Addresses` for each open roadmap `.task` and `Implements` for existing code. Put the task ID on the label beside the checkbox. |
| Verification | Use `Verifies` for focused tests, measurements, reviews or a `.verification` section. Include open checks. |
| Status | Use the [matrix legend](TRACEABILITY.md#requirements-traceability). Keep workflow validation gaps beside the workflow link. |

Mark acceptance scenarios in the testing guide with `.validation`. Use both
`.verification` and `.validation` when the target covers both. Link back to
the matrix section from the feature or workflow.

At release time, link the version in the matrix to the feature heading in
the [changelog](../CHANGELOG.md#changelog). Use `Addresses` beside the need
and `Delivers` beside the implementation in each affected row. Keep earlier
versions when a later release changes the same behavior. For example, the
[queue rows](TRACEABILITY.md#stream-queue) link to the pipeline example.
Use descriptive headings so that future entries keep the links stable.

Write the relationship once, in the link title. For example, use `[Drain]`
in the table and define `[Drain]: DESIGN.md#reading-and-waiting "Realizes"`.
The [Pandoc filter](../scripts/traceability.lua) adds the lowercase class
`.realizes` to each rendered link. Inline links follow the same rule.

### Check both directions

- **From a need**, check each requirement ID appears once in its matrix
  section and `satisfies` names that need. Follow the design, task and
  verification links. Record missing behavior or checks in the row.
- **From a task**, find its ID under every affected requirement, including
  backlog work. Add missing requirements and planned checks. Mark
  unscheduled work `Planned`. On retirement, replace task links with code
  links and retain open checks.

### Check the rendered links

Use Pandoc attributes in lists and tables. Include fragments even for
guide titles. GitHub may show raw attributes and miss custom fragments.
`--file-scope` prefixes IDs and rewrites links between guides.
`rebase_relative_paths` resolves examples from the root changelog.

From `docs/`, check both renders. Every local fragment must resolve once.
Each relationship link must retain its title and matching lowercase class.

- Individual guide — `pandoc --lua-filter=../scripts/traceability.lua TRACEABILITY.md -t html5`
- Combined guides — `pandoc -f markdown+rebase_relative_paths --lua-filter=../scripts/traceability.lua --file-scope REQUIREMENTS.md TRACEABILITY.md DESIGN.md ROADMAP.md TESTING.md CONTRIBUTING.md ../CHANGELOG.md -t html5`

## Forward compatibility review

Read the **next two roadmap features** before settling a public API and
again before opening the PR. Sketch one caller per feature and identify
what could force it to change. For each new concurrency feature, answer
these questions and test each observable promise in the introducing feature.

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
  Link the design decision, task and supporting evidence in the matrix. Summarize any
  remaining compatibility risk in the PR. Leave implementation of later features
  with their roadmap tasks.

The composable concurrency review traces [one pipeline across executor bindings](DESIGN.md#design-goals)
and checks how [handler extensions compose with concurrency](DESIGN.md#planned-packages).
It also exercises a [borrowed predicate](DESIGN.md#borrowing-errors-and-worker-boundaries)
and distinguishes [queue capacity from retained results](DESIGN.md#extending-beyond-finite-batches).

## Verification and validation

[Validate](TESTING.md#validation) the whole acceptance scenario.
[Verify](TESTING.md#verification) each requirement separately. Update
[caller coverage](TESTING.md#caller-coverage) and link evidence in each
matrix row. Record the command, configuration, commit and result per
mode on the PR. Explain exclusions. Use commit permalinks for evidence
that must survive file moves. A link alone leaves the check open.

Before review, run [local checks](TESTING.md#local-checks-and-ci) with the
[CI commands and versions](../.github/workflows/tests.yml) for formatting,
linting, compiler and runtime compatibility, tests, benchmark builds and
docs. Apply the [definition of done](TESTING.md#definition-of-done) before
retiring the checklist.

## Final independent review

Review the full diff against the target branch in a separate pass after
implementation. Start with the caller’s workflow and the [six caller
questions](#forward-compatibility-review). Predict the observable outcomes
before reading the tests. Try to break those predictions through the public
API, including combinations the task checklist omits.

| Check | What to try |
| --- | --- |
| Adversarial lifecycle testing | Gate admission, execution, delivery and release. Interrupt a read or wait, cancel or drop the owner at each boundary, including during a poll. Check which item stays unread, which work stops and when capacity returns. |
| Public API parity | Run the same workflow through each public entry point and the underlying primitive. Compare results, progress, cleanup and access to the final outcome. Check that callers can see any intentional differences in the API docs. |
| Independent configuration | Give adjacent stages different limits. Swap them, then change just the queue capacity. Count reads, starts, retained results and refills to catch a setting applied to the wrong stage. |
| Composition | Repeat and nest compatible combinators. Try them before and after the changed stage across executor bindings. Check types, tags, ownership, lazy attachment, drain and drop. |
| Failure propagation | Compare clean completion, an item error, a stage failure, a task panic and cancellation after a delivered item. Trigger competing causes in both orders. Check what each caller receives and whether a partial result can look complete. |

Use deterministic gates and counters. Record the reviewed commit, the cases
tried, any exclusions and the observed results for the PR. For each defect,
add a regression that fails before the fix, fold it into the affected task
and repeat the relevant checks on the final diff. Record remaining gaps in
the [matrix](TRACEABILITY.md#requirements-traceability).

## Release

1. When `main` meets the [release criteria](TESTING.md#definition-of-done), fetch `origin` and create
   `release/vX.Y.Z` from `origin/main`. Keep next-version work on its feature branches until
   the signed tag is pushed. Rebase any such branch that predates the release onto updated
   `origin/main` before merging it.
2. In one `Release vX.Y.Z` commit, bump the workspace and internal dependency versions,
   update `Cargo.lock`, and move the `Unreleased` entries under `vX.Y.Z — YYYY-MM-DD`.
   Remove the empty heading. Keep outstanding work on the roadmap and use the dated
   changelog for the shipped caller outcomes. Add the [matrix release links](#linking-requirements)
   and check that each version opens the correct entry in both renders.
3. Push the release branch and open a draft PR against `main`. Build each publishable crate
   from its archive and check the generated docs. Include the
   [handler package](TESTING.md#handler-extension-checks). Mark the PR ready for review
   and obtain [merge approval](#merge-approval) before merging.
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
   `cgp-handler-extra` and the portable runtime
   before the facade. Publish the runtime providers after the portable runtime.
   Publish the facade and `cgp-graph-macros` before `cgp-graph`. The graph
   crate uses the macro helper in every build and the facade with `execution`.
   Wait for dependencies to appear in the registry
   before publishing their consumers. Verify the published crates and docs.
   Ship corrections in a new release.
6. Publish a GitHub release for the signed tag. Check for an existing release
   or draft first. Use only the matching [changelog](../CHANGELOG.md#changelog)
   entry, from just below `## vX.Y.Z — YYYY-MM-DD` to the next version heading.
   Keep subheadings and examples. Replace relative links with GitHub URLs for
   the files at that tag. Save the notes in a temporary Markdown file and set
   `notes` to its path.

   If the release is missing, create it and verify the published notes and links.
   For older versions, add `--latest=false` to `gh release create` to keep the
   current release marked as latest.

   ```sh
   gh release create "$tag" --verify-tag --title "$tag" --notes-file "$notes"
   gh release view "$tag" --web
   ```
