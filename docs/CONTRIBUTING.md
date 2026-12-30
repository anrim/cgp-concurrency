# Contributing

## Features and fixes

**One feature, one branch, one PR. One commit per task.**

Settle feature boundaries during grooming, before implementation starts.
In the [roadmap](ROADMAP.md#feature-outcomes), name the workflow the release
enables, what each feature lets the caller do and which tasks belong to it.
Keep separate branches and PRs for distinct features even when they share a
workflow or depend on each other. If a boundary needs to change, revisit it
during grooming and update the roadmap before implementing the change.

1. Define the smallest observable outcome each task delivers. Give a
   condition and expected result for each task. Compare it with the current public
   API when planning and again after a prerequisite lands. Try the smallest caller
   that could already succeed, including through generic composition. Name the
   missing outcome in the task. Fold setup, failure handling and regression
   checks into the change that needs them. If a prerequisite already delivers
   the outcome, fold the checks into that task and keep its links working.
   Keep a separate task only for a distinct outcome the caller still needs.
   In the [requirements](REQUIREMENTS.md#user-needs-and-requirements), use the caller’s need as the heading. Give one
   acceptance scenario with a condition and an observable outcome. Give each FR or NFR
   its own row with a unique name, type and expected behavior. Split outcomes that can fail
   independently, even when one test exercises both. Order needs by the caller’s workflow.
   Keep decisions in the [design](DESIGN.md#composing-concurrent-handlers), checks in the
   [testing guide](TESTING.md#testing) and release plans in the roadmap. Maintain
   their links in the [traceability matrix](TRACEABILITY.md#requirements-traceability).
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
   include the relevant tests and docs. In the [changelog](../CHANGELOG.md#changelog),
   create `Unreleased` with the first entry. Summarize what changed for callers and
   any migration steps or required provider bindings. Keep requirement IDs and links
   in the [matrix](TRACEABILITY.md#requirements-traceability). Reserve version bumps
   and dated notes for the release PR.
4. Check that the branch covers only the agreed feature and that each
   task maps to exactly one commit.
   Finish [verification and validation](#verification-and-validation). Then run the
   [final independent review](#final-independent-review) on the complete branch
   before pushing or opening a PR.
5. Push with `git push -u origin HEAD` and open a PR against `main`. Keep the description
   short. Explain what changed and why it matters in plain language. Include a small example
   when it helps readers see the change in use. Link the feature and its tasks,
   report check results and identify risks. If you rebase, compare the series
   with `git range-diff` and push with `--force-with-lease`.
6. Resolve review comments and fold fixes into the affected task commits.
   Obtain [merge approval](#merge-approval). Use a merge commit to preserve
   the task history, then delete the branch.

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

Use the heading ID Pandoc generates when it matches the intended link.
Write `# User needs and requirements` for `#user-needs-and-requirements`.
Keep semantic classes, as in `## Pipeline {.traceability}`. Add an explicit
ID when the target needs a different name or a heading edit would break
an existing link. Check duplicate headings for generated suffixes.

In [REQUIREMENTS.md](REQUIREMENTS.md#user-needs), put the need ID on the
heading and the requirement ID on its table label. The `satisfies`
attribute names the need by its original ID.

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

When adding or moving a row, check that its ID occurs once in the matrix
and that the section links to the need named by `satisfies`. Follow the
design, task and verification links. Record any missing behavior or check
in the affected row, even if the other links are complete.
Before retiring a task, replace its link with an implementation link and
preserve any outstanding checks. Keep the need and requirement IDs stable.

Check the reverse direction when adding a task, including a backlog task.
Find its ID in the matrix under every requirement it addresses. If the
caller can observe a new outcome that no row covers, add the requirement
and its planned check. Keep unscheduled work marked `Planned`.

Use Pandoc attributes for targets inside tables and lists. Include a
fragment even when linking to the top of another guide. With
`--file-scope`, Pandoc prefixes IDs and rewrites links between included
files. Use `rebase_relative_paths` to resolve example links from the
changelog at the repository root. GitHub displays Pandoc attributes as text
and may not resolve custom fragments.

From `docs/`, check both renders. Each local fragment should resolve to
exactly one target and each relationship link should retain its title
and have the corresponding class.

- Individual guide — `pandoc --lua-filter=../scripts/traceability.lua TRACEABILITY.md -t html5`
- Combined guides — `pandoc -f markdown+rebase_relative_paths --lua-filter=../scripts/traceability.lua --file-scope REQUIREMENTS.md TRACEABILITY.md DESIGN.md ROADMAP.md TESTING.md CONTRIBUTING.md ../CHANGELOG.md -t html5`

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
  Link the design decision, task and supporting evidence in the matrix. Summarize any
  remaining compatibility risk in the PR. Leave implementation of later features
  with their roadmap tasks.

The composable concurrency review traces [one pipeline across executor bindings](DESIGN.md#design-goals)
and checks how [handler extensions compose with concurrency](DESIGN.md#planned-packages).
It also exercises a [borrowed predicate](DESIGN.md#borrowing-errors-and-worker-boundaries)
and distinguishes [queue capacity from retained results](DESIGN.md#extending-beyond-finite-batches).

## Verification and validation

Validate the user need by running its acceptance scenario and observing the caller’s outcome.
Verify each functional or non-functional requirement with a focused test, measurement or review.
Update [caller coverage](TESTING.md#caller-coverage) with the workflow and
its execution modes. Link the evidence from each applicable matrix row.
In the PR, record the command, configuration, commit and observed result
for each mode. Explain exclusions. Use commit permalinks for evidence that
must remain readable after a test moves. A link alone leaves the check open.
Apply the [definition of done](TESTING.md#definition-of-done) before retiring the checklist.
[Verification](TESTING.md#verification) · [Validation](TESTING.md#validation)

Before review, run the CI checks locally for formatting, linting, compiler and runtime
compatibility, tests, benchmark builds, and documentation.
[Local checks](TESTING.md#local-checks-and-ci) · [CI commands and tool versions](../.github/workflows/tests.yml)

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
