## Outcome

Describe what callers can do after this change. Link the relevant task in `TASKS.md`.

## Acceptance summary

<!-- For feature PRs, fill in the count and add one row per caller goal. See CONTRIBUTING.md. -->
**N of M use cases validated**

| Caller goal | Observable acceptance criteria | Result and evidence |
| --- | --- | --- |
| | | |

## Boundary and risk

- Owner: general handler extension / portable task contract / concurrency policy / Tokio / Smol
- Main lifecycle, ordering, capacity, or compatibility risk:
- Explicitly out of scope:

## Verification

- [ ] Formatting and Clippy pass for the configurations in `.github/workflows/tests.yml`.
- [ ] Facade builds with neither, Tokio, Smol, and both runtime features.
- [ ] Relevant shared conformance and documentation tests pass.
- [ ] Tests control task progress explicitly. Timeouts only detect stalls.
- [ ] Public docs and the `Unreleased` changelog cover any user-visible changes.
