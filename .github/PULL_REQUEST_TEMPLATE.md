## Outcome

Describe what a caller can now do. Link the [roadmap feature](../docs/ROADMAP.md)
and the affected [requirements](../docs/REQUIREMENTS.md) from the
[traceability matrix](../docs/TRACEABILITY.md).
If an issue tracks the work, link it here.

## Boundary and risk

- Owner: general handler extension / portable task contract / concurrency policy / Tokio / Smol
- Main lifecycle, ordering, capacity, or compatibility risk:
- Explicitly out of scope:

## Verification and validation

Link the checks and caller workflow in the same matrix section. Record the
command, commit, configuration and observed result for each applicable mode.
Explain any exclusions.

- [ ] Formatting and Clippy pass for the configurations in `.github/workflows/tests.yml`.
- [ ] Facade builds with neither, Tokio, Smol, and both runtime features.
- [ ] Relevant shared conformance and documentation tests pass.
- [ ] Tests control task progress explicitly. Timeouts only detect stalls.
- [ ] Public docs and the `Unreleased` changelog cover any user-visible changes.
