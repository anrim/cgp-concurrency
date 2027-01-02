## Outcome

Explain what callers can do and why it matters. Add a short example if useful.
Link the [feature and tasks](../docs/ROADMAP.md), [requirements](../docs/REQUIREMENTS.md),
[matrix section](../docs/TRACEABILITY.md) and any tracking issue.

## Boundary and risk

- Owning crate or provider
- Main risk to ownership, ordering, capacity or compatibility
- Excluded work

## Verification and validation

Link the checks and caller workflow. On the PR, record the command,
commit, configuration and observed result per mode. Explain exclusions.

- [ ] Formatting and Clippy pass for the configurations in `.github/workflows/tests.yml`.
- [ ] Facade builds with neither, Tokio, Smol, and both runtime features.
- [ ] Relevant shared conformance and documentation tests pass.
- [ ] Tests control task progress explicitly. Timeouts only detect stalls.
- [ ] Public docs and the `Unreleased` changelog cover any user-visible changes.
