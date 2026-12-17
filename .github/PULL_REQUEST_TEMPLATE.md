## Outcome

Describe what a caller can now do. Link the feature in `docs/ROADMAP.md` and the named requirement in `docs/REQUIREMENTS.md` it changes. If an issue tracks the work, link it here.

## Boundary and risk

- Owner: general handler extension / portable task contract / concurrency policy / Tokio / Smol
- Main lifecycle, ordering, capacity, or compatibility risk:
- Explicitly out of scope:

## Verification and validation

Link the check for the changed requirement and the use case it demonstrates. Record the observed result and execution mode.

- [ ] Formatting and Clippy pass for the configurations in `.github/workflows/tests.yml`.
- [ ] Facade builds with neither, Tokio, Smol, and both runtime features.
- [ ] Relevant shared conformance and documentation tests pass.
- [ ] Tests control task progress explicitly. Timeouts only detect stalls.
- [ ] Public docs and the `Unreleased` changelog cover any user-visible changes.
