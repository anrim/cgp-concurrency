## Outcome

Describe what callers can do after this change. Link the relevant task in `docs/ROADMAP.md`.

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
