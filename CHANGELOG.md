# Changelog

## Unreleased

## v0.4.0 — 2026-11-30

This release targets CGP v0.8.0 and requires Rust 1.89 or later.

### Handler operations

- Map one handler over a finite collection with `BoundedParallel<Branch, LIMIT>`. Items can
  borrow local data. The caller’s task drives up to `LIMIT` items at once. A success or error
  frees a slot for the next item. The caller gets one typed result per input, in input
  order. [Map collections](crates/main/cgp-concurrency/README.md#map-collections)

### Provider changes and migration

- Custom task owners now implement cancellation and abort independently. Migrate a manual
  `TaskHandle<T>` implementation by wiring both components. Owners backed by `TaskControl`
  can implement `AsRef<TaskControl>` and select `UseTaskControl` for both. [Owner wiring](crates/rtes/cgp-concurrency-runtime/README.md#implement-a-native-handle)
- Choose local and worker spawners independently. Use `SpawnOnTokio` or `SpawnOnSmol` for
  native submission, or `SpawnOnRuntime` to forward to the application's runtime adapter.
  [Runtime wiring](crates/rtes/cgp-concurrency-runtime/README.md#forward-spawn-to-the-selected-runtime)

## v0.3 — Fork handlers

This milestone introduced forked handler groups while the workspace version was still v0.2.0.

- Fork a group of owned handlers on Tokio or Smol with `spawn`. The caller can do other work,
  then join to collect each outcome in declaration order, even if a child panics. Dropping a
  pending group requests abort for unfinished children. [Fork handlers](crates/main/cgp-concurrency/README.md#fork-handlers)
- Use `spawn_cancellable` and `tasks.cancel().await` to signal the whole group and wait for
  every child to finish. If `try_spawn` encounters a refusal, it aborts and drains the children
  already accepted before returning the error. [Cancellation](crates/main/cgp-concurrency/README.md#cancel-and-drain-a-group) · [Fallible submission](crates/main/cgp-concurrency/README.md#fallible-submission)
- Custom `HandlerTaskSpawner` providers specify `type Join`. Callers can keep the join
  returned by `tasks.join()` or `tasks.cancel()` after dropping the parent.
- Use `impl_send_handler!` to forward a handler whose future is `Send`. Remove any custom
  forwarding declaration for `ReturnInput`, which now implements `SendHandler`.

### Performance

Storing pending futures and cancellation listeners inline and simplifying the abort signal
saved about five allocations per child in the 1,000- and 10,000-child fork benchmarks.
[CPU and heap measurements](crates/tests/cgp-concurrency-tests/benches/README.md#fork-handlers-baseline)

## v0.2.0

This release targets CGP v0.8.0 and requires Rust 1.89 or later.

### Added

- `JoinHandlers` polls a fixed list of CGP handlers in the caller's future. Branches can borrow
  local data and hold non-`Send` values across suspension. The caller receives every result,
  including application errors, in declaration order. The join works with the facade's default
  feature set and can feed its results into another handler. [Facade example](crates/main/cgp-concurrency/README.md#join-typed-handlers)

## v0.1.0 — 2026-11-23

This first release targets CGP v0.8.0 and requires Rust 1.89 or later.
The facade has no default runtime. Enable the `tokio` or `smol` feature, or both.

### Added

- A portable `CanSpawnLocalTask` contract in `cgp-concurrency-runtime`, exposed through the
  facade, with Tokio and Smol local spawners and shared ownership tests.
- Cross-thread spawning through `CanSpawnTask`, with `TokioSpawner` and `SmolSpawner`
  accepting owned `Send` futures and returning transferable task owners.
- Cooperative cancellation, abort, and drain for local and cross-thread tasks. Fallible spawn
  reports prior cancellation as `SpawnError::Cancelled`. Draining an accepted task distinguishes
  completion, cancellation, panic, and executor failure. Application errors retain their type
  inside `TaskOutcome::Completed`.
- Initial facade, Tokio provider, Smol provider, and conformance-test workspace.
- CI gates for formatting, linting, feature isolation, tests, and documentation.
