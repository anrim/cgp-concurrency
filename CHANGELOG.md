# Changelog

## Unreleased

### Handler operations

- `BoundedParallel<Branch, LIMIT>` maps one handler over a finite collection in the caller’s
  task, with at most `LIMIT` items in flight. Each completion frees a slot. Successes and
  errors retain their input order. [Map collections](crates/main/cgp-concurrency/README.md#map-collections)
- `spawn` submits owned local or worker handlers. Joining returns outcomes in declaration
  order, including a child’s panic. Dropping a pending group requests abort for unfinished
  children. [Fork handlers](crates/main/cgp-concurrency/README.md#fork-handlers)
- `spawn_cancellable` gives the group a fresh token. `tasks.cancel().await` signals it
  and drains every child. [Group cancellation](crates/main/cgp-concurrency/README.md#cancel-and-drain-a-group)
- `try_spawn` stops at the first refusal and aborts and drains accepted children before
  returning the error. [Fallible submission](crates/main/cgp-concurrency/README.md#fallible-submission)

### Provider changes and migration

- Custom task owners now implement cancellation and abort independently. Migrate a manual
  `TaskHandle<T>` implementation by wiring both components. Owners backed by `TaskControl`
  can implement `AsRef<TaskControl>` and select `UseTaskControl` for both. [Owner wiring](crates/rtes/cgp-concurrency-runtime/README.md#implement-a-native-handle)
- Wire native submission with `SpawnOnTokio` or `SpawnOnSmol`. An application holding an
  adapter can forward spawn operations with `SpawnOnRuntime`. [Runtime wiring](crates/rtes/cgp-concurrency-runtime/README.md#forward-spawn-to-the-selected-runtime)
- Custom `HandlerTaskSpawner` providers specify `type Join`. Callers can keep the join
  returned by `tasks.join()` or `tasks.cancel()` after dropping the parent.
- Use `impl_send_handler!` to forward a handler whose future is `Send`. Remove any custom
  forwarding declaration for `ReturnInput`, which now implements `SendHandler`.

### Performance

Pending tasks use a single-waiter abort signal and store the future and cancellation listener
inline. The 1,000- and 10,000-child benchmarks measured about five fewer allocations per child.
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
