# Release a Rust CLI locally

Use Docker Buildx with the containerd image store, a POSIX shell, tar, jq, crane and
Cosign 2 (tested with 2.6.1). The first build pulls the Rust Alpine development image.

Start an empty, disposable registry in one terminal.

```sh
crane registry serve --address 127.0.0.1:5017
```

From the workspace root in another terminal, run the release.

```sh
cargo run --locked -p cgp-concurrency --features smol --example build
```

The [pipeline](main.rs) builds a single-platform OCI image containing just the static
executable. Two isolated containers exercise its default greeting and argument handling
while a third branch uploads the image and reads back its digest. Three Smol blocking
slots let the [tool commands](tools.sh) overlap.

The approval handler compares both tested digests with the registry digest. Signing
requires its approval value. Publication tags the signed manifest in the same repository,
checks the tag's digest and verifies the signature again. The command prints that immutable
reference. A failed run may leave a candidate. A final verification error can occur after
the release tag has been written.

This demo uses a fresh temporary key, verifies with its public key, and disables public
transparency logging for local signing. Use a trusted signing identity and your registry's
verification policy for production. The loopback registry has no access control. Both tags
are visible to local clients. Stop it with Ctrl-C to discard its contents. Docker retains
the image and build cache.

The workspace suite checks the approval rule with matching and mismatched digests.
That test runs without Docker. To exercise the two image checks on a smaller preview
record, include the ignored Docker test. This path needs neither a registry nor a key.

```sh
cargo test --locked -p cgp-concurrency --features smol --example build -- --include-ignored
```

## How the handlers connect

The [release pipe](main.rs) builds once. Each branch returns a digest.
Approval waits for all three and checks that they match.

```text
          +--> Smoke test ------------------+
          |                                 |
Build ----+--> Integration test ------------+--> Approve --> Sign --> Publish
          |                                 |
          +--> Stage image --> Read digest -+
```

The destination is a registry repository and tag. The builder returns a record with
that destination and the image digest. Both test handlers accept any input with
`HasImage`. Staging also requires `HasDestination`. Rust accepts the smaller record
used by the Docker test for either check and rejects it as a staging input.

A branch error stops the pipe after the other branches finish. Only approval can
construct the value required by signing.

## Proposed application extensions

The runnable example above uses a local tool provider and one release path. The
[application backlog](../../../../../TASKS.md#build-application) explores a configurable
version. A caller could select Debug or Release directly with a typed request.

```rust
type Workflow = PipeHandlers<Product![
    Validate<HasSource, MissingSource>,
    MatchHandlers,
    Report,
]>;

type DebugBuild = PipeHandlers<Product![BuildDebugImage, SmokeTest, DebugResult]>;

type ReleaseBuild = PipeHandlers<Product![
    NegotiateFormat,
    BuildReleaseImage,
    ParallelHandlers<Product![ReturnInput, SmokeTest, IntegrationTest, StageIfRequested]>,
    RaiseResult<CheckImage>,
    SignImage,
    BranchHandlers<ShouldPublish, PublishImage, KeepLocal>,
]>;
```

These aliases use [proposed adapters](../../../../../DESIGN.md#proposed-upstream-cgp-adapters).
Wire `BuildRequest` to `Workflow`, then its `DebugRequest` and `ReleaseRequest` payloads
to the corresponding pipes under one CGP code tag. Both return a common outcome.
Validation rejects a blank source before calling services. An error skips reporting.

Debug retains symbols and tools. Release uses a minimal image. Only a release with a
registry destination needs format discovery, staging and publication. Negotiate once
before building. Keep the original digest with `ReturnInput` and compare each receipt
against it. A local release can keep its signed artifact without contacting a registry.

Use pure computers for predicates and approval. Raise a typed mismatch with the
failed check and both digests through `CanRaiseError`. Wrap service errors with the
operation and image identity through `CanWrapError`. Configure the builder, checks,
registry and signer as capabilities. Share clients across requests and keep workspaces
and temporary signing material with each invocation.
