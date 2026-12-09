#!/usr/bin/env bash
set -euo pipefail

# Check the dependencies a consumer builds, including transitive ones.
check() {
    local expected=$1
    shift
    local package=(--locked -p cgp-concurrency)
    local actual
    actual=$(cargo tree "${package[@]}" "$@" --edges normal,build --prefix none --format '{p}' |
        awk '$1 ~ /^(cgp-concurrency-)?(smol|tokio)$/ {print $1}' |
        LC_ALL=C sort -u | paste -sd ' ' -)
    if [[ "$actual" != "$expected" ]]; then
        echo "Facade ${*:-defaults}: expected [${expected}], found [${actual}]" >&2
        return 1
    fi
    cargo check "${package[@]}" "$@"
}

check ''
check '' --no-default-features
check 'cgp-concurrency-tokio tokio' --no-default-features --features tokio
check 'cgp-concurrency-smol smol' --no-default-features --features smol
check 'cgp-concurrency-smol cgp-concurrency-tokio smol tokio' --all-features

# The facade uses Keep. The handler extensions must also work on their own.
# Include examples and tests when checking for a dependency back on concurrency.
forbidden=$(cargo tree --locked -p cgp-handler-extra --all-features --edges normal,build,dev \
    --prefix none --format '{p}' |
    awk '$1 ~ /^(cgp-concurrency(-.*)?|tokio|smol|async-executor)$/ {print $1}' | sort -u)
if [[ -n "$forbidden" ]]; then
    echo "cgp-handler-extra unexpectedly depends on $forbidden" >&2
    exit 1
fi
cargo build --locked -p cgp-handler-extra --no-default-features --lib --examples
cargo build --locked -p cgp-concurrency --all-features --lib --examples

# A Cargo alias can be a Rust keyword. Generated paths must accept raw identifiers.
consumer=$(mktemp -d)
trap 'rm -rf "$consumer"' EXIT
cp Cargo.lock "$consumer/"
cat > "$consumer/Cargo.toml" <<EOF
[package]
name = "renamed-facade"
version = "0.0.0"
edition = "2024"

[dependencies]
async = { package = "cgp-concurrency", path = "$PWD/crates/main/cgp-concurrency" }
cgp-core = "0.8"
cgp-handler = "0.8"
futures-lite = "2.6"
EOF
mkdir "$consumer/src"
sed 's/^use cgp_concurrency::/use r#async::/' \
    crates/main/cgp-concurrency/examples/hypershell.rs > "$consumer/src/main.rs"
# Check the prelude macro and its generated paths under the same alias.
echo 'impl_send_handler!((App, ReadHost, ()) for ReadConfiguredHost);' >> "$consumer/src/main.rs"
cargo check --offline --manifest-path "$consumer/Cargo.toml" \
    --target-dir "${CARGO_TARGET_DIR:-target}"
