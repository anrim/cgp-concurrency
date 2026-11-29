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
