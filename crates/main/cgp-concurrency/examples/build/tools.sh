#!/bin/sh
# All paths are relative to a private temporary directory owned by this run.
set -eu

manifest() {
    jq -er '.manifests | if length == 1 then .[0].digest else error("expected one image") end' layout/index.json
}

run_image() {
    digest=$1
    shift
    test "$digest" = "$(manifest)" || exit 1
    docker run --rm --network none --pull never "$digest" "$@"
}

verify() {
    cosign verify --key cosign.pub --insecure-ignore-tlog --offline "$1" >/dev/null
}

case "$1" in
    build)
        docker buildx build --provenance=false --output type=oci,dest=image.tar "$(dirname "$0")/app" >&2
        mkdir layout
        tar -xf image.tar -C layout
        docker load -i image.tar >&2
        manifest
        ;;
    smoke)
        actual=$(run_image "$2")
        test "$actual" = 'Hello, world!'
        ;;
    integration)
        actual=$(run_image "$2" 'Rust developer')
        test "$actual" = 'Hello, Rust developer!'
        ;;
    stage)
        test "$2" = "$(manifest)"
        crane push layout "$3"
        ;;
    digest)
        crane digest "$2"
        ;;
    sign)
        # Disposable local key. This demo never submits signatures to a public log.
        export COSIGN_PASSWORD=''
        cosign generate-key-pair
        cosign sign --yes --key cosign.key --tlog-upload=false "$2"
        verify "$2"
        ;;
    publish)
        crane tag "$2" "$3"
        actual=$(crane digest "${2%@*}:$3")
        test "$actual" = "${2#*@}"
        verify "${2%@*}@$actual"
        ;;
    *) exit 2 ;;
esac
