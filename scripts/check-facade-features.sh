#!/usr/bin/env bash
set -euo pipefail

# Check the consumer tree and the same feature selection with tests and examples.
check() {
    local expected=$1
    shift
    local package=(--locked -p cgp-concurrency)
    local edges actual
    for edges in normal,build normal,build,dev; do
        actual=$(cargo tree "${package[@]}" "$@" --edges "$edges" --prefix none --format '{p}' |
            awk '$1 ~ /^((cgp-concurrency-)?(smol|tokio)|cgp-graph(-macros)?|cgp-concurrency-macros)$/ {print $1}' |
            LC_ALL=C sort -u | paste -sd ' ' -)
        if [[ "$actual" != "$expected" ]]; then
            echo "Facade ${*:-defaults} ($edges): expected [${expected}], found [${actual}]" >&2
            return 1
        fi
    done
    cargo check "${package[@]}" "$@"
}

check ''
check '' --no-default-features
check 'cgp-concurrency-tokio tokio' --no-default-features --features tokio
check 'cgp-concurrency-smol smol' --no-default-features --features smol
check 'cgp-concurrency-smol cgp-concurrency-tokio smol tokio' --all-features

# Planning and handler extensions must work without the facade or an executor.
check_standalone() {
    local package=$1 forbidden
    shift
    forbidden=$(cargo tree --locked -p "$package" "$@" --prefix none --format '{p}' |
        awk '$1 ~ /^(cgp-concurrency(-.*)?|tokio|smol|async-executor)$/ {print $1}' | sort -u)
    if [[ -n "$forbidden" ]]; then
        echo "$package unexpectedly depends on $forbidden" >&2
        return 1
    fi
}
check_standalone cgp-handler-extra --all-features --edges normal,build,dev
check_standalone cgp-graph --edges normal,build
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
EOF
mkdir "$consumer/src"
cat > "$consumer/src/main.rs" <<'RS'
extern crate cgp_core as cgp;

use cgp::prelude::*;
use r#async::prelude::*;

struct App;
impl HasErrorType for App {
    type Error = ();
}

#[cgp_impl(new Echo)]
impl Handler<(), u32> for App {
    type Output = u32;

    async fn handle(&self, _: PhantomData<()>, value: u32) -> Result<u32, ()> {
        Ok(value)
    }
}

impl_send_handler!((App, (), u32) for Echo);

fn main() {
    fn require_send(_: impl Future<Output = Result<u32, ()>> + Send) {}
    require_send(Echo::handle_send(&App, PhantomData, 42));
}
RS

check_consumer() {
    cargo check --offline --manifest-path "$consumer/Cargo.toml" \
        --target-dir "${CARGO_TARGET_DIR:-target}" "$@"
}
check_consumer
check_consumer --features async/tokio
check_consumer --features async/smol
check_consumer --features async/tokio,async/smol

# Check the published example without execution or a runtime.
cp Cargo.lock "$consumer/"
cat > "$consumer/Cargo.toml" <<EOF
[package]
name = "graph-consumer"
version = "0.0.0"
edition = "2024"

[lib]
path = "src/tables.rs"

[features]
execution = []

[dependencies]
async = { package = "cgp-graph", path = "$PWD/crates/main/cgp-graph", default-features = false }
cgp-core = "0.8"
cgp-handler = "0.8"

[dev-dependencies]
cgp-concurrency = { path = "$PWD/crates/main/cgp-concurrency", default-features = false }
futures-lite = "2.6"

[[test]]
name = "generic"
path = "$PWD/crates/main/cgp-graph/tests/fixtures/consumer.rs"
EOF
cat > "$consumer/src/tables.rs" <<EOF
#![no_std]
extern crate cgp_core as cgp;
use r#async as cgp_graph;
include!("$PWD/crates/main/cgp-graph/tests/fixtures/indexed.rs");
use cgp_graph::{DagHandlers, Graph};
use cgp_handler::{PipeHandlers, ReturnInput};

pub type Prepare<P> = PipeHandlers<Product![P]>;
#[cgp_index]
pub type Jobs<P> = Product![Prepare<P>, ReturnInput];
pub type Pipeline<P, Edges> = DagHandlers<Graph![Jobs<P>, Edges]>;
pub type Independent<P> = Pipeline<P, Product![]>;
pub type Linked<P> = Pipeline<P, Product![(Prepare<P>, ReturnInput)]>;
EOF
cp crates/main/cgp-graph/examples/publish.rs "$consumer/src/main.rs"
# Both macros must resolve through a renamed dependency, without the helper crate.
cat >> "$consumer/src/main.rs" <<'RS'
#[cfg(not(feature = "execution"))]
use r#async as cgp_graph;
use cgp::field::types::Index;
use cgp_graph::{IndexOf, Items};

#[cgp_graph::cgp_index]
type Indexed = Product![Build, LoadPolicy, Inspect, Approve];
const _: PhantomData<Index<2>> = PhantomData::<IndexOf<Indexed, Inspect>>;
const _: PhantomData<Nodes> = PhantomData::<Indexed<Items>>;
type ByIndex = Graph![Indexed, Edges];
const _: PhantomData<Release> = PhantomData::<DagHandlers<ByIndex>>;
const _: () = DagHandlers::<ByIndex>::check::<App, Publish, Revision, Receipt>();

// The same role bindings must check with and without execution enabled.
use cgp::component::UseContext;
struct Compile;
struct Scan;
type Roles = Product![Compile, Scan];
type Verify = DagHandlers<Graph![Roles, Product![(Compile, Scan)]], UseContext>;
delegate_components! {
    App {
        Compile: Build,
        Scan: Inspect,
    }
}
const _: () = Verify::check::<App, Publish, Revision, Report>();
#[cfg(feature = "execution")]
check_components! {
    #[check_providers(Verify)]
    App { HandlerComponent: (Publish, Revision) }
}

#[cfg(feature = "execution")]
const _: () = {
    const fn check<A: cgp_handler::CanHandle<Publish, Revision, Output = Receipt>>() {}
    check::<App>();
};

// Use the library's exported table from a different crate, beyond the default limit.
#[cfg(not(feature = "execution"))]
const _: PhantomData<Graph![graph_consumer::Large, Product![(Index<0>, Index<1>)]]> = PhantomData;
RS
check_consumer
cargo test --offline --manifest-path "$consumer/Cargo.toml" --target-dir "${CARGO_TARGET_DIR:-target}" \
    --features async/execution --test generic

# A caller can enable DAG execution independently of either runtime.
cp Cargo.lock "$consumer/"
cat > "$consumer/Cargo.toml" <<EOF_GRAPH
[package]
name = "graph-execution"
version = "0.0.0"
edition = "2024"

[features]
default = ["execution"]
execution = ["cgp-graph/execution"]

[dependencies]
cgp-graph = { path = "$PWD/crates/main/cgp-graph", default-features = false }
cgp-concurrency = { path = "$PWD/crates/main/cgp-concurrency", default-features = false }
cgp-core = "0.8"
cgp-handler = "0.8"
async-channel = "2.5"
futures-lite = "2.6"
EOF_GRAPH
# Put both indexes in the library so the binary sees two foreign tables.
cat > "$consumer/src/lib.rs" <<'RS'
extern crate cgp_core as cgp;
use cgp::prelude::*;
use cgp_graph::cgp_index;
use cgp_handler::{PipeHandlers, ReturnInput};

#[cgp_index]
pub type Echo = Product![ReturnInput];
#[cgp_index]
pub type Piped = Product![PipeHandlers<Product![ReturnInput]>];
RS
cat >> "$consumer/src/main.rs" <<'RS'
#[cfg(feature = "execution")]
mod imported {
    use super::*;
    use cgp_concurrency::ParallelHandlers;
    use cgp_handler::{PipeHandlers, ReturnInput};
    use graph_execution::{Echo as Nodes, Piped};

    type Empty = Product![];
    type First = DagHandlers<Graph![Nodes, Empty; name = Symbol!("echo")]>;
    type Second = DagHandlers<Graph![Piped, Empty; name = Symbol!("piped")]>;
    type Pipe = PipeHandlers<Product![First, Second]>;
    type Both = ParallelHandlers<Product![First, Second]>;
    type Plain = Product![ReturnInput];
    const _: PhantomData<First> =
        PhantomData::<DagHandlers<Graph![Plain, Empty; name = Symbol!("echo"), nodes = 1]>>;

    check_components! {
        #[check_trait(CheckImported)]
        #[check_providers(First, Second, Pipe, Both)]
        App { HandlerComponent: (Publish, Revision) }
    }
    const _: () = {
        const fn checked<H: CheckImported<HandlerComponent, App, (Publish, Revision)>>() {}
        checked::<First>();
        checked::<Second>();
        checked::<Pipe>();
        checked::<Both>();
    };
}
RS
mkdir "$consumer/src/bin"
cp crates/main/cgp-graph/examples/revisions.rs "$consumer/src/bin/revisions.rs"
check_consumer
check_consumer --features cgp-concurrency/tokio
check_consumer --features cgp-concurrency/smol
check_consumer --features cgp-concurrency/tokio,cgp-concurrency/smol
