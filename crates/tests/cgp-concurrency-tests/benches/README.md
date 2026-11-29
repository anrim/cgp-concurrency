# Task benchmarks

Run both benchmarks from the workspace root on an idle machine. Compare revisions with the same toolchain, executor configuration, and workload.

## Spawn and join

The `spawn_join` benchmark measures one complete `parent.spawn(...).join().await` for
groups of one or eight handlers. Each handler immediately returns its integer input.
Criterion reports elapsed time per group and throughput in child tasks per second.
Each sample reuses its executor. Startup, shutdown, and result validation sit outside the timed loop.

Save a baseline before making the change, then compare the same cases.

```sh
export CRITERION_HOME="$PWD/target/criterion"
cargo bench --locked -p cgp-concurrency-tests --all-features --bench spawn_join -- --save-baseline fork-handlers
# After the change
cargo bench --locked -p cgp-concurrency-tests --all-features --bench spawn_join -- --baseline fork-handlers
```

Setting `CRITERION_HOME` gives both runs the same baseline directory. Compare each case
with its own baseline. The local cases use the calling thread. The worker cases use the shared
test fixtures with two Tokio worker threads and one Smol worker thread.

## Large batches

`task_batches` submits groups of eight until 1,000 or 10,000 children are pending.
The direct comparison runs the same handler on the same executor using individual task
handles. Each sample waits for every child to register at its gate before finishing.

| Path | What the benchmark verifies |
| --- | --- |
| Join | Open the shared gate and collect every child's input index in declaration order. |
| Cancel and drain | Signal every group before draining the first. Each child observes its group's request and returns its index. |
| Abort on drop | Drop every owner with the gate closed and wait for the executor to destroy the last child's input. |

Run the two profiles separately on an idle machine. Each prints five samples per case as CSV.

```sh
cargo bench --locked -p cgp-concurrency-tests --features tokio,smol --bench task_batches > cpu.csv
cargo bench --locked -p cgp-concurrency-tests --all-features --bench task_batches > heap.csv
```

The first run records process CPU across all threads for submission, waiting for all
children to park, and finishing. Worker execution can overlap submission. The heap run
counts allocations and peak live bytes above the executor's starting level per child.
Its final column reports excess live bytes for the **whole batch** immediately after
reclamation, while the executor can still retain queue storage. Use the first run for
timing comparisons because the heap counters add work to every allocation.

## Fork handlers baseline

Each cell shows the median before (`4a789c3`) and after (`4a683b1`) the optimization on
arm64 macOS with Rust 1.100.0. Both revisions use the same benchmark sources and fixtures.

| Executor | Join (ns/child) | Cancel and drain (ns/child) | Abort on drop (ns/child) | Join peak (bytes/child) |
| --- | ---: | ---: | ---: | ---: |
| Tokio local | 348 → 292 | 365 → 310 | 300 → 248 | 1005 → 821 |
| Tokio worker | 974 → 1207 | 894 → 1134 | 883 → 1158 | 992 → 808 |
| Smol local | 414 → 337 | 432 → 352 | 371 → 301 | 859 → 691 |
| Smol worker | 670 → 605 | 603 → 577 | 469 → 500 | 860 → 692 |

The optimization saved about five allocations per child in every measured configuration.
Local CPU fell on all three paths. Tokio workers used more CPU on all three, and Smol
workers used more CPU on abort.

The table uses 10,000-child rows with `api=group`. For each executor and finish mode,
sum the three CPU columns in each row and take the median across the ten samples for each
revision. Join peak is the median of the five `peak_bytes_per_child` values from the heap run.

<details>
<summary>Reproduce the comparison</summary>

Run this from the repository root. The printed results directory contains the revision IDs and raw CSV files.

```sh
(
set -eu
after=4a683b13411a00fb470e55ae343e3f21795e61da
before=$(git rev-parse "$after^")
results=$(mktemp -d)
echo "Results in $results"
export CARGO_TARGET_DIR="$PWD/target"
for side in before after; do
    case "$side" in before) revision=$before ;; after) revision=$after ;; esac
    mkdir "$results/$side"
    git archive "$revision" | tar -x -C "$results/$side"
    echo "$revision" > "$results/$side.commit"
done
for run in before-1 after-1 after-2 before-2; do
    side=${run%-*}
    (cd "$results/$side" && cargo bench --locked -p cgp-concurrency-tests --features tokio,smol --bench task_batches) > "$results/$run.cpu.csv"
done
for side in before after; do
    (cd "$results/$side" && cargo bench --locked -p cgp-concurrency-tests --all-features --bench task_batches) > "$results/$side.heap.csv"
done
)
```

</details>
