# Task benchmarks

Run benchmarks from the workspace root on an idle machine. Compare revisions with the same toolchain, executor configuration, and workload.

## Mapped request graphs

### Singleton approval

The [benchmark](mapped_graphs.rs) runs the [release checks graph](../../../main/cgp-concurrency/examples/graph_checks.rs)
inline with two node slots. Each invocation registers build, policy, smoke, scan,
and approval nodes. Both paths get a fresh `demo` request with the policy and
smoke responses already queued. The singleton map has one request slot.

The measured interval starts at the direct call or singleton map construction
and ends at the first approval. Request setup, trace-buffer warmup, checking the
approved build name, and dropping the delivered result are outside the interval.
Both paths drop the smoke receiver when its check finishes, inside the interval.
The mapped path stops before polling for EOF or dropping the stream.

| Path | Latency, µs (95% CI) | Allocations | Allocated bytes |
| --- | ---: | ---: | ---: |
| Direct graph call | 1.684 (1.664–1.708) | 43 | 3,608 |
| Singleton map | 1.644 (1.635–1.656) | 46 | 4,280 |

The singleton map allocated three more times and 672 more bytes per approval.
Both benchmark sections report the December 12, 2026 run on arm64 macOS 27.2
with Rust 1.100.1. Criterion took 30 samples per case in the optimized build
using the normal allocator. The second command counts allocations separately.

```sh
cargo bench --locked -p cgp-concurrency-tests --no-default-features --bench mapped_graphs
cargo bench --locked -p cgp-concurrency-tests --no-default-features --features heap-profile --bench mapped_graphs
```

### Overlapping approvals

The same inline graph processes 256 distinct requests with two node slots per
graph. Each policy is ready and each smoke check waits on its own gate. When
the reader stalls, the driver releases either all waiting checks or just the
oldest one. With one request slot, the two policies coincide.
Timing includes map construction, graph registration, driving and releasing
the gates, and collecting approvals through EOF in a preallocated vector.

Outside timing, the benchmark checks all 256 approved build names against the
expected set and verifies the number of release rounds. The trace confirms that
both two-slot cases start two smoke checks before either passes.

| Request slots | Responses per stall | Release rounds | Batch time | Completed requests/s (95% CI) |
| ---: | --- | ---: | ---: | ---: |
| 1 | One | 256 | 476.03 µs | 537,780 (533,670–540,520) |
| 2 | One | 256 | 461.37 µs | 554,870 (549,810–558,420) |
| 2 | All waiting | 128 | 443.61 µs | 577,090 (573,340–579,740) |

At one response per stall, two slots delivered 3.2% more approvals per second
than one slot in this run. Releasing both responses together also halved the
number of release rounds. Each case made one final driver call to reach EOF.

```sh
cargo bench --locked -p cgp-concurrency-tests --no-default-features --bench mapped_graphs -- mapped_graphs/overlap
```

## Streams

```sh
cargo bench --locked -p cgp-concurrency-tests --bench streams
cargo bench --locked -p cgp-concurrency-tests --features tokio,smol --bench stream_reports
```

Add `--features heap-profile` to either command for allocation counts, peak
heap and retained bytes. The [stream cases](streams.rs) compare singleton
and large folds and bounded maps. Compare `owned_map` and `stream_map`
at the same limit (1, 8 or 64) and input count. Both drain the same
inline identity handler and check its sum. Use the median of the five
samples. The owned case includes sharing the application and checking
for cancellation between intake and dispatch.
With `heap-profile`, the cases also compare
[inline forwarding and ordered collection](../../../../docs/TESTING.md#bounded-processing-comparison)
at 64 and 4,096 inputs. The [report cases](stream_reports.rs)
compare one map and two named stages on the same HTTP records, including
first delivery, full drain and paused intake. Use separate target directories
for release comparisons. The measurements on `feat/stream-examples` at
`ab3f0b4` describe the earlier implementation.

### Release series measurements

The v0.10 review implementation at `6681652` ran `streams` in release mode on arm64
macOS with Rust 1.100.1. For 1,048,576 inline inputs, the median elapsed
time across five drains was 1.98 ms for the seeded fold, 2.49 ms for
reduction and 2.73 ms to find the last input. Each returned the expected
answer and allocated zero bytes in the separate heap-profile run.

The bounded identity map drained the same input in 27.19 ms at limit eight.
The native buffer and the map each allocated 1,048,578 times, peaked at
928 and 1,216 bytes respectively, and retained zero bytes after drain.
First delivery from the ready map averaged 135 ns over 4,096 runs.
The updated ordered examples also passed the `map_results` heap check on
Rust 1.100.1 with 131,072 inputs and eight inline slots. Partition peaked at
5,242,880 bytes and returned groups occupying 2,097,152 bytes. Its source
produces items on demand. The previous example constructed a vector before
checking the first item. The historical comparisons below identify the
earlier implementations they measured.

### Stream folds

The [fold workloads](streams.rs) drain lazy integers into a checksum. The native
fold calls the same addition handler, with a second case yielding every 64 steps to
match the current stream fold. On arm64 macOS with Rust 1.100.1, the 1,048,576-item
stream fold allocated nothing.

### Stream construction

The [construction workloads](streams.rs) compare a native stream and
`ReturnInput::stream`. Setup ends when the constructor returns. First poll ends at
delivery, before dropping the stream. Phase timings go to stderr and include
clock overhead. Both paths allocated nothing through the first ready poll.

### Bounded stream maps

The [map workloads](streams.rs) compare native and CGP buffering with the same
identity handler and checksum. With 1,048,576 inputs and eight slots, both maps
made 1,048,578 allocations. The native buffer
peaked at 928 bytes and the CGP map at 1,216 bytes. At limit 64 the peaks were
6,304 and 8,384 bytes. All four peaks were the same with 4,096 inputs. At limit
eight the CGP constructor allocated nothing. Its first ready poll averaged 128 ns
and admitted eight items. A first poll on an empty pending source averaged 28 ns.

### Bounded map comparison

On arm64 macOS, Rust 1.100.1, the stream-input implementation at `d560bfd`
ran against the v0.9 finite map (`699b0d5`) and the original live map
(`afd1884`). Each revision used a separate release build. The handler returned
each integer unchanged. The finite sink checked the complete ordered vector.
The live sink drained into a checksum. Timing used the normal allocator and
heap figures came from separate instrumented runs.

| Workload | Earlier implementation | Stream inputs |
| --- | ---: | ---: |
| Finite, 131,072 inputs, 8 slots (million inputs/s, Criterion point estimate) | 39.10 | 37.52 |
| Finite allocations / cumulative bytes | 131,090 / 27,263,232 | 131,090 / 19,923,144 |
| Finite peak / retained bytes | 2,098,944 / 2,097,152 | 2,098,440 / 2,097,152 |
| Live, 1,048,576 inputs, 8 / 64 slots (million inputs/s, median of five drains) | 39.79 / 40.27 | 38.68 / 38.44 |
| Live, 8 slots, setup / first ready poll / first pending poll (ns) | 15 / 133 / 28 | 15 / 136 / 30 |

The ordered path took about 4% longer per input in this run. Its indexed
results and the live map share bounded stream polling. The live path runs a
job directly and only the ordered collector carries its input position.
Both live implementations made 1,048,578 allocations, peaked at 1,216 bytes
with eight slots and 8,384 with 64, and retained zero bytes after drain.
With eight slots the first ready poll admitted eight and delivered one,
retaining 1,088 bytes. A single input on the new path used three allocations
and peaked at 320 bytes.

The HTTP report used 4,096 records and eight slots per map. Each cell gives
one map / two maps. On the same workload, the earlier prototype at
`ab3f0b4` drained 4.76 million records/s inline with one map and 3.95 million
with two. The `stream_reports` command above runs the workload on this branch.

| Executor | First delivery (µs) | Drain (million records/s) | Process CPU (ns/record) | Peak bytes |
| --- | ---: | ---: | ---: | ---: |
| inline | 0.75 / 1.79 | 5.99 / 4.81 | 165 / 225 | 3,508 / 6,004 |
| tokio local | 3.29 / 7.75 | 2.03 / 1.30 | 558 / 834 | 11,638 / 20,238 |
| tokio worker | 11.42 / 25.00 | 0.65 / 0.68 | 1896 / 2945 | 12,610 / 20,240 |
| smol local | 3.38 / 8.38 | 2.38 / 1.29 | 407 / 763 | 19,886 / 28,750 |
| smol worker | 11.79 / 19.79 | 0.70 / 0.55 | 1860 / 3950 | 11,056 / 19,920 |

With the caller paused, both local executors retained eight completed
results at input lengths 4,096 and 1,048,576. Live bytes above idle were
10,144 on Tokio and 9,056 on Smol at both lengths.

Use the `streams` and `stream_reports` commands above. For the finite timing
row, append `-- 'finite/131072/Map$' --warm-up-time 0.3 --measurement-time 1 --sample-size 20 --nresamples 10000 --noplot` to the `finite` command.
The `map_results` command below measures finite heap use.

## Finite combinators

```sh
cargo bench --locked -p cgp-concurrency-tests --bench finite
cargo bench --locked -p cgp-concurrency-tests --features heap-profile --bench map_results
```

The [timing](finite.rs) and [heap](map_results.rs) binaries share
[inputs and result checks](workloads/mod.rs). They run 4,096, 65,537,
131,071 and 131,072 inputs with eight inline slots for batch calls.
The [composition cases](workloads/examples.rs) run
the example code itself, including output strings, group vectors and error
reports. The notification case reuses a warmed inbox allocated before counting.
The `BranchHandlers` case routes one integer per call. Even inputs pass
through `ReturnInput` and odd inputs become zero. The loop sums the results
so it can check both paths without storing a vector.

### Throughput

Criterion uses the normal allocator. Each timed batch starts before input
construction and ends when the caller receives the output. Validation, output
drop and draining the inbox happen outside the timer. Rates count **inputs**
per second, including skipped items. Each FlatMap input produces three lines.
The handlers are immediately ready. These numbers describe inline processing
on this machine. Worker scheduling and real I/O need separate measurements.

For the run below, use Rust 1.100.1 on an Apple M4 Max with these settings.

```sh
cargo bench --locked -p cgp-concurrency-tests --bench finite -- \
  --warm-up-time 0.3 --measurement-time 1 --sample-size 20 --nresamples 10000 --noplot
```

At 131,072 inputs, Criterion estimated these rates from mean batch time.
The simple integer handlers and the example pipelines do different work.
Compare the same row across revisions.

| Operation | Million inputs/s |
| --- | ---: |
| Map | 36.87 |
| FilterMap keeping all / half / one | 39.90 / 39.76 / 40.79 |
| Filter keeping all / half / one | 31.97 / 31.18 / 31.78 |
| Fold / Reduce | 537.85 / 529.45 |
| Find last / Any last / All match | 446.49 / 445.94 / 437.59 |
| Zip | 18.01 |
| FlatMap | 17.95 |
| Partition | 26.29 |
| ForEach with one / all sends failing | 21.17 / 17.85 |

A separate Rust 1.100.1 run with the same settings measured 277.30 million
inputs/s for `BranchHandlers` at 131,072 inputs (95% interval 272.72–281.81).
This includes the loop and sum. Pass `finite/131072/BranchHandlers` after
`--` to select this case.

Run the same commands at `b1fd1f11238f` to measure the original examples.
At 131,072 inputs, FlatMap went from 15.97 to 17.95 million logs/s. Partition went from 26.63 to 26.29 million inputs/s.
Its 95% intervals overlapped (26.27–27.01 and 25.71–26.88). The extra count
pass saved heap space with no clear throughput change in this run.

### Should Map shrink every result?

The `Map shrink` case calls `shrink_to_fit` on the returned vector inside the
timer. Both sizes below started with capacity for 131,072 results. Rates
are millions of inputs/s with Criterion's 95% confidence intervals.

| Inputs | Map | Map shrink | Retained bytes saved |
| ---: | ---: | ---: | ---: |
| 65,537 | 37.50 (36.66–38.30) | 37.41 (36.49–38.31) | 1,048,560 |
| 131,071 | 38.00 (37.02–39.02) | 37.38 (36.43–38.40) | 16 |

Both trims added one allocator call and left peak bytes unchanged. The rates
overlapped in a repeat run too. Keep dense collection unchanged. A caller
that holds a large result for a long time can inspect its spare capacity
and trim it. A caller that appends more items can reuse the space. The cost
of moving a buffer depends on the allocator and element layout.

### Heap measurements

Read the columns separately. Allocation count includes reallocations.
Allocated bytes count cumulative growth. Peak bytes include temporary
storage. Retained bytes are still live when the operation returns. Peak and
retained both exclude the idle heap. Validation runs after the snapshot.
Use a separate run to measure process memory or elapsed time.

### Results across combinators

These historical finite measurements predate the stream-native Zip, FlatMap and Partition example changes. Rust 1.89.0 and 1.100.1 agreed on arm64 macOS. Each row uses 131,072
inputs. The sequential cases use integer handlers and visit every item,
including a last-item match for `Find` and `Any`. Handlers that build their
own collections can of course allocate.

| Operation | Allocations | Peak bytes | Retained bytes |
| --- | ---: | ---: | ---: |
| Fold, Reduce, Find, Any, All, BranchHandlers (each) | 0 | 0 | 0 |
| Map | 131,090 | 2,098,944 | 2,097,152 |
| FilterMap keeping one | 131,091 | 2,099,232 | 16 |
| Filter keeping one | 131,091 | 2,099,808 | 16 |
| Zip formatting one endpoint per pair | 262,162 | 4,196,616 | 4,194,304 |
| FlatMap expanding three lines per log | 131,109 | 15,728,640 | 9,437,184 |
| Partition matching every third input | 131,093 | 7,340,032 | 2,097,152 |
| ForEach with one failed send | 131,091 | 3,148,096 | 96 |
| ForEach with every send failing | 131,106 | 6,291,456 | 3,145,728 |

Run the heap command at `b1fd1f11238f` for the original examples.

- **FlatMap** used to allocate a line vector per log. Peak use was
  18,524,864 bytes and the result retained 12,582,912. Reserving the entire
  output while those vectors were live raised the peak to 20 MiB. Expanding
  borrowed logs straight into one vector removes those allocations. This
  moves line splitting to the final pass after all reads finish. Shrinking
  the finished vector releases spare output capacity.
- **Partition** peaked at 8 MiB and retained 3 MiB. Counting completed
  decisions takes one extra pass and sizes the groups without repeating any
  predicate calls. Peak use fell to 7 MiB and the groups retained 2 MiB.
- **Zip** creates one owned string per pair. Almost all peak bytes belong
  to the returned endpoints. **ForEach** holds the ordered send results while
  building the indexed failure report. A small report can still have a large peak.

The shared loop pushes each admitted call into `FuturesUnordered`, which
allocates a task node per push. The limit bounds active calls while the
allocation count grows with the number of inputs. Ordered slots also grow
with intake. At 65,537 inputs, the dense integer result retains 2 MiB, the
same as at 131,072, because the vector has spare capacity. See the
[caller-side trimming comparison](#should-map-shrink-every-result).

## Ordered map results

The map and filter cases generate `u64` inputs lazily.

On arm64 macOS, collecting every slot with `flatten()` raised the `Map`
peak from 2,098,944 to 4,194,560 bytes. The baseline below keeps direct
collection for `Map` and shows the earlier filter implementation, which
flattened the slots after the batch loop returned.

To reproduce those comparisons on Rust 1.100.1 in a scratch checkout,
remove the `skipped` flag and its update in `run_batch`. Replace the final
compaction and collection with `results.into_iter().flatten().collect()`.
This reproduces the higher `Map` peak. For the baseline filter rows, also
call `drop(in_flight)` immediately before collecting to release the queue
as the earlier implementation did. Rust 1.89.0 and 1.100.1 agreed on the
compacted results.

| Operation | Baseline peak | Peak after compaction | Retained after compaction |
| --- | ---: | ---: | ---: |
| Map | 2,098,944 | 2,098,944 | 2,097,152 |
| FilterMap keeping all | 4,194,304 | 2,099,232 | 2,097,152 |
| FilterMap keeping half | 3,145,728 | 2,099,232 | 1,048,576 |
| FilterMap keeping one | 2,099,232 | 2,099,232 | 16 |

Buffer reuse depends on the compiler, allocator and result layout. Even a
sparse selection needs ordered slots for the full batch until it finishes.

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
