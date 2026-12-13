# Asynchronous heap checkpoints

Native Top-N, GROUP BY and updating joins support asynchronous encoding on the heap backend.

Flink's heap backend captures a copy-on-write state-table view at an aligned checkpoint barrier and
serializes that view on its asynchronous checkpoint thread. Native Top-N previously encoded every
key-group IPC payload inside `snapshotState`, so the task could not resume until the complete state
had crossed Rust → Java and been installed in canonical keyed state.

The memory path now captures an immutable native snapshot token at the barrier. Payload rows retain
their existing `Arc<OwnedRow>` buffers. Rank captures copy keys, buffer vectors, and independently
mutable row-kind metadata. GROUP BY and updating joins share key values with the checkpoint.
A subsequent write copies the affected accumulator or join bucket when a checkpoint still holds it.
The GROUP BY encoder omits the cached output tuple from checkpoint bytes.
Each captured partition is installed as a lazy Flink heap-state value. Flink's asynchronous
serializer calls Rust to encode the existing key-group payload. A capture holds its own off-heap
reservation until serialization completes or Flink aborts or subsumes the checkpoint. The task
cancellation registry also releases pending captures. If the reservation is denied, that barrier
uses synchronous encoding.

The state contract remains backend-independent and rescalable: there is one checksummed value per
owned key group, canonical savepoints use the same serializer, and restore accepts both the new v2
lazy descriptor and the previous v1 chunked-byte descriptor. An operator clears the previous
descriptor's values when it switches formats between barriers.

Recovery tests move an asynchronous GROUP BY capture with `COUNT(DISTINCT STRING)` and
`SUM(DECIMAL)` from one Flink heap backend to two and back, then resume native updates.
The rank checkpoint tests encode multiple retained barriers after closing the live ranker
and verify fractional `TIMESTAMP(9)` sort order and payloads after a retracting rank restore.
Flink 1.18.1 and 2.2.1 both exercise capture cancellation and the heap rescale path.
The regular-JOIN canonical harness also passed six cases on each released line.
Two cases resume native checkpoints before switching through canonical state and
four cases rescale through parallelism 1, 3 and 2 in separate Flink processes.
These compare the final changelog state with an uninterrupted stock job across
heap and RocksDB controls.

## Measurement

On the release+mimalloc 2M-event q19 exactly-once Kafka loop (parallelism 4, one-second aligned
checkpoints), a matched 35-second CPU profile moved all 401 native partition-encoding samples under
Flink's `AsyncOperations` thread. Task-thread checkpoint work fell from 506/18,177 samples (2.8%) to
213/17,288 (1.2%), a **56% reduction in checkpoint CPU blocking the task**. Both 75-second loops
completed 9 jobs; median execution time moved from 7.7 s to 7.5 s, so no headline throughput gain is
claimed. The technique is retained for the measured barrier-critical-path reduction, not presented
as a larger end-to-end Q19 speedup.

On Apple M4, release+mimalloc Criterion measured the native barrier work with 128
key groups and eight STRING values per key. The GROUP BY workload used BIGINT keys,
DECIMAL amounts and COUNT(DISTINCT). The JOIN stored eight left rows and one right row
per key. Each comparison used 20 samples after a one-second warmup. Times in milliseconds
are Criterion estimates with 95% confidence intervals.

| Operator | Keys | Synchronous encoding | Immutable capture | Deferred encoding |
| --- | ---: | ---: | ---: | ---: |
| GROUP BY | 1,024 | 1.725 [1.714–1.738] | 0.029 [0.028–0.030] | 2.826 [2.379–3.320] |
| GROUP BY | 16,384 | 48.076 [42.850–54.208] | 0.823 [0.816–0.834] | 23.035 [22.673–23.384] |
| Updating JOIN | 1,024 | 0.231 [0.228–0.233] | 0.060 [0.058–0.061] | 0.217 [0.192–0.247] |
| Updating JOIN | 16,384 | 12.140 [11.675–12.632] | 1.906 [1.838–1.967] | 9.303 [9.181–9.440] |

Capture was 3.9–59.1 times faster than synchronous encoding at the barrier. Deferred
encoding for the smaller GROUP BY cost more than the synchronous control. These timings
cover native state operations. Reproduce them with `cargo bench --locked --manifest-path
native/Cargo.toml -p streamfusion --bench keys_and_checkpoints --features mimalloc --
engine/heap_capture --warm-up-time 1 --measurement-time 2 --sample-size 20`.

### Complete GROUP BY jobs

Apple M4, Flink 2.2.1, Temurin 17.0.17, release+mimalloc and parallelism 1. Each job used
350,000 row-source records, BIGINT keys, DECIMAL SUM and STRING COUNT(DISTINCT), and a
rowwise collect sink. One warmup per configuration preceded three alternating trials.
Checkpointed jobs used 200 ms aligned checkpoints while input continued. All final
per-key counts and sums matched the generated input. Native results required consumed
GROUP BY work and retained both row/Arrow transposes.

| Keys | Engine and checkpoint mode | Flink sync p50/p95 (ms) | Median rows/s | Median collect p95 (ms) | Peak native reservation (MiB, median) | Process RSS rise (MiB, range) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1,024 | Flink, checkpoints | 3/5 | 106,110 | 744 | 0 | 59–634 |
| 1,024 | Native, synchronous | 4/5 | 105,863 | 840 | 44.8 | 7–380 |
| 1,024 | Native, asynchronous | 3/6 | 105,610 | 890 | 42.8 | 4–6 |
| 1,024 | Flink, no checkpoints | — | 142,681 | 162 | 0 | 3–33 |
| 1,024 | Native, no checkpoints | — | 148,320 | 178 | 22.2 | 3–8 |
| 16,384 | Flink, checkpoints | 3/5 | 108,444 | 787 | 0 | 5–8 |
| 16,384 | Native, synchronous | 5/7 | 110,798 | 827 | 76.0 | 3–35 |
| 16,384 | Native, asynchronous | 5/6 | 110,070 | 832 | 76.0 | 9–29 |
| 16,384 | Flink, no checkpoints | — | 144,469 | 156 | 0 | 5–17 |
| 16,384 | Native, no checkpoints | — | 144,702 | 187 | 38.0 | 2–21 |

Flink reports synchronous time for the group aggregate task in whole milliseconds.
Collection latency includes the source, aggregate, result transport and client polling.
The sampled process RSS includes the shared MiniCluster and allocator retention between jobs.
Native reservation is off-heap accounting, including buffers retained through a checkpoint.
Throughput was close for both native checkpoint modes. Collection p95 increased in both
asynchronous medians. The native synchronous control uses the same operator binary and
sets the diagnostic property below to false.

Run with the `bench,benchmarks` Maven profiles, `SF_BENCHMARK=true`,
`-Dtest=HeapCheckpointJobBenchmark -Dheap.warmups=1 -Dheap.trials=3`.
The [individual trials](../benchmarks/heap-checkpoint-group-by-2026-12-12.csv)
include elapsed time, checkpoint pauses, RSS and native reservation.

The diagnostic property `streamfusion.state.asyncMemorySnapshots.enabled=false` selects the legacy
synchronous path for matched profiling; production defaults to the asynchronous path.
