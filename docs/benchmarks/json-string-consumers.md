# JSON STRING consumer boundaries

These are complete local job measurements for the batch/streaming STRING consumer fixes in
issues [#775](https://github.com/datafusion-contrib/StreamFusion/issues/775) through
[#778](https://github.com/datafusion-contrib/StreamFusion/issues/778). The batch changes follow
compatibility admission. The streaming measurements below establish both improvements and
remaining costs; native execution alone does not establish acceleration.

## Method

`JsonConsumerPipelineBenchmark` is an opt-in local benchmark in the runtime benchmark sources.
Run with `SF_BENCHMARK=true`, `-Pbench,benchmarks` and `-Dtest=JsonConsumerPipelineBenchmark`.
It is not a CI workload. The properties `json.consumers.rows`, `json.consumers.keys`,
`json.consumers.warmups`, `json.consumers.trials` and `json.consumers.scenarios` select the
unchanged workload. The default scenarios are `rank-aggregate,nested-time-window`.

The 2026-12-30 cohort uses Flink 2.2.1, JDK 17, macOS/ARM64, parallelism one, a 128 MiB
managed-memory context, optimized Rust and mimalloc, and the memory state backend. Each
scenario uses two alternating stock/native warmup pairs followed by three measured pairs.
The reported duration is Flink's job net runtime. Planning and local fixture generation are
outside timing; source JSON decoding, JNI, state operations, and both perimeter row/Arrow
transposes remain inside the job. This is not a Rust-kernel timer.

The immutable JSON input has integer keys, increasing BIGINT rank values, short ASCII STRING
values varying within each key, and nested numeric/timestamp fields with unused STRING siblings.
All nested timestamps have the same value. This cohort does not measure late-event throughput,
Unicode throughput, checkpoint latency or production connectors.

The previous code is canonical main `05d5903a`. Its rank/aggregate composition falls back.
Its nested-time plan looks stock in EXPLAIN but runtime lowering retains a native window after
stock Calc/watermark/projection. The baseline harness requires those actual routes with
`-Djson.consumers.previousRoute=true`; it does not assert that both jobs are entirely stock.
The candidate requires consumed native aggregate work, native rank work where applicable,
and both transposes in its plan. Correctness/recovery tests separately verify Calc/watermark work.
The follow-up harness also requires exactly two Calc input rows per source row in the nested
scenario, so an intervening host projection cannot be mistaken for full native execution.

The previous binary is optimized with mimalloc and without the RocksDB feature; the candidate
binary also includes RocksDB support. Both measurements use the memory backend. The unused
feature difference and separate JVM cohorts limit fine-grained previous/candidate comparisons.
The stock/candidate pairs use the same candidate binary and runtime configuration.

## Initial Observations

All durations are milliseconds. The two stock medians are retained because the previous and
candidate cohorts run in separate JVMs; small-job startup/JIT variation must remain visible.
All individual measured trials are versioned in `json-string-consumers-2026-12-30.json`.

| Rows / Keys | Scenario | Stock, Previous Cohort | Previous Enabled | Stock, Candidate Cohort | Candidate Enabled |
| --- | --- | ---: | ---: | ---: | ---: |
| 100,000 / 64 | Rank + STRING MIN/MAX/COUNT DISTINCT | 272 | 262 | 213 | 184 |
| 1,000,000 / 1,024 | Rank + STRING MIN/MAX/COUNT DISTINCT | 1,726 | 1,750 | 1,787 | 1,023 |
| 100,000 / 64 | Nested computed time + numeric window | 146 | 199 | 148 | 244 |
| 1,000,000 / 1,024 | Nested computed time + numeric window | 1,054 | 1,069 | 1,067 | 1,455 |

The million-row rank composition is 1.75x faster than its paired stock median. Its candidate
trials are 1,017-1,051 ms, versus stock 1,774-1,878 ms. The short rank jobs show substantial
between-JVM variation and are not evidence of the same sustained gain.

The initial nested-time/window composition was slower: 1,455 ms versus 1,067 ms at a million rows,
and 244 ms versus 148 ms at 100,000 rows. It also loses to the previous partial-native route.
Those measurements are retained; the following section records the resolved cause and the
new complete-job observations instead of deleting the unfavorable cohort.

## Rowtime Binding Follow-Up

On 2026-12-31, a local JFR diagnostic of the unchanged three-million-row workload exposed
an interior host projection: native Calc -> native watermark -> ArrowToRowData -> stock Calc
-> RowDataToArrow -> native window. The source task sampled nested row getters and RowData
copying in this retained segment. Runtime counters had previously proved that *a* Calc ran
natively, but did not require both Calcs. Profiling results are not used as timing trials.

The retained Calc's captured reference was `TIMESTAMP(3) *ROWTIME*`; its physical ExecNode
input was `TIMESTAMP(3)`. Restoring this indicator only over an identical physical timestamp
removes the false type rejection and both interior transposes. String values and caches remain
fully transported; no unobserved STRING payload is discarded. Tests preserve precision,
nullability, timezone and processing-time rejection controls, NULL-rowtime failures, file result
comparisons, recovery and exact consumed work in both Calcs.

The repeated unprofiled follow-up uses the same SQL, data generator, optimized native binary,
resources, warmups and measured pair count as the initial candidate. It changes Java planning
only and retains both perimeter conversions, JSON decode, JNI, state and sink costs.

| Rows / Keys | Paired Stock Trials (ms) | Native Trials (ms) | Stock Median | Native Median |
| --- | --- | --- | ---: | ---: |
| 100,000 / 64 | 147, 129, 129 | 167, 164, 171 | 129 | 167 |
| 1,000,000 / 1,024 | 1,177, 1,070, 1,069 | 779, 798, 813 | 1,070 | 798 |

The million-row median is 1.34x faster than paired stock and 1.82x faster than the initial
native route. The 100,000-row job still has higher net latency than stock; no claim is made
that every input size benefits. Both small and larger observations remain published. The
cardinalities differ, so these two points must not be fitted as a rows-only startup-cost model.

Set `json.consumers.profileDirectory` to an external local output directory to collect JFR
recordings of measured stock/native jobs after warmup. This is an opt-in local diagnostic.
Profiled output uses the distinct `json-consumers-profile` marker and must not be added to the
unprofiled timing cohort. The follow-up observations are in
`json-string-consumers-2026-12-31.json`; the earlier file remains unchanged.

## Row Payload Preservation Follow-Up

The subsequent correctness correction retains existing binary ROW payloads through native
temporal boundaries, including their nested row kinds and padding. Byte-backed nested strings
keep their own representation too. Generic rows do not acquire a synthetic binary payload.
This preserves the state keys used by clean-stock handoffs without restoring an interior host
Calc. The native library, SQL, input generator, resources and measurement method are unchanged.

The unprofiled follow-up on source `3444e9b48` retains both perimeter conversions and requires
both native Calcs, the watermark and the window to consume input. Two alternating warmup
pairs precede three measured pairs for each size:

| Rows / Keys | Paired Stock Trials (ms) | Native Trials (ms) | Stock Median | Native Median |
| --- | --- | --- | ---: | ---: |
| 100,000 / 64 | 110, 118, 124 | 169, 164, 157 | 118 | 164 |
| 1,000,000 / 1,024 | 829, 842, 847 | 831, 776, 777 | 842 | 777 |

The million-row median is about 1.08x faster than paired stock in this cohort. The short job
still loses. Earlier observations, including the 1.34x rowtime-binding cohort, remain published;
stock runtimes vary across the separate JVM cohorts, so those ratios must not be treated as an
isolated effect of adding ROW payload preservation. No universal latency improvement is claimed.
The [structured observations](json-string-consumer-boundaries-2026-12-31.json) record the exact
source and native-library hash, execution boundaries, trials and limitations.
