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

The previous binary is optimized with mimalloc and without the RocksDB feature; the candidate
binary also includes RocksDB support. Both measurements use the memory backend. The unused
feature difference and separate JVM cohorts limit fine-grained previous/candidate comparisons.
The stock/candidate pairs use the same candidate binary and runtime configuration.

## Observations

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
trials are 1,017-1,051 ms, versus stock 1,774-1,878 ms. The small rank cohort is dominated by
startup/JIT variability and is not evidence of the same sustained gain.

The nested-time/window composition is slower: 1,455 ms versus 1,067 ms at a million rows,
and 244 ms versus 148 ms at 100,000 rows. It also loses to the previous partial-native route.
This path is correctness-verified groundwork, **not completed acceleration work**. The PR must
remain draft until this regression is optimized or the maintainer explicitly accepts the
measured tradeoff under the repository's performance policy. Do not use these results to claim
that native nested-field propagation is faster than Flink.

The next investigation should profile the full worker, including nested row/Arrow conversion,
STRING bytes/cache materialization, intermediate Calc output, watermark handling and window
state. Unused nested text is a pruning hypothesis, not a measured root cause. Any pruning must
prove that no consumer observes those bytes, Java caches, parent validity or rowtime failures;
it must also preserve sharing, checkpoint/recovery and observable STRING-output controls.
