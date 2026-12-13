# Native SQL updates on 2026-12-13

The comparison uses Apple M4, macOS 15.3.1, Temurin JDK 17.0.17, Flink 2.2.1,
parallelism one, and optimized Rust. The preceding StreamFusion build is
`f8ec91185ee47da71640a408097c11df181429ba`. Stock runs use that released
Flink with the planner disabled.

The measured native library SHA-256 values are
`f0d709dc4ae1b2cafa1c3ff0b0b01cc156b16b805cfe23ecf508cc5d35302ac2` for
the candidate and `f623c9c2c00e144ec8de659d88ec5b861f6486a9569e99bb0cfea67189e0defe`
for the preceding build. The byte-backed Calc also has a control at
[#673](https://github.com/datafusion-contrib/StreamFusion/pull/673),
`099d27102949bedc1046a32efad971b02a873902`, with native library SHA-256
`32139132759b6280eca730b88b5f7806a09b9d167d450882f8c7216e666595ee`.

## RocksDB update diagnostic

`outer_join_storage_profile` runs the production Rust FULL JOIN operator.
It seeds 4,096 left rows and one right row per key, flushes the state, and
times 64 updates that replace the old row with a different value. Each trial
checks the emitted changelog size. Two warmups precede five measured trials,
with the three storage policies interleaved. This starts on prepared Arrow
and measures the update operator. Whole-job timings below include both
transposes and the initial inserts.

The selected policy uses record state for nonunique join-key sides and
buckets for join-key-unique sides. The reference policies use the old
bucket representation or record state on both sides. Time, block reads,
memtable writes, RocksDB logical database writes, and flush output are
medians. Reservation is the sum of peak tracked native memory reservations,
in bytes. It covers the probe cache and work charged to the native pool.
RocksDB counted zero compaction bytes in this update experiment.

| Distribution | Policy | Median ms | Measured ms | Block read bytes | Memtable write µs | Database write bytes | Flush bytes | Reservation bytes |
| --- | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| Hot, one key | Bucket | 12.103 | 12.175, 12.367, 11.736, 12.016, 12.103 | 172,174 | 767.3 | 11,017,984 | 174,550 | 0 |
| Hot, one key | Records | 5.597 | 5.644, 5.550, 5.548, 5.693, 5.597 | 4,154 | 89.5 | 7,872 | 4,452 | 3,554 |
| Hot, one key | Selected | 4.375 | 4.330, 4.378, 4.388, 4.375, 4.358 | 4,121 | 163.4 | 13,120 | 5,726 | 2,048 |
| Uniform, 128 keys | Bucket | 4.171 | 4.166, 4.171, 4.171, 4.173, 4.194 | 152,962 | 166.9 | 93,888 | 95,973 | 0 |
| Uniform, 128 keys | Records | 6.276 | 6.268, 6.327, 6.276, 6.470, 6.260 | 153,278 | 92.4 | 7,872 | 6,643 | 3,554 |
| Uniform, 128 keys | Selected | 5.496 | 5.483, 5.506, 5.496, 5.504, 5.386 | 149,512 | 169.9 | 13,120 | 12,622 | 2,048 |
| Unique, 4,096 keys | Bucket | 4.408 | 4.445, 4.408, 4.381, 4.406, 4.453 | 332,690 | 156.8 | 10,496 | 11,958 | 0 |
| Unique, 4,096 keys | Records | 7.356 | 7.441, 7.247, 7.402, 7.213, 7.356 | 470,656 | 135.6 | 11,264 | 10,809 | 3,554 |
| Unique, 4,096 keys | Selected | 4.452 | 4.452, 4.432, 4.432, 4.452, 4.462 | 332,690 | 157.9 | 10,496 | 11,958 | 0 |

The selected hot-key path was 2.77× faster and wrote 0.12% of the prior
logical database bytes. Uniform updates took 32% longer despite lower flush
output. Keeping buckets for unique join keys preserved those write volumes
and brought the foreground duration within 1.1% of the bucket control.

The separately timed codec loop in `join_record_profile` serializes 64
whole buckets or 64 changed record headers. Bucket and record CPU measurements
were 4.667 µs and 0.208 µs at depth one, 45.167 µs and 0.208 µs at uniform
depth eight, and 44.475 ms and 0.292 µs at hot-key depth 4,096 with 1 KiB
payloads. The same diagnostic intentionally hydrates all same-side records.
That record loop took 0.765 s on the hot key against 0.219 s for buckets,
even with less serialization. The production path point-probes changed
records and takes opposite-side candidates from a bounded cache or iterator.

```sh
cargo test --manifest-path native/Cargo.toml -p streamfusion --release --lib \
  outer_join_storage_profile -- --ignored --nocapture
cargo test --manifest-path native/Cargo.toml -p streamfusion --release --lib \
  join_record_profile -- --ignored --nocapture
```

## Complete streaming jobs

Each query uses bounded row sources and a blackhole row sink. The measured
job retains the row-to-Arrow and Arrow-to-row transitions. All runs include
job submission and completion. The byte-backed query compiles and reloads
its plan before timing. Two warmups precede five measured trials. Stock and
candidate alternate order for each trial, while preceding StreamFusion runs
as a separate Maven process with the same workload. These short jobs include
startup costs, and their ratios describe elapsed job time.

- **Outer join.** The LEFT JOIN seeds 8,192 rows with 128-byte payloads,
  then replaces 256 rows using UPDATE_BEFORE and UPDATE_AFTER. The build
  side has one row per key. Both engines use RocksDB. The harness requires
  positive native updating-join input work in both StreamFusion cohorts.
- **Signed HOP.** 32,768 logical rows across 64 groups each produce an
  insert and an update pair. Watermarks close ten-second windows at
  five-second slides. The query computes MIN, filtered MAX, and COUNT
  DISTINCT. Flink uses RocksDB keyed state. The mixed native window uses
  heap accumulators with checkpoint support. The harness requires positive
  native work in each expected stage. The preceding planner retains the
  Flink window for this aggregate mix.
- **Byte-backed Calc.** The compiled plan reads 262,144 fixture rows,
  including malformed STRING bytes, into stock GROUP BY, then projects and
  filters with a byte-backed Calc. The harness requires positive native Calc
  work after the aggregate. The preceding compiled plan uses stock operators
  for this shape.
- **Scalar functions.** 262,144 input rows exercise extraction-all on
  264-byte ASCII strings, including cardinality of extraction-all and of a
  split map. FROM_UNIXTIME uses integer seconds and an input
  column supplying `yyyyMMddHHmm` in UTC. Input projection controls expose
  overhead from each schema.

All measured trials are in milliseconds. Ratios are the stock and preceding
medians divided by the candidate median, respectively.

| Job | Stock Flink | Preceding StreamFusion | Candidate | Median ratios |
| --- | --- | --- | --- | ---: |
| Outer join, 1 key | 158.5, 156.1, 158.4, 153.4, 149.5 | 134.2, 91.9, 80.5, 82.1, 82.0 | 97.3, 96.1, 96.4, 95.4, 98.1 | 1.62× / 0.85× |
| Outer join, 256 keys | 158.7, 156.4, 163.1, 158.6, 162.1 | 82.9, 81.1, 81.5, 85.9, 87.2 | 94.5, 90.8, 97.8, 94.6, 93.9 | 1.68× / 0.88× |
| Outer join, 8,192 keys | 182.8, 180.2, 181.4, 178.0, 182.4 | 110.5, 115.1, 112.2, 116.2, 115.5 | 132.4, 137.6, 130.9, 137.8, 132.8 | 1.37× / 0.87× |
| Byte-backed Calc after stock GROUP BY | 225.2, 246.4, 227.5, 218.0, 225.9 | 298.3, 305.9, 284.3, 274.0, 280.6 | 218.7, 228.8, 218.5, 239.1, 220.3 | 1.03× / 1.29× |
| Signed HOP, one phase | 952.4, 922.5, 940.1, 938.3, 931.4 | 923.5, 920.8, 906.6, 914.9, 907.1 | 119.1, 121.7, 123.4, 123.4, 126.4 | 7.60× / 7.41× |
| Signed HOP, two phases | 529.6, 460.4, 545.8, 464.4, 537.8 | 525.3, 538.4, 533.2, 694.8, 606.1 | 132.6, 139.1, 135.6, 131.7, 134.9 | 3.93× / 3.99× |
| String projection control | 186.4, 174.1, 178.4, 171.6, 169.5 | 168.8, 166.7, 175.8, 169.8, 164.2 | 180.2, 178.1, 174.7, 178.4, 173.2 | 0.98× / 0.95× |
| Epoch projection control | 104.3, 100.4, 105.3, 101.9, 103.3 | 100.7, 92.4, 97.5, 98.7, 97.7 | 97.1, 91.4, 93.9, 85.4, 97.0 | 1.10× / 1.04× |
| REGEXP_EXTRACT_ALL | 630.3, 628.1, 621.2, 637.3, 623.9 | 697.8, 697.4, 690.7, 691.6, 696.5 | 728.0, 726.1, 729.0, 726.5, 730.1 | 0.86× / 0.96× |
| FROM_UNIXTIME | 160.0, 152.7, 152.6, 148.3, 159.3 | 170.5, 164.6, 167.8, 164.5, 168.6 | 142.5, 144.0, 146.4, 136.5, 143.0 | 1.07× / 1.17× |
| CARDINALITY(REGEXP_EXTRACT_ALL) | 489.5, 486.6, 492.0, 487.2, 482.4 | 500.3, 496.6, 506.7, 493.1, 496.8 | 173.8, 165.3, 172.1, 169.4, 168.9 | 2.88× / 2.93× |
| CARDINALITY(STR_TO_MAP) | 625.8, 618.2, 616.8, 624.8, 628.8 | 688.3, 697.1, 699.6, 700.1, 695.3 | 434.1, 406.3, 419.2, 421.4, 425.3 | 1.48× / 1.65× |

The 256 replacements are clustered in a few input batches. The outer join
reduced RocksDB traffic in the component diagnostic and took 14–18% longer
than preceding StreamFusion across these complete-job medians. It stayed
faster than stock Flink. The standalone regex projection also took longer
than both controls. The two fused cardinality queries finished sooner
than both controls. The byte-backed Calc improved on the previous
compiled-plan route and was within 3% of stock Flink. The original #673
control took 292.3, 282.2, 267.9, 262.1, and 271.5 ms. The candidate
was 1.23× faster by median.

Run the complete jobs locally with the optimized library on the test JVM's
library path. The preceding checkout needs the same benchmark harnesses and
the fixture connector's `utf8=false` test option.

```sh
SF_BENCHMARK=true mvn -pl streamfusion-runtime -am test -Pbench,benchmarks \
  -Dsurefire.failIfNoSpecifiedTests=false -Dsf.testForks=1 \
  '-Dtest=UpdatingOuterJoinBenchmark,SignedWindowJobBenchmark,ScalarFunctionBenchmark#individualFunctions,ByteStringConcatPipelineBenchmark#compiledCalcAfterStockGroup' \
  -DouterJoin.rows=8192 -DouterJoin.changes=256 -DouterJoin.warmup=2 -DouterJoin.runs=5 \
  -DsignedWindow.rows=32768 -DsignedWindow.warmup=2 -DsignedWindow.runs=5 \
  -Dbyte.concat.rows=262144 -Dbyte.concat.warmups=2 -Dbyte.concat.runs=5 \
  -Dscalar.functions=REGEXP_EXTRACT_ALL,FROM_UNIXTIME_BRIDGE,REGEXP_EXTRACT_ALL_CARDINALITY,STR_TO_MAP_CARDINALITY \
  -Dscalar.rows=262144 -Dscalar.bytes=264 -Dscalar.warmup=2 -Dscalar.runs=5
```

For the preceding revision, set `outerJoin.engine`, `signedWindow.engine`,
`byte.concat.engine`, and `scalar.engine` to `native`. Set
`signedWindow.expectNative` and `byte.concat.expectNative` to `false` for
the previously unsupported window and byte-backed Calc routes.
