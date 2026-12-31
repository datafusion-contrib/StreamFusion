# Hudi SQL coverage

StreamFusion covers all **20 tracked Hudi SQL workload families** with Hudi 1.2.1
and Flink 1.18.1. An eligible query uses native Arrow file I/O or lookup cache
loading and matches stock Flink results. The matrix covers 16 batch and 16
streaming families, with 20 distinct families overall.

Hudi's released Java connector plans splits, resolves file-group assignments,
accesses configured storage, and coordinates checkpoints and commits. hudi-rs
decodes and merges file groups, routes Arrow batches, and stages COW and MOR
payloads. It requests byte ranges, output streams, and marker creation through
Java on local files and object stores. Arrow C Data exchanges payload batches
between libraries.

## SQL coverage

| Source family | Batch runtime | Streaming runtime |
|---|---|---|
| COW snapshot | Arrow scan | Bounded Arrow scan |
| MOR snapshot | Arrow scan | Bounded Arrow scan |
| Continuous COW | — | Exact-instant Arrow scan |
| Continuous MOR | — | Rust file-group merge and key deletes |
| MOR read-optimized | Base files only | Bounded base-file scan |
| Bounded COW incremental | Completion-time window | Bounded completion-time window |
| Bounded MOR incremental | Completion-time window | Bounded completion-time window |
| Lookup | Arrow cache loading | Arrow cache loading |
| Stored intermediate changelog | — | Stored Avro log operations and intermediate values |
| Full CDC | — | Bounded and continuous before/after changes |

| Sink family | Batch runtime | Streaming runtime |
|---|---|---|
| COW insert | Arrow append | Arrow append with checkpoint recovery |
| MOR insert | Arrow append | Arrow append with checkpoint recovery |
| COW upsert | Staged base-file mutations | Staged base-file mutations with checkpoint recovery |
| MOR upsert | Staged log writes | Staged log writes with checkpoint recovery |
| COW bulk insert | Staged base files | Batch-only operation |
| MOR bulk insert | Staged base files | Batch-only operation |
| Partition overwrite | Staged base files | Finite input |
| Table overwrite | Staged base files, including empty replacements | Finite input |
| SQL UPDATE | COW and MOR | — |
| SQL DELETE | COW and MOR | — |

The bounded incremental scans reuse the released Flink source's split
enumerator and check the selected file schemas during admission.
Read-optimized queries take its base-file-only path. The lookup reader
loads COW Arrow batches into the released Hudi lookup cache,
which handles refresh and sync/async lookup behavior in both runtimes.
Plain insert reuses the unbuffered append path. Bulk insert stages Parquet for
unpartitioned tables with the FLINK_STATE index and v9 metadata. Staged upserts
and overwrites use
the SIMPLE BUCKET index. Standalone SQL UPDATE and DELETE are batch DML,
while streaming jobs express the same mutations with RowKinds.

Stored intermediate changelogs use `changelog.enabled=true`,
`hoodie.datasource.merge.type=skip_merge`, and
`hoodie.logfile.data.block.format=avro`. They retain multiple operations for
the same key within a commit. Full CDC emits insert/delete rows and both
images of an update. The reader supports the three supplemental logging
modes and can infer MOR changes with `read.cdc.from.changelog=false`.
Both changelog families use Flink's streaming SQL planner. Bounded CDC also
uses that planner, with incremental query type and a start/end commit.

The staged handles use `MergeHandle::with_empty_file_group()` for COW upserts
into a fresh bucket and `AppendHandle::with_precombine(false)` for MOR flushes
that retain every mutation. Both options ship in
[Apache hudi-rs 0.8.0-rc.2](https://crates.io/crates/hudi-core/0.8.0-rc.2).
Staged writes use the released handles' direct markers. The Java coordinator
still reconciles marked files at commit or rollback. Native writes require
populated Hudi metadata fields and Parquet MOR data logs. Unsupported schemas,
timeline-server-based markers, metadata-table writes, Avro MOR log writes, and
supplemental CDC log writes retain the stock path.

`HudiFamilyCoverageTest` checks native SQL plan selection and stock parity
across batch and streaming. `NativeHudiSourceTest`, `NativeHudiMorSourceTest`,
and `HudiMorSinkTest` verify scan, append and mutation recovery.

## Local build

Use Rust 1.95 and JDK 17. Maven builds and packages the locked hudi-rs
revision. StreamFusion pins 0.8.0-rc.2 with patches for the fixed-length
Parquet DECIMAL layout used by Hudi Flink and Avro schema metadata for TIME
columns. Use a UTF-8 locale on macOS for Hadoop's Unicode partition fixture.

```sh
mvn -Phudi,flink-1.18 -pl streamfusion-hudi -am test \
  '-Dtest=*Hudi*Test' -Dsurefire.failIfNoSpecifiedTests=false
```

## Release-candidate performance

Local release builds used Apple M4, macOS 15.3.1, Temurin 17.0.17, Flink
1.18.1 and Hudi 1.2.1. Each engine ran two warmups and five timed trials
in rotating order. The two StreamFusion builds used the same engine and
SQL workloads. The stock control ran in each comparison. Timings are median
milliseconds with min–max ranges, through job completion or result collection.

| Workload | Stock in RC comparison | RC | Stock in fork comparison | Previous fork |
|---|---:|---:|---:|---:|
| MOR snapshot aggregate, 1M records and 250k updates | 846 (836–1,103) | 724 (619–776) | 847 (812–999) | 780 (735–872) |
| COW read, Calc and MOR upsert, 200k rows | 6,007 (3,094–7,542) | 1,384 (854–1,657) | 2,926 (2,913–3,071) | 705 (679–803) |
| COW read, Calc and MOR upsert, 1M rows | 13,416 (12,497–25,648) | 1,984 (1,415–2,794) | 17,317 (12,730–31,081) | 1,648 (1,501–3,313) |
| Bounded CDC, 200k change images | 1,177 (1,159–1,236) | 1,276 (1,117–1,421) | 1,174 (1,126–1,223) | 1,177 (1,132–1,268) |
| Bounded CDC, 1M change images | 3,102 (3,009–3,581) | 3,103 (3,003–3,294) | 3,036 (2,823–3,240) | 2,868 (2,816–2,986) |

The RC MOR snapshot aggregate took 14% less time than stock and 7% less time
than the fork. The RC MOR upsert pipeline completed 4.3–6.8× faster than its
paired stock trials. The large upsert ranges overlapped between native versions.
Concurrent host activity shifted the stock control in the 200k upsert
comparison, so that run cannot establish a release-to-fork change. The RC
bounded CDC scan was 8% slower than stock at 200k images and matched stock at
1M. Its medians were higher than the fork's at both sizes.

An isolated MOR append comparison alternated the Rust builds using 131,072
rows in 4,096-row batches, with precombine disabled. In two sets of 35 timed
flushes per build, the RC medians were 28.77 and 29.00 ms. The fork medians
were 30.18 and 30.63 ms. Both builds wrote 1,204,144 bytes per flush.

Each MOR write trial verifies stock readback and the log block's encoder.
The CDC fixture updates every key in one COW commit with `DATA_BEFORE_AFTER`
logging, then verifies the before/after counts and checksums from the bounded
query. Set the number of updated keys with `sf.hudi.benchmark.rows`.

```sh
mvn -Phudi,flink-1.18,bench -pl streamfusion-hudi -am test \
  '-Dtest=HudiFamilyCoverageTest#benchmarkBoundedCdc' \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dsf.hudi.benchmark=true -Dsf.hudi.benchmark.rows=500000
```

The Hudi native library was 28.7 MiB with the RC and 59.2 MiB with the fork on
this machine.

## Earlier bounded CDC performance

A release-mode run on Apple Silicon read a local COW commit that updated 100,000
keys with `DATA_BEFORE_AFTER` logging. Each job ran the same bounded query
(`SELECT id + ts, CONCAT(payload, '-cdc'), ts FROM changes`) and collected
all 200,000 rows. The payloads contained an 80-character string plus the key.
The timings include SQL planning, job startup, file reads, Calc and collection.
Each engine ran two warmups and five measured trials in rotating order.

| Execution path | Median ms | Min–max ms |
|---|---:|---:|
| Stock Flink and Hudi Java | 1,367 | 1,177–1,576 |
| Native Calc with Hudi Java reader | 1,356 | 1,171–1,380 |
| Native Calc with hudi-rs reader | 1,197 | 1,149–1,375 |

All trials returned 100,000 before images, 100,000 after images and the
same checksum. The native reader reduced median job time by 12% in this run.
The ranges overlapped.

## Earlier staged-handle profile

The original staged-handle comparison used a predecessor of the former Git
dependency. A run of 25 measured local flushes per case used 131,072 rows in
4,096-row batches on Apple Silicon. Timings are median wall-clock milliseconds
per flush, after one warmup.

| Handle | PR head | Preview |
|---|---:|---:|
| COW create | 27.47 | 27.52 |
| COW rewrite | 68.26 | 62.66 |
| MOR append, unique keys | 25.39 | 18.91 |
| MOR append, half duplicate keys | 17.78 | 16.06 |

The sampled append stack showed selection copying full Arrow batches twice.
Selecting data and delete indexes from the original batch removes one copy
in the general case and both copies when every row survives. The compared
output file sizes were identical. The standalone Parquet log-block encoder
took 14.33 ms for the same payload without Hudi metadata or file staging.

```sh
mkdir -p /absolute/path/to/scratch
cargo run --release --locked \
  --manifest-path native/hudi/Cargo.toml --example profile_handles \
  -- /absolute/path/to/scratch append 4096 25
```

The release-mode Flink snapshot aggregate used 200,000 records, 50,000
updates, two warmup rounds, and five timed rounds. The StreamFusion
columnar plan used the existing Java merge reader for one run and the
hudi-rs reader for the other. Median job times were 564 ms with the Java
reader and 568 ms with hudi-rs. The measured ranges overlapped
at 548–685 ms and 533–693 ms, respectively.
