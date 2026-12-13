# Hudi SQL coverage

StreamFusion covers all **20 tracked Hudi SQL workload families** with Hudi 1.2.1
and Flink 1.18.1. An eligible query uses native Arrow file I/O or lookup cache
loading and matches stock Flink results. The matrix covers 16 batch and 16
streaming families, with 20 distinct families overall.

Hudi's released Java connector plans splits, routes changes to buckets, creates
markers, manages checkpoint recovery, and commits. The hudi-rs library reads
eligible local file groups and stages COW and MOR mutations. Arrow C Data
exchanges payload batches between libraries.

## SQL coverage

| Source family | Batch runtime | Streaming runtime |
|---|---|---|
| COW snapshot | Arrow scan | Bounded Arrow scan |
| MOR snapshot | Arrow scan | Bounded Arrow scan |
| Continuous COW | — | Exact-instant Arrow scan |
| Continuous MOR | — | Arrow scan with Hudi's Java merger and key deletes |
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
loads local COW Arrow batches into the released Hudi lookup cache,
which handles refresh and sync/async lookup behavior in both runtimes.
Plain insert reuses the unbuffered append path with metadata fields
disabled. Bulk insert stages Parquet for unpartitioned local tables with
the FLINK_STATE index and v9 metadata. Staged upserts and overwrites use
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
that retain every mutation. StreamFusion pins
[jordepic/hudi-rs at `4a7df6b`](https://github.com/jordepic/hudi-rs/commit/4a7df6b5f317bea3e0c018e977efafe786f30c63),
which adds those options to
[Apache hudi-rs at `4b9b43f`](https://github.com/apache/hudi-rs/commit/4b9b43fa0429e592b7599682cfe4740acff16997).
The native hudi-rs paths are for local storage. Unsupported
schemas, cloud-backed staged mutations, metadata-table writes, and CDC
log writing use the stock path.

`HudiFamilyCoverageTest` checks native SQL plan selection and stock parity
across batch and streaming. `NativeHudiSourceTest`, `NativeHudiMorSourceTest`,
and `HudiMorSinkTest` verify scan, append and mutation recovery.

## Local build

Use Rust 1.95 and JDK 17. Maven builds the hudi-rs library from its locked
Git revision and packages it in the Hudi module.

```sh
mvn -Phudi,flink-1.18 -pl streamfusion-hudi -am test \
  '-Dtest=*Hudi*Test' -Dsurefire.failIfNoSpecifiedTests=false
```

## Bounded CDC performance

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

The original staged-handle comparison used a predecessor of the current pin. The standalone example stages local files. A run of 25 measured flushes
per case used 131,072 rows in 4,096-row batches on Apple Silicon. Timings are
median wall-clock milliseconds per flush, after one warmup.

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
