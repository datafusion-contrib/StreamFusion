# hudi-rs integration preview

The preview pairs StreamFusion's `codex/hudi-18-families` with the hudi-rs
`codex/streamfusion-staged-handles` branch at `2d3b838`. It is an opt-in
local-filesystem build for Hudi 1.2.1 and Flink 1.18.1. The Rust branch
adds two compatibility options, stable in-memory replay, and a copy reduction on top of
[apache/hudi-rs#1212](https://github.com/apache/hudi-rs/pull/1212).

Hudi's Java connector plans splits, routes changes to buckets, creates
markers, runs recovery, and commits. The preview sends Arrow batches
to the Rust file-group reader and staged write handles. Arrow C Data
bridges the two Arrow versions without a row conversion.

## SQL coverage

The preview covers **18 of the original 20 workload families** on Flink 1.18.1
and Hudi 1.2.1. A covered family has an eligible SQL path with native Arrow
file I/O or lookup cache loading and stock-equivalent results. Each family
uses the runtime modes below. The matrix has 16 verified families in batch
and 14 in streaming, with 18 distinct families overall.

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
| Stored intermediate changelog | Stock | Stock |
| Full CDC | Stock | Stock |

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
| SQL UPDATE | COW and MOR | Upsert changelog input |
| SQL DELETE | COW and MOR | Delete changelog input |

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

The staged handles use `MergeHandle::with_empty_file_group()` for
precombined COW upserts into a fresh bucket and
`AppendHandle::with_precombine(false)` for MOR flushes that retain
every mutation. The reader build uses the in-memory merge path. Cloud
storage, metadata-table writes, partial updates, and native MOR changelog
payload reads remain outside the preview scope.

`HudiFamilyCoverageTest` compares the added paths against stock reads,
checks native plan selection, and exercises standalone DML on both table
types. `NativeHudiSourceTest`, `NativeHudiMorSourceTest`, and
`HudiMorSinkTest` cover the original scan, append, and mutation recovery
contracts.

## Local build

Check out the hudi-rs preview branch in a separate worktree, then run
these commands from the StreamFusion preview checkout using Rust 1.95 and
JDK 17.

```sh
HUDI_RS_PREVIEW=/absolute/path/to/hudi-rs-preview
HUDI_RS_PATCH="patch.\"https://github.com/jordepic/hudi-rs.git\".hudi-core.path=\"$HUDI_RS_PREVIEW/crates/core\""
cargo --config "$HUDI_RS_PATCH" build --locked --manifest-path native/hudi-preview/Cargo.toml
cargo build --locked --manifest-path native/Cargo.toml --no-default-features -p streamfusion -p streamfusion-parquet
mvn -Phudi,flink-1.18 -pl streamfusion-hudi -am test \
  -Dtest=HudiFamilyCoverageTest,HudiMorSinkTest,NativeHudiMorSourceTest,NativeHudiSourceTest \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dnative.build.skip=true -Dnative.test.resource.skip=true \
  "-Dsf.extraJvmArgs=-Djava.library.path=$PWD/native/target/debug:$PWD/native/hudi-preview/target/debug"
```

## Release profile

The standalone handle example stages local files. A run of 25 measured flushes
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
cargo --config "$HUDI_RS_PATCH" run --release --locked \
  --manifest-path native/hudi-preview/Cargo.toml --example profile_handles \
  -- /absolute/path/to/scratch append 4096 25
```

The release-mode Flink snapshot aggregate used 200,000 records, 50,000
updates, two warmup rounds, and five timed rounds. The StreamFusion
columnar plan used the existing Java merge reader for one run and the
hudi-rs reader for the other. Median job times were 564 ms with the Java
reader and 568 ms with hudi-rs. The measured ranges overlapped
at 548–685 ms and 533–693 ms, respectively.

The initial staged-handle integration removed 371 production Java lines and added 583, a net
increase of 212 lines for the new planner and staging boundary. That
initial JNI library added 412 Rust lines. Extending the existing hudi-rs
Arrow C API to stream Flink-planned splits and stage writes would let both
engines share more of that boundary. A reader that emits MOR deletes
with record keys and RowKinds would let StreamFusion retire the current
Java MOR changelog reader.
