# Parquet

**Status:** experimental. Unlike [Kafka](kafka.md), which is production-grade and documented in
depth, the Parquet native sink has not seen the same hardening — expect rough edges and treat
fallback to stock Flink as the normal, safe outcome.

## Source

Bounded filesystem scans can use this module's existing native decoder directly into
Arrow when feeding an admitted native batch island. Flink retains filesystem access,
credentials, recursive file discovery, split assignment, reader queues and checkpoint
serialization. Footer discovery creates one byte-range split per row group, including
on local and object-store filesystems without block locations. The decoder reads only
the row groups whose physical midpoint belongs to that split, preserving projected
column names and physical row order within each split. It checkpoints the number of
logical rows emitted within the split, then replays/skips those rows on restoration;
it does not count Arrow batches as rows. Existing whole-file native checkpoints remain
readable; new row-group checkpoints retain their byte range through Flink's split serializer.
This is a native-source state contract, not stock Parquet byte-split savepoint compatibility.

Initial admission requires fixed batch parallelism
(`execution.batch.adaptive.auto-parallelism.enabled=false`), a bounded, unpartitioned
`filesystem`/`parquet` table whose only options are `connector`, `format` and `path`,
physical columns only, and a nonempty top-level projection. Admitted output types are
INT, BIGINT, DATE, VARCHAR and DECIMAL with precision at most 18. Files must match the
declared physical schema; schema evolution is outside this admission. Filters must remain
in a downstream Calc. Pushed limits, nonempty metadata projections, nested projections,
other types/options and mixed row/Arrow consumers retain the stock reader and transpose.
A missing optional Parquet module or native library also retains the stock path.
`streamfusion.operator.fileSource.enabled=false` explicitly retains that path.

Shared scans whose consumers all accept Arrow reuse one source and the existing retained-view
share operator. Queued unconsumed Arrow batches close on cancellation. Decoder workspace is
reserved from the same process-wide task-off-heap authority before loading row groups;
only projected column chunks count toward its compressed-plus-uncompressed estimate.
Imported output buffers are charged by the shared Arrow allocator for their own lifetime.
There is no separate source memory allowance. Workspace estimates include only the
selected row groups and projected chunks. Parallel source readers can share one file
when it contains multiple row groups; a single row group remains indivisible. Footer
reads during enumeration use the same host filesystem and credentials as task reads;
the optional native Parquet library must be available on the coordinator as well
as the task workers.

See the [TPC-H benchmark](../benchmarks/tpch.md) for the same-file stock/native comparison
and its earlier stock-reader baseline. Streaming filesystem scans continue to use Flink's
stock reader. [Paimon streaming sources](paimon.md#streaming-source)
use this module's native decoder over Java-owned FileIO, including admitted snapshot merges and
changelog tailing. ORC uses the same file lifecycle through its separate [ORC module](orc.md).

## Sink

Statement `OPTIONS` hints override declared table options before native matching and writer
construction. The destination path, format settings and writer parallelism match the stock
factory on both Flink lines; the shared resolver keeps the catalog table unchanged.

The sink accepts **any filesystem Flink has a plugin for** (`file:`/`s3:`/`gs:`/`abfs:`/`hdfs:`/…).
The native side only encodes Parquet bytes; Flink's own recoverable output streams do the I/O, so
filesystem plugins, credentials, exactly-once commit, bucket assignment, file naming, and partition
commit all remain Flink's own code. Each open Flink part file owns a parquet-rs writer.
INT64 files use the standard `ArrowWriter`. INT96 files combine its Arrow column encoders with
parquet-rs' typed INT96 encoder, preserving nested definition/repetition levels. Both consume
Arrow batches directly and send encoded bytes through a reusable, bounded one-MiB JNI bridge,
without transposing the batches through Java rows.

Flink also owns file rolling. Part files roll on checkpoints, configured size, rollover time, or
inactivity using the normal `sink.rolling-policy.*` options. Size checks observe the bytes already
drained to Flink's stream, so—as with the stock bulk writer—the visible size advances at completed
row-group granularity. `BulkWriter.flush()` is intentionally a no-op: the standard Arrow writer
closes its active row group and writes the footer when Flink finishes the part file. The INT96
adapter also closes row groups at the configured byte threshold, checking every 1,024 input rows.
Its pending timestamp values and levels count toward that threshold.

Writer admission is whitelist-first. Supported tables translate the effective DDL-over-Hadoop
configuration for compression, row-group/page/dictionary sizes, dictionary encoding,
writer version, and timestamp unit. Known Flink no-op keys are ignored explicitly; an unknown
`parquet.*` writer key falls back instead of being silently accepted. Flink still owns rolling,
partition commit, and filesystem-specific options without translation. `ROW`, `ARRAY`, `MAP`, and
`MULTISET` are encoded recursively with Flink's exact three-level Parquet list/map layout,
including the legacy `MAP_KEY_VALUE` annotation on each repeated `key_value` group. Nested dates,
decimals, times, and timestamps use the same host-compatible leaf encoding as top-level columns.
`BINARY(n)` Arrow buffers are converted to Parquet `BYTE_ARRAY`, matching Flink and Paimon
rather than Parquet fixed-length byte arrays; nulls, nested fields and sliced batches are preserved.
For top-level legacy binary casts and Flink 1.18 `ENCODE`, the native writer imports the
actual variable-width Arrow field and writes its full bytes to the same Parquet `BYTE_ARRAY`.
The `parquet_io` release fixture verifies complete and selected writes at 16 and 1,024 rows,
with actual widths up to 4,096 bytes and a mixture of NULL and empty values.
The prepared writer comparison on Flink 2.2.1 and Temurin 17 starts with matching RowData
and Arrow data. It writes 64 batches of 1,024 rows to the same Java memory stream, with Snappy,
NULLs and varying actual widths. Native timing starts in Rust after Arrow preparation and includes
the JNI output drain and footer. Four warmups and nine alternating trials gave the following medians.

| Maximum bytes | Stock elapsed (ms) | Native elapsed (ms) | Native range (ms) |
| --- | ---: | ---: | ---: |
| 8 | 5.84 | 1.57 | 1.54–1.60 |
| 264 | 13.73 | 2.18 | 2.13–2.21 |
| 1,024 | 39.40 | 4.02 | 3.95–4.10 |

Use the `legacy_binary_write` release example with the Flink benchmark classpath in
`SF_NATIVE_BENCH_CLASSPATH` and arguments `1024 <maximum bytes> 64`.

The row-source filesystem benchmark at 200,000 rows gave stock/native median elapsed times
of 0.227/0.243 s with 264-character input spans and 0.400/0.463 s with 1,024-character spans.
Five trials per engine retain the cast, the input transpose, file encoding and Flink's commit.
These remain slower complete jobs at both widths. The preceding planner used the stock writer
for these schemas. Use `-Pbench,benchmarks -Dtest=LegacyBinaryParquetBenchmark` with
`SF_BENCHMARK=true` to reproduce.

The partitioned SQL parity test compares stock and native footer schemas and rows with MAP columns.

Partition grouping can produce Arrow slices starting at any row. Before exporting them to
Java, the native C Data bridge rebases sliced BOOLEAN value and validity bitmaps to bit zero:
the released Arrow Java importer does not apply the C array's bit offset to Boolean buffers.
Byte-aligned slices share bitmap buffer views; other offsets copy only the affected bitmaps.
Other column buffers retain their existing ownership and slicing. This also covers nested
Boolean children and the cached-schema export path, without transposing complete rows.
Regression tests on both supported Flink lines verify typed stock-reader readback and exact
partition directories for BOOLEAN keys, nullable BOOLEAN payloads under BOOLEAN and STRING
keys, byte/word-boundary slices, the two-row true/false case, and repeated alternating batches.
NULL partition keys retain Flink's default partition-directory routing.

Falls back to Flink on:

- INT64 timestamp columns without `'parquet.utc-timezone' = 'true'` set.
- Unsupported leaf types such as `RAW` and intervals, including when nested.
- Extended collection layouts produced by generated collection/constructor programs. These results
  require a row sink and retain whole-query fallback; ordinary nullable primitive array results
  still use the native sink. See [collection boundaries](../operators/calc-filter.md#collection-expressions).
- Tables where every column is a partition key, leaving a zero-column file schema.
- `'auto-compaction' = 'true'`.
- Unsupported compression codecs, or multithreaded zstd.
- `INSERT OVERWRITE`.
- A nullable query field assigned to a `NOT NULL` target, or a bounded `CHAR`/`VARCHAR` or
  `BINARY`/`VARBINARY` target while `table.exec.sink.type-length-enforcer` is enabled. The stock
  sink path preserves Flink's configured fail/drop and trim/pad/error behavior.
- A changelog (retracting) input through the standard filesystem connector. The benchmark-only
  `changelog-parquet` connector can persist the raw physical change stream with a native
  `_row_kind` column; it is not a materialized-table sink.

On the 2M-event, four-partition Kafka JSON Nexmark sink diagnostic (memory state, mini-batching off,
one warmup, best of three), all 23 queries supported by Flink completed and StreamFusion's suite
geomean was **1.535×** the stock parquet-mr path. See [Benchmarks](../benchmarks.md#parquet-delta-and-paimon-sink-diagnostics)
for the exact method and reproduction commands.

See [Deployment](../deployment.md) for the JARs a Parquet sink needs.

## Timestamp values

The native reader converts physical timestamp units into the engine's millisecond/fraction pair.
INT96 requires two aligned column reads with the released Arrow API: milliseconds retain the date,
and wrapping subtraction of the nanosecond read recovers the fraction. This preserves wide dates,
nested values and nulls without row materialization. INT64 timestamps need one read. The sink floors
to its configured physical unit and matches Flink's Java `long` overflow at that file boundary.
An explicitly selected INT64 nanosecond unit therefore still cannot represent dates outside roughly
1677–2262; use microseconds for wide SQL dates when six fractional digits suffice. This physical
format limit does not affect the lossless representation inside operators and checkpoints.
With `parquet.write.int64.timestamp=false` (the host default), the sink writes INT96 instead.
As in Flink, `parquet.timestamp.time.unit` is ignored for INT96, including unrecognized values.
It preserves the complete millisecond/fraction value as a Julian day and nanoseconds within the
day, matching Flink's truncating division and remainder even before 1970. INT96 does not narrow
the value through an i64 epoch-nanosecond intermediate. Nested timestamps, null/empty collections,
partition projection and sliced batches use the same encoding. For INT96 local-timezone output,
one JVM callback per timestamp column converts the millisecond/fraction pairs using Flink's
`TimestampData.toTimestamp()` and the host writer's Julian-day arithmetic. This preserves default
JVM timezone, daylight-saving gaps/overlaps and the legacy calendar before 1582. The result is a
column of twelve-byte values, encoded by the native writer without a rowwise table transpose.
INT64 local-timezone output remains outside admission.

## Flink 1.18 file schema

The development profile preserves the older host writer's declared map-key nullability. The native
file encoder applies that property to the Arrow write schema and the Parquet descriptor together,
so definition levels agree and keys survive readback. Operator batches retain their existing Arrow
representation. The partitioned SQL sink parity check compares data, directories, success markers
and complete footer schemas. See [Flink line compatibility](../flink-compatibility.md).

## Nested ROW execution metadata

Internal nested RowKind children remain outside persisted SQL schemas. File schemas and
reader projections contain only declared fields; Arrow file writes retain the original
value buffers while excluding these execution sidecars. Nested ROWs loaded from files have
INSERT kind, matching Flink. Top-level changelog columns retain their existing contract.
See [nested Java scalar results](../operators/calc-filter.md#nested-java-scalar-results).
