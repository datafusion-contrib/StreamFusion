# Apache Hudi

**Status: experimental.**

See the [coverage matrix](hudi-rs-preview.md) for the 20 tracked SQL workload families and their supported modes.
The TPC-H and TPC-DS benchmarks measure batch queries from Hudi input through the output commit.
[TPC-H](../benchmarks/tpch.md#hudi-input-and-output) · [TPC-DS](../benchmarks/tpcds.md#hudi-input-and-output)

The optional `streamfusion-hudi-flink1.18` module targets the released Hudi 1.2.1
Flink 1.18 bundle. There is no released Hudi Flink 2.2 bundle. Build with
`-Phudi,flink-1.18`; the module rejects other Flink lines. Install the matching
StreamFusion loader/core, `streamfusion-hudi-flink1.18`,
`streamfusion-parquet-flink1.18`, and Hudi's normal
`hudi-flink1.18-bundle-1.2.1` JAR. The Hudi module packages its own native
library for the released hudi-rs reader and write handles.

## Bounded snapshot source

Both SQL runtimes admit bounded COPY_ON_WRITE
Parquet snapshot reads using Hudi's Source V2 (`read.source-v2.enabled=true`).
Payload types include BOOLEAN, INT, BIGINT, FLOAT, DOUBLE, DECIMAL,
STRING/VARCHAR, BINARY/VARBINARY, DATE, TIME through millisecond precision,
and TIMESTAMP/TIMESTAMP_LTZ at precision 3 or 6.
ROW, ARRAY and MAP payloads can nest these types. TINYINT and SMALLINT remain
stock because Hudi's Avro schema normalizes them to INT. Top-level projection,
reordered columns and NULLs remain columnar. SQL admission requires
an immediate columnar consumer, such as a native Calc or aggregate; a bare scan
returning rows retains stock Hudi to avoid a decode-to-Arrow-to-row detour. Every selected base file must have the requested physical
column names and matching types. Java Hudi resolves the visible files. Rust checks their Parquet footer schemas during admission. Physical schema mismatches use the stock source.
Batch planning shares the verified scan between UTF-8 admission and source
replacement. Partitioned tables retain Hudi's partition discovery and pruning. SQL filter
pushdown is admitted because the pinned Hudi source leaves every input filter
in Flink's remaining-filter list; the downstream Calc evaluates the residual
predicate. Direct DataStream admission rejects unapplied predicates.
Hudi's binary/string physical normalization is shared by fixed-length binary,
bounded VARCHAR and VARBINARY declarations. BINARY uses the shared variable
Arrow binary transport; disabling both experimental binary transport features
retains stock Hudi for BINARY columns. Other timestamp precisions stay stock
because Hudi normalizes their table schemas differently from their file encoding.

Hudi's original factory constructs its source before the task reader is replaced,
following the existing version-gated Iceberg adapter pattern. The factory method
is accessed only for the pinned released implementation. Java retains timeline
visibility, discovery, assignment, split state and checkpoint serializers.
Java qualifies absolute paths that omit a URI scheme with the table's storage
URI. hudi-rs requests byte ranges through Hudi's authenticated Java seekable
storage stream and exports Arrow record batches.

Checkpoint offsets count emitted logical rows, not prefetched batches. Restoration
can change decoder batch size and resume inside a batch. Unclaimed fetched batches
are explicitly released during reader close; emitted batches remain owned by the
downstream consumer and survive decoder close.
`nativeHudiBatches` and `nativeHudiRows` measure native output. The source
input-record counter counts logical rows.

The public `NativeHudiSource.from` entry point applies the same admission
policy for direct DataStream use.

## Continuous COW source

The same columnar reader also admits continuous COW reads on version-9 tables
with stored Hudi metadata. Java's original continuous enumerator selects completed
commits, handles the requested start commit and owns discovery/checkpoint state.
`read.streaming.enabled=true`, `read.streaming.check-interval`, `read.start-commit`
and `read.commits.limit` are admitted. An absent start retains Hudi's latest-commit
behavior; `earliest` includes the initial snapshot. An end-commit bound stays stock.

For each changed file Java supplies the selected requested instants. hudi-rs
filters by the stored commit times before exporting the projection. This
prevents a rewritten COW file from re-emitting unchanged rows. Restore offsets
count emitted rows. Streaming COW retains Flink's insert-only post-images.

The continuous snapshot path requires version-9 commit metadata and an open-ended
commit window. Bounded incremental and changelog queries use their own admission rules. The same source schema/projection restrictions apply.

## MOR snapshot and continuous sources

Java Hudi owns timeline visibility, discovery, split planning, state, and byte
range access on local files and object stores. hudi-rs checks Parquet and MOR
headers, decodes file payloads, applies rollback blocks, selects update and
delete winners, and projects Arrow batches. Admission covers full-row
commit-time and event-time merges on version-9 tables with a single INT or
BIGINT ordering field. Partial updates, custom mergers, and ordinary MOR
snapshots with non-Parquet data logs use the stock source.

Continuous MOR uses the same Rust file-group reader with Java's Source V2
fetcher and enumerator. With `changelog.enabled=true`, it emits insert
post-images and key-only deletes as stock Flink does. Restoring a split
replays the file group and resumes at the stored logical row offset.

## Changelog sources

For version-9 tables with supported scalar schemas, Hudi Java selects the
files and reads their byte ranges through the configured Hadoop filesystem.
hudi-rs decodes the files and emits Arrow batches with Flink row kinds. The
same Java filesystem supplies base files for supported COPY_ON_WRITE lookups.
The storage handoff works with filesystem credentials configured for Hudi.

Stored intermediate reads preserve the operations and values in Avro logs
from within one commit. Full CDC emits inserts, deletes, and before/after
images. CDC can use supplemental logs or infer changes from file slices.
Both use the streaming SQL planner, including bounded incremental CDC.
Split recovery replays the file group and resumes at the emitted row offset.
The opt-in `SF_HUDI_S3_TEST=true` test runs bounded CDC and lookup against
an authenticated S3-compatible MinIO endpoint. It also checks native COW append and MOR upsert through the same storage contract.

## Arrow writes

The released Rust handles stage COW and MOR appends, COW rewrites and MOR log
writes. Rust derives record keys and partition paths, groups Arrow batches
for the fixed-size SIMPLE bucket index, and encodes the commit payload.
Java opens the authenticated output stream, resolves file-group assignments,
sets the write instant and token, maintains partition metadata, and coordinates
checkpoints and commits. Java also performs the storage operations for the
direct write markers requested by the Rust handles.

Accelerated writes require `hoodie.populate.meta.fields=true`, Parquet base
files, and explicit record-key fields. MOR writes also require
`hoodie.logfile.data.block.format=parquet`. Supplemental CDC, stored row-kind
writes and Avro MOR writes use stock Flink. Native Hudi stages DECIMAL values
as fixed-length Parquet byte arrays, preserving scale and precision for stock
Hudi Flink readers. The planner diagnostics report why an ineligible sink
used stock.

Append uses the unbuffered insert path. Explicit version-9 SIMPLE bucket
writes support full-row commit-time merging or a NOT NULL INT or BIGINT
event-ordering field. The released Hudi coordinator handles recovery. The
writer waits for restored commit acknowledgements before resolving bucket
assignments. Each staged file returns its write statistics to that coordinator.
Flink sink materialization and columnar NOT NULL enforcement retain their
ordinary planner decisions.

### Earlier upsert measurements

`HudiMorSinkBenchmarkTest` measures the complete COW Parquet source → Calc → MOR
upsert pipeline against stock Flink and the previous native-source/Calc plus stock
sink. It retains planning, storage I/O, routing, Java metadata, native encoding and
commit costs, checks nine stock-reader aggregates, and verifies actual Parquet
footers. The historical results below use the previous Java write path with the
shared Parquet encoder.

Two warmups and five rotating trials per engine use the documented release
libraries, one writer, 8 GiB heap and 1 GiB task off-heap. Each input has two event
versions per key, nullable VARCHAR/INT/BOOLEAN payloads and a BIGINT event version.
One-second process sampling found no unrelated Maven, Surefire, Cargo or Rust
compiler processes during either complete run.

| Input rows / keys | Stock median ms (range) | Previous SF median ms (range) | Native median ms (range) |
| ---: | ---: | ---: | ---: |
| 200,000 / 100,000 | 983.9 (944.4–1223.4) | 990.5 (918.9–1017.3) | 812.1 (737.8–833.3) |
| 1,000,000 / 500,000 | 2990.0 (2584.3–3363.5) | 2605.6 (2515.3–3278.1) | 1892.0 (1631.0–2283.8) |

The Java-held Arrow buffer's million-row sink pipeline is 1.58× faster than stock
and 1.38× faster than the previous native-source/Calc plus stock-sink path. At
200k the ratios are 1.21× and 1.22×. The trial evidence retains the previous
Rust-buffer measurements, current values, configuration and checks. Measurements
cover complete local read/Calc/upsert jobs.
[Trial evidence](../benchmarks/hudi-upsert-20261110.json)

Earlier contended 200k/1m runs are retained but excluded from speedup claims. An
initial million-row attempt returned no verification aggregate after 760.9 seconds;
that empty collection has not recurred in two later full million-row comparisons,
and its cause remains unresolved. Per-engine/trial markers identify any recurrence.
The first Java-buffer 200k run also had a large mid-run host-load shift and is
excluded. A fresh complete 200k comparison supplies the table above.

## Stock paths

The following retain the stock connector:

- Continuous reads without version-9 metadata, end-commit windows and unverified discovery options.
- Legacy sources, bootstrap tables, source watermarks and metadata columns.
- Tables without an initialized, completed snapshot.
- Pushed limits, nested or zero-column projections, and other payload types.
- Requested schema-on-read evolution, mismatched physical file schemas, non-UTC read
  conversion, bounded commit-range options, and unverified read/Parquet reader options.
- Portable compiled-plan source lowering.
- Unverified sink options including Bloom and consistent hashing. Index operations,
  compaction and clustering remain Java-owned. Staged writes configured for
  timeline-server-based markers use the stock writer.
- Sinks that drop partition columns from their physical payload, or override the
  write schema with columns/types different from the declared table. Native reads
  also require each requested partition column to exist in its physical files.

## Validation

`bin/hudi-suite.py` runs the released Hudi 1.2.1 Flink test bytecode unchanged
against stock Flink and StreamFusion. The corpus includes every concrete
table-level SQL integration class in the released Flink test JAR: the main
datasource, DFS/HMS SQL schema evolution, data schema evolution, dynamic buckets,
blob writes and Spark vector fixture compatibility. It also includes
`TestHoodieTableSource` and `TestHoodieFileGroupReaderOnFlink`.
The manifest has 350 invocations (349 enabled), including
Hudi's disabled `testMultipleLogBlocksWithDataSkipping`. The manifest detects missing cases and changed
skips. This is a SQL/source/file-group-reader corpus, not the entire Hudi test repository.

`ITTestVariantCrossEngineCompatibility` is retained in the fixture JAR but is an
explicit baseline exclusion: all three unchanged tests fail in stock Flink 1.18
with `Unknown identifier 'VARIANT'`. This is not counted as passing or skipped
coverage. Reproduce it with `--mode stock --tests ITTestVariantCrossEngineCompatibility`.

The fixture build uses published test JARs and matches the released bundle's
package relocations. Hudi does not publish the Flink 1.18 adapter test JAR, so
six unchanged adapter helpers are vendored from the exact release commit.
The provenance records both the annotated release tag object and its target
commit, verified against Apache Hudi's canonical tag.
`dev/flink-suite/hudi-fixtures/provenance.json` pins their source paths and
SHA-256 values, plus the published fixture JAR checksums. Test dependencies
include Hive and Lance so the original mixed-format/catalog cases can execute.
These do not enter the production connector artifact.

```bash
python3 bin/hudi-suite.py
```

The runner requires JDK 17, builds the fixture and observation agent in a scoped
temporary directory, and removes runtime data afterwards. Use `--tests` for a
focused Surefire selection, `--mode stock|native|both` for engines and
`--native-library-dir` to reuse prebuilt libraries. The default report is
`streamfusion-hudi/target/hudi-upstream.json`. It records every result and native
work/fallback observations per JUnit invocation, rejects native work in stock,
and compares both engines' invocation inventories. All 349 enabled invocations
have maintained execution contracts that reject missing expected work,
unexpected routes and changed fallback reasons. The Hudi payload witnesses count
rows returned by the Rust reader and rows accepted by the Rust writer after a
successful JNI call. The unchanged upstream
cases retain their original legacy-source and row-result choices, so many Hudi
boundaries stay stock while eligible native Calcs execute. Twenty nested batch
invocations retain their existing execution routes and report the row source's
unverified string representation, with an unsupported Calc collection
representation also reported in 18 of those invocations. The expanded tests and
Nexmark harness separately require native Hudi source/sink execution.

Stock Hudi row scans can supply unverified character columns as Binary to
byte-preserving consumers and supported streaming Calc text expressions. The shared
[UTF-8 adapter](../operators/calc-filter-strings.md#on-demand-utf8-for-text-expressions)
removes the unverified-string planner fallback from 64 released Hudi 1.2.1
invocations, bringing its count to 120 of the 349 enabled invocations. The audit
checks stock results and records increased native Calc work in 14 invocations.
The connector records its own source and sink admission decisions. Two Debezium
JSON invocations can retain native UPDATE_BEFORE filtering over Binary strings.
The streaming read with deletes keeps the stock Hudi source and requires positive
work from the downstream native group aggregate over serialized STRING keys.

A full native replay after the earlier batch-admission change passed all 349
enabled upstream cases. The change added 99 requirements for positive native
Calc work where planners had previously rejected standalone scalar operators.
Those requirements cover core Calc execution. Batch plans must be observed at
the current three-argument planner boundary, including calls through convenience
wrappers without counting their observations twice. Runtime work observation also
includes bounded columnar limits, independently of their presence in a plan. The
unchanged vector cases check that unsupported batch representations retain their
fallback evidence.
The [historical route inventories and observer diagnostics](https://github.com/jordepic/StreamFusion-contrib/releases/tag/benchmark-evidence-hudi-contracts-20261115-905434b62)
are independently archived with verified bundle/member hashes. They retain the
withdrawn before-observer-fix observations separately; inventory collection does
not qualify the default replay.
A fresh default replay after the bounded-state and resource-ownership integration
passes all 349 enabled cases in each stock/native mode, with the same one
upstream-disabled case per mode. All existing native-work/fallback contracts
match without refresh, and the released JAR/helper hashes were rechecked.
The [full local report, log and source/library provenance](https://github.com/jordepic/StreamFusion-contrib/releases/tag/benchmark-evidence-hudi-upstream-20261115-bf877576f)
were archived and independently hash-verified. This is local compatibility
evidence; final hosted merge qualification remains separate.
After the subsequent core integration, a full native corpus inventory again
passes all 349 enabled cases with the same one disabled case. Its restored batch
observer preserves the 20 non-scalar fallback contracts, refines 22 generic Calc
fallbacks to the more specific string-ordering reason, and replaces eight
unsupported-LIMIT fallbacks with required positive runtime columnar LIMIT work.
The other 319 contracts and every existing native-work minimum remain unchanged.
The [original failed observer replay and focused regression proof](https://github.com/jordepic/StreamFusion-contrib/releases/tag/benchmark-evidence-hudi-observer-20261115-e57ee4ce2)
remain separate from the [complete restored inventory and bounded contract review](https://github.com/jordepic/StreamFusion-contrib/releases/tag/benchmark-evidence-hudi-routes-20261115-e57ee4ce2).
The inventory retains its inventory status; it does not qualify the default
both-mode hosted gate or establish additional native Hudi I/O coverage.
The Rust payload change updates admission diagnostics to identify unsupported
write settings, missing record keys or metadata fields, and MOR layouts that
use Avro logs or supplemental CDC. The partitioned COW Source V2 limit fixture
requires positive Rust reader and native limit work for an unqualified
absolute path. Its stock and native replays match. The complete local inventory
retains the 349 enabled invocations and their other native-work minima.

CI runs the default corpus
in the Hudi JDK 17 lane and uploads the concise report.
CI also runs the runner's failure-path regressions: missing or duplicate invocations,
fixture checksum failures, lost native work and unexpected fallback cannot produce
a passing report.
Maintainers can collect routes for new focused selections with `--inventory`;
those reports have `inventory` status and do not qualify as a passing gate.

`HudiExpandedCoverageTest` covers partitioned reads, residual predicates, nested
COW payloads and four MOR writers over two commits. `HudiMorSinkTest` compares
update-before and precombine behavior with the original writer and exercises the
shared native sink materializer. `NativeHudiMorSourceTest` compares partitioned
log-only and base-plus-log merges with stock Hudi, including nested ROW/ARRAY/MAP
NULLs, microsecond timestamps, DECIMAL, TIME and binary payloads. It verifies
projection and that an older event version cannot replace the latest payload.
The [four-partition Hudi Nexmark harness](../benchmarks/hudi-nexmark.md)
adds full-row stock readback and checks the actual Parquet encoder. Its completed
two-million-event matrix at source `67d03a0f7`, native tree `54cfc7608`, covers
heap/RocksDB state with mini-batching off/on. Geometric means of median speedups
over stock Flink are 1.891×/2.208× for heap and 1.801×/2.094× for RocksDB.
Native wins 17 of 22 query medians in every configuration; Q5/Q8/Q11/Q13/Q14
still lose to stock. These complete-job measurements include the combined
connector and core optimizations; they do not isolate individual gains, establish
sustained throughput, or measure subsequent core/native integrations.
The benchmark page retains every range and earlier baseline, including the
0.55×/0.64× heap results and the focused 200k-event Q5 improvement that still
loses to stock. [Issue #663](https://github.com/datafusion-contrib/StreamFusion/issues/663)
tracks the remaining performance work. Final hosted correctness qualification
of the current combined source remains separate from these timings.

The terminal sink does not observe watermarks. When only native Calcs without
`CURRENT_WATERMARK` or user functions separate it from an assigner, the planner retains whole
Arrow batches instead of splitting at unobservable eager emissions. Append sinks
also admit native exchanges, mini-batch assigners and inner joins with insert-only
inputs. For MOR with explicit commit-time ordering and precombine, this proof also crosses native
exchanges, mini-batch assigners, regular joins, non-windowed aggregates/ranking
and deduplication that does not observe watermarks, without user functions.
Both append and terminal commit-time upsert paths can cross single-phase
processing-time tumble/hop/cumulative windows, whose timers ignore event-time
watermarks. A watermark-observing Calc below such a window still stops the proof.
Rowtime keep-first deduplication retains fine boundaries. Event-time ordering and
precombine-disabled writes retain their flush positions. Event-time windows, unknown
intervening operators and watermark-observing Calcs retain the exact
per-row boundaries. The watermark expression and NULL validation remain intact.

`NativeHudiSourceTest` uses stock Hudi SQL writes, compares stock/native SQL results,
and requires the native source plan. It checks projection/NULLs, restored logical
row offsets with changed batch sizes, stock fallback admission, and Arrow validity
after reader close, and the fixed admitted snapshot across later commits. Continuous tests restore the
original Java enumerator and reader state, check a rewritten COW file against
unchanged rows, and compare SQL post-images across new commits. The
optional CI lake-module matrix includes this Flink 1.18 module. Append tests verify supported scalar/nested types and NULLs, batch-boundary rolling,
stock readback, native SQL source/sink plans without transposes, and recovery after
a completed checkpoint with no duplicates. Other connectors' normal tests cover
the shared file-batch import helper.

`NativeHudiMorSourceTest` compares Java-written base/log and log-only groups with
stock Hudi. It verifies stale updates, ordered/default-version deletes, ties,
commit-time ordering, nullable primitive columns, reordered projections, key-only
tombstones with declared NOT NULL non-key fields, SQL operation tags through a
native Calc, projected nested values, and ownership after reader close. Recovery
tests restore merged logical-row offsets and the original enumerator across a
new commit, change batch sizes, and restart a real pipeline after a completed checkpoint.
A wide fully deleted base file verifies prompt release under a 1 MiB budget.
An actual table with stored intermediate operations verifies planning fallback.

The opt-in `sf.hudi.benchmark` tests compare the same Java-written files using
release native libraries, one source task, a 4096-row decoder batch, 1 GiB task
off-heap and an 8 GiB JVM heap. Each benchmark uses two warmups and five alternating
measured trials. Fixture writes are outside timing. Native plans and checksummed
results are required. Complete pipelines retain planning, admission, Java I/O,
JNI, all intrinsic conversions, and result collection. The aggregate pipeline uses
`SELECT SUM(id), COUNT(name) FROM h` with a 4096-row / 50 ms mini-batch. Its previous
StreamFusion baseline disables only `streamfusion.operator.hudiSource.enabled`,
leaving the same native aggregate over stock Hudi input. The row-result pipeline
uses `SELECT name, id + 1 FROM h`, retaining its final Arrow-to-row boundary.
The reader-only diagnostic excludes planning/admission and checksums equivalent
values directly in RowData or Arrow; it is not a complete-job claim.

Run with prebuilt release engine and Parquet libraries:

```sh
mvn -Phudi,flink-1.18,bench -pl streamfusion-hudi -am test \
  -Dnative.build.skip=true -Dtest=NativeHudiSourceTest \
  -Dsurefire.failIfNoSpecifiedTests=false -Dsf.testForks=1 \
  -Dsf.hudi.benchmark=true -Dsf.hudi.benchmark.rows=1000000
```

Measurements on an Apple M4 (10 cores), macOS 15.3.1, Temurin 17:

| Workload | Rows | Stock median ms (range) | Previous SF median ms (range) | Native median ms (range) |
| --- | ---: | ---: | ---: | ---: |
| aggregate | 200,000 | 490.9 (469.1–573.3) | 477.3 (465.7–575.6) | 487.3 (483.0–580.3) |
| sql | 200,000 | 965.8 (935.5–1063.5) | — | 1047.9 (956.7–1091.2) |
| reader | 200,000 | 22.4 (22.0–30.6) | — | 8.3 (8.3–9.3) |
| aggregate | 1,000,000 | 722.7 (614.9–736.8) | 605.4 (586.7–779.7) | 528.8 (497.3–643.1) |
| sql | 1,000,000 | 2672.5 (2627.8–2722.8) | — | 2636.4 (2591.0–2681.5) |
| reader | 1,000,000 | 134.4 (93.7–147.1) | — | 27.7 (27.2–48.8) |

At one million rows, the aggregate pipeline is 1.37× faster than stock Flink
and 1.14× faster than the previous StreamFusion path in this run. The reader-only
boundary is faster at both sizes. Small complete jobs show no consistent gain:
the 200k aggregate is approximately flat and the row-result Calc is about 9%
slower. Returning every row to Java spends most time outside file decoding;
these measurements do not establish a general SQL speedup. Standalone scans
retain stock Hudi, and the native source's intended use is an Arrow pipeline.
The [trial evidence](../benchmarks/hudi-source-20261109.json) includes variability,
earlier unfavorable results, and the change that removed repeated admission I/O.

### Complete read/write pipeline

The append benchmark runs `INSERT INTO target SELECT name,id+1 FROM h` against
fresh, identically configured immutable COW targets. It times SQL execution through
Hudi's completed commit, including planning/admission, Java file I/O, JNI and all
intrinsic conversions. Source fixture writes, target DDL, plan assertions and
stock-Hudi aggregate readback are outside timing. The previous StreamFusion engine
disables only `hudiSink`, retaining the native source/Calc and its row sink boundary.
Two warmups and five rotating trials use the same release libraries/resources as
above. The native plan must contain both source and sink and no Arrow-to-row edge.
Readback verifies count, id sum and NULL count for every trial.

| Rows | Stock median ms (range) | Previous SF median ms (range) | Native median ms (range) |
| ---: | ---: | ---: | ---: |
| 200,000 | 697.6 (668.3–825.3) | 831.5 (739.6–911.4) | 643.6 (562.1–668.7) |
| 1,000,000 | 1564.7 (1500.7–1714.8) | 1481.9 (1381.8–1565.4) | 831.9 (770.8–886.7) |

At one million rows this run is 1.88× faster than stock Flink and 1.78× faster than
the previous StreamFusion sink path. At 200k rows the respective ratios are 1.08×
and 1.29×; startup and commit costs account for much more of the job. The
[append trial evidence](../benchmarks/hudi-append-20261109.json) retains all trials,
configuration and earlier investigation results. Run the existing benchmark command
with `-Dtest=NativeHudiSourceTest#benchmarkCompleteArrowReadWritePipeline`.

### Continuous COW catch-up

`benchmarkContinuousAggregatePipeline` runs `SELECT SUM(id),COUNT(name),COUNT(*)
FROM h` through each continuous source and waits for the aggregate containing all
rows from one completed commit. It retains SQL planning/admission, Java discovery
and storage I/O, JNI, filtering and result collection. Fixture writes and plan
assertions precede timing; cancellation and task termination follow timing. Hudi's
absent-start default selects the latest completed commit, exercising the exact
instant-set filter. The previous SF baseline keeps its native aggregate over the
stock continuous source. Resources, warmups and rotating trial counts match the
bounded benchmark; every trial verifies all three aggregate values and native plans.

| Rows | Stock median ms (range) | Previous SF median ms (range) | Native median ms (range) |
| ---: | ---: | ---: | ---: |
| 200,000 | 650.9 (588.1–718.7) | 697.2 (607.3–813.9) | 666.0 (600.3–722.2) |
| 1,000,000 | 876.2 (704.1–953.7) | 820.0 (715.2–980.5) | 614.0 (598.2–872.1) |

At one million rows the native median is 1.43× faster than stock and 1.34× faster
than previous SF. At 200k rows it is about 2% slower than stock and 4% faster than
previous SF, with overlapping ranges. These are continuous-source catch-up results;
they do not establish steady-state latency across many commits. The
[continuous trial evidence](../benchmarks/hudi-continuous-20261110.json) retains all
trials and boundaries. Run the benchmark command above with
`-Dtest=NativeHudiSourceTest#benchmarkContinuousAggregatePipeline`.

### MOR read and changelog pipelines

The bounded MOR benchmark runs `INSERT INTO output SELECT id,name,ts FROM h`
through a committed immutable COW append target. Its previous SF baseline uses
stock Hudi MOR reads and the native append sink. The continuous benchmark runs
`SELECT id+1,name,ts FROM h` through a Calc and row collector. Its previous SF
baseline uses the stock source, native Calc and both perimeter conversions.
Timing includes SQL planning/admission, discovery, Java storage I/O, JNI, merging,
and encoding or final row collection. Fixture writes, EXPLAIN, stock readback and
continuous cancellation are outside timing.

Inputs have a Parquet base plus 25% full-row event-time updates in Parquet logs,
with nullable VARCHAR payloads and BIGINT keys/versions. Continuous inputs add
1% key-only deletes in a third completed commit. Every bounded trial verifies
stock-read count, key/version sums and non-null name count. Continuous trials
verify key/version sums, name count/hash, delete count and every operation kind. Native plans require
columnar source-to-consumer flow. Resources, warmups and trial counts match the
other connector comparisons above.

| Workload | Rows | Stock median ms (range) | Previous SF median ms (range) | Native median ms (range) |
| --- | ---: | ---: | ---: | ---: |
| MOR to COW append | 200,000 | 825.5 (697.9–903.0) | 649.7 (622.6–778.3) | 693.7 (563.7–776.1) |
| MOR to COW append | 1,000,000 | 1811.8 (1631.9–1883.7) | 1137.4 (957.7–1349.5) | 1077.0 (1031.7–1121.9) |
| Continuous MOR Calc | 200,000 | 1024.4 (993.8–1053.1) | 995.8 (978.8–1100.2) | 1066.5 (1002.5–1196.5) |
| Continuous MOR Calc | 1,000,000 | 3333.1 (3174.4–3532.3) | 3406.8 (3098.9–3746.1) | 3200.6 (3018.9–3403.2) |

The million-row bounded pipeline is 1.68× faster than stock and 1.06× faster than
previous SF. At 200k it is 1.19× faster than stock and 6.8% slower than previous SF,
with overlapping ranges. The million-row continuous pipeline is 1.04× faster
than stock and 1.06× faster than previous SF. At 200k it is 4.1% slower than stock
and 7.1% slower than previous SF, with overlapping ranges. These continuous runs
measure initial catch-up over three completed commits, including the final row boundary.

The first Java-reader implementation and the per-row projection experiments remain
in the evidence with their unfavorable comparisons. The current reader defers
terminal projection to Arrow gathering, reuses transient base cursors and restores
Hudi's fetch-thread overlap with the sink. The JFR diagnostic identified per-row
projection allocations and is excluded from uninstrumented timing claims.
[Trial and profile evidence](../benchmarks/hudi-mor-read-20261111.json)

Run the benchmark command above with
`-Dtest=NativeHudiMorSourceTest#benchmarkCompleteMorAppendPipeline` or
`-Dtest=NativeHudiMorSourceTest#benchmarkContinuousMorCalcPipeline`.
