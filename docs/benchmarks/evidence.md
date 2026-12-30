# Benchmark evidence index

Start with the [benchmark method and headline results](../benchmarks.md). This index
connects complete comparisons, component measurements and retained investigations.
Each report applies to its recorded revision, environment and measurement boundary;
a historical result is not a measurement of the current main branch.

## Choose the right document

| Question | Source |
| --- | --- |
| Does this query accelerate, and why does it fall back? | [Operator coverage](../operators/index.md), [connector coverage](../connectors/index.md) and [configuration](../configuration.md) |
| How does a current optimization work? | [Optimization ledger](../optimizations/index.md) |
| How do I reproduce a native kernel measurement? | [Criterion suites](native-criterion.md) |
| How do I compare complete Flink jobs? | [Benchmark methodology](../benchmarks.md) and [performance audit](performance-audit.md) |
| What did a particular SQL audit execute? | [SQL invocation inventory](../sql-inventory/index.md) and [upstream-suite guide](../upstream-flink-suite.md) |

Coverage pages describe the current supported contract. Recorded timings, profiles
and SQL inventories are evidence for their stated run, including its restrictions.

## Complete comparisons

These reports retain the corresponding workload, completion protocol, all trial
times and validation evidence. Compare within a report before comparing across
hosts, connectors, backends, exact SQL and explicitly labelled expression variants.

| Workload | Report | Scope |
| --- | --- | --- |
| Paimon to Paimon TPC-DS | [Complete SF1 suite](tpcds.md) | All 103 unchanged variants, exact committed results, matched stock/Java-decoder/JNI-decoder comparison and separate historical profiling controls |
| Iceberg batch TPC-DS | [Four-partition SF1 comparison](../connectors/iceberg.md#tpc-ds-regression-follow-up) | Stock Flink and release StreamFusion with exact committed readback, focused worker profiles and separate memory-budget cohorts |
| Paimon batch writes | [Mutation and clustering comparison](paimon-batch.md) | Java-owned IO and mutation semantics with native Parquet encoding; stock and previous-encoder controls across released adapters |
| Batch scalar SQL | [Batch scalar comparisons](batch-scalars.md) | Complete row-fed batch jobs, admitted SHA-256 gain, rejected arithmetic/regex candidates and accepted UDF cost |
| JSON STRING consumers | [Rank and nested-time comparisons](json-string-consumers.md) | Stock/previous/native complete jobs, verified runtime routes, a rank gain and a remaining nested-time regression |
| Kafka Nexmark headline | [Benchmark table and reproduction](../benchmarks.md#nexmark-parallelism-4) | Historical headline and its sampling convention |
| Iceberg to Iceberg | [After boundary optimization](iceberg-optimized-20261017/README.md) | Complete repeated matrix, with [previous-matrix comparison](iceberg-optimized-20261017/previous-comparison.md) |
| Earlier Iceberg matrix | [Before boundary optimization](iceberg-final-20261017/README.md) | Earlier complete cohort; its [previous I/O comparison](iceberg-io-baseline-20261017/README.md) is separate from the stock-Flink matrix |
| Kafka to Iceberg | [Repeated comparison](kafka-iceberg-final-20261017/README.md) | Separate [q0/q19 CPU diagnostics](kafka-iceberg-final-20261017/profiles/README.md) are excluded from its aggregate |
| Kafka to Paimon | [Repeated comparison](kafka-paimon-final-20261017/README.md) | Includes a [matched Iceberg comparison](kafka-paimon-final-20261017/iceberg-comparison.md) with connector-setting differences retained |
| Scalar functions | [Recorded function workloads](scalar-functions.md) | Dated cohorts with full-job conversion costs and current coverage links |
| Matching, temporal, and signed SQL updates | [Native SQL and state updates](native-sql-updates-2026-12-13.md) | Complete jobs and RocksDB join update layouts across hot, uniform and unique keys |
| Basic ARRAY searches | [Native search and decimal-entry comparison](../optimizations/native-array-search.md) | Original/generated versus Rust kernels, large-decimal controls and remaining standalone losses; all 260 measured trials retained |
| Integer/DECIMAL ARRAY extrema | [Released reduction kernels](../optimizations/native-array-search.md#integer-and-decimal-array-extrema) | Generated versus released DataFusion MIN/MAX with both transposes; 120 measured trials, including tied cases and wide-decimal standalone losses |
| Collection materialization and metadata | [Two-line standalone comparison](collections-392-2026-10-22.md) | Actual preceding StreamFusion and paired stock controls; shared map views, BIGINT entry capacity and scalar string exit, including remaining losses |
| Basic collection edits | [Offset-based collection edits](../optimizations/native-collection-edits.md) | Prior generated evaluator and stock Flink versus Rust, with both transposes and complete measured trials |
| Decimal expressions | [Exact arithmetic comparison](decimal-expressions.md) | Recorded expression workloads and argument/type restrictions |
| Other focused workloads | [Append Top-1](append-top1.md), [basic types](basic-type-coverage.md), [floating GROUP BY](floating-group-by.md), [Flink 1.18](flink118-nexmark.md) | Separate fixtures and environments; not interchangeable headline cells |

## Component measurements and diagnostics

[Certified scalar functions](native-certified-scalars.md) retains prepared Java/RowData versus
Rust/Arrow measurements, whole-job previous/stock controls, all trials and execution limits.

[Rust feature admission, 2026-10-19](rust-feature-admission-2026-10-19.md) starts the clock
inside Rust on prepared Arrow and compares matching stock Flink Java/RowData execution.
The [earlier Java-wrapper audit](feature-admission-2026-10-19.md) retains its five-switch
inventory, CPU profiles and trials as diagnostics; it includes JNI/C Data handoffs.

File-task loops and isolated routing measurements exclude parts of a streaming
job. Profiled durations and one-pair preflights do not replace repeated, unprofiled
complete-job observations. The linked reports explain which comparisons are valid.

| Investigation | Evidence and interpretation |
| --- | --- |
| Iceberg file-task development loop | [Method](iceberg-io.md), [first boundary investigation](iceberg-boundary-20261017/README.md) and its retained cohorts |
| Iceberg selection ownership and dynamic routing | [Second boundary investigation](iceberg-boundary-round2-20261017/README.md); includes an abandoned combined-size prototype and earlier generator references corrected in the checked comparison |
| Iceberg writer-only v2/v3 diagnostics | [Format v2](iceberg-dynamic-v2-20261017/README.md) and [format v3](iceberg-dynamic-v3-20261017/README.md); these are not Nexmark matrix cells |
| Iceberg state/checkpoint and I/O investigations | [Profile guide and cohort reports](iceberg-profile-20261017/README.md); profiled, compressed and previous-I/O runs stay separate |
| Iceberg allocation and bounded routing follow-ups | [Method and cohort index](iceberg-perf-followups-20261018/README.md); component routing measurements and complete writer comparisons retain their separate boundaries |
| Iceberg correctness validation | [Recorded test inventory and reports](iceberg-validation-20261017/README.md); Criterion smoke checks fixtures, not throughput |
| Superseded Iceberg completion protocol | [Interrupted canonical-export sweep](iceberg-canonical-20261017/README.md); excluded from final aggregates |

## Experimental and rejected approaches

These materials preserve the reasoning and reproduction inputs for experiments.
Their presence in the documentation does not enable a production path. Current
admission remains on the operator pages; rejected decisions also live in the
repository's `.claude/wontdos/` directory.

| Experiment | Outcome and evidence |
| --- | --- |
| Hyperbolic compiler specialization | [Prototype comparison](hyperbolic-specialization.md): isolated kernel gains did not establish broad complete-job admission |
| Reserved primitive entry | [Rejected entry-only experiment](primitive-reserved-entry-experiment.md): mixed full-job changes did not resolve typed math regressions |
| Primitive and binary boundary experiments | [Criterion diagnostics](native-criterion.md#narrow-primitive-exit-rejection) and [scalar BINARY exit experiments](scalar-functions.md#rejected-manual-binary-exit-projection) retain their unfavorable results |
| Interrupted, contended Iceberg sweep | [Recorded interruption](iceberg-followups-nexmark-20261018/README.md); partial cells and overlapping host activity are retained and excluded from complete performance comparisons |

## Maintaining the evidence

### Source repository and archived run outputs

Keep maintained inputs in Git: benchmark SQL and harnesses, reproduction settings,
reports, structured trial observations, compatibility fixtures and design decisions.
Historical execution logs, full plan/report archives and profiler dumps belong in
durable public artifact storage. A `.gz` suffix alone does not distinguish a test
fixture or canonical data source from a disposable generated export.

The [artifact manifest](artifacts.json) records paths, byte sizes and SHA-256 hashes
for 1,778 historical evidence files. Each bundle records its source revision:

| Source revision | Evidence release | Files | Scope |
| --- | --- | ---: | --- |
| `87d6edbf0` | [Initial archive](https://github.com/datafusion-contrib/StreamFusion/releases/tag/benchmark-evidence-2026-11-10-87d6edbf0) | 1,426 | Historical logs, plans and profiler outputs |
| `099d27102` | [Embedded-plan originals](https://github.com/datafusion-contrib/StreamFusion/releases/tag/benchmark-evidence-2026-11-19-099d27102) | 12 | Complete original reports containing 466 plans; [versioned references and compatible readers](report-schema.md) |
| `97f7b08de` | [Remaining run outputs](https://github.com/datafusion-contrib/StreamFusion/releases/tag/benchmark-evidence-2026-11-12-97f7b08de) | 340 | 335 original plans, test reports, allocation stacks, command/activity snapshots and evidence files; five distinct inline log bodies |

All releases preserve exact bytes, including superseded runs and failed
experiments. They are evidence archives, not runtime releases or measurements of
current main. Published bundle assets are never overwritten.

From the repository root, restore a particular report's evidence before inspecting it:

```sh
python3 dev/benchmark_artifacts.py docs/benchmarks/kafka-paimon-final-20261017
```

With no path argument, the command restores all manifest entries. Downloads are
cached under `target/benchmark-artifacts`; restored run outputs are ignored by Git.
The tool checks the bundle and individual file hashes, rejects unsafe archive paths,
and refuses to replace conflicting local evidence. Historical verifiers and log
summarizers retrieve their required evidence automatically. The first retrieval
downloads the bundles needed by the requested paths (about 147 MiB, 4.3 MiB and 0.56 MiB);
subsequent retrievals reuse their verified caches, including offline. It never
executes the archived SQL or contacts its sources.

The [shared-stateful scalar report](results/shared-stateful-scalar-2026-10-14.json)
retains every structured observation. Its `profiles[].raw_log` fields now name
archived UTF-8 files, rather than embedding their contents. Identical bodies share
a content-addressed path; each manifest entry's `source` records the original
JSON path, encoding and every JSON pointer. Restore those logs with:

```sh
python3 dev/benchmark_artifacts.py docs/benchmarks/results/shared-stateful-scalar-2026-10-14
```

The native-boundary evidence gzip is likewise archived intact; restoring its
original path does not decompress or reinterpret the historical report. SQL
inventory snapshots, compatibility fixtures, reproduction patches, structured
measurements and research/rejected decisions remain maintained Git inputs.

MkDocs retrieves the same evidence into `target/docs-generated/evidence` and publishes
the original download paths. Report links use the published downloads so they also
work when reading Markdown on GitHub. It also generates the SQL inventory HTML/CSV from the
retained compressed snapshots. A documentation build fails if required evidence is
unavailable or corrupt; it does not publish an incomplete report. Ordinary source
builds and runtime tests do not download historical benchmark evidence.

For future migrations, publish a new versioned archive and a complete path/hash
manifest, independently download and verify it, then update the checked-in manifest
and retrieval consumers before removing source-tree copies. Do not overwrite an
existing evidence release's assets. Preserve the human-readable conclusion and
structured observations, including regressions and rejected approaches.

### Shared historical CSV tables

The following former filenames contained byte-identical data. Each now refers to
one retained canonical table; the separate investigations, conclusions and
measurement boundaries remain as recorded. These aliases do not add independent
trials to an aggregate.

| Former filename | Canonical table |
| --- | --- |
| `double-truncate-expanded-probes-2026-10-01.csv` | [Decimal-grid probes](double-truncate-decimal-grid-probes-2026-10-01.csv) |
| `double-truncate-scale-bound-jni-allocations-2026-10-02.csv` | [Domain/rounding allocation probes](double-truncate-domain-probes-2026-10-01.csv) |
| `fluss-write-2026-10-08/pre-metadata-fix-wall.csv` | [Before-metadata-fix wall trials](fluss-write-2026-10-08/before-wall.csv) |

### Recording and moving evidence

- Link a new report from its topic page or this index, and link each cohort's
  human-readable result from its parent report. Global navigation contains the
  topic entry points rather than every repetition.
- Record the revision and library hashes, released dependencies, host, resources,
  input, measured boundary, warmups, repetitions and engine order. State any
  difference between the stock and preceding-StreamFusion controls.
- Keep raw observations, ranges, native-execution witnesses, validation results
  and reproduction inputs alongside the conclusion. Retain regressions, failed
  attempts and superseded cohorts with an explicit interpretation.
- Keep profile runs, changed configurations and incomplete sweeps out of a
  primary aggregate unless its stated method includes them. Preserve the
  original cohort when a method or implementation changes.
- Before moving or deleting evidence, update document links and any verifier
  that reads its paths. Large artifacts need a durable versioned location,
  checksums and retrieval instructions before their repository copy is removed;
  expiring CI artifacts are not a sole archive.
