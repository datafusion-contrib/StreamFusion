# OVER

**Status:** Native across all four time-based frame shapes and the verified non-time ROW_NUMBER
shape, with the gaps enumerated below.

Time-based `OVER` runs over one ascending order (rowtime or, where noted, proctime) and one window group. Each
aggregate reads its own — possibly different — value column of type
bigint/int/smallint/tinyint/double/float, exact DECIMAL, CHAR/VARCHAR, DATE, TIME, BOOLEAN,
TIMESTAMP and TIMESTAMP_LTZ. Ordinary COUNT also admits VARBINARY, day-time/year-month
intervals and ARRAY/ROW/MAP/MULTISET. DATE/TIME/BOOLEAN support ordinary
COUNT/MIN/MAX/FIRST_VALUE/LAST_VALUE; released Flink 1.18
retains its DATE/TIME FIRST/LAST factory failures. Their frames and checkpoints retain the declared logical type.
Narrow ints and 4-byte float retain the host result type. Decimal SUM/AVG use exact widened
state; temporal extrema and selections retain milliseconds and fractional nanoseconds. `FIRST_VALUE`/`LAST_VALUE` and the window functions
`ROW_NUMBER`/`RANK`/`DENSE_RANK` (no value column, unbounded frame) are admitted alongside the
aggregates below.

Constant NULL arguments are also supported with their declared type, including
`MIN(CAST(NULL AS VARCHAR))`, `MAX(CAST(NULL AS VARCHAR))`, and `COUNT(CAST(NULL AS VARCHAR))`.
They can share a frame with numeric aggregates and `COUNT(*)`; typed NULL Arrow columns are
handled without attempting a numeric conversion.
Running MIN/MAX checkpoints preserve this typed NULL state alongside other aggregates.

Event-time parity fixtures keep the watermark behind the entire input timestamp range until
end of input, so file enumeration order cannot introduce accidental late rows. Late-row tests
control the input order separately.

## Planning and canonical qualification

Ordinary relational planning and portable stock-plan lowering normalize partition columns,
ascending time order, time-attribute kind and ROWS/RANGE bounds into the same immutable window
specification. The adapters retain their released bound conventions: relational literals carry a
preceding magnitude, while the stock execution specification resolves a signed boundary through
Flink's own helper. Native frame kind and offset come from that normalized specification.

The stock OVER adapter separately qualifies canonical state: at most one BIGINT partition key,
the existing arithmetic input types, exact released frame-function class and safe stored ROWS
count. Its zero/CURRENT ROW handling, maximum-parallelism resolution, accumulator layout,
retention, timer and identity bindings keep their existing constraints. Sharing frame semantics
does not broaden those state-migration qualifications or change JVM aggregate routing.

## Scalar JVM aggregates

Synchronous JVM `AggregateFunction` calls run behind Arrow input/output boundaries on
released Flink 2.2.1 and 1.18.1. This includes event-time unbounded ROWS/RANGE, bounded
ROWS and bounded RANGE, plus processing-time unbounded ROWS/RANGE and bounded ROWS,
all ending at CURRENT ROW. One ascending time order and one window group are required.
Partition keys, input fields and results use the verified scalar JVM function types:
integer widths, FLOAT/DOUBLE, BOOLEAN, CHAR/VARCHAR, binary, DECIMAL, DATE, TIME,
TIMESTAMP/LTZ and day-time/year-month intervals. Accumulators may contain managed
ListView/MapView state; they are serialized by Flink rather than carried through Arrow.

The released planner generates the aggregate handler and chooses the released frame
function, including the configured 2.2 unbounded event-time implementation. The Arrow
wrapper retains that unopened function, its key selector, managed state and timers. The
temporary row transformation used to obtain them is discarded and never becomes a runtime
edge. The runtime graph uses the native columnar exchange and transposes at island edges.
Owned BinaryRow input copies preserve Flink's compact timestamp layout and let heap frame
state outlive the input Arrow batch. Output is copied immediately, with Java string-cache
sidecars retaining UDF-produced UTF-16 values before UTF-8 materialization.

Released handler generation retains DISTINCT membership, constants, multiple arguments,
shared function instances, accumulate/retract/reset ordering, lifecycle and errors. Frame
functions retain peer ordering, late-row decisions, watermark timers and applicable idle
retention. Checkpoint barriers flush pending Arrow output without prematurely evaluating
buffered frames. Managed state and timers support same-line, same-plan checkpoint restore
and canonical-savepoint rescaling. This does not establish state migration between stock
and native plans, Flink versions, or changed queries.

The `jvmOverRows`, `jvmOverEventTimers` and `jvmOverProcessingTimers` counters distinguish
consumed input and fired timer domains. Opening a handler or seeing a plan label alone is
not execution evidence. Focused checks cover all 19 scalar input/result and partition types,
all seven frames, NULLs, owned mutable output, shared calls, DISTINCT, constants, lifecycle
and callback failures, controlled clocks, positive TTL, late input, repeated heap/native
RocksDB recovery, and 1→3→2-task checkpoint/savepoint restoration with pending event-time
frames. Unchanged upstream scalar SQL and admitted Table API OVER methods separately
require consumed JVM OVER work and their original assertions on both backend routes.
Builtin-only direct FLOAT AVG controls and unverified collection-output contexts retain their
precise existing fallback contracts on both lines. Event-time fixtures keep their upstream host time assigner,
so the complete graph is explicitly mixed; native/mixed graph guards still prohibit a stock
row OVER operator. See the [upstream witnesses](../upstream-flink-suite.md).

JVM OVER keeps stock fallback for asynchronous state, non-insert-only input, general nested
operator fields/results, specialized or Python definitions, custom legacy wrappers,
unverified companion functions, ordinary non-time ordering, multiple groups/orders,
other bounds and bounded processing-time RANGE. Representation-sensitive collection
consumers/constructors above OVER retain the existing producer-qualification fallback; this
does not extend ARRAY/MAP/ROW operator-boundary coverage. Released Flink validation failures
remain failures. SQL FILTER support remains subject to the released OVER validator. A mixed JVM
frame may also contain released scalar SUM/SUM0/MIN/MAX/COUNT/AVG/FIRST_VALUE/LAST_VALUE
or ranking calls; builtin-only frames retain the Rust matcher's coverage below.
`streamfusion.operator.jvmOver.enabled=false` disables this substitution;
`streamfusion.operator.over.enabled=false` disables both time-based OVER implementations.
The grouped-aggregate experimental switch does not control OVER. Remaining JVM definition
and operator-boundary contracts are tracked in [#237](https://github.com/datafusion-contrib/StreamFusion/issues/237).

The bounded processing-time RANGE fallback regression retains all 96 input rows with
independent partition keys and keeps the source open until the released aggregate has
evaluated every row. This lets Flink's next-millisecond timers fire before end of input.
Both routes must produce the complete expected result while retaining the stock fallback;
the fixture does not compare clock-dependent peer groups between independent runs.

This is functionality under the accepted UDF performance exception. It preserves the JVM
callback and state ABI and does not imply a Rust aggregate speedup. See the
[JVM aggregate architecture decision](https://github.com/datafusion-contrib/StreamFusion/blob/main/divergences/48-jvm-aggregate-managed-state.md).

### Measured whole-job costs

Release+mimalloc measurements use JDK 17, parallelism one, a 2 GiB heap, UTC, 1,024-row Arrow
batches and NULL every 31st row. BIGINT uses processing-time unbounded ROWS (131,072 rows,
16 keys); DECIMAL(38,18) uses event-time `3 PRECEDING .. CURRENT ROW` (262,144 rows, 1,024 keys);
STRING uses event-time 0.3-second PRECEDING RANGE (131,072 rows, 64 keys). Two warmups and
five measured runs alternate engines, with symmetric full-explain preflight before timing.
Medians and full measured ranges below are seconds; the previous revision is actual
`5d628b6a`, with the identical test fixture overlaid and its fallback asserted.

| Flink | Argument / frame | Stock median (range), s | Candidate median (range), s | Previous SF median (range), s |
| --- | --- | ---: | ---: | ---: |
| 2.2 | BIGINT / running ROWS | 0.098 (0.094–0.113) | 0.119 (0.117–0.133) | 0.114 (0.097–0.162) |
| 2.2 | DECIMAL(38,18) / bounded ROWS | 0.945 (0.914–0.990) | 8.228 (8.082–8.271) | 1.232 (1.209–1.270) |
| 2.2 | STRING / bounded RANGE | 1.199 (1.148–1.529) | 5.175 (5.112–6.067) | 2.204 (1.903–2.454) |
| 1.18 | BIGINT / running ROWS | 0.107 (0.103–0.128) | 0.125 (0.113–0.145) | 0.095 (0.093–0.100) |
| 1.18 | DECIMAL(38,18) / bounded ROWS | 1.080 (1.042–1.156) | 8.625 (8.495–8.792) | 1.076 (1.042–1.163) |
| 1.18 | STRING / bounded RANGE | 0.916 (0.876–0.952) | 4.821 (4.713–4.859) | 1.180 (1.146–1.236) |

These are functionality diagnostics under the accepted UDF exception, not an acceleration
claim. The short running case is startup-sensitive. Event-time profiles retain inputs until
the final watermark, so their totals include the watermark-driven drain. Each event timer
currently flushes its Arrow result batch; many callbacks in these profiles produce one row.
Owned input copies, managed state, JVM handlers and those small output allocations remain
inside timing. These complete-job measurements do not isolate their individual contributions.

The [168-job artifact](../benchmarks/results/jvm-over-2026-11-03.json) retains every reported
warmup/trial, ranges, portable commands, source/library hashes and paired stock controls
from the preceding-revision JVMs. Cross-JVM stock medians drift; previous/candidate differences
are descriptive, not isolated attribution. Earlier asymmetric-preflight diagnostics, including
one run overlapping compilation and a partially interrupted 1.18 run, remain in the artifact
as excluded preliminary data. No operator optimization pass or speedup is claimed.

### Reproducing JVM OVER measurements

`JvmOverBenchmark` retains the runtime row source, blackhole row sink, managed frame state
and both perimeter conversions. Stock and native perform the same full explain before
timing; each complete `executeSql(...).await()` remains timed. Execution order alternates,
with two warmups and five measured trials per engine. `bench` selects release Rust with
mimalloc and production Arrow IPC exchange. For example:

```sh
mvn -Pbench -pl streamfusion-runtime -am -DskipTests test
SF_BENCHMARK=true mvn -Pbench -pl streamfusion-runtime \
  -Dtest=JvmOverBenchmark -Dnative.build.skip=true -Dsf.testForks=1 \
  '-Dsf.extraJvmArgs=-Xmx2g -Duser.timezone=UTC' \
  '-Djvmover.type=DECIMAL(38,18)' -Djvmover.rows=262144 -Djvmover.keys=1024 \
  -Djvmover.order=rt '-Djvmover.frame=ROWS BETWEEN 3 PRECEDING AND CURRENT ROW' \
  surefire:test@default-test
```

Add `flink-1.18` to the Maven profiles for 1.18.1. `jvmover.type` also accepts BIGINT and
STRING; `jvmover.order` selects `rt` or `pt`, and `jvmover.frame` supplies the bounds.
For the actual preceding-production control, use a clean checkout of `5d628b6a`, overlay
only the identical benchmark fixture, build its release payload, and set
`-Djvmover.expectNative=false`. That control requires the preceding full-island fallback;
the candidate requires consumed input in JVM OVER itself. Both retain their paired stock
runs. The release diagnostics workflow runs the new frame/type/ownership/recovery checks
on both Flink lines in addition to ordinary CI and unchanged upstream contracts.

## Ordinary ROW_NUMBER (Flink 2.2)

An unfiltered `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY v ASC)` also runs over an ordinary
TINYINT, SMALLINT, INT, BIGINT, FLOAT, DOUBLE, DECIMAL, CHAR/VARCHAR, DATE, TIME, BOOLEAN, TIMESTAMP or
TIMESTAMP_LTZ column. Timestamp ordering retains all declared fractional nanoseconds.
This separate matcher requires one ROW_NUMBER group with ROWS UNBOUNDED
PRECEDING through CURRENT ROW, insert-only input, supported partition/payload types and disabled
idle-state TTL. NULLS FIRST/LAST are preserved. Flink 1.18 rejects ordinary non-time ordering;
its validation is unchanged. Other non-time analytic functions and order specifications retain
fallback, including MAP/MULTISET. Descending ordinary
OVER ordering and multiple ORDER BY columns are rejected by released Flink itself,
including otherwise valid ordinary scalar keys. Sixteen released-SQL failure-parity checks
pin both planning restrictions on Flink 2.2.1 and 1.18.1; these are not acceleration gaps.
See the [released ordering audit](https://github.com/datafusion-contrib/StreamFusion/blob/main/.claude/wontdos/non-time-over-ordering.md).

ARRAY and ROW sort values are also admitted recursively over the non-floating scalar order
types above, or another admitted ARRAY/ROW. Floating children and
MAP/MULTISET retain fallback. Parent NULLS FIRST/LAST are independent of child ordering:
released Flink always sorts nested NULLs first. For NULLS LAST, two native projections add
and remove a derived parent-NULL flag; the existing ranker orders that flag before the
original complex value with nested NULLS FIRST. This preserves row identity and arrival-order
ties without changing the retained sort-state format. Restored list child field names are
aligned with the declared output schema using the existing recursive Arrow cast helper;
metadata alignment retains value buffers before the normal output gather.

Each new row emits INSERT at its rank, followed by UPDATE_BEFORE/UPDATE_AFTER pairs for the
same existing rows whose ranks shifted. Ties retain arrival order. Timestamp comparison
distinguishes sub-millisecond values. NULL placement, pre-epoch values and nanosecond
fractions survive physical batch splits and two memory/RocksDB restores. The implementation reuses
[Top-N](top-n.md)'s sorted Arrow-row state with an explicit emission mode; ordinary filtered
Top-N keeps its existing rank-slot update contract. Mini-batching does not collapse these
row-identity updates. The generic event-time/proctime OVER guard is unchanged.

`NonTimeRowNumberBenchmark` accepts `rank.orderTypes=TIMESTAMP(9);TIMESTAMP_LTZ(9)`.
The prior-revision control requires the rank itself to remain on Flink while preserving any
other native substitutions that revision supports. Both measured implementations retain the
runtime row source, rowwise sink and their production conversion/state paths.

The timestamp extension passes 42 SQL/operator checks on Flink 2.2.1 and all 88 native
Criterion fixtures. Flink 1.18 passes its two validation/control checks with 40 host-capability
skips. Whole-job release+mimalloc comparisons use JDK 17, parallelism 1, a 2 GiB heap, UTC,
131,072 runtime rows, 1,024 keys, NULL every 31st row, two warmups and five measured trials.
Input arrival varies; all SQL ORDER BY clauses remain ascending.

| Type / arrival | Stock median (range), s | Native median (range), s | Previous SF median (range), s |
| --- | ---: | ---: | ---: |
| TIMESTAMP(9) / ascending | 1.012 (0.997–1.447) | 0.225 (0.198–0.392) | 1.068 (1.013–1.165) |
| TIMESTAMP(9) / descending | 6.837 (6.489–7.228) | 1.888 (1.743–1.942) | 6.940 (6.933–7.766) |
| TIMESTAMP_LTZ(9) / ascending | 1.069 (0.850–1.407) | 0.277 (0.212–0.453) | 0.976 (0.825–1.039) |
| TIMESTAMP_LTZ(9) / descending | 6.131 (6.031–6.305) | 1.832 (1.746–1.837) | 6.922 (6.888–8.097) |

The measured cases improve 3.346–4.492x over paired stock and 3.521–4.744x over the actual
preceding StreamFusion revision. The [112-job artifact](../benchmarks/results/non-time-temporal-row-number-2026-10-19.json)
retains every warmup/trial, configuration, source/DSO hash and 88 allocation/buffer reports.
Exact nanoseconds and pre-epoch values are checked separately by SQL/native fixtures; the
whole-job source derives timestamp order from runtime milliseconds. These measurements do
not establish a universal speedup or bounded retained state.

Every input row remains in state, including duplicate rows; state grows with the input rather
than a configured Top-N bound. Watermarks do not retire this rank state. Native memory
accounting and configured off-heap limits apply. Updating input and positive TTL retain fallback
until their separate contracts are verified. MAP/MULTISET payloads, including nested descendants,
use the tagged map-list transport also used by Top-N. MAP/MULTISET sort or partition fields
retain their separate key-contract gates.

The released-host oracle covers ties, nullable partitions/order, nonmonotonic arrival, reversed
input and NULL placement. Native recovery compares two checkpoint restores on memory/RocksDB
with uninterrupted stock output, because the released heap host failed an injected restore with
a missing prior accumulator. See the [architecture note](https://github.com/datafusion-contrib/StreamFusion/blob/main/divergences/11-over-incremental-vs-window-exec.md#non-time-row_number-uses-a-retained-sorted-buffer).

### Complex rank measurements (2026-10-19)

Release+mimalloc comparisons on Flink 2.2.1/JDK 17 use 65,536 runtime rows, 1,024 partitions,
parallelism one, a 2 GiB heap, 1,024-row batches and production IPC. Nullable parents occur every
31st input; ARRAY values have two children, nested arrays add a nullable child, and ROW values
have two fields. All SQL ordering is ascending; input arrival varies. Complete jobs include
the row source, both transposes, derived-flag projections, JNI, retained state and row blackhole
sink. Two warmups precede three alternating measured stock/native pairs. Plans and profile
counters require native consumption. Actual previous revision `a9035025` runs the identical
fixture with its preceding release library and complex-rank fallback asserted.

| Type | Arrival | Parent NULLs | Stock median (s) | Previous SF median (s) | Native median (s) | Stock/native |
|---|---|---|---:|---:|---:|---:|
| array | ascending | FIRST | 0.478 | 0.434 | 0.179 | 2.667× |
| array | ascending | LAST | 0.401 | 0.321 | 0.155 | 2.582× |
| array | descending | FIRST | 1.564 | 1.407 | 1.009 | 1.549× |
| array | descending | LAST | 1.600 | 1.523 | 1.008 | 1.587× |
| row | descending | LAST | 1.539 | 1.409 | 1.219 | 1.262× |
| nested_array | descending | LAST | 1.570 | 1.386 | 1.296 | 1.212× |
| row_array | descending | LAST | 1.515 | 1.488 | 1.436 | 1.055× |
| row_array | descending | FIRST | 1.624 | 1.608 | 1.402 | 1.158× |

Complex profiles improve 1.055–2.667× over paired stock and 1.036–2.422× over
the actual previous medians. ROW-of-ARRAY gains are modest. These results cover the declared
small container widths and do not establish a universal throughput gain. The already-native
BIGINT control is 0.503 s current versus 0.488 s previous
(3.1% higher current median); ranges overlap at
0.494–0.506 s and 0.467–0.499 s. No scalar speedup is claimed.
The [180-job artifact](../benchmarks/results/non-time-complex-rank-2026-10-19.json) retains every
warmup/trial, variability, exact source/library hashes, the scalar control, 32 allocation probes
and all released qualification summaries. Flink 2.2 passes 46 SQL/recovery checks and five additional default-NULL, global and
three-way-shuffle checks, plus 27 native
ranker unit tests; Flink 1.18 passes its two host controls with 44 capability skips. Native
fixtures include named list children and raw restore; SQL recovery also covers native RocksDB.

```sh
SF_BENCHMARK=true mvn -pl streamfusion-runtime test -Pbench \
  -Dtest=NonTimeComplexRankBenchmark -Drank.orderTypes=array \
  -Drank.nulls=FIRST,LAST -Drank.cases=ascending,descending \
  -Drank.rows=65536 -Drank.keys=1024 -Drank.warmup=2 -Drank.runs=3 \
  -Dsf.extraJvmArgs=-Xmx2g
```

### Numeric ranking measurements

Release+mimalloc, Flink 2.2.1/JDK 17, Core i7-12650H, 2 GiB heap, parallelism one,
1,024-row batches and production IPC. A runtime row source supplies nullable sort values
(NULL every 31 rows); a blackhole row sink drains every emitted change. Complete jobs include
both transposes, JNI, retained rank state and output materialization. Two warmups precede five
alternating stock/native pairs; plans and native input counters are asserted.

| Rows / partitions | Order type | Arrival | Stock median (range), s | Native median (range), s |
| --- | --- | --- | ---: | ---: |
| 131,072 / 1,024 | BIGINT | ascending | 0.811 (0.647–0.930) | 0.229 (0.212–0.285) |
| 131,072 / 1,024 | BIGINT | descending | 4.727 (4.648–5.338) | 1.775 (1.661–1.840) |
| 262,144 / 2,048 | BIGINT | ascending | 1.649 (1.366–1.816) | 0.400 (0.365–0.426) |
| 262,144 / 2,048 | BIGINT | descending | 8.816 (8.543–9.195) | 3.535 (3.485–3.707) |
| 131,072 / 1,024 | INT | ascending | 0.922 (0.762–1.031) | 0.206 (0.199–0.246) |
| 131,072 / 1,024 | INT | descending | 7.633 (6.983–8.201) | 1.824 (1.748–1.839) |

Descending arrival changes many previously emitted ranks, so it performs much more output work
than ascending arrival. Compare engines within the same row, retaining all output costs. The
[raw trials](../benchmarks/results/non-time-row-number-2026-10-15.json) include every measured
and warmup job, the previous correct fallback, source/library hashes and variability. Separate
JVM stock controls drift; cross-run differences are descriptive rather than isolated attribution.

For the 262,144-row BIGINT fixture, the previous correct fallback measured 1.662 s ascending
and 11.264 s descending, with paired stock controls 1.479/10.431 s. Its descending range was
7.550–12.078 s; all those trials remain in the artifact. The final native medians improve
4.12×/2.49× against their paired stock controls, and 4.15×/3.19× against the earlier fallback.
At 131,072 rows, INT's previous fallback measured 0.985/6.732 s, with stock 0.851/6.732 s;
final native medians are 0.206/1.824 s. Control drift limits precision of cross-run attribution.

Each measured job has its own metrics reporter and local cluster, closed after timing and
native-work assertions. The JVM/2 GiB heap remains shared across trials; both engines have the
same configured off-heap budget from the metrics fixture (48 GiB, not reserved physical memory).
An initial reporter retained closed-job gauges across a whole case and the fallback JVM ran out
of heap after 13 jobs. All initial samples and the failure are retained as diagnostics; the
reported comparisons use the matched per-job lifetimes on both engines and complete normally.

Reproduce with `SF_BENCHMARK=true mvn test -Pbench -pl streamfusion-runtime -am
-Dtest=NonTimeRowNumberBenchmark -Dsurefire.failIfNoSpecifiedTests=false
-Dsf.extraJvmArgs=-Xmx2g`. Defaults are 131,072 rows / 1,024 partitions / BIGINT; use
`-Drank.rows=262144 -Drank.keys=2048` for the larger fixture or `-Drank.orderType=INT`
for the INT sort projection. `-Drank.expectNative=false` asserts the previous fallback.

The focused SQL, existing Top-N and time-OVER suites pass 62 checks on Flink 2.2.1;
Flink 1.18.1 passes 49 with 13 host-capability skips, including its non-time validation boundary.
Three release Rust tests cover emitted row identities, complete retained-state restore and
memory limits; 80 release Criterion fixtures validate the production kernel separately.

### Additional scalar order comparison

Eight typed SQL cases compare every rank update under NULLS FIRST/LAST. Ten more checks
restore string, decimal, DATE, TIME and BOOLEAN ranks twice on memory and RocksDB; the
existing fourteen-case rank suite also passes. Native fixtures cover ten physical sort
representations, including narrow integers, wide decimals, 8/256-byte strings and nullable
temporal/Boolean values, with an independent inversion-count oracle.

The October 18, 2026 release+mimalloc comparison uses Flink 2.2.1/JDK 17, UTC,
production IPC, parallelism one and a 2 GiB heap on Intel i7-12650H/Linux WSL2. Every
profile has 131,072 runtime rows, 1,024 partitions and a NULL order value every 31 rows.
Two warmups precede three measured jobs, alternating engine order. Complete jobs retain
both transposes, row source, blackhole sink, sort casts, JNI, full retained state and every
row-identity update; native consumption is asserted per job. Both arrival cases use
`ORDER BY ... ASC NULLS FIRST`.

| Order type | Arrival | Stock median (s) | Previous origin (s) | Native median (s) | Stock/native |
| --- | --- | ---: | ---: | ---: | ---: |
| TINYINT | Ascending | 0.902448 | 0.921784 | 0.220978 | 4.084x |
| TINYINT | Descending | 6.069253 | 6.660529 | 1.751583 | 3.465x |
| SMALLINT | Ascending | 0.771852 | 0.980990 | 0.224256 | 3.442x |
| SMALLINT | Descending | 7.593005 | 6.628773 | 1.940302 | 3.913x |
| DECIMAL(20,2) | Ascending | 1.628816 | 1.607016 | 0.216867 | 7.511x |
| DECIMAL(20,2) | Descending | 6.319737 | 7.401731 | 1.759849 | 3.591x |
| STRING | Ascending | 3.134559 | 3.501260 | 0.828730 | 3.782x |
| STRING | Descending | 4.383904 | 5.352431 | 1.232235 | 3.558x |
| CHAR(8) | Ascending | 3.249102 | 3.963801 | 0.822642 | 3.950x |
| CHAR(8) | Descending | 4.833143 | 4.922082 | 1.283715 | 3.765x |
| DATE | Ascending | 0.892963 | 1.070902 | 0.202173 | 4.417x |
| DATE | Descending | 5.992467 | 6.614214 | 1.708785 | 3.507x |
| TIME | Ascending | 0.518208 | 0.530490 | 0.189039 | 2.741x |
| TIME | Descending | 0.506685 | 0.509098 | 0.197192 | 2.570x |
| BOOLEAN | Ascending | 2.073037 | 2.199477 | 0.822275 | 2.521x |
| BOOLEAN | Descending | 1.972475 | 2.174961 | 0.590466 | 3.341x |

Previous-origin controls run identical fixtures with native planning enabled and fallback
asserted. Their separate JVM has paired stock controls; the
[raw artifact](../benchmarks/results/row-number-scalar-types-2026-10-18.json) retains every
warmup and sample, variability and fixture/library hashes, including control drift. These
are complete-job comparisons including startup, without excluding unfavorable samples.

Select these profiles with `NonTimeRowNumberBenchmark` under `-Pbench` and
`SF_BENCHMARK=true`, plus
`'-Drank.orderTypes=TINYINT;SMALLINT;DECIMAL(20,2);STRING;CHAR(8);DATE;TIME;BOOLEAN'
-Drank.rows=131072 -Drank.keys=1024 -Drank.warmup=2 -Drank.runs=3
-Dsf.extraJvmArgs=-Xmx2g`. Original origin additionally sets `-Drank.expectNative=false`.

## Frame shapes

Running checkpoints retain raw widened sums and non-null counts for AVG and decimal SUM.
The evaluated average is never restored as a sum. Bounded numeric SUM/SUM0/AVG and COUNT
retain their raw arithmetic state and retract expired values before adding arrivals. Primitive
SUM includes an independent non-null count, so an empty frame emits NULL without normalizing
its stored sum. Raw rounding/NaN history can affect a later nonempty frame. AVG keeps its own
widened sum/count; a FLOAT SUM cannot substitute for its DOUBLE accumulator. Numeric DISTINCT
reductions preserve arithmetic while reconstructing retained multiplicities. Typed
extrema/selections retain the input decimal scale or both timestamp components. Precision 0/3
values normalize to the released serializer's millisecond representation before aggregation;
precision 6/9 values retain their fractional nanoseconds.

Bounded string state keeps its selected value, duplicate membership and retractable views
independently of the physical frame. Serialized duplicate keys can collapse without discarding
the independent selection/order history. MIN/MAX update incrementally and rescan only when the
winner retires. FIRST/LAST retain their selected value and value-to-order/order-to-value views.
Heap rescans follow JDK hash buckets and tree bins; RocksDB follows serialized key order.
Numeric frames keep their existing state layout. Managed memory accounts for owned payloads,
view storage and map membership, and cleanup releases both frame and selection ownership.

Cached Flink strings compare by UTF-16 when both operands have original Java caches, and by
UTF-8 otherwise. Metadata-marked Arrow List<UInt16> companions can retain the original units,
including unpaired surrogates with identical replacement bytes. Reads reconstruct the original
representation. An input batch may omit companions when all its strings lack Java caches.
Results still emit companions for cached values retained from earlier batches, including
when the current input is NULL. Shuffle and serialized recovery clear caches; RocksDB normalizes proctime views
between individual rows, including within one Arrow batch. Explicit transport controls and full
SQL comparisons cover source/computed strings, unpartitioned input, chained OVER and window-to-OVER.
The [sparse-input regression checks](../benchmarks/results/over-sparse-cache-validation-2026-10-18.json)
include all 256 typed OVER harness cases on each released Flink line and 32 native fixtures
for cached winners followed by ordinary string/NULL batches across all four rowtime frames.

Decimal RANGE folds and cached string views also retain the backend's expired-timestamp-group
order. Heap membership includes pending groups and follows JDK insertion, tree splitting and
removal. Ordinary checkpoints reconstruct capacity from the serialized membership count;
canonical heap savepoints insert into a default-capacity map. A managed marker observes actual
heap copy-on-write while a snapshot is outstanding, so live native maps rebuild when the host
backend copies state. Aggregate values remain in Arrow-owned native state; the marker carries
only the lifecycle observation. Input and value maps have separate markers: snapshot completion
between buffering and firing must not copy a value map prematurely. Completed-snapshot controls
preserve the uninterrupted order.
Timestamp and value maps apply their respective normal/canonical reconstruction rules.

Released-stock controls establish that large malformed cached-key collisions do not define a
unique byte-for-byte oracle. FIRST_VALUE can change with its helper's implicit wall-clock groups;
restored MIN can change when identity-ordered tree entries serialize to the same binary key.
Native FIRST/LAST use relative arrival order for these inherently nondeterministic cases.
Deterministic ordering and supported string representations retain exact stock parity. The
[raw controls](../benchmarks/results/over-basic-values-2026-10-13.json) and
[architecture note](https://github.com/datafusion-contrib/StreamFusion/blob/main/divergences/11-over-incremental-vs-window-exec.md)
record the released behavior and state model.

### Unbounded `RANGE … CURRENT ROW` and `ROWS … CURRENT ROW` (running folds)

Both retain incremental aggregates per partition across batches. Event-time RANGE folds all
rows tied at a timestamp before emitting their shared result. ROWS emits after each row,
including separate running results for tied rows in their arrival order. Watermarks release
buffered event-time rows in timestamp order; proctime folds eagerly in arrival order.

`COUNT(*)` counts every row, while `COUNT(value)` skips NULL values. The planner materializes
one non-null BIGINT constant for row counting and reuses the existing aggregate kernel, frame
state, TTL and checkpoint paths. This works for all four admitted frame shapes, including
mixed aggregates, nullable partition keys and unpartitioned input.

Non-distinct `COUNT(value)` also admits runtime DECIMAL, CHAR/VARCHAR, TIMESTAMP,
TIMESTAMP_LTZ, DATE, TIME, BOOLEAN, VARBINARY, day-time/year-month intervals, ARRAY, MAP,
MULTISET and ROW values. MAP/MULTISET-containing arguments retain the proctime performance gate
described below. It reads the Arrow validity bitmap, without
converting these values to numbers or inspecting decimal precision and temporal fractions.
Bounded frames retain NULL membership with the declared column type through snapshots and memory/RocksDB transitions;
running COUNT state remains a BIGINT. COUNT(DISTINCT value) also admits DECIMAL, CHAR/VARCHAR,
DATE, TIME, BOOLEAN, TIMESTAMP and TIMESTAMP_LTZ, retaining logical membership types in running
state and bounded frame snapshots.
DECIMAL also admits DISTINCT SUM/SUM0/AVG; other DISTINCT aggregates retain the numeric value whitelist.

### Bounded `ROWS BETWEEN n PRECEDING AND CURRENT ROW`

Retains the preceding row slice plus the current row. Numeric SUM/SUM0/AVG, COUNT and string
reductions retract expired membership; other reductions fold the retained slice. Non-numeric
DISTINCT COUNT retains its existing frame recomputation path.

Completed event-time ROWS output follows event-timer timestamp order, retaining arrival order
within a timestamp even when inputs arrived out of order. At `Long.MAX_VALUE`, the released
stock bucket search cannot select that timestamp for retraction: it starts at the same sentinel
and uses a strict comparison. Native execution therefore keeps the terminal bucket's peers and
raw arithmetic instead of truncating them to the nominal frame width. The bucket can exceed that
width, matching stock state. Original-row export, native snapshots and memory/RocksDB transfers
preserve it. Older native writers cannot recover peers they already discarded.
This ordinary native correction does not complete the stock event-time ROWS canonical contract
tracked in [#569](https://github.com/datafusion-contrib/StreamFusion/issues/569). Benchmarking
remains deferred.

### Bounded `RANGE BETWEEN INTERVAL n PRECEDING AND CURRENT ROW`

Retains every row within `n` of the current row's rowtime. Incremental reductions retract
expired timestamp groups in the backend's membership order, including peers.

## Late event-time rows

Unbounded frames admit only timestamps strictly greater than the current watermark.
Bounded ROWS and RANGE frames instead compare against that partition's last-fired timestamp,
initially zero. Equality is late; an untouched partition can accept a positive timestamp behind
the global watermark. Rows tied before their timer fires remain admissible together.

ROWS preserves its last-fired timestamp in the newest retained frame row; a zero-width frame
keeps one marker row, excluded from the next row's aggregate. RANGE separately retains its
last-fired timestamp and the complete set of registered data and cleanup timestamps. An older
cleanup timer remains registered when the deadline moves: firing it advances the late cutoff
even if no input exists at that timestamp. The newest frame row alone cannot represent this.
RANGE eviction uses each partition's own last processed rowtime. Its current event-time cleanup
timer clears the whole partition and resets admission:
Flink's deadline hysteresis registers `timestamp + floor(1.5 * interval) + 1` when the existing
deadline precedes `timestamp + interval + 1`. Memory snapshots and RocksDB checkpoints preserve
the deadline, last-fired timestamp and registered timers together, including pending-only keys
and backend changes. Timer metadata follows key-group ownership during rescaling. Old native
snapshots remain readable using their former frame-derived cutoff, but cannot recover discarded
timer history. The [qualified bounded canonical binding](#automatic-bounded-arithmetic-state-binding-partial)
uses this retained history; its remaining variants are listed in that scope under
[#569](https://github.com/datafusion-contrib/StreamFusion/issues/569). This native correction
alone is not a cross-engine qualification. Benchmarking remains deferred.

## Proctime order

The running and bounded-ROWS frames are native on proctime as well, with eager output in arrival
order. Bounded ROWS follows the released Flink operator's processing-clock buckets, processed-row
counter and smallest-bucket state. The counter stops increasing at the configured frame width.
When retracting empties the selected bucket, Flink chooses the next minimum before inserting the
current input, using `Long.MAX_VALUE` for an empty map. That sentinel can leave an additional row
in a width-one frame; native execution preserves the resulting accumulator and future evictions.
If processing clocks regress, the selected bucket can occur in the middle of arrival order.
The materialized input time field is not used as a substitute for the processing clock.

Memory snapshots and RocksDB file checkpoints retain each row's processing clock and the separate
counter/minimum state, including when idle-state retention is disabled. Key-group rescaling clips
this metadata with its frame. Older native checkpoints remain readable using their previous
retained-frame counter and an internal fallback clock; they cannot recover discarded bucket
history. With retention enabled, the runtime registers the earliest native cleanup deadline with
Flink's processing-time service, cancels it when the minimum changes, and silently clears every
partition due at the callback. It re-arms after native or stock restore from the per-key saved
deadlines, including `Long.MIN_VALUE`. This preserves idle cleanup before a savepoint and does not
fire a newly registered past deadline until the host invokes its callback. Processing-time ROWS
uses the released planner's signed wrapping arithmetic for retention horizons and deadlines.
Correctness takes priority; benchmarking remains deferred.

Direct processing-time ROWS transfer exports the counter, bucket minimum and cleanup owner
separately from original retained rows and raw arithmetic. Import installs the frame first, then
validates its metadata before installing any counters. Immediate re-export preserves the empty-map
sentinel instead of deriving a minimum from retained rows. Duplicate/unowned keys, missing frames,
wrong field types and invalid counts fail conversion. Legacy frames lacking exact counter/minimum
metadata remain readable for ordinary recovery but cannot claim an exact canonical handoff.
The Flink 2.2.1 stock adapter projects this state into `accState`, processing-clock `inputState`
buckets, `processedCountState`, `smallestTSState`, and the optional
`ProcTimeBoundedRowsOverCleanupTime` ValueState and Void processing-timer queue. It reuses the
arithmetic frame conversion used by event-time RANGE. The hidden all-input count is independent
of `COUNT(value)` and of the processed counter. Import preserves each bucket's row order and the
saved raw SUM/AVG arithmetic without replay. The automatic portable-plan path binds plain numeric
SUM/SUM0/COUNT/AVG bounded ROWS, including width one, while the public compiled plan remains stock.
Bounded DISTINCT and selection/data-view contracts, event-time ROWS and the remaining full matrix
are still required under [#569](https://github.com/datafusion-contrib/StreamFusion/issues/569).

A **bounded-RANGE frame over proctime** falls back — with processing time materialized as a fixed
per-batch timestamp, a wall-clock-interval frame has no meaningful definition.

## Gaps

The builtin-only Rust matcher declines:

- Direct `AVG` outside DECIMAL. Flink can lower some other AVG forms to SUM/COUNT aggregates.
- A non-numeric value column outside DECIMAL, CHAR/VARCHAR, DATE, TIME, BOOLEAN, TIMESTAMP
  and TIMESTAMP_LTZ, except ordinary COUNT also admits VARBINARY, day-time/year-month intervals
  and ARRAY/ROW/MAP/MULTISET. Processing-time COUNT also admits MAP/MULTISET descendants
  in all existing proctime frames. Complex DISTINCT
  and complex value selections retain fallback. The scalar types admit ordinary COUNT and typed MIN/MAX/FIRST_VALUE/LAST_VALUE;
  DECIMAL also admits SUM/SUM0/AVG and their DISTINCT forms. COUNT(DISTINCT) additionally
  admits all these types; other DISTINCT aggregates retain their numeric whitelist.
- Temporal FIRST_VALUE/LAST_VALUE on released Flink 1.18, whose aggregate factory rejects them.
  Native planning retains the same failure; Flink 2.2 admits these functions.
- CHAR MIN/MAX/FIRST_VALUE/LAST_VALUE combinations rejected by the released aggregate factory.
  Flink 1.18 accepts only unbounded CHAR MIN among these selections; CHAR COUNT and
  COUNT(DISTINCT) remain admitted. Flink 2.2 accepts all four CHAR selections.
- DECIMAL scale-38 SUM/SUM0/AVG, including DISTINCT: both released Flink lines fail
  while constructing the zero accumulator, even for SUM. Scale 37 is admitted.
  COUNT and value selections retain scale-38 support.
- A `PARTITION BY` key outside the [verified scalar types](window-aggregate.md#scalar-grouping-and-partition-keys):
  integer widths, FLOAT/DOUBLE, character, BOOLEAN, DATE, TIME, TIMESTAMP/LTZ, DECIMAL, binary
  and intervals. Collection/ROW/object key columns retain fallback.
- A frame not of the form `… PRECEDING .. CURRENT ROW` (a `ROWS`/`RANGE` lower bound that isn't a
  constant preceding offset or UNBOUNDED PRECEDING).
- A bounded-RANGE frame over a proctime order.

`LAG` over signed integers, floating point, DECIMAL, BOOLEAN, DATE, TIME,
TIMESTAMP/TIMESTAMP_LTZ and character values uses the unbounded frame chosen by the streaming
planner. Both released lines reject explicit `ROWS` and `RANGE` clauses for `LAG`. The implicit
offset is one. Verified INT offsets can come from literals or input columns.
The default may be omitted, NULL or supplied by a matching input or literal. Character defaults
can have a different declared length.

Checkpoints retain the original layout for previously supported short literal offsets. Longer and
runtime offsets store a variable-length history that preserves the row returned by the previous
step until the next offset is applied. Character history retains NULLs and original Java UTF-16
caches. Collection inputs and stock-compatible LAG savepoint projection retain their Flink route.
A declared NOT NULL result over a nullable value also uses the released evaluator
to preserve its nullability handling.
[Issue #512](https://github.com/datafusion-contrib/StreamFusion/issues/512)

A release comparison on macOS arm64 used Flink 2.2.1, Temurin 17, mimalloc, 200,000
runtime rows and 64 partitions. `LAG(v, 65)` ran with a row source and sink, including both
transposes on the native route. The preceding planner sent offsets over 64 to Flink. The
benchmark uses that fallback as its third control. Two warmups and three alternating trials
per engine gave the following median elapsed times in seconds.

| Value | Stock Flink | Native | Preceding fallback |
| --- | ---: | ---: | ---: |
| DECIMAL(12,2) | 0.317 | 0.143 | 0.302 |
| STRING | 0.354 | 0.157 | 0.371 |
| TIMESTAMP_LTZ(9) | 0.316 | 0.153 | 0.305 |

The native ranges were 0.135–0.149 s, 0.152–0.163 s and 0.149–0.159 s respectively.
Reproduce with `SF_BENCHMARK=true`, `-Pbench,benchmarks` and `-Dtest=OverBasicValuesBenchmark`.
Select `-Dover.values.frames=0 -Dover.values.lagOffset=65 -Dover.values.rows=200000` and
`-Dover.values.types=decimal,string,ltz`.

Flink's streaming plan restrictions still apply to multiple window groups, decimal-valued
frame offsets, `FOLLOWING` frames, non-time or descending order, and `LEAD`.

## Idle-state TTL

`OVER` runs `table.exec.state.ttl` natively across all four frame shapes, but the mechanics differ
by shape:

- **Rowtime frames and the proctime bounded-ROWS frame** share a per-key cleanup deadline (the same
  scheme as the temporal join): registered on every element, with hysteresis and a
  `minRetentionTime > 1` enablement threshold, checked lazily and swept, clearing the key's
  accumulator and frame buffer silently. One wrinkle: at the deadline, the rowtime shapes *defer*
  while the key still has buffered rows the watermark hasn't folded (the timer re-registers and
  waits), whereas the proctime bounded-ROWS frame clears its retract frame unconditionally — so that
  frame can observably restart short.
- **The proctime unbounded fold** instead puts a per-value TTL (`> 0` enables, refreshed on last
  write) directly on its accumulator. An expired key visibly restarts its running fold — and its
  `ROW_NUMBER`/`RANK` numbering — from zero, exactly as Flink's `NeverReturnExpired` state does.
- **The bounded-RANGE rowtime frame** takes no retention at all: Flink's own function accepts none,
  since event-time frame eviction and cleanup bound state, so `table.exec.state.ttl` changes nothing there.

With that, nothing declines a nonzero retention setting. See [Configuration](../configuration.md) for
the TTL flag surface, and [window aggregate](window-aggregate.md) for the (unaffected — no idle-state
TTL applies) window operators.

## Running ROWS validation

The released-SDK operator matrix covers all supported event-time/proctime frames, heap/RocksDB,
ordinary checkpoints and canonical backend transitions. Fixtures include precision-38 decimal
arithmetic/overflow, wide temporal values and widening casts, all-NULL frames, peers, duplicate
extrema, Unicode cache representations, malformed serialized aliases, pending rows and state TTL.
Large valid-Unicode hash collisions additionally cover winner retirement, tree bins, normal and
canonical restore, and outstanding/completed heap snapshots. Controlled SQL recovery fails a job
repeatedly after completed checkpoints and compares mixed decimal/string/temporal output against
stock. Native execution counters establish actual OVER work for SQL comparisons.

The focused Flink 2.2.1 suite covers COUNT(*) versus nullable COUNT, mixed aggregates, constant
arguments, DISTINCT, empty/all-NULL input, multiple partitions, timestamp peers, late admission,
and 5,003-row multi-batch input. Operator tests cover TTL expiry and running-state continuation
across RocksDB checkpoints and memory/RocksDB backend transitions.

`RunningRowsBenchmark` measures proctime COUNT(*), COUNT(value), SUM, MIN and MAX over one
million rows and 64 keys, parallelism one, with both row/Arrow transposes and a row blackhole sink.
On an Apple M1 Max/JDK 17, the September 16, 2026 release run used two warmups and five interleaved
measurements: median Flink **0.605496 s**, native **0.591282 s** (**1.024x**). The difference is small;
this establishes comparable end-to-end performance for the new coverage, not a substantial
speedup. Keeping OVER columnar also lets it compose with adjacent native operators.

```bash
SF_BENCHMARK=true mvn -pl streamfusion-runtime -am test -Pbench -Dtest=RunningRowsBenchmark
```

## DATE, TIME and BOOLEAN COUNT measurements

Release+mimalloc comparisons on Linux x86-64 (Intel i7-12650H), JDK 17 and released
Flink 2.2.1 use one million runtime rows, 64 keys, parallelism one, a 2 GiB heap and
1,024-row transposes. The row source, row blackhole sink, production IPC, JNI and state
work stay in the complete-job measurement. Two warmups precede three interleaved
measurements of stock Flink, native execution and forced OVER fallback. Every native
trial asserts both transposes and consumed native OVER records. NULLs occur every
seventh row; one partition contains only NULLs.

| Value | ROWS frame | Stock median (s) | Previous origin (s) | Native median (s) | Stock/native |
| --- | --- | ---: | ---: | ---: | ---: |
| DATE | Unbounded preceding | 1.414398 | 1.421788 | 0.540089 | 2.619x |
| DATE | 16 preceding | 5.254846 | 5.150412 | 0.639251 | 8.220x |
| TIME | Unbounded preceding | 1.424072 | 1.465953 | 0.573401 | 2.484x |
| TIME | 16 preceding | 5.050802 | 5.372921 | 0.678752 | 7.441x |
| BOOLEAN | Unbounded preceding | 1.427646 | 1.386028 | 0.539139 | 2.648x |
| BOOLEAN | 16 preceding | 5.148383 | 5.336134 | 0.640806 | 8.034x |

The unchanged-origin control runs the identical fixture with native planning enabled
and verifies its previous OVER fallback. Its separate JVM has its own paired stock
controls; cross-run comparisons must retain that control drift. The
[raw artifact](../benchmarks/results/over-count-basic-types-2026-10-18.json) retains all
warmups and measured trials, library and fixture hashes, forced fallback and original
origin controls. Startup remains included; these are complete-job comparisons.

Reproduce with `OverBasicValuesBenchmark` under `-Pbench`, `SF_BENCHMARK=true`,
`-Dover.values.types=date,time,boolean -Dover.values.frames=3,1
-Dover.values.countOnly=true -Dover.values.rows=1000000 -Dover.values.keys=64
-Dover.values.warmups=2 -Dover.values.runs=3 -Dsf.extraJvmArgs=-Xmx2g`.
The original-origin fixture additionally sets `-Dover.values.expectNative=false`.
SQL parity and memory/RocksDB restoration cover all four event-time and three
processing-time frames on both released Flink lines; Criterion adds 84 typed-count
fixtures to the existing 168 validity-count controls.

## Basic-value complete-job comparisons

The October 13, 2026 Linux/JDK 17 comparison uses released Flink 2.2.1, UTC, parallelism one,
release+mimalloc, IPC exchange, a runtime row source and row blackhole sink. Both transposes,
JNI, buffering, state and output conversion remain inside each job. Two warmups precede three
measured trials per engine; stock, native and forced-OVER-fallback jobs rotate execution order.
Current-job metrics must establish actual native OVER consumption. SQL parity is checked
separately through collecting queries, including decimal overflow, all-NULL partitions, peers,
broad years, Unicode, unpartitioned/computed strings and two native-island pipeline controls.

At 500,000 rows and 64 keys, all sixteen type/frame profiles beat both stock and previous
fallback; stock/native medians span 1.853–4.806×. Decimal profiles cover SUM, AVG, extrema,
FIRST/LAST and COUNT together; string and temporal profiles cover extrema, FIRST/LAST and COUNT.
The input is globally ordered by event time. Watermarks run every 50 ms with no out-of-order
delay, retaining all peers at the current maximum timestamp until it closes.

At one million rows and 4096 keys, all eight running/bounded ROWS profiles also beat stock
and previous fallback, spanning 2.335–4.761× stock. All samples, including the
11.008-second LTZ stock observation, are retained.

The [raw artifact](../benchmarks/results/over-basic-values-2026-10-13.json) retains every
warmup and observation. An earlier diagnostic withheld watermarks for a year and therefore
buffered the entire bounded input until EOF: its running decimal median was 2.429× stock,
while its first bounded stock/fallback warmups took 48.991/48.740 seconds versus native
0.952 seconds. That run was stopped during warmup to correct the streaming fixture; no
completed bounded estimate is claimed. The observations remain visible.

After the final string map/copy/restore corrections, all six affected string comparisons were
rerun with the same fixture and controls. They beat stock by 2.176–3.913× and also beat the
previous fallback. These supersede the earlier string profiles; unchanged decimal and precision-9
temporal paths retain their original comparisons. All 90 final string trials, including warmups
and the 11.805-second stock bounded-ROWS observation, remain in the artifact.

| String profile | Stock median (s) | Native median (s) | Previous fallback (s) | Stock/native |
|---|---:|---:|---:|---:|
| 500k rows, 64 keys, running RANGE | 1.370 | 0.599 | 1.390 | 2.286× |
| 500k rows, 64 keys, bounded ROWS | 3.559 | 0.910 | 3.537 | 3.913× |
| 500k rows, 64 keys, bounded RANGE | 3.533 | 1.034 | 3.510 | 3.416× |
| 500k rows, 64 keys, running ROWS | 1.236 | 0.568 | 1.267 | 2.176× |
| 1M rows, 4096 keys, bounded ROWS | 10.008 | 3.089 | 9.764 | 3.240× |
| 1M rows, 4096 keys, running ROWS | 3.170 | 1.095 | 3.118 | 2.894× |

```sh
SF_BENCHMARK=true mvn -Pbench -pl streamfusion-runtime -am test \
  -Dtest=OverBasicValuesBenchmark -Dsf.testForks=1 -Dsurefire.failIfNoSpecifiedTests=false \
  -Dover.values.rows=500000 -Dover.values.keys=64
```

Properties select `over.values.types`, `over.values.frames` (0 running RANGE, 1 bounded ROWS,
2 bounded RANGE, 3 running ROWS), rows, keys, warmups, runs and watermark delay in milliseconds.

## DATE, TIME and BOOLEAN value selection

Ordinary MIN/MAX/FIRST_VALUE/LAST_VALUE now use a typed 32-bit selected value with its logical
DATE/TIME/BOOLEAN type. Frame rows, output and checkpoints retain the declared type; they
do not expose an integer carrier. NULL-only groups remain NULL, boolean false remains a
value, and bounded frames evict NULL rows as well as contributing rows. DISTINCT value
selection remains gated; the order and input gates remain unchanged. Flink 1.18 keeps its temporal FIRST/LAST factory
failures; COUNT/MIN/MAX and boolean FIRST/LAST run natively where that release accepts them.

The focused selection has 96 passing checks and eight released-host skips on Flink 2.2.1,
and 104 passing checks on 1.18.1. It includes same-key peers, physical splits, exact result
types, two memory/RocksDB restores and host-failure parity. All 107 native OVER regressions
and 2,656 release Criterion fixtures pass, including 336 new primitive cases with independent
frame oracles, repeated snapshots and allocation/buffer reports.

Whole-job release+mimalloc measurements use JDK 17, parallelism 1, a 2 GiB heap, UTC, one
million runtime rows, 64 keys, two warmups and three measured trials. Values vary within
keys, NULLs occur every seventh row and key zero has no contributing values. ROWS uses
16 preceding rows; bounded RANGE uses one second. All twelve Flink 2.2 type/frame cases
improve **2.508–6.669x** over paired stock. Both unbounded shapes and both bounded shapes
retain the runtime row source, rowwise sink, production transposes/JNI/state and native
execution assertions.

The actual preceding revision is sampled on bounded ROWS for all three types, improving
5.058–5.452x. Its controls use the identical fixture and resources; disabled-OVER controls
are additionally retained for the full current matrix. These are separate comparisons.

| Bounded ROWS type | Stock median (range), s | Native median (range), s | Actual previous median (range), s |
| --- | ---: | ---: | ---: |
| DATE | 6.385 (6.224–6.490) | 1.200 (1.199–1.206) | 6.068 (6.045–6.271) |
| TIME | 6.530 (6.448–6.540) | 1.189 (1.189–1.235) | 6.484 (6.324–6.503) |
| BOOLEAN | 6.388 (6.274–6.650) | 1.168 (1.137–1.176) | 6.321 (6.298–6.388) |

Released Flink 1.18 bounded-ROWS profiles improve 5.218–6.030x over paired stock. The
[270-job artifact](../benchmarks/results/over-primitive-values-2026-10-19.json) retains every
warmup/trial, all controls, configurations, source/DSO hashes and 336 allocation records.
Correctness also covers proctime; these whole-job timings are rowtime workloads. Results
are representative rather than a universal speed guarantee.

## DATE, TIME and BOOLEAN distinct counts

COUNT(DISTINCT value) uses the existing OVER membership set and BIGINT result state for
these three logical types. NULL does not enter the set; false remains a distinct value.
Running frames preserve membership across inputs, while bounded frames count only the
retained rows, including duplicate removal and later reinsertion. Logical DATE/TIME/BOOLEAN
membership survives both memory and native RocksDB recovery. No new native production path,
JNI entry point, checkpoint layout, or frame shape is introduced.

The expanded SQL suite has 29 passing checks and four released-host skips on Flink 2.2.1,
and 33 passing checks on 1.18.1. Seven event/processing-time shapes per type run alongside
ordinary reductions; eight mixed profiles exercise two successive restores on both state
backends. The independent native set oracle covers each type, empty/all-NULL partitions,
duplicates, expiry and physical chunks with repeated snapshots.

Whole-job release+mimalloc measurements retain the runtime row source, rowwise sink,
both transposes, JNI/state costs and native execution metrics. They use JDK 17,
parallelism one, a 2 GiB heap, UTC, two warmups and three interleaved measured trials
per engine. The three engines are stock, native and same-revision OVER-disabled.

| Type / frame / rows / keys | Stock median (range), s | Native median (range), s | Actual previous SF median (range), s |
| --- | ---: | ---: | ---: |
| DATE / running RANGE / 1,000,000 / 64 | 1.589 (1.440–1.665) | 0.566 (0.540–0.572) | — |
| DATE / bounded ROWS / 1,000,000 / 64 | 5.293 (5.036–5.406) | 1.235 (1.220–1.236) | 5.869 (5.689–6.479) |
| TIME / running RANGE / 1,000,000 / 64 | 1.521 (1.487–1.577) | 0.583 (0.581–0.586) | — |
| TIME / bounded ROWS / 1,000,000 / 64 | 5.265 (5.227–5.338) | 1.249 (1.228–1.252) | 5.781 (5.329–5.851) |
| BOOLEAN / running RANGE / 1,000,000 / 64 | 1.483 (1.457–1.498) | 0.531 (0.530–0.545) | — |
| BOOLEAN / bounded ROWS / 1,000,000 / 64 | 5.188 (5.143–5.394) | 0.811 (0.809–0.843) | 5.807 (5.495–5.868) |
| DATE / bounded RANGE / 1,000,000 / 64 | 5.970 (5.730–6.410) | 0.862 (0.797–0.878) | — |
| DATE / running ROWS / 500,000 / 1 | 0.781 (0.772–0.830) | 0.316 (0.307–0.344) | — |
| BOOLEAN / bounded RANGE / 500,000 / 256 | 2.083 (1.972–2.159) | 0.389 (0.380–0.477) | — |

These nine profiles improve 2.468–6.928x over paired stock.
Actual previous revision `a3181672` is checked separately for bounded ROWS on all three
types and improves 4.629–7.164x; its rank-independent native library is identical.
The earlier revision's paired stock controls are retained to expose cross-process drift.
Released Flink 1.18 bounded-ROWS profiles improve 4.562–7.025x over stock:
DATE 5.718s stock / 1.253s native; TIME 5.768s stock / 1.253s native; BOOLEAN 5.649s stock / 0.804s native.

The [225-job artifact](../benchmarks/results/over-primitive-distinct-count-2026-10-19.json)
retains all warmups, repeated samples, disabled controls, source/library identities and
420 allocation/buffer records, including 84 new distinct-count fixtures. These are
representative rowtime workloads; proctime is covered by SQL/native correctness checks.
Actual-prior and 1.18 comparisons sample bounded ROWS, rather than every current frame.
Reproduce with `OverBasicValuesBenchmark -Dover.values.distinctCount=true`, selecting
types, frames, rows, keys, warmups and runs using the properties above.

## Exact DECIMAL distinct counts

COUNT(DISTINCT) also uses the existing typed membership/count state for DECIMAL values,
including precision 38 and scale 38. Membership retains the declared precision and scale;
NULL does not enter the set. Running and bounded frames preserve that logical type across
physical batches and memory/native RocksDB snapshots. Decimal DISTINCT SUM/AVG have the
separate arithmetic coverage below; other order and input restrictions retain their existing gates.

Twenty-nine SQL checks pass on each released Flink line. They cover three decimal layouts
across four event-time and three admitted processing-time frames, duplicate pairs,
precision limits, all-NULL partitions and same-key timestamp peers. Eight mixed-scale
profiles inject two checkpoint restores on each state backend. The existing 57 typed
OVER controls also pass: the combined selection has 82 passes/four host skips on Flink
2.2.1 and 86 passes on 1.18.1.

Complete-job release+mimalloc measurements use JDK 17, parallelism one, a 2 GiB heap,
UTC, two warmups and three measured trials. Paired stock/current jobs and a separately
compiled actual-prior revision retain the runtime row source, rowwise sink, both
transposes, JNI/state costs and actual native execution metrics.

| Layout / frame / rows / keys | Stock median (range), s | Native median (range), s | Actual previous SF median (range), s |
| --- | ---: | ---: | ---: |
| DECIMAL(12,2) / running RANGE / 500,000 / 64 | 0.872 (0.862–0.974) | 0.370 (0.332–0.410) | — |
| DECIMAL(12,2) / bounded ROWS / 500,000 / 64 | 3.066 (3.058–3.129) | 0.601 (0.594–0.660) | 3.161 (2.852–3.234) |
| DECIMAL(38,0) / running RANGE / 500,000 / 64 | 0.844 (0.828–1.024) | 0.332 (0.324–0.333) | — |
| DECIMAL(38,0) / bounded ROWS / 500,000 / 64 | 3.086 (2.904–3.203) | 0.591 (0.587–0.610) | 3.364 (3.006–3.491) |
| DECIMAL(12,2) / running ROWS / 1,000,000 / 1 | 1.545 (1.399–1.579) | 0.545 (0.516–0.554) | — |

These five profiles improve 2.359–5.223x over stock.
Actual previous `4f87826e` bounded-ROWS controls improve 5.256–5.692x;
their separately paired stock samples expose cross-process drift. Released Flink 1.18's
wide bounded-ROWS sample measures 3.253s stock / 0.609s native (5.343x).

The [80-job artifact](../benchmarks/results/over-decimal-distinct-count-2026-10-19.json)
retains every warmup and trial, source/library identities, paired baseline drift and 84
new allocation/buffer reports. Precision/scale 38/38 and proctime are correctness-covered;
these timings sample rowtime, compact decimals and 38-digit noncompact decimals.
Actual-prior timings sample bounded ROWS, and the 1.18 timing samples the wide layout.
These representative results do not establish a universal speedup.

`OverBasicValuesBenchmark -Dover.values.distinctCount=true -Dover.values.engines=2`
selects the paired method; types include `decimal` and `decimal_wide`. The default remains
three engines. A missing disabled-OVER control is printed as `NaN` with empty samples
and recorded as null in the artifact, rather than as a measured zero.


## STRING and timestamp distinct counts

COUNT(DISTINCT) admits CHAR/VARCHAR, TIMESTAMP and TIMESTAMP_LTZ. String membership uses
binary string bytes, independently of a cached Java UTF-16 representation used by selections.
Running state owns a string only when it first enters the set. Timestamp membership retains
all fractional nanoseconds; compact declared precisions still observe the released Flink
serializer's millisecond representation. NULL never enters a membership set.

Running membership accounts for hash-table capacity and owned string bytes in the native
memory budget. Restores derive this accounting from existing typed checkpoint fields, without
a checkpoint format change. Native RocksDB running frames probe and persist text membership
as well as numeric membership, so repeated values across physical batches and checkpoints
are counted once. Bounded frames retain their typed frame rows and recompute membership.

Fifty-four new SQL checks run on both released Flink lines: seven event/proctime frame shapes
for four column expressions, mixed text/temporal aggregates with two restores on memory and
native RocksDB backends, declared timestamp precisions 0/3/6/9, mixed cached-string selections,
and eight CHAR factory contracts. Together with 119 existing controls, Flink 2.2.1 has 165 passes
and eight host capability skips; Flink 1.18.1 passes all 173 checks, including seven expected
CHAR factory failures. Native validation adds 79 OVER unit checks, five membership checks,
140 typed distinct-count fixtures (84 decimal controls and 56 string/timestamp cases), and 16
native RocksDB fixtures with independent continued-arrival/checkpoint oracles.

Release+mimalloc complete jobs use JDK 17, parallelism one, UTC and a 2 GiB heap, with two
warmups and three measured trials. Paired engines retain the runtime row source, rowwise sink,
both transposes, JNI/state costs and actual native execution metrics. Local builds and other
heavy work were excluded from the timing interval.

| Type / frame / rows / keys | Stock median (range), s | Native median (range), s | Actual previous SF median (range), s |
| --- | ---: | ---: | ---: |
| string / running RANGE / 500,000 / 64 | 0.992 (0.931–0.995) | 0.360 (0.327–0.398) | — |
| string / bounded ROWS / 500,000 / 64 | 2.792 (2.714–2.848) | 0.601 (0.589–0.627) | 2.858 (2.647–2.877) |
| timestamp / running RANGE / 500,000 / 64 | 0.820 (0.804–0.826) | 0.341 (0.328–0.350) | — |
| timestamp / bounded ROWS / 500,000 / 64 | 2.833 (2.738–2.907) | 0.632 (0.599–0.654) | 2.921 (2.901–2.956) |
| ltz / running RANGE / 500,000 / 64 | 0.875 (0.834–0.875) | 0.331 (0.330–0.337) | — |
| ltz / bounded ROWS / 500,000 / 64 | 2.892 (2.883–3.035) | 0.604 (0.603–0.620) | 3.050 (2.560–3.057) |
| string_wide / bounded ROWS / 500,000 / 16 | 5.638 (5.393–5.659) | 1.043 (1.018–1.069) | 5.268 (4.804–5.438) |
| timestamp / running ROWS / 1,000,000 / 1 | 1.515 (1.394–1.541) | 0.574 (0.545–0.609) | — |
| decimal / running RANGE / 500,000 / 64 | 0.922 (0.878–0.961) | 0.379 (0.306–0.387) | 0.379 (0.310–0.402) |

The eight new-path profiles improve 2.402–5.407x over stock. Actual previous revision
`c92cb5ae` bounded-ROWS comparisons improve 4.618–5.053x. Its separately paired stock controls
remain in the artifact to expose process-to-process drift. The existing running decimal
COUNT(DISTINCT) control measures 0.379s on both versions (1.002x previous/current); paired
stock medians are 0.922s and 0.924s. Released Flink 1.18's wide-string profile measures
5.990s stock / 1.036s native (5.782x).

The [150-job artifact](../benchmarks/results/over-text-temporal-distinct-count-2026-10-19.json)
retains every warmup/trial, source and native-library hashes, 140 typed-count allocation
records and 16 RocksDB allocation records. Timings sample rowtime, two string widths,
64/16/one partition keys and STRING/TIMESTAMP/LTZ; CHAR, other declared timestamp precisions
and proctime are correctness-covered. Previous-version comparisons sample bounded ROWS
plus the decimal control; the 1.18 timing samples wide strings. These measurements do not
establish a universal speedup. Reproduce using `OverBasicValuesBenchmark` with
`-Dover.values.distinctCount=true -Dover.values.engines=2` and types
`string,timestamp,ltz,string_wide`; frame, row-count, key-count, warmup and trial properties
are unchanged. The default three-engine benchmark remains available.


## Exact DECIMAL DISTINCT SUM and AVG

SUM(DISTINCT) and AVG(DISTINCT), including the planner's internal DISTINCT SUM0, admit exact
DECIMAL values through precision 38 and scale 37. NULL and duplicate memberships do not update the
arithmetic. Bounded frames retract only when the last occurrence expires, preserving Flink's
arithmetic history: SUM can resume after an overflowed accumulator, while SUM0/AVG retain their
sticky overflow. Recomputing a sum from the current unique values would lose this history.

The bounded fold saves the existing sum/count fields and reconstructs multiplicities from
retained frame rows when continuing a physical batch or restoring a checkpoint. It never
replays arithmetic while rebuilding membership. Running frames retain the existing typed
DISTINCT checkpoint representation. Memory and native RocksDB use the same fold and frame
contracts, without a new JNI boundary or a separate persistent membership format for bounded
frames. Existing frame, ordering, input and non-decimal DISTINCT gates are unchanged.


Released Flink 2.2 and 1.18 reject SUM/AVG over DECIMAL(38,38) during planning, with or
without DISTINCT: constructing the accumulator fails with `Cannot convert 0 to DECIMAL(38, 38)
due to overflow`. Sixteen factory-boundary checks compare scale 37/38, SUM/AVG, ordinary/DISTINCT
and running/bounded ROWS. Native admission preserves the same failure class, message and phase
for the eight scale-38 cases; scale 37 runs natively. This also corrects the previous matcher
which could bypass this released failure for ordinary SUM/AVG. Scale-38 COUNT and selections
remain admitted.


Forty-five new SQL checks pass on each released Flink line. Three decimal layouts
(12,2; 38,0; 38,37) cover seven event/proctime frames, precision-limit overflow, duplicate
pairs, NULL-only partitions and same-key peers. Eight mixed-scale profiles inject two
restores on memory/native RocksDB; sixteen checks pin the factory boundary above.
Together with 173 existing controls, Flink 2.2.1 has 210 passes/eight host capability skips
and Flink 1.18.1 passes all 218. Eighty native OVER unit checks and 252 release fixtures
separately validate arithmetic, membership expiry, physical chunks and repeated snapshots.


Complete-job release+mimalloc comparisons use JDK 17, parallelism one, UTC, a 2 GiB heap,
two warmups and three measured trials. The measured query combines DISTINCT SUM/AVG/COUNT;
individual native fixtures cover SUM/SUM0/AVG separately. Runtime row sources, rowwise sinks,
both transposes, JNI/state costs and execution metrics remain in the paired stock/current
and separately compiled actual-prior jobs. Other local heavy work was excluded.

| Type / frame / rows / keys | Stock median (range), s | Native median (range), s | Actual previous SF median (range), s |
| --- | ---: | ---: | ---: |
| DECIMAL(12,2) / running RANGE / 500,000 / 64 | 1.593 (1.522–1.618) | 0.510 (0.489–0.518) | — |
| DECIMAL(12,2) / bounded ROWS / 500,000 / 64 | 3.206 (3.184–3.403) | 0.765 (0.755–0.772) | 3.240 (3.071–3.344) |
| DECIMAL(38,0), balanced signs / running RANGE / 500,000 / 64 | 1.044 (1.020–1.064) | 0.426 (0.425–0.428) | — |
| DECIMAL(38,0), balanced signs / bounded ROWS / 500,000 / 64 | 3.293 (3.225–3.370) | 0.743 (0.742–0.743) | 3.336 (3.262–3.383) |
| DECIMAL(12,2) / running ROWS / 1,000,000 / 1 | 3.015 (2.971–3.028) | 0.804 (0.737–0.817) | — |

These five profiles improve 2.448–4.433x over stock. Actual previous revision `e675f7af`
bounded-ROWS comparisons improve 4.235–4.490x. Separately paired previous-version stock
controls are retained to expose process-to-process drift. Flink 1.18's wide bounded-ROWS
profile measures 3.420s stock / 0.839s native (4.077x).

The wide source alternates positive/negative 38-digit values over 514 memberships per
partition, avoiding permanently overflowed sum state. AVG can still overflow its result
precision on unbalanced frames; those results and costs remain measured. Compact decimals
use 1,000 unscaled slots. Both layouts include NULLs and a NULL-only partition at 64 keys.
The single-key profile measures one million rows. Timings sample rowtime, compact decimals
and noncompact scale-zero values; admitted scale 37 and proctime are correctness-covered.
Actual-prior controls sample bounded ROWS, as does the 1.18 check. These representative
results do not establish a universal speedup.

The [80-job artifact](../benchmarks/results/over-decimal-distinct-reductions-2026-10-19.json)
retains every warmup/trial, baseline drift, source/native-library hashes and all 252 native
allocation/buffer reports. Reproduce with `OverBasicValuesBenchmark
-Dover.values.distinctReductions=true -Dover.values.engines=2`, selecting `decimal` or
`decimal_wide_balanced` plus the frame/row/key properties above. Default three-engine
benchmark behavior is unchanged.


## Complex ordinary COUNT

Ordinary `COUNT` over ARRAY, MAP and ROW reads only the parent validity bitmap. Empty containers
and a non-NULL ROW with NULL children count as one; NULL parents count as zero. DISTINCT and
other complex-valued reductions retain fallback. All four event-time frames admit these three types; running ROWS/RANGE and bounded ROWS
over proctime admit all three types, including nested MAP/MULTISET descendants. They use the
existing BIGINT membership/frame state. The former conversion-performance refusal was
evaluated under the old complete-job gate; the small-functionality gate now compares Flink
on prepared RowData with StreamFusion inside Rust on prepared Arrow. Conversion-inclusive
job results remain separate diagnostics, including earlier slower MAP profiles.

Flink permits NULL map keys. Arrow Java declares map keys non-nullable, and Rust IPC enforces
that declaration during restore. Newly admitted MAP-count inputs therefore use a tagged
List-of-key/value-struct schema with nullable keys, borrowing the identical offsets, validity
and value buffers. Existing C export/import retains buffer references. This transport is scoped
to newly admitted complex COUNT with MAP anywhere in its input schema; merely passing MAP payloads through an
already-admitted scalar query does not change its checkpoint format. Logical MAP/MULTISET readers
recover the declared value after emission and restore. Numeric results retain native columnar
sinks; MAP-valued outputs reaching an unverified native sink require the existing row-sink route.
See the [representation decision](https://github.com/datafusion-contrib/StreamFusion/blob/main/divergences/48-flink-collection-representation.md).

Proctime complex COUNT prefers 4,096-row entry batches to amortize Calc, Arrow C Data and JNI
setup. The preference follows its columnar input island, including an already-pruned entry
transpose, and stops at host boundaries. Explicit table/JVM `streamfusion.transpose.batchRows`
settings take precedence; other queries retain the 1,024-row default. Timer, watermark,
end-input and checkpoint flushes remain active, including the default 50 ms latency backstop.

Seventy primary checks and four nested recovery cases pass on each released Flink line. SQL comparisons cover all seven frame/order contexts, nullable containers/children/map keys,
NULL-only partitions, empty values, returned original payloads, a three-way shuffle, both sink
routes and two successive memory/native RocksDB restores. Default proctime batches and explicit
seven-row batches have independent parity checks. Release native coverage adds 196 fixtures
with 64/4,096 rows, one/64 keys and 4/64-entry containers. Setup stays outside native timing;
frame output, pending peers and checkpoint continuation are independently checked.

Complete jobs use released Flink, JDK 17, a 2 GiB heap, parallelism two, UTC, release+mimalloc,
production IPC, runtime nullable containers and a row blackhole sink. Both transposes, JNI,
state and startup stay measured; every native job must report consumed OVER records. Two
warmups precede three alternating measured trials. Event-time cases use 500,000 running rows
or 50,000 bounded rows; the wide MAP case uses 4,096 keys/32 entries instead of 64 keys/four
entries. Bounded stock execution at 500,000 rows took roughly 34 seconds per job; that
interrupted diagnostic is retained separately rather than extrapolated into final ratios.

| Event-time type / frame | Stock median (range), s | Native median (range), s | Actual previous SF median (range), s |
| --- | ---: | ---: | ---: |
| ARRAY / running | 0.941 (0.900–1.048) | 0.471 (0.311–0.489) | 0.876 (0.822–0.931) |
| MAP / running | 1.162 (1.113–1.230) | 0.587 (0.586–0.619) | 1.114 (1.083–1.164) |
| ROW / running | 0.874 (0.823–0.888) | 0.324 (0.318–0.329) | 0.853 (0.748–0.947) |
| ARRAY / bounded | 0.310 (0.305–0.403) | 0.173 (0.171–0.194) | 0.328 (0.307–0.331) |
| MAP / bounded | 0.309 (0.250–0.336) | 0.134 (0.126–0.162) | 0.250 (0.250–0.316) |
| ROW / bounded | 0.210 (0.209–0.210) | 0.102 (0.095–0.105) | 0.248 (0.226–0.255) |
| ARRAY / range | 0.326 (0.295–0.506) | 0.213 (0.169–0.222) | 0.325 (0.306–0.340) |
| MAP / wide-map | 0.393 (0.372–0.472) | 0.334 (0.244–0.354) | 0.362 (0.356–0.390) |

These event-time profiles improve 1.178–2.699x over paired stock. Flink 1.18's bounded ARRAY,
MAP and ROW profiles improve 2.052–3.025x. Measurements include startup and allocation;
the shorter bounded cases are not sustained-throughput claims or universal guarantees.
The [complete evidence](../benchmarks/results/over-complex-count-2026-10-19.json) retains
warmups, trials, actual-prior controls, allocation reports, source/library hashes and rejected
proctime diagnostics. Reproduce with `OverComplexCountBenchmark`; `over.cases`, `over.frames`,
`over.proctime`, `over.rows`, `over.keys` and `over.width` select the profiles above.


The final 500,000-row proctime ARRAY/ROW matrix measures 1.271–1.728x over stock and
1.204–1.967x over actual previous StreamFusion. Full medians and ranges are in the
[entry batching ledger](../optimizations/row-major-transpose.md#batch-preference-for-proctime-complex-count).
Its 80 additional complete jobs include matching previous-version bounded-ROWS controls;
previous running controls remain in the earlier 180-job batching matrix. Earlier 50,000-row
bounded and rejected MAP proctime candidates remain available, including unfavorable samples.


## MULTISET COUNT

Event-time ordinary COUNT also admits standalone MULTISET values across all four existing
frames. It counts parent validity, independently of element occurrences, empty bags and NULL
elements. The existing nullable-key List-of-entry transport carries element-to-INT pairs,
so original MULTISET payloads remain readable after emission and repeated IPC restore. No
new frame, membership, checkpoint or JNI format is introduced beyond that existing transport.

Eight released-SQL cases combine four event-time frames and two restores on each memory/native
RocksDB backend. They return the original bags as well as counts, covering NULL parents,
empty bags, NULL elements, varying occurrence counts and NULL-only partitions. Three more
checks exercise native proctime COUNT with original bags. Six additional proctime heap/RocksDB
recovery cases preserve those bags through two restores, for seventeen checks on each
released Flink line. DISTINCT retains fallback.

The existing release OVER fixture suite includes 112 MULTISET cases over 64/4,096 rows, one/64 keys,
4/64 elements, four event-time frames, three proctime frames and both regular MAP-of-UTF8-to-INT
and IPC-safe nullable-element List carriers. Independent frame/peer/checkpoint oracles
validate the 308-case suite. Native setup stays outside timing; allocation requests and buffer sharing
are recorded without equating either with copied bytes.


Complete-job release+mimalloc timings use JDK 17, UTC, parallelism two, a 2 GiB heap,
1,024-row entry batches and production IPC. Nullable runtime bags contain empty values, a NULL
element and positive occurrence counts. Both row/Arrow transposes, JNI, state, startup and a
row blackhole sink remain measured. Two warmups precede three alternating trials. Native
plans/counters verify execution; separately compiled actual previous revision `a038f539`
asserts its window/OVER fallback. Other local heavy work was excluded.

| Profile / rows / keys / elements | Stock median (range), s | Native median (range), s | Actual previous SF median (range), s |
| --- | ---: | ---: | ---: |
| running ROWS / 500,000 / 64 / 4 | 1.188 (1.164–1.270) | 0.650 (0.631–0.659) | 1.128 (1.104–1.163) |
| running RANGE / 500,000 / 64 / 4 | 1.175 (1.120–1.296) | 0.641 (0.563–0.795) | 1.044 (0.979–1.082) |
| 3 preceding ROWS / 50,000 / 64 / 4 | 0.389 (0.328–0.473) | 0.203 (0.115–0.215) | 0.346 (0.336–0.358) |
| 300 ms RANGE / 50,000 / 64 / 4 | 0.316 (0.258–0.437) | 0.127 (0.125–0.136) | 0.248 (0.248–0.274) |
| 3 preceding ROWS / 50,000 / 4,096 / 32 | 0.364 (0.364–0.455) | 0.357 (0.307–0.359) | 0.370 (0.349–0.373) |

These profiles improve 1.021–2.495x over paired stock and 1.036–1.959x
over actual previous StreamFusion. The Flink 1.18 bounded ROWS control improves
1.853x over stock (0.411/0.222 s). Wide-bag gains are modest and
ranges overlap previous execution; startup/source allocation remain measured. These are
representative complete jobs, not universal or sustained-throughput claims. The
[260-job artifact](../benchmarks/results/multiset-count-2026-10-19.json) retains every warmup,
trial, prior stock control, source/library hash and all 308 native allocation/buffer reports.
Reproduce with `OverComplexCountBenchmark -Dover.cases=multiset`
and the row/key/width/phase/frame properties shown above.


## Ordinary FLOAT/DOUBLE ROW_NUMBER (Flink 2.2)

Scalar FLOAT/DOUBLE keys use the released ordinary non-time ROW_NUMBER contract. Signed zeros
compare equal. A NaN compares equal to any non-NULL key in Flink's generated numeric comparator;
this differs from the boxed-value equality used by DISTINCT. The host scans groups from the
start and replaces a matched group's comparison key with the latest row's key. Consequently,
NaNs can make the retained group order nonmonotonic. A total floating sort or one permanently
canonical NaN key would produce different rank updates.

The existing ranker preserves that group order, scans actual last-member keys using the host
comparison, and emits the inserted row before each shifted row's UPDATE_BEFORE/UPDATE_AFTER.
Every row keeps its original key/payload bytes, including NaN payloads and signed zeros.
Tagged group lengths use the existing optional count metadata: `-(length + 2)` identifies a
floating OVER group header; `-1` remains absent and nonnegative OFFSET counts retain their
existing meaning. Raw/canonical restore preserves these headers and group order rather than
sorting them again. Existing scalar/complex non-floating ranks and filtered Top-N keep their
previous contracts. See the [rank-state decision](https://github.com/datafusion-contrib/StreamFusion/blob/main/divergences/11-over-incremental-vs-window-exec.md).

Admission still requires insert-only input, one ascending key, ROWS UNBOUNDED PRECEDING through
CURRENT ROW and disabled idle-state TTL. Floating ARRAY/ROW children retain fallback. Released
Flink 1.18's ordinary non-time factory rejection is preserved for every type; explicit FLOAT,
DOUBLE and existing BIGINT controls verify failure class, message and phase with native planning.

The combined released SQL/context suite has 79 passes and three host-capability skips on Flink
2.2.1, and five passes/77 skips on Flink 1.18.1. New cases compare every changelog event and raw
floating payload bits under both NULL placements and physical batch sizes one/seven. Eight
memory/RocksDB cases inject two restores. Four more contexts check mini-batches and a three-way
shuffle. Existing scalar/complex ranking controls run with the same library. All 28 native
Top-N unit checks pass, including an independent linear-group model with changing representative
keys and repeated snapshots.

The existing `non_time_row_number` release fixture suite has 120 cases, including 32 new
FLOAT/DOUBLE cases over 16/256 rows, one/64 partitions, both NULL placements and initial/later
NaNs. Independent group-list oracles validate every row identity, rank and changelog kind,
including seven-row physical chunks and two restores. Fixture construction stays outside the
measured production update/output path; allocation and buffer-sharing reports are retained.

### Floating rank performance

Release+mimalloc complete-job measurements use Flink 2.2.1, JDK 17, UTC, a 2 GiB heap,
parallelism one, 131,072 runtime rows, 1,024 partitions and 1,024-row entry batches. Both
row/Arrow transposes, production IPC, JNI, all rank changes, startup and the row blackhole sink
remain measured. Each engine has two warmups and three alternating trials. Plans and per-job
counters verify native execution; actual previous revision `bd87a085` runs the identical fixture
with its preceding library and floating fallback asserted. SQL ordering is always ascending;
arrival labels describe only the finite component of the input. Other heavy local work was excluded.

| Type / arrival / corpus | Stock median (range), s | Native median (range), s | Actual previous SF median (range), s |
| --- | ---: | ---: | ---: |
| FLOAT / ascending / mixed | 2.897 (2.790–2.999) | 1.098 (1.068–1.123) | 2.626 (2.620–2.742) |
| FLOAT / descending / mixed | 4.594 (4.517–4.662) | 1.668 (1.586–1.677) | 5.297 (5.258–5.527) |
| DOUBLE / ascending / mixed | 2.722 (2.621–2.730) | 1.155 (1.114–1.168) | 2.543 (2.541–2.575) |
| DOUBLE / descending / mixed | 4.534 (4.433–4.656) | 1.781 (1.751–1.859) | 5.326 (4.305–6.042) |
| DOUBLE / ascending / all_nan | 0.360 (0.230–0.415) | 0.175 (0.155–0.188) | 0.234 (0.210–0.238) |
| BIGINT / ascending / finite | 0.772 (0.640–0.866) | 0.253 (0.252–0.271) | 0.243 (0.209–0.287) |

The five floating profiles improve 2.056–2.754x over paired stock and 1.340–3.176x over
actual previous StreamFusion. The unchanged BIGINT control is 4.1% slower by median than
the preceding native ranker, with overlapping ranges; no scalar speedup is claimed. These
complete-job observations include startup and do not establish universal or sustained throughput.
The [120-job artifact](../benchmarks/results/floating-ordinary-rank-2026-10-19.json) retains all
warmups/trials, paired previous stock controls, source/library hashes, 120 native allocation
reports, initial NaN-parity failures and the rejected fixed-representative prototype.

Reproduce with `SF_BENCHMARK=true mvn -pl streamfusion-runtime test -Pbench` and
`-Dtest=NonTimeFloatingRankBenchmark -Drank.float.types=FLOAT,DOUBLE`
`-Drank.float.arrivals=ascending,descending -Drank.float.corpus=mixed`
`-Drank.float.rows=131072 -Drank.float.keys=1024 -Drank.float.warmup=2 -Drank.float.runs=3`
and `-Dsf.extraJvmArgs="-Xmx2g -Duser.timezone=UTC"`. The all-NaN control uses
`-Drank.float.types=DOUBLE -Drank.float.arrivals=ascending -Drank.float.corpus=all_nan`
and `-Drank.float.nullEvery=0`; the scalar control uses BIGINT and `finite`.

## Primitive zero-initialized OVER sums

The planner preserves SUM0 as its own aggregate for TINYINT, SMALLINT, INT, BIGINT, FLOAT
and DOUBLE, including DISTINCT. Its accumulator starts at positive zero and returns zero
for NULL-only frames. Replacing it with ordinary SUM would emit NULL for a NULL-only prefix
and lose the declared non-null result. Table API `.sum0().over(...)`, including result aliases,
uses this path on Flink 2.2. Flink 1.18 rejects ordinary Table API SUM0 OVER when a SQL
view round trip exposes its inconsistent nullable/NOT NULL result metadata; that stock
planning assertion is preserved and tested. DISTINCT SUM0 runs on both released lines.
FLOAT additions and retractions round at FLOAT width; DOUBLE retains DOUBLE
width. Bounded floating SUM0 stores its running sum beside the final retained frame row, so
cancellation followed by eviction follows Flink's subtraction history across batches and
checkpoints. Heap RANGE arithmetic uses the existing keyed-state copy observer to retain
Flink's timestamp-group retraction order through asynchronous snapshots, including DISTINCT.

Legacy primitive SUM checkpoints restore NULL and negative zero as SUM0's positive zero.
For old bounded frames without saved arithmetic fields, restoration reconstructs the newly
required accumulator from retained rows. Arithmetic history already discarded by an old
writer cannot be recovered; upgrading cannot repair its earlier rounding errors. Existing
decimal overflow fields and string views keep their own positions during this migration.
Native RocksDB uses a version prefix only for extended frame layouts and decodes older
unmarked rows with their original codec; both layouts can coexist until eviction.

The release Criterion `over_primitive_zero_sum` group exercises all six numeric types, ordinary
and DISTINCT sums, 64/4096 rows, one/64 partitions, four event-time and three processing-time
frame shapes. Fixtures check non-null results and checkpoint continuation before timing.
The small accumulator admission measurements remain documented with
[floating SUM0](group-by.md#floating-sum0-admission); they are not whole-OVER job speed measurements.

[Correctness and compatibility evidence](../benchmarks/results/over-zero-initialization-2026-10-19.json)
retains the failing intermediate reproductions as well as final validation results.

Final validation passes 108 selected checks on Flink 2.2 and 100 on Flink 1.18. These include
16/8 new heap/RocksDB two-restore cases, eight existing decimal recovery controls on each
line, and 42 checks of Flink 1.18's upstream planning rejection. Native release validation
passes 803 tests with two existing ignores; all 336 new SUM0 Criterion fixtures pass.

## Processing-time MAP COUNT admission

Ordinary COUNT of MAP, MULTISET and containers containing them uses the existing parent-validity
operation in running ROWS/RANGE and bounded ROWS. There is no new feature toggle or runtime
operator. Validation covers 64 selected SQL/recovery checks on each released Flink line, including
original payloads, NULL map/multiset keys, nested descendants, partition shuffles and two
restores with heap/native RocksDB state. The native suite adds 48 proctime MULTISET fixtures,
for 308 complex COUNT fixtures in total.

`FeatureAdmissionBenchmark -Dadmission.cases=over-map-rows,over-map-range,over-map-bounded`
measures Flink's released production OVER operator on prebuilt BinaryRowData. Its matching
`over_map_count` release Rust driver starts on Arrow buffers and retains frame/state work,
allocation, a one-GiB native budget and equivalent output consumption inside Rust. Both
engines prewarm the identical first input batch before timing. Arrow fixture preparation and
perimeter transposes/JNI stay outside this small-functionality gate. Full-value/RowKind
validation uses separately exported native output; checksum-only equality is insufficient.
The preceding StreamFusion refusal used the same stock operator as Flink at this boundary.

Five warmups and nine measured trials, batch size 1,024, NULL parents every seventh row and
empty maps every third row produce these medians (ranges retain all measured samples):

| Flink / rows / keys / width / frame | Flink ms (range) | Rust ms (range) | Flink/Rust |
| --- | ---: | ---: | ---: |
| 2.2.1 / 16,384 / 64 / 4 / rows | 8.666 (4.421–15.876) | 0.923 (0.881–1.211) | 9.38× |
| 2.2.1 / 16,384 / 64 / 4 / range | 3.066 (2.823–7.880) | 0.911 (0.889–1.008) | 3.36× |
| 2.2.1 / 16,384 / 64 / 4 / bounded | 7.174 (6.639–17.837) | 2.005 (1.994–2.088) | 3.58× |
| 2.2.1 / 262,144 / 4,096 / 16 / rows | 56.153 (46.406–70.790) | 15.837 (15.412–17.361) | 3.55× |
| 2.2.1 / 262,144 / 4,096 / 16 / range | 54.039 (48.298–80.821) | 16.838 (15.953–17.518) | 3.21× |
| 2.2.1 / 262,144 / 4,096 / 16 / bounded | 125.653 (107.488–196.120) | 37.974 (37.283–40.261) | 3.31× |
| 2.2.1 / 131,072 / 64 / 64 / rows | 31.873 (30.764–49.977) | 6.635 (6.438–7.192) | 4.80× |
| 2.2.1 / 131,072 / 64 / 64 / range | 37.919 (31.274–47.297) | 6.941 (6.537–8.944) | 5.46× |
| 2.2.1 / 131,072 / 64 / 64 / bounded | 73.297 (64.934–76.214) | 15.988 (15.540–16.972) | 4.58× |
| 1.18.1 / 262,144 / 4,096 / 16 / rows | 55.830 (47.093–68.679) | 14.912 (14.494–16.820) | 3.74× |
| 1.18.1 / 262,144 / 4,096 / 16 / range | 59.547 (48.847–70.437) | 15.822 (15.674–18.238) | 3.76× |
| 1.18.1 / 262,144 / 4,096 / 16 / bounded | 123.823 (117.574–131.749) | 37.749 (37.176–43.265) | 3.28× |

All twelve profiles pass the functionality gate at 3.21–9.38× stock. No new kernel optimization
was needed under this boundary. These are operation timings, not complete-job speedups.
[Raw trials and verification evidence](../benchmarks/results/proctime-map-count-2026-10-19.json)
retain every warmup/sample, fixture/driver hashes, full-value oracle checks and preliminary
diagnostics. Earlier conversion-inclusive MAP regressions remain available above.

Export the Arrow fixture with `-Dadmission.exportArrow=fixture.arrow`, then run the compiled
`over_map_count` release example with `fixture.arrow rows 5 9 output.arrow` (or `range` /
`bounded`). `-Dadmission.rustOutput.over-map-rows=output.arrow` verifies the matching stock
profile against full native results; use the corresponding property for the other frames.


## Binary and interval COUNT validation and measurements

Ordinary COUNT of VARBINARY and both interval families reuses the existing parent-validity
aggregate. It counts empty binary values and zero/negative intervals as non-NULL, without
reinterpreting their payload. Binary DISTINCT/value selection and fixed BINARY remain outside
this expansion. SQL comparisons return the original binary and interval columns alongside four
counts over seven event/proctime frame contexts, checking values and declared types. Twenty-eight
operator cases verify all frame/time combinations through checkpoints on both memory and native
RocksDB, including canonical state transitions and retained payloads. The native Criterion
suite adds 112 binary/interval oracle and snapshot fixtures to the existing OVER COUNT target;
all 420 release fixtures pass after integration with the Rust-side admission changes.

Complete-job measurements use released Flink 2.2.1/JDK17, fresh release+mimalloc, parallelism
one, 2 GiB heap, 1,024-row batches, 500,000 runtime rows, 64 keys, two warmups and five
alternating measured pairs. Binary width is eight bytes, with empty values and high bytes;
each argument is NULL every seventh row. Both transposes, production IPC/JNI/state and the
blackhole row sink remain inside timing, and runtime metrics prove native OVER consumption.

**Measured boundary:** running event-time RANGE, with periodic source watermarks disabled and
all pending rows released by the final end-of-input watermark. These results measure that
batch-at-end workload, not sustained periodic-watermark streaming throughput.

| Argument | Stock median (range), s | Native median (range), s | Actual previous fallback median (range), s |
| --- | ---: | ---: | ---: |
| VARBINARY | 1.521270 (1.304641–1.529008) | 0.489119 (0.423386–0.535428) | 1.557590 (1.435662–1.654291) |
| Day-time interval | 1.453400 (1.372810–1.718790) | 0.432224 (0.411476–0.459116) | 1.427665 (1.334343–1.495268) |
| Year-month interval | 1.495918 (1.478797–1.631447) | 0.440533 (0.419294–0.451289) | 1.384305 (1.289410–1.475339) |

Native medians are 67.8–70.6% below paired stock and 68.1–69.8% below preceding
controls, with separated ranges. Previous controls use unchanged production revision
`adbdafe4` and the same new fixtures, verifying zero native substitutions. Their stock
medians drift between JVMs; do not attribute every difference to the admission change.

The initial binary running comparison also completes and is retained. Its next bounded-ROWS
stock warmup is stopped under the time box: a thread dump records 31.609 CPU seconds in the
stock task at `RowTimeRowsBoundedPrecedingFunction.onTimer`. No bounded-frame speed claim
is made. All completed warmups/trials, the partial run, that stack, source/library hashes
and exact configuration remain in the
[raw evidence](../benchmarks/results/over-count-binary-interval-2026-10-19.json).

Bounded RocksDB COUNT frames retain membership in their declared frame-codec types.
When an argument's physical Arrow type differs from that declaration (for example binary
or year-month interval arguments using the numeric membership carrier), validity becomes a
typed default-or-NULL value before persistence. The original payload columns remain intact.
Matching physical types retain the existing raw-column path. Checkpoint encoding is unchanged;
canonical memory/RocksDB transitions and aligned RocksDB recovery preserve these counts.


## Stock canonical state transfer groundwork

Canonical RocksDB capture pins the database at the barrier and creates the reader on Flink's
asynchronous writer thread on both supported releases. Readers fetch cleanup stamps, processing-
ROWS counters and RANGE timer metadata from the captured tables without populating maps for every
key. Fold, pending and cleanup scans share row/byte bounds; processing-ROWS ownership checks use
streamed partition keys and point reads. Captured RocksDB retained frames stream in chunks within
each partition. Global positions carry the total retained count, and only the final chunk installs
raw accumulators and counters. RANGE conversion skips heap-map reordering for the RocksDB stock
projection, whose encoded-key iteration determines canonical order. Import validation still retains
its inventories and individual stock list/map values can be large, so fully bounded conversion
remains unfinished. These changes preserve the existing stock-layout coverage below.
Native DISTINCT membership visitors likewise bound rows and bytes and observe cancellation within
one partition; captured readers use the table normalization already performed during live open.
These are transfer primitives and do not add an automatic stock DISTINCT binding.


The raw unbounded-fold transfer interface visits resident or typed-RocksDB accumulators directly
in batches of at most 1,024 keys, with original retention stamps. It preserves raw floating sums,
independent AVG counts and nullable extrema; import never reconstructs them by replaying input.
Frame/window-function state and unbound DISTINCT aggregates are rejected by the fold-only
interface. Bound DISTINCT aggregates transfer their memberships separately before finalization. Released stock accumulator/input schemas, timer queues
and planner bindings remain part of [#569](https://github.com/datafusion-contrib/StreamFusion/issues/569).
This primitive alone does not establish stock OVER savepoint interoperability.

COUNT continues an imported signed-long boundary using wrapping addition/subtraction, matching
Flink in debug and release builds. A boundary regression covers both directions; the full native
regression suite retains two existing ignores. Benchmarking remains deferred until
functional interoperability coverage is complete.

Nullable decimal SUM retains its selected NULL/value state. The existing running sum restarts
from the next non-NULL input after decimal overflow, matching the released stock nullable sum.
An unbounded ROWS/RANGE regression covers intervening NULL input and native snapshot/restore
between overflow and continuation, for processing-time and event-time execution.

Typed RocksDB pending rows accept an optional INSERT RowKind companion. They validate it before
writing and reconstruct it when the caller requests a tagged payload. The pending bytes retain
the existing logical-row codec, so earlier untagged checkpoints stay readable. Updating/NULL
companions and unrelated extra fields are rejected rather than silently discarded. Three native
controls compare legacy bytes, dual-schema reads and rejection before sequence/state changes.

The OVER operator can rebuild numeric literal arguments and COUNT(*)'s non-NULL one from
stock-encoded task configuration. It inserts their Arrow columns before hidden RowKind/string
companions and removes them from output, sharing the original payload buffers. Internal names
are isolated from user fields; no additional graph operators or savepoint state are needed.
Configuration contains encoded bytes, and live RowData/schema caches are rebuilt after task
serialization. The exec node can retain a supplied stock maximum parallelism.

The 66 common controls cover ordinary and native-format canonical snapshots across memory and
typed RocksDB, ROWS/RANGE, processing/event time, TTL, nullable keys/values, pending rows, UTF-16
companions, input-buffer sharing and malformed-configuration cleanup. These component controls
are distinct from stock-savepoint projection and complete portable-plan qualification under
[#569](https://github.com/datafusion-contrib/StreamFusion/issues/569). Benchmarking remains deferred.


The native event-time unbounded-fold bridge now transfers buffered INSERT rows and armed
processing-time cleanup deadlines separately from accumulators. Pending-only and late-only keys
retain their deadlines without fabricated accumulator state. Both visitors are read-only, bounded
to 1,024 rows per callback and retryable after a receiver failure; malformed timestamps, RowKind,
partition types or deadline batches fail before installation.

Ordinary native checkpoints retain every armed cleanup deadline, including keys with no
accumulator. Memory key-group snapshots carry a separate typed-key deadline footer, with readers
still accepting earlier snapshots without that footer. RocksDB checkpoints synchronize the same
metadata into the existing stamp table; current deadline rows override older fold-prefix stamps
on restore and cleared keys remove both. This also preserves immediate re-checkpoints after a
canonical import. These are native component contracts; the released Flink event-time `inputState`,
cleanup ValueState and timer queues still require the stock adapter, planner binding and full-job
qualification under [#569](https://github.com/datafusion-contrib/StreamFusion/issues/569).
Benchmarking remains deferred.


Restored native event-time buffers can accept live batches with different optional INSERT
RowKind or Java string-cache companions. The logical columns must retain their order and types;
existing Arrow payload buffers are shared, missing INSERT tags are rebuilt, and missing string
caches remain cold as after stock row deserialization. Other schema changes fail before the
existing pending rows or retention bookkeeping are modified. This applies to ordinary native
checkpoint recovery as well as canonical imports.


### Persistent DISTINCT floating identity

Typed RocksDB OVER membership uses Java boxed FLOAT/DOUBLE equality: NaN payloads share
one membership key, while positive and negative zero remain distinct. Opening an existing
native store or merging checkpoint shards normalizes old NaN membership identifiers without
rewriting accumulator values or partition-key bytes. The migration is idempotent and preserves
finite values and signed zeros. It does not reconstruct historical scalar results from old
membership sets. Aligned and merged recovery controls cover both floating widths and retain
the original serialized fold bytes.


### Direct native DISTINCT membership transfer

Unbounded DISTINCT folds can bind independent typed membership transfers alongside their raw
accumulators. Memory and typed RocksDB visitors export at most 1,024 memberships per batch,
without clearing live state or replaying input. Import validates types, NULLs, partition ownership
and duplicate elements before installing a batch. Without value TTL, restored COUNT/AVG cardinalities and SUM, SUM0
and extrema emptiness must agree with their membership sets. Incomplete imports cannot process
input, export state or checkpoint. JNI releases imported Arrow ownership before propagating an
error so buffer cleanup cannot swallow validation or memory-limit exceptions.

Processing-time value TTL resets the scalar accumulators while retaining independent DISTINCT
memberships, matching released stock Flink. Untouched raw accumulator ages survive capture;
stock membership-only keys import and export without fabricating an accumulator. Scalar counts
since expiry may be smaller than lifetime membership cardinality. Event-time folds retain their
existing cleanup deadlines. This native contract is separate from full portable-job, connector
and version qualification under [#569](https://github.com/datafusion-contrib/StreamFusion/issues/569).
Benchmarking is deferred.


### Native checkpoint presence for independent views

Native memory checkpoints use a nullable TTL timestamp to distinguish an absent accumulator
from its surviving DISTINCT memberships. A present timestamp retains its exact write age; NULL
means no accumulator and never adopts a fresh restore timestamp. Older non-nullable clocks and
pre-TTL rows remain readable, including mixed partitions: only pre-TTL rows acquire the restore
clock. Persistent checkpoints preserve independent membership tables even when their fold row
is absent. Full membership iteration decodes the existing combined key/value row encoding,
including variable-width composite keys, rather than relying on fold rows as an index.

On an expired persistent fold touch, deletion reaches the store before hydration. This also
prevents non-DISTINCT folds from reloading an expired scalar between periodic sweeps. These
changes preserve the ordinary native checkpoint path; direct stock canonical export still
visits live state and uses stock serializers without an intermediate native snapshot.


Independent lifetime validation still rejects a current DISTINCT COUNT or AVG count larger
than its retained lifetime membership. A failed finalization leaves execution blocked; supplying
the missing memberships can finish the same restore without changing its raw accumulators.
Controlled native checks cover both stores and distinguish this invalid state from a valid
smaller post-expiry scalar count.


### Native bounded-frame input retention

The native bridge can bind original-input retention before a bounded ROWS or event-time RANGE
operator consumes rows. Retained frames then preserve every original column, including unused
columns, NULLs, INSERT RowKind and Arrow schema metadata, alongside frame order and the sampled
processing clock. A COUNT-only ROWS frame retains all `n + 1` current rows when bound, even though
its ordinary execution path can discard one earlier. These retained inputs feed the qualified
stock bounded contracts and automatic submission binding described below.

Memory frames own their input buffers, including nested dictionary values and validity. Typed
RocksDB stores original rows beside its existing aggregate-argument frame table. Original rows
evict and expire with their frame entries, and key-group clipping redistributes both tables.
A nonempty older frame without original rows cannot acquire the binding: missing columns cannot
be reconstructed from aggregate arguments. Ordinary native checkpoints retain captured rows;
processing-time restore preserves the arrival-counter high-water mark.

Direct frame export visits live retained rows in per-key order and appends frame time, sampled
clock and position. Metadata column names avoid collisions with original columns. Export leaves
live state intact, supports retry after receiver failure, and does not create a native snapshot
as an intermediate. Native checkpoint encoding remains separate from this stock-export path.
The complete stock bounded accumulator, buffer, counter and timer contract, legacy versions and
applicable unchanged upstream restore programs remain required under [#569](https://github.com/datafusion-contrib/StreamFusion/issues/569).
Benchmarking remains deferred.


### Released bounded processing-time bookkeeping

Released Flink 2.2.1 bounded ROWS state cannot always be reconstructed from the logical frame
width or its retained row count. For a width-one frame, retracting the first input can leave
`smallestTSState = Long.MAX_VALUE` before the next clock bucket is inserted. After inputs 1, 2, 3,
the stock operator can retain the last two rows with SUM 5 and COUNT 2 while `processedCountState`
remains 1. Replacing that minimum clock or deriving the processed counter from the buffer would
change subsequent results. The canonical adapter must preserve the actual state protocol.

Eight generated released-operator controls cover width-one and width-three frames, heap and
RocksDB, repeated and advancing clocks, and stock canonical savepoint continuation. They resolve
aggregate field order from the actual compiled plan. These are stock protocol controls, not
bidirectional bounded-OVER qualification; the full contract remains required under
[#569](https://github.com/datafusion-contrib/StreamFusion/issues/569).


### Bounded arithmetic checkpoint layouts

Native bounded frames now retain primitive SUM/count and AVG/count even when a query has no
decimal or SUM0 aggregate. Retraction order for floating RANGE sums follows the backing
MapState order, including heap snapshot reconstruction. Counts reaching zero change evaluated
NULL results without discarding raw sums, signed zeros or NaN history. This closes the
information gap that prevented a stock bounded accumulator from being projected directly.

Native memory checkpoints accept the two preceding fold-column layouts. Typed RocksDB writes
version 2 frame values when the expanded layout differs, and reads unmarked and version 1
values in the same store. Known raw fields remain independent; older fields that were never
recorded use explicit missing markers and the ordinary native restore path seeds them from
the retained inputs. That migration cannot recover arithmetic history an earlier implementation
discarded, and does not qualify older native checkpoints as exact stock canonical state.
Forty-four frozen historical fixtures were generated with the independently built library from
`0dd7e98b`; normal tests read them rather than regenerating an old format with the current writer.
The generator validates the supplied historical library hash before explicit regeneration.

The stock bounded accumulator/view/buffer/counter/timer adapter and its planner admission still
remain required under [#569](https://github.com/datafusion-contrib/StreamFusion/issues/569).
This change preserves native arithmetic; it does not claim complete bounded savepoint interchange.
Benchmarking and tuning remain deferred.

### Direct retained-frame transfer

Arithmetic frames have a direct native import/export bridge. It visits one live partition at a
time, carrying full original inputs and sampled clocks, explicit positions, raw sums/counts,
cleanup deadlines and available RANGE timer/cutoff/map-order metadata. The raw fold appears only
on the final row. Import installs that fold independently of the retained input values; it never
replays those values into an accumulator. This preserves cancellation, widened AVG arithmetic,
decimal overflow and NaN history even when the live count is zero. Input metadata names avoid
collisions with original columns, and imported rows own their buffers after the Java owner closes.

Import validates the complete bridge schema, ordering, INSERT tags, partition identity, raw
required fields and RANGE protocol before changing frame state. Persistent import also checks
key-group ownership and rejects duplicate retained partitions. The bridge covers frames in which
every aggregate has retained raw arithmetic; selections and their views need separate transfer.
Event-time pending rows use the separate direct pending-input visitor. A pending-only key's
protocol is represented by the independent direct RANGE protocol bridge described below.
Frame payload layouts are unchanged; RANGE timer metadata supports absent cleanup deadlines.

The qualified bounded arithmetic contracts below combine this transfer foundation with released
serializers, counters, timers and automatic job binding. Additional views and the full
schema/connector/version/failure matrix remain in
[#569](https://github.com/datafusion-contrib/StreamFusion/issues/569). Benchmarking remains deferred.

The typed event-time canonical jobs retain the declared argument and accumulator types,
including DECIMAL SUM and AVG. Their final projections normalize results to the shared BIGINT
fixture sink after aggregation, so the sink schema remains valid without changing saved state.

### RANGE callback order and keys without frames

Bounded event-time RANGE emits completed rows in timestamp order, preserving arrival order among
peers. Cleanup deadlines use the released Flink function's wrapping long arithmetic. When overflow
places cleanup before data, cleanup discards that key's pending inputs and processed frame before
later callbacks run. Other keys retain their pending rows. Future registered timestamps remain
armed after cleanup; their empty callbacks can create a last-trigger timestamp without a frame,
input rows or a cleanup deadline. This affects which later records the operator admits.

The direct RANGE protocol bridge carries actual typed keys, optional cleanup and last-trigger
values, all registered event timestamps and input-map membership order independently of frames.
It covers pending-only keys and these timer-only or last-trigger-only states. Import checks types,
unique keys, ordered timer sets, deadline ownership and map membership, including persistent
key-group ownership. Receiver failure leaves live state available for retry. Full original rows
still use the pending-input and retained-frame bridges; raw arithmetic is installed separately
without replay. List child field names may differ across Arrow implementations; their timestamp
types and actual non-NULL values remain checked.

Native RANGE checkpoint timer metadata now permits an absent cleanup deadline for these states;
frame and aggregate payload layouts are unchanged, and the reader still accepts prior non-NULL
timer metadata. This native protocol is one part of #569. Stock descriptor binding, complete
operator coverage and clean-process interchange remain subject to the issue's acceptance matrix.
Benchmarking remains deferred under the maintainer's functionality-first instruction.


### Released arithmetic RANGE canonical contract

The 2.2 integration path can transfer a bounded event-time arithmetic RANGE operator through
Flink's stock state descriptors. It copies original input buckets and generated raw accumulators,
including independent SUM/AVG live counts and the hidden all-input count, without folding retained
rows again. Full queued callback sets and input-map order accompany both processed frames and
keys without frames. The stock key serializer and ordinary void timer namespace are retained;
Stock Flink restore does not need a StreamFusion serializer or JAR.

Canonical interchange validates descriptor ownership, key/time/INSERT consistency, required raw
fields, hidden input counts and timer membership before installing native state. NULL arguments
still occupy input rows. Retained-frame and pending-input bridges declare their RowKind field
consistently, so importing one key's pending rows cannot change the schema required by another
key's processed frame. Internal bound/aggregate constant slots retain argument positions while
stock `inputState` contains only the original input row.

The focused stock-operator matrix covers BIGINT, FLOAT, DOUBLE and DECIMAL(38,2), nullable and empty
keys, heap/RocksDB in each engine, pending-only and processed frames, overflow/orphan callbacks and
malformed state. Complete-job controls use unchanged stock compiled plans and isolated stock
processes without StreamFusion dependencies, exercise both transposes, switch in both directions,
re-export before new input and recover an ordinary native checkpoint before returning to stock.
This is arithmetic RANGE coverage. Processing-time arithmetic ROWS now has its own stock
counter/bucket/cleanup contract; event-time arithmetic ROWS without processing cleanup now has
its own counter/cutoff contract. Processing cleanup for event-time ROWS is now implemented and
awaits qualification, while additional bounded views, unbounded planner consolidation and the
remaining #569 matrix are still required.
Benchmarking remains deferred.


### Released arithmetic event-time ROWS canonical contract

The bounded event-time ROWS adapter transfers released Flink 2.2.1 `accState`, full timestamp
buckets in `inputState`, `processedCountState`, `lastTriggeringTsState` and Void event timers.
It supports SUM, SUM0, COUNT and AVG without DISTINCT or selection views. The previously qualified
mode disables processing cleanup; the new cleanup extension below awaits testing. Raw accumulator fields transfer directly; retained rows are never replayed to
reconstruct a sum or average. Pending peers preserve arrival order within each timestamp bucket.

In this mode, the processed counter equals the smaller of the retained input count and frame
width, and the last-trigger timestamp equals the newest retained processed timestamp. Import
checks these invariants, the independent hidden input count and exact pending-timer ownership
before installing native state. A MAX timestamp bucket can exceed the nominal frame width;
all of its rows and the raw fold remain present. Canonical export derives only this validated
counter/cutoff bookkeeping from retained frames, not accumulator arithmetic. Pending-only keys
have input buckets and event timers without fabricated accumulators, counters or cutoffs.

The stock-operator matrix checks nullable/empty keys, both engines' heap/RocksDB stores, width
one and wider frames, pending-only and mixed states, MAX peers, untouched re-export, resumed
output and exported state after callbacks. It also rejects missing or inconsistent counters,
cutoffs, accumulators, input rows and timers, and unowned descriptors. These controls use actual
released stock operators and serializers.

Normal SQL and portable compiled plans bind this arithmetic mode while retaining the stock
submission plan and operator identity. The resumed #569 implementation also binds processing
cleanup: it transfers `RowTimeBoundedRowsOverCleanupTime` and its independently armed processing
callback through the existing flat callback protocol. Pending input defers cleanup and re-arms
from the actual clock; idle cleanup clears the frame and per-key admission cutoff, while late-only
keys retain their cleanup ownership. Ordinary native checkpoints preserve armed and unarmed
deadlines. New stock/operator/planner/job controls await qualification on both release lines;
the new full-job cases use an hour-long retention and do not establish exact wall-clock expiry.
Bounded views and the complete rescale/version/failure matrix remain open under
[#569](https://github.com/datafusion-contrib/StreamFusion/issues/569). Benchmarking remains deferred.


### Automatic bounded arithmetic state binding (partial)

TINYINT/SMALLINT/INT values now use their existing native arithmetic codes in the stock binding,
alongside BIGINT/FLOAT/DOUBLE. Bounded decimal binding also accepts the existing native decimal
precisions/scales, with new compact and wide-scale controls awaiting qualification. Raw SUM fields retain their
declared width and wrapping behavior; AVG retains its widened BIGINT sum and independent count.
The adapter still transfers raw accumulators rather than replaying retained rows. Shared planner,
operator and typed event-time job controls now include these integral values on both releases.
This added scope awaits complete qualification; selected local results are recorded in the
[canonical inventory](../backends/canonical-state.md#resumed-scope-local-qualification), separately from historical counts below.

The resumed #569 implementation also binds existing scalar partition-key carriers in composite
keys: TINYINT/SMALLINT/INT/BIGINT, BOOLEAN, CHAR/STRING, DECIMAL, DATE, TIME and timestamp types.
The shared stock key descriptor supplies key-group hashing and timestamp precision to native
execution and import. Scalar key support is independent of the arithmetic accumulator layout;
floating-point and nested partition keys remain outside this binding. Retained input columns
use the existing Arrow boundary admission, including already-supported nested payloads, while
the order attribute remains millisecond precision. Newly authored planner and both-order
continuation controls cover these keys across bounded and unbounded frames; INT/STRING event-time
jobs additionally cover ordinary SQL, compiled plans, rescaling and native-checkpoint recovery.
Selected local results for this new scope are recorded in the
[canonical inventory](../backends/canonical-state.md#resumed-scope-local-qualification).
Historical evidence below does not yet qualify the wider key scope.

Ordinary SQL and stock portable plans capture the released bounded operator's actual accumulator
schema, physical aggregate calls and widths, hidden input counter, key serializer, time column,
constant arguments, retention, identity and maximum parallelism. The initial binding covers
processing-time ROWS, event-time RANGE and event-time ROWS without processing cleanup. Values
are BIGINT, FLOAT, DOUBLE or DECIMAL(38,2), with one BIGINT partition key or a keyless global owner.
Retained input columns must be represented scalars or timestamps with precision at most three.
Qualified aggregates are SUM, SUM0, COUNT and AVG without DISTINCT or additional views.

A bounded ordinary plan can add constant projection helpers that share the original OVER role.
Its state binding therefore starts from the original stock template, like the qualified rank
bindings, and supplies constants through the native operator's internal constant columns.
The displayed and serialized submission plan stays stock Flink; runtime transposes remain ordinary
boundaries. Unbounded contracts outside the processing-time scalar mode below, selection, DISTINCT/view,
remaining key/type contracts are outside this binding. The new event-time ROWS cleanup extension
awaits qualification as described above. Unaligned checkpoints and asynchronous state are
also excluded. The general native OVER processing coverage above does not establish stock
canonical interchange for those additional contracts.

The planner matrix covers all three modes, all four value types, keyed/global state, both
submission forms and UID policies, and applicable TTL settings. Rejection controls retain actual
stock owners for unqualified contracts. Broad connector transactions, cross-version interoperability,
all rescaling/failure combinations and the complete acceptance matrix remain in
[#569](https://github.com/datafusion-contrib/StreamFusion/issues/569). Benchmarking remains deferred.

The final Flink 2.2.1 regression cohort passes 1,834 checks in eighteen classes with no failures,
errors or skips: 942 bounded state controls (including 64 COUNT(*)/literal and zero-bound cases),
204 OVER planner/admission controls, 176 rank planner regressions, 400 grouped-aggregate controls,
22 identity/ordinary-SQL controls and 90 existing OVER processing/SQL controls. Scalar headers,
independent counts, original ages, pending buckets and callback ownership remain separate checks.

A separate 84-case isolated job cohort passes all three bounded modes, both submission forms,
native stores and initial engine orders. It contains 24 continued-input switches, 24 no-input
round trips, twelve ordinary native-checkpoint recoveries and 24 rescalings through one, three
and two native tasks at maximum parallelism 128. Scripted event watermarks place pending rows
at the first cut and processed/pending state at the second. Every job retains custom stock
source/committer state and both transposes, requires actual native work/storage, excludes
StreamFusion from stock classpaths/metadata and compares complete committed changes plus final
tables against stock and independent arithmetic results. These jobs use BIGINT keys/values;
typed and global qualification is at the operator/planner level. Sources and the committing sink
remain singleton during native-key rescaling. Broader writer/connector transaction failures remain
outside this matrix.

The unchanged released OVER restore suite also passes all eight programs as stock-only controls.
Its UDF and wider key layouts do not receive native qualification from this arithmetic binding.
Shared Flink 1.18 processing/native-checkpoint controls pass seventy cases without a stock canonical
claim. This binding changes Java planning only and uses the previously qualified native library;
it adds no native snapshot intermediate or ordinary-checkpoint conversion. Earlier cohorts overlap
these final runs and are not added cumulatively. All fifteen families and the complete acceptance
matrix remain partial/open under #569.


### Automatic unbounded processing-time scalar binding (partial)

Normal SQL and portable stock compiled plans also capture the released
`ProcTimeUnboundedPrecedingFunction` contract for ROWS and RANGE unbounded preceding. This path
supports SUM, SUM0, COUNT and AVG on BIGINT, FLOAT and DOUBLE, with one BIGINT partition key or
an empty global key. It captures the actual generated physical accumulator fields and widths,
original key serializer, resolved retention, constants, stock identity and maximum parallelism.
The scalar contract has no retained-input maps, data views or timers. COUNT(*) and literal
arguments keep the generated physical calls and internal constant columns.

Canonical export streams the live native folds directly into Flink's stock `accState` schema.
Import reads the raw released TTL envelopes and preserves each original write timestamp. It
validates the complete descriptor inventory and every source chunk before applying any chunk;
validation does not install folds, clocks or key types in the target. A populated target is an
error. Source entries are cleared only after the complete import succeeds. Memory-budget failures
leave the source available for a fresh target retry. Arrow callbacks retain the original Java
exception and release their imported buffers on both success and failure.

Decimal SUM/SUM0/AVG binding is now implemented for existing native decimal precisions/scales,
including compact inputs and precision-38 accumulators; complete qualification remains pending.
The adapter projects native decimal SUM’s internal presence count into stock’s one nullable sum
field. Import recreates presence bookkeeping from that field; it transfers AVG’s raw sum and count
independently. NULL sums after overflow and all-NULL input preserve stock continuation without
replaying rows, and decimal AVG/SUM0 overflow may retain a NULL raw scalar. Native checkpoint
formats remain unchanged. New operator, planner and clean-worker job matrices await qualification
on both release lines; historical numeric evidence below does not qualify decimal interchange.
DISTINCT, selection/UDF/view accumulators and floating-point/nested keys remain outside this
scalar binding. Event-time V2 uses the separate contract described below. Native checkpoint
recovery is checked before a canonical savepoint performs any backend change. Broader connector
transactions, sink-writer rescaling, failure combinations and cross-version interoperability
remain in [#569](https://github.com/datafusion-contrib/StreamFusion/issues/569).
Benchmarking remains deferred.


The consolidated Flink 2.2.1 regression run passes 2,377 checks in 25 classes with no failures,
errors or skips. It retains the earlier 1,834 bounded/regression checks and adds 344 unbounded
state controls (96 raw handoff/age cases, 72 validation/failure cases, 128 checkpoint/empty-state
cases and 48 numeric-edge cases), 150 unbounded planner controls and 49 existing native fold
transfer controls. The numeric cases retain integer wraparound, signed zero, subnormals,
infinities and NaNs. Corrupt entries beyond the first 1,024-row chunk must leave the native target
empty and every source byte unchanged; allocation denial permits a fresh-target retry without
consuming source entries. Receiver failures are checked before and after Arrow import.

The native suite passes 1,299 tests with two existing ignores; the no-RocksDB build also passes.
A clean released Flink 1.18 build passes seventy shared OVER processing/checkpoint controls,
including the updated common planner API. This is not Flink 1.18 canonical qualification.
These cohorts overlap earlier evidence and are not cumulative completion counts.


Complete-job qualification passes a separate 112-case arithmetic cohort: 56 keyed and 56 global
jobs across ROWS/RANGE, ordinary SQL/portable plans, both native stores and both initial engine
orders. It includes 32 continuation switches, 32 no-input round trips, sixteen native-checkpoint
recoveries and 32 rescalings. Keyed OVER tasks scale 1→3→2 at maximum parallelism 128; global
OVER remains one task with maximum parallelism one while the custom source scales 1→3→2. The
committing sink stays singleton. Each native leg requires actual OVER input and the requested
storage, both transposes execute, stock workers exclude StreamFusion, and metadata contains no
StreamFusion types. Complete committed changes and independent SUM/AVG tables match stock.
These job cases use BIGINT values; FLOAT/DOUBLE qualification remains at operator/planner level.

The COUNT(*)/literal cohort covers 96 keyed/global jobs across both frame/submission forms and
both stores: sixteen continuation switches, 32 no-input round trips, sixteen native-checkpoint
recoveries and 32 rescalings. Continuation and checkpoint cases start native; no-input and rescale
cases start in either engine. NULL-valued input still increments COUNT(*) and the literal sum.
Rescaling retains all 384 input rows: each of 64 keyed partitions finishes at count 6 and literal
sum 42, while the singleton global owner finishes at count 384 and sum 2688. A separate 32-job harness
regression passes 24 bounded OVER continuations and eight global GROUP BY rescalings.
Native connector transactions, sink-writer rescaling and the wider failure/version matrix remain
unfinished; the custom fixtures establish their stock connector protocols only.


### Event-time pending-state preflight

The event-time transfer interface exposes separate read-only validation for pending input rows
and processing-time cleanup deadlines. Validation shares the same preparation as import, checks
rowtime/RowKind/schema/key types and deadline uniqueness, and builds only temporary key codecs.
It does not install keys, buffers, clocks, retention maps, generated schemas or persistent rows.
A stock adapter can therefore validate every source chunk before applying the first chunk and
keep the source available for a fresh-target retry after failure. No serialized native snapshot
or new durable format is introduced.

The released stock event-time `inputState`, cleanup ValueState, timer queues and automatic
planner binding still require their complete adapter and full-job qualification under
[#569](https://github.com/datafusion-contrib/StreamFusion/issues/569). This validation interface
alone does not qualify event-time unbounded OVER interchange. The full engine suite passes
1,351 tests with two existing ignores; 61 JNI event-transfer controls pass across both stores,
keyed/global execution, ROWS/RANGE, valid and malformed input, retry and Arrow ownership checks.
Imported Arrow resources are released before reporting Java errors, preserving the original
validation exception. Benchmarking remains deferred.


### Event-time cleanup callback component

The #569 candidate can bind actual processing-time callbacks for retained unbounded event-time
ROWS/RANGE operators. A due callback clears idle accumulators and late-only keys; pending rows
defer cleanup from the actual current clock. This mode disables the previous lazy cleanup while
callbacks own deadlines, rebinds on native recovery and preserves the released signed-overflow
arithmetic. A cleanup VALUE whose timer has fired may remain unarmed when the released hysteresis
does not register a replacement. Native checkpoint metadata preserves that distinction; historical
eight-byte persistent stamps remain readable as armed deadlines. Internal Arrow transfer carries
ownership separately from the deadline; this is not a stock savepoint descriptor or serializer.

The independently built native library passes 1,360 tests with two existing ignores, including
nine new cleanup/ownership tests. All 206 selected Java checks pass: 59 callback/overflow/native
recovery cases, 16 comparisons against actual released Flink 2.2.1 V2 callbacks, 61 direct event
transfer controls, four existing operator controls and 66 constant/ownership recovery controls.
Overdue harness timers are explicitly drained before testing their fired state. Exact native
cleanup key-group assignment is checked before cross-store recovery; the ownership field is not
part of the logical key. These cohorts overlap previous controls and are not summed cumulatively.

This callback foundation's qualification is independent of the stock-schema projection below.
The full cross-engine job and variant matrices remain required. Benchmarking remains deferred.


### Released V2 event-time unbounded scalar binding (partial)

Normal SQL and stock compiled plans can bind unbounded event-time ROWS/RANGE SUM, SUM0, COUNT
and AVG on BIGINT, FLOAT and DOUBLE with one BIGINT partition key or an empty global key.
The binding captures the original released V2 accumulator schema, full input-row serializer,
operator identity and maximum parallelism. Stock canonical state contains plain `accState`,
`inputState` timestamp-bucket lists, Void event timers and, when retention exceeds one
millisecond, `RowTimeUnboundedOverCleanupTime` and its independent processing timer queue.
The cleanup value can legitimately survive without an armed timer; import preserves that state.

Export visits live folds, pending rows and cleanup ownership directly into stock managed state
and Flink's canonical writer. It does not write a native snapshot first. Import validates the
complete descriptor/timer inventory, row/key/time/kind agreement and every native transfer chunk
before applying any chunk. The native target must be empty. Original stock entries and queues
clear only after the whole import succeeds. COUNT(*) and literal argument columns are appended
only for native execution and omitted from stock pending input rows. Ordinary native checkpoints
retain their native state representation and cleanup ownership.

A projected PROCTIME indicator is logically NOT NULL while its retained physical input slot can
be NULL until downstream materialization. Arrow schemas admit that placeholder on both row-input
and canonical-transfer paths; the stock logical types and serializers do not change. Required
ordinary payload fields still reject NULL during import. This also lets the RocksDB pending-row
visitor reconstruct a valid Arrow batch instead of failing its non-nullability check.

The corrected component passes 896 checks with zero failures, errors or skips: 316 actual released
state/recovery/rejection cases, 240 planner controls, 318 neighboring unbounded controls and 22
Arrow/timestamp controls. The new cases include bidirectional physical-placeholder handoffs,
ordinary native-checkpoint recovery and actual serialized transpose-schema checks under both SQL
and compiled submission. The 76 focused correction cases overlap this selection.

The merged wider-key/event-time component passes all 2,086 selected checks and all nine unchanged
released aggregate restore programs on each engine, with 199 execution-audit controls. Its complete
192-job event-time OVER matrix also passes on that same source and library: 112 keyed and 80 global
jobs over ROWS/RANGE with cleanup disabled/enabled. These comprise 64 continuation, 64 no-input
re-export, 32 ordinary native-checkpoint handoffs and 32 keyed rescale cases. Both SQL submission
forms, both native stores and initial engine orders are covered; checkpoint cases begin natively.
The complete jobs use BIGINT SUM/AVG, while the controlled state/planner cases cover the additional
arithmetic types/calls and constant helpers.

The jobs keep custom checkpointed source/coordinator and transactional sink state, both transpose
boundaries, positive native work and clean stock workers without StreamFusion. Exported metadata
contains stock dependencies, and committed results match uninterrupted stock and an independent
oracle. Rescaling redistributes 64 keys through 1→3→2/maxP128; global operators stay singleton.
The one-hour cleanup configuration in complete jobs does not establish exact wall-clock expiry;
controlled callback tests qualify idle, overdue, overflow and unarmed-deadline behavior.

Earlier Flink 1.18 validation covered 212 shared callback/checkpoint and Arrow controls,
including compilation of the common operator/contract code. That run established shared-code
regression coverage. The V1 canonical qualification below adds actual stock/native handoffs;
overlapping cohorts are not added cumulatively.

Explicit V1 on Flink 2.2, wider scalar keys/payloads and bounded event-ROWS processing cleanup
and decimal arithmetic now have authored binding extensions awaiting qualification. DISTINCT/views
and the wider rescale/version/failure/connector matrix remain unfinished in
[#569](https://github.com/datafusion-contrib/StreamFusion/issues/569). Benchmarking stays deferred.

## Canonical capture on both Flink lines

Canonical-capable OVER operators retain ROW/ARRAY/MAP payload fields in direct native RocksDB
through the shared retained-row codec. Canonical savepoints pin those rows and convert them on
the asynchronous writer, including pending input and original bounded-frame inputs. This does
not widen aggregate-state, partition-key or ordering contracts. Existing snapshot-backed native
checkpoints migrate one key-group partition at a time; empty accumulator batches do not replace
the configured key schema when only pending input was saved. Scalar checkpoint row bytes remain
compatible.

Processing-time unbounded scalar folds on native RocksDB now pin the existing database at the
savepoint barrier. Flink's asynchronous canonical writer reads bounded frames and serializes them
with the released stock accumulator/key serializers. Memory folds capture independent native
counters, frames and retention metadata, then convert through an independent stock backend
asynchronously. This visits resident state and can retain an additional copy; broader qualification
of the new capture path is ongoing. Ordinary checkpoints keep their native format. Shared
Flink 1.18 component controls cover the processing-time fold and the V1 event-time scalar contract
below. The wider historical complete-job matrices above qualify Flink 2.2 only.
Benchmarking is deferred.

Compiled-plan admission controls require the released 1.18 V1 ROWS/RANGE owners to carry the
shared stock event-fold contract, while explicit V1 mode on 2.2 retains stock execution. The
remaining unsupported type/key/view and async/unaligned cases still require stock owners. These
are release-aware expectations for existing bindings, not additional admission.

Native RocksDB OVER construction uses the same nullable-key entry-list schema as its actual
COUNT input batches. This reuses the existing map-list schema helper; retaining the raw Java MAP
schema would incorrectly reject NULL MULTISET elements during persistent payload encoding.
Existing repeated-recovery SQL controls cover all frames and both native stores without changing
logical types, input values or the stock oracle.

### Flink 1.18 unbounded event-time polling timers

Explicit `table.exec.unbounded-over.version=1` on Flink 2.2 now binds the same V1 ROWS/RANGE
contract. Lowering identifies the released function in the stock transformation and carries that
version into both native execution and the canonical adapter. This also preserves a portable
compiled plan's selected owner when the submission environment has a different version default.
Each operator retains its policy through live processing, native checkpoint recovery and
asynchronous captured readers; selecting V1 does not change the stock state serializers.
New planner, operator and complete-job controls cover explicit V1 on both releases, including
polling-only callbacks, overlapping restored timers, TTL and both native stores. These controls
are authored but not yet run during the implementation phase of the resumed one-day #569 work.
The historical qualification counts below predate that extension.

The same BIGINT/FLOAT/DOUBLE scalar layouts and BIGINT/global keys bind the released Flink 1.18
ROWS/RANGE owners. Their state serializers remain shared with the 2.2 binding, while a narrow
native policy preserves the V1 physical timer lifecycle. V1 registers a per-key polling callback
at zero before its first nonnegative watermark, then at the current watermark plus one. A callback
processes all eligible timestamp buckets, creates a neutral accumulator for future-only input,
re-arms while input remains, and refreshes processing cleanup even for orphan callbacks.

Canonical import retains these physical timers independently of pending timestamps. A restored
positive polling timer can coexist with a newly registered zero timer before the first watermark;
export preserves both. Native RocksDB stores polling updates during input/watermark processing,
rather than rebuilding that ledger at the savepoint barrier. Captured readers stream the pinned
ledger and cleanup table with point reads and bounded raw batches; they do not hydrate timer,
cleanup or pending-key maps. Memory capture and ordinary private checkpoints retain the same
logical metadata. The private checkpoint's existing optional metadata footer carries the new
polling columns; older private checkpoints without a ledger re-arm their pending keys at zero.
This migration cannot reconstruct physical callbacks that older writers did not record. Pending
input also seeds the restored key codec when no accumulator has fired yet, on both policies.

The shared controlled matrices compare released stock and native outputs, exact managed-state
bytes and both timer domains across handoffs and ordinary native checkpoints. Dedicated V1 cases
cover negative watermarks, future-only neutral folds and overlapping restored callbacks; cold
RocksDB controls retain 2,051 keys through live changes, receiver failure/retry and cancellation.
Four isolated 1.18 engine-switch jobs pass for ROWS with cleanup and RANGE without cleanup,
including ordinary native-checkpoint recovery. The earlier metadata foundation native suite
passes 1,477 tests and the memory-only build. Selected state/restore controls pass 779 checks on
1.18 and 751 on 2.2, with
32 V1-specific invocations skipped on 2.2; the four complete jobs per line are included in those
counts. These selected controls do not qualify the entire historical 192-job matrix on 1.18 or
cross-release upgrades. Very large individual stock values,
restore inventories and broader operator/layout coverage remain open. Cleanup, counters and both
event-time timer policies now share one incremental metadata journal. It persists deduplicated key
updates in bounded row/byte batches during processing, retains failed writes for retry, and avoids
full metadata scans or rewrites at normal capture. Native restore reconciles legacy metadata once.
Controls cover seven OVER variants with 2,051 keys each, asserting no state scan and only the
reserved watermark/sequence batch at capture, followed by live updates and unchanged pinned reads.
Polling metadata is tagged within the native table namespace so multiple DISTINCT memberships and
floating-key normalization remain independent. Earlier scalar polling ledgers migrate in bounded
batches; this does not extend automatic stock DISTINCT admission. Benchmarking stays deferred.


Restore validation uses the shared temporary disk inventory for owner unions, physical callbacks
and pending timestamp membership on both Flink lines. Event OVER checks timer relationships by
point reads and scans, then rereads source buckets for separate native validation and apply passes.
Bounded OVER scans staged timestamps and timer membership, keeping only scalar bucket/row/timer
counts and cutoff maxima per owner. It does not reconstruct per-owner Java maps or sets. Retained and pending inputs transfer in batches of at most 1,024 rows with a four-MiB
payload estimate, allowing an oversized individual row and final protocol metadata. Preflight
checks the complete source and decodes its native frame/pending batches before any apply pass.
Each encoded stock timestamp value is staged intact, then decoded one row at a time with the
released row serializer.

The native frame importer accepts contiguous global positions across chunks, preserves original
input clocks and installs the raw accumulator only on the final row. RocksDB writes each chunk
directly; heap targets append to their normal retained state. Incomplete or failed imports cannot
process rows or produce snapshots; failed targets must close while the source stays available
for a fresh attempt. Temporary decode reservations transfer into retained-state accounting, and
failed writes keep retained memory charged until close. RANGE final metadata also checks prior
frame timestamps through a key-only prefix scan on RocksDB.

The native suite passes 1,482 tests with two existing ignores, and the memory-only build passes.
Chunk controls retain 2,051 rows across all three shapes and both native stores, preserve raw
floating accumulators, reject broken continuations and missing prior RANGE timestamps, and cover
memory denial, exact-budget transfer and write failure. RANGE restore now transfers metadata
through the same flat bridge used by unbounded event-time OVER. Large individual encoded stock
values remain an intrinsic working set. The shared Flink 1.18 cohort passes 537 checks. The corrected 2.2 cohort
passes 311 runtime/accounting checks, alongside 229 frame-bridge controls. Twelve 2,051-row
handoffs per release cover all three bounded shapes and both stock/native stores. These selected
cohorts overlap and do not replace exhaustive CI. Scratch indexes close and delete on failure;
stock source entries clear only
after successful conversion and scratch close. Benchmarking remains deferred.


OVER map-list export now stages original rows in the shared scoped disk spool and writes each
stock timestamp bucket once. Released list/row serializers iterate the staged rows directly into
the RocksDB projection. This removes repeated full-bucket get/add/put and Java list accumulation
from both bounded and unbounded event-time export. Arrival order within each bucket, processing
clocks, raw accumulators and physical timers remain independent. Heap component backends receive
owned lists before the spool closes. The largest encoded stock KV remains an intrinsic writer
working set. Restore now stages canonical encoded map values in the same scoped disk storage
and decodes individual rows with the released serializer. This covers bounded processing ROWS,
bounded event-time ROWS/RANGE and unbounded event-time pending inputs on both release lines;
it preserves original per-owner map order and peer order without allocating a complete Java list.
Pending rows transfer with both row and byte limits. Both bounded ROWS shapes use disk scans and
scalar inventory summaries even for a hot partition. RANGE restore streams its callbacks and
map membership separately from frame payloads, without per-owner transfer arrays. V1 polling
restore streams physical callbacks directly
from the disk index through bounded flat batches into its normal native timer ledger. Broader
operator/layout admission remains separate work.
A four-store-combination control creates 2,051 distinct processing clocks in stock Flink, verifies
exact canonical bytes after a native round trip and continues output. Stock fixture construction
avoids thousands of unrelated one-row native RocksDB frame updates in the correctness runner. Shared spool controls cover interleaved owners/timestamps, 8,195 rows, a two-MiB row, multiple
readers and failure cleanup without changing stock serializer metadata.


Canonical OVER callback export uses one flat bridge for cleanup values, RANGE last-trigger
cutoffs and physical event/processing callbacks. This removes per-owner timer vectors/lists from
frozen RocksDB conversion and serves resident metadata without cloning its timer lists. A checked
borrowed iterator preserves the existing encoded ledger, including tagged V1 namespaces. Batches
use 1,024-record and four-MiB payload-estimate bounds, plus an oversized key. Both raw database
batches and converted Arrow buffers are charged; denied memory, receiver failure and mid-owner
cancellation release the work and leave the source available for retry. The largest encoded entry
remains a working set. The stock projection still uses released value/map/timer serializers.
Heap component RANGE projection retains the old map-order reconstruction. Unbounded event-time
restore uses the same flat protocol for V1 physical events and V2 cleanup metadata, with no
per-owner Java callback array. Validation and apply each retain an active-owner cursor, including
when a chunk separates cleanup from arming. Validation installs no execution state. The importer
checks cleanup/arming/event order across chunks,
reserves decode and timer-vector growth before mutation, and blocks processing, export and
checkpointing until completion. Failed partial targets must close before retrying on a fresh
target. Native ledger writes occur only at owner boundaries and final completion, avoiding
repeated serialization of a growing hot-owner ledger. RANGE restores use bounded payload chunks
and the same flat metadata transport, keeping each frame owner guarded until its cleanup,
cutoff, callbacks and timestamp membership complete. Heap targets reconstruct their normal
execution map incrementally. RocksDB targets require sorted membership and check retained
timestamps using keys only; peer rows spanning chunks count once. Pending-only and timer-only
owners share this path. Native checkpoint formats, legacy list-based APIs and operator admission
do not change. Native metadata writes also reserve encoded keys/values and batch-copy work before
allocating them, retaining the dirty journal on denial or write failure.

Native controls cover 2,051 callbacks for one owner, keyless records, two-MiB keys, signed timer
extrema, malformed headers/order, independent pinned versions, empty and mid-owner cancellation,
denied raw/decoded memory, failure/retry and cold reader caches. Java controls round-trip a hot
RANGE owner and V1 physical callbacks through both source/target stores, compare exact canonical
bytes, continue output and check C Data release after a receiver exception.

The RANGE/memory cohort passes 1,499 native tests with two existing ignores, plus the memory-only
build. Four new RANGE controls cover split frame/metadata completion, 2,051-entry chunks, peer
rows sharing one timestamp across chunks, omitted membership, denied memory, cancellation,
failed writes and fresh-target retry. Two metadata controls cover denial before database writes
and 2,051 owners with a bounded work allowance. Existing Java raw-COUNT corruption checks verify
that C Data releases before reporting a Java error; cleanup must not clear that error. Selected
OVER controls pass 572 checks on 1.18 and 540 on a clean 2.2 build, with 36 expected V1-only skips.
Each release includes six complete-job continued handoffs across three bounded shapes and both
native stores. These overlap earlier cohorts; exhaustive CI and broader operator/layout
qualification remain separate.

### Unbounded scalar MIN/MAX awaiting qualification

The stock fold adapter now admits existing unbounded MIN/MAX over integral, FLOAT/DOUBLE, decimal, text,
boolean, date, time and timestamp values. Each maps directly to the released single nullable
accumulator field, including the untouched all-NULL state. Existing processing TTL and event
pending/timer policies are preserved for ROWS/RANGE and both released event-time implementations.
Native accumulator and checkpoint formats are unchanged. New component controls compare raw
stock state and continuation through empty returns, TTL and ordinary native recovery; planner
and clean-worker matrices include ordinary/compiled submission, both engine orders and rescaling.
These additions await the final local qualification window on both release lines. Floating
controls retain first-NaN state and each signed-zero arrival order, with complete raw state and
serialized output comparisons through pending timers, no-input returns and TTL. Released
handlers and native folds use primitive comparisons rather than boxed DISTINCT equality.
Bounded extrema and FIRST/LAST_VALUE order metadata are not included.

COUNT over the same scalar argument types uses its existing non-null reader and released
BIGINT accumulator, allowing mixed MIN/MAX/COUNT folds without a numeric-only argument gate.
The new typed component fixtures feed both engines the same serialized physical rows so
timestamp precision and string representation are aligned at the boundary.

Bounded decimal SUM initializes its raw retracting accumulator as NULL, matching released Flink.
Its independent non-null count still determines the visible result; after a real value is
evicted, the retained raw zero remains distinct from an unseen sum. The existing nullable
decimal kernel supplies this initialization for ordinary and DISTINCT bounded folds without
changing the checkpoint schema. A new stock/raw-state regression covers all-NULL initialization
and later zero history in processing ROWS, event ROWS and event RANGE on both stores. This
control awaits execution with the pending decimal canonical matrix.

### COUNT argument bindings awaiting qualification

Ordinary COUNT now admits the existing native validity reader at the canonical boundary for
VARBINARY, intervals and recursively supported ARRAY/ROW/MAP/MULTISET arguments. Its retained
accumulator remains the released BIGINT field; binary and nested argument codecs belong to
pending input and frames rather than aggregate state. This covers the already native bounded
event ROWS/RANGE, bounded processing ROWS and unbounded event/processing ROWS/RANGE shapes.
DISTINCT and fixed BINARY admission are unchanged.

New component controls compare complete serialized rows, raw accumulators, TTL ages, pending
inputs and actual callbacks through both engine orders and stores, including V1/V2 where the
release supports them and ordinary native recovery. Planner controls use a typed custom source
so unsupported datagen generators do not mask the state contract. Additional unbounded full
jobs cover binary/ARRAY/ROW/nested-MAP values, NULL arguments, ordinary/portable submissions,
empty returns, native checkpoints and keyed rescaling with independent final counts. All new
controls await execution on Flink 1.18 and 2.2; historical passing cohorts do not qualify them.


## Additional unbounded DISTINCT binding awaiting qualification

The Java canonical binding now connects the existing native membership transfer for unbounded
processing-time COUNT/SUM/SUM0/AVG DISTINCT over TINYINT/SMALLINT/INT/BIGINT/FLOAT/DOUBLE/DECIMAL arguments, with state TTL disabled.
ROWS and RANGE use the released scalar accumulator plus its actual shared DISTINCT MAP view,
stock external serializers and null-state descriptor. Memberships and raw counts transfer
separately without replay. Complete cardinality, wrapping integral sum and membership-bit validation precedes native
insertion, and failed preflight retains the source state. Memory and RocksDB capture reuse the
existing live-state readers; no new native checkpoint format is introduced.

Nullable arguments retain a separate NULL-membership marker per aggregate. It does not contribute
to sums or counts. Memory keeps its presence beside the non-NULL set; persistent state stores a
typed NULL in the existing membership table. Raw checkpoints retain that NULL in the existing
nullable membership list, without new record fields. Live NULL input records membership only for
the bound TTL-disabled processing fold, in bounded temporary memory. Stock export reconstructs
the original shared null-state bits and the released non-null RAW view placeholder.
The JNI rejection control uses duplicate NULL markers for one owner; a single NULL marker is
valid in this binding. Ownership release, partial-restore isolation and retry remain required.

TTL, event-time and bounded DISTINCT, other argument
types, filtered DISTINCT and DISTINCT extrema retain their existing gates.

New actual-stock controls cover exact raw state, continued duplicate suppression, no-input
returns, native checkpoint recovery, both stores and keyed/global ownership. Malformed bitsets,
cardinality/sum mismatches, invalid NULL markers and membership-only orphan keys must reject before mutation;
a repaired source can retry into the same empty target. Clean-worker jobs add ordinary/portable
submission, both engine orders and rescaling, with independent counts. These controls await
Flink 1.18 and 2.2 execution in the final local window. Historical passing counts above do not
qualify this new binding, and no performance claim is made.

Additional pending planner and clean-worker controls retain two independent DISTINCT views with
different argument types, including separate nullable-key membership. The complete job consumes
both decimal-value and key counts, checks the two actual bound MAP views in every native worker,
and uses independent final-count oracles across continuation, native recovery and rescaling.
These authored controls have not yet run on either release.

Shared integral SUM/COUNT/AVG views additionally retain the released narrow SUM versus wide AVG
accumulator fields, including signed overflow. Component controls compare complete raw state and
duplicate suppression after canonical and native recovery; separate malformed SUM and AVG-sum
controls require rejection before either table changes. Clean-stock arithmetic jobs use independent
distinct-set sums/averages through continuation and rescaling. This scope also awaits execution.

Nullable controls additionally include NULL-only owners, repeated NULL input, valid marker-only
state, invalid bits/orphans and raw native recovery across both stores. Clean-stock COUNT and
arithmetic jobs retain actual nullable source values with independent non-NULL distinct-set
oracles. All are pending both-release execution. Historical native checkpoints that never
recorded NULL membership do not gain that lost information through this same-build extension.

The integral bridge retains Byte/Short/Integer/Long membership serializers and validates wrapping
SUM fields at their declared width independently from the wider AVG sum. Component overflow and
planner controls include every integer width and both nullability forms; a clean-stock nullable
TINYINT arithmetic fixture adds continuation and rescaling. These additions remain pending full qualification.

COUNT DISTINCT also binds existing decimal, BOOLEAN, DATE, TIME and TIMESTAMP/LTZ membership
codecs. The stock BIGINT cardinality stays independent of typed members and nullable markers;
decimal precision/scale and temporal fractions are retained. DISTINCT SUM/SUM0/AVG remain
numeric-only here. New scalar raw-state/native-recovery and planner controls include both
nullability forms, with separate clean-stock BOOLEAN, wide-decimal and nanosecond timestamp
COUNT fixtures and independent cardinality oracles. These controls await both-release execution.
Complex DISTINCT arguments remain outside this binding. Unqualified ordinary
native contexts keep their existing processing/checkpoint route without canonical interchange
credit; portable stock plans retain their stock OVER owner for those contexts.

COUNT DISTINCT additionally binds the existing CHAR/VARCHAR UTF-8 membership codec, with the
same clock, frame and TTL gates. Preflight requires valid UTF-8 and a Java string cache, when
present, that decodes to exactly those bytes. This keeps membership equality independent of
cache representation before either fold or membership state mutates. Inconsistent Java caches
can exist only in heap state; RocksDB has already materialized the serialized bytes. Malformed
UTF-8 is rejected on either backend with the source retained. New nullable/shared-view,
overlapping-capture and clean-worker text controls await both-release execution; arithmetic
DISTINCT retains its numeric whitelist. No native state format changes or performance claims are added.

FLOAT/DOUBLE COUNT DISTINCT also binds the existing boxed-value codec. Native sets and RocksDB
member keys preserve both signed zeros and canonicalize NaN payloads, matching stock Float/Double
map-key equality and serializers. FLOAT/DOUBLE SUM/SUM0/AVG DISTINCT now binds the existing raw
floating accumulators as well. No floating sum is reconstructed from unordered membership:
addition order and cancellation history remain in the recorded sum, while AVG cardinality is
checked independently. Empty SUM must be NULL; empty SUM0/AVG raw sums must be positive zero. New direct-store, raw-state, no-input,
native-recovery, writer and clean-worker count controls include signed zeros, distinct NaN payloads,
infinities and NULL-only owners. Additional arithmetic controls cover cancellation history,
corrupt empty/missing sums and a complete DOUBLE arithmetic job with fractional independent
oracles. Complete OVER job comparisons retain committed record bytes before applying their
typed independent final-value oracle. These controls await both-release qualification.

DECIMAL SUM/SUM0/AVG DISTINCT also binds existing raw arithmetic fields. The released nullable
SUM omits its count; its exact native auxiliary count is recovered from non-NULL membership
bits, independently of whether the sum is NULL. SUM's overflowed NULL can restart on the next
new value, while AVG/SUM0 retain overflow. No sum is derived from unordered members. Preflight
checks decimal carrier precision/scale, AVG cardinality and initial empty fields. New complete
raw-state, no-input, overflow-continuation and native-recovery controls cover both stores and
engine orders; a clean-worker wide-decimal job uses fractional independent oracles. These are
pending complete qualification on both release lines. Scale-38 factory restrictions remain unchanged.

Bounded and unbounded scalar, ROW-key and DISTINCT component captures additionally guard the native snapshot
entry points. They reject raw partition serialization or a nonempty native checkpoint directory
during canonical capture and verify the call counter again after the asynchronous writer finishes.
The same fixtures still exercise ordinary native checkpoints. These added guards await execution
with the pending two-release state matrix.

Pending DISTINCT writer controls also pin two captures, change live folds and nullable membership
views, close the native handle, then finish the captures in reverse order on a writer thread.
They compare complete stock accumulator/view bytes and continued outputs independently at each
cut, including NULL-only owners, scalar/global keys and mixed binary/logical nested ROW keys.
Both native stores and ROWS/RANGE orders are included; these controls have not yet run.

Represented ROW partition keys normalize the Arrow-only runtime-class bits alongside optional
string and owned-byte caches. Logical nested row kinds and authoritative binary key bytes remain
unchanged; GenericRowData, BinaryRowData and NestedRowData therefore address the same stock key
when their serialized bytes match. New native fixtures emit the actual Java class flags; this
correction and its pending Java continuation matrix still await execution.

## Unbounded processing ROW partition keys awaiting qualification

The existing unbounded processing ROWS/RANGE fold can now bind ROW partition keys whose
descendants use the supported scalar/ROW key types. Live input, raw accumulator transfer and
persistent-store initialization share a selective binary ROW schema: original-byte metadata
belongs only to ROW partition columns, while other fields keep their existing representation.
Ordinary SQL rebuilds these qualified folds from the captured stock template even when the
original OVER stays rowwise inside a graph with native Calc nodes. Thus a field projection above
OVER cannot bypass the binary ROW boundary or its canonical state owner.
Native fold keys retain the
authoritative stock bytes while clearing redundant nested transport caches; optional UTF-16
list child names are normalized before Arrow row encoding. Original padding and nested row
kinds still distinguish stock keys. Accumulator serializers and native checkpoint fields are
unchanged, and original per-value TTL stamps remain intact.

New raw-state controls cover mixed generic/binary input, both stores, native recovery and TTL;
native controls cross both stores with 2,051 keys. Ordinary/portable full jobs include clean
stock handoffs and keyed rescaling with nested, padded ROW keys and string extrema. Component
controls also combine ROW and standalone string partition keys. All controls await both-release
execution. The same selective key schema now applies to bound DISTINCT membership views,
including nullable markers and standalone string companion keys. Membership import normalizes
its leading key columns before comparing with the fold codec. New native controls use 2,051
mixed generic/binary ROW keys, NULL-only owners and all store pairs; raw-state and clean-stock
arithmetic jobs add canonical/native recovery and rescaling. These combinations also await both
release lines. Event/bounded ROW partition keys and collection descendants remain gated.
Historical native checkpoints with a different physical ROW transport are not qualified
as an upgrade path by this same-build work.

Native DISTINCT decimal SUM preflight distinguishes its empty initialized raw zero from a
nonempty sum and an overflowed NULL. An empty initialized zero is valid only with zero
membership cardinality; stock-facing nullable projection and the native auxiliary count still
determine SQL NULL output. No arithmetic is replayed from the membership view.

Fold, DISTINCT-view, retained-input and timer projection use the released binary key projection
for nullable non-compact DECIMAL and precise TIMESTAMP keys. Their reserved NULL variable slots
remain part of the serialized key and its key-group hash; a generic row serializer would omit
those slots. Existing binary keys read from stock state retain their original representation.

Bound OVER retained inputs use the existing tagged map-list carriage consistently for live
input and canonical frame/pending-row import. This preserves nullable multiset elements and
map entry order through the same Arrow representation at both boundaries. Stock MapData and
canonical serializers retain their released forms.

Bounded OVER stages timestamp bucket data and timer inventories in disjoint spill sections,
including when event ROWS has both event callbacks and processing-time cleanup. Import validates
each relationship before installing native state.

Compact timestamp arguments retain their component representation in the live Arrow batch,
matching retained rows and canonical pending input. The native timestamp reader consumes
that representation directly, preserving the full millisecond range and sub-millisecond
values without a second value buffer.

Pending OVER batches reconcile Arrow’s physical list-child aliases (`element`, `$data$`,
`items`, and `entries`) without copying value buffers. Logical ROW field names, child
nullability, dictionary definitions, extension metadata, and scalar types must still match;
a mismatch rejects the handoff before changing live pending state.

The released Flink 1.18 aggregate factory rejects CHAR MIN/MAX OVER calls. Its positive
scalar-extrema canonical cohort therefore uses VARCHAR for that family and retains explicit
stock-rejection controls for CHAR; Flink 2.2 also exercises CHAR handoffs.

Decimal unbounded OVER job controls retain decimal SUM/AVG state and cast only their final
outputs to the shared BIGINT sink schema, preserving its independent final-value oracle.

The unchanged Flink 2.2.1 `OverAggregateRestoreTest` programs all include the two-argument
`LTCNT` UDF. They retain the released stock OVER owner: that aggregate has no native execution
implementation. The JVM audit and evidence validator require the initialized stock accumulator/input state,
its generated handler, nonempty stock input, the planner fallback reason and native Calc work;
an unrelated Calc alone cannot qualify an OVER restore. Native OVER interoperability is tested
separately with the supported built-in aggregates and clean stock continuation workers.
