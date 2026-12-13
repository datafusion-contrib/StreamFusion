# Scalar function benchmarks

| Question | Start here |
| --- | --- |
| Is a function currently admitted? | [Calc coverage](../operators/calc-filter.md) |
| What is the recorded fixture and timing method? | [Inputs](scalar-functions-diagnostics.md#inputs), [reproduction](scalar-functions-diagnostics.md#reproduce), [raw data](scalar-functions-diagnostics.md#raw-data) |
| What was measured for collection and metadata extensions? | [Extended coverage](scalar-functions-diagnostics.md#extended-function-coverage) |
| Where are the SQL/JSON comparisons? | [SQL/JSON measurements](scalar-functions-json.md#sqljson-measurements), [nested boundaries](scalar-functions-json.md#nested-sqljson-batch-boundaries-2026-09-19), [string consumers](scalar-functions-json.md#json-string-consumers) |
| Which measurements are experiments or diagnostics? | [Evidence index](evidence.md), [array extrema experiment](scalar-functions-collections.md#array-extrema-admission-experiment-2026-09-28), [BINARY exit experiments](scalar-functions-integers.md#rejected-manual-binary-exit-projection) |

Each section records its own implementation and environment. Historical timings
and fallback observations remain evidence for that cohort; use the coverage page
for the current supported contract.

The original measurements below were made on 2026-09-09 against the production implementation in `69122d2b`, using Apple M4 Pro,
JDK 17, UTC, Flink 2.2.1 and DataFusion 54.0.0. The native library uses the standard Maven
`bench` profile: release mode, mimalloc, and the development connector features.

Every query evaluates one function over 2,000,000 rows at parallelism 1. Both engines run
serially in the same JVM for each scenario, alternating which engine runs first on each trial.
Each engine gets two warmups and five measured trials per case; the tables show median elapsed
seconds. Each scenario uses a fresh JVM. No other benchmark or test suite runs concurrently.

Times include SQL planning/execution, a rowwise DataStream source, and a rowwise blackhole
sink. The harness checks that every native function and identity-control plan includes
`NativeCalc`, `RowDataToArrow`, and `ArrowToRowData`. Ratios are Flink time divided by native
time: above 1 means native is faster for that workload; below 1 means it is slower. Small
differences can be run-to-run noise, and these measurements do not isolate kernel cost.

The original 48 cases cover 35 retained functions, including integer widths and literal/column
search parameters. All cases run with the 264-byte ASCII/non-null and Unicode/NULL scenarios;
the ten search cases also run with 8-byte ASCII padding, giving 106 Flink/native comparisons.
TO_TIMESTAMP and temporal FLOOR/CEIL/CEILING were outside that measurement's coverage. Their
subsequent implementation is measured in the [temporal diagnostic below](scalar-functions-temporal.md#temporal-coverage-diagnostic-2026-09-15).
See [Calc / filter](../operators/calc-filter.md) for the complete argument gates.

## Topic pages

- [Diagnostics](scalar-functions-diagnostics.md)
- [Json](scalar-functions-json.md)
- [Decimal](scalar-functions-decimal.md)
- [Strings](scalar-functions-strings.md)
- [Temporal](scalar-functions-temporal.md)
- [Collections](scalar-functions-collections.md)
- [Integers](scalar-functions-integers.md)
- [Boolean](scalar-functions-boolean.md)
- [Printf](scalar-functions-printf.md)

## Exact scalar extensions on released Flink 2.2.1

The complete jobs run one million records from a rowwise source to a blackhole sink at
parallelism 1. Timings include planning, job startup, JNI and both Arrow transposes. The
native runs require consumed Calc work. Each engine gets one warmup and three alternating
trials on Apple M4 with Temurin 17.0.17, UTC and release+mimalloc.

The preceding build uses canonical `6e2f965455`. It runs the floating-cast job through
stock Flink and the other four through its production NativeCalc plans. The optimized
build uses the implementation in `67478608a5`. The two cohorts have independent stock
controls, with each warmup and trial recorded below.

| Workload | Stock Flink median (s) | Preceding StreamFusion median (s) | Optimized StreamFusion median (s) |
| --- | ---: | ---: | ---: |
| Compact and wide text → DECIMAL | 1.053 | 1.075 | 0.697 |
| Floating casts to and from text and DECIMAL | 1.238 | 1.236 | 0.629 |
| JSON_QUERY array index selection | 1.445 | 1.714 | 1.063 |
| Nested JSON constructors | 1.136 | 1.117 | 0.609 |
| DEGREES, ASIN, ATAN2, SINH, ROUND and TRUNCATE | 1.068 | 0.768 | 0.741 |

The first round of floating-math jobs took 1.081 s. A task-thread sample found
decimal rendering, parsing and BigInteger rescaling under the native ROUND and
TRUNCATE kernel. The optimized kernel consumes the JDK-compatible coefficient and
scale directly. Its whole-job median improved by 31.5% from the first round.

Prepared release trials start with BinaryRowData in Flink and the same values already
in Arrow buffers in StreamFusion. Rust times the production Calc and checksum inside
the native runtime. The comparator includes intrinsic allocation and the preceding JVM
callback where applicable. Preparing and transposing the input are outside this timer.
The preceding TRY_CAST to DOUBLE is rejected by its encoder and is timed through stock
Flink. Seven warmups precede seven alternating trials in each cell.

The medians are milliseconds for 8,192 logical rows in 16-row batches or 65,536 logical
rows in 1,024-row batches. Each cell gives the 16-row and 1,024-row batch result in that order.

| Prepared workload | Stock Flink | Preceding StreamFusion | Optimized StreamFusion |
| --- | ---: | ---: | ---: |
| Text → DECIMAL null tests | 2.900 / 18.992 | 18.598 / 28.494 | 1.520 / 9.797 |
| Text → DOUBLE | 1.741 / 9.310 | 1.722 / 8.885 | 0.302 / 1.073 |
| JSON_QUERY array indexes | 9.430 / 47.931 | 27.686 / 53.148 | 2.402 / 8.923 |
| Nested JSON constructors | 8.148 / 27.189 | 25.519 / 35.474 | 1.023 / 4.455 |
| Angles, inverse trig and SINH | 0.365 / 1.574 | 20.441 / 6.025 | 0.470 / 0.649 |
| ROUND and TRUNCATE over DECIMAL cast to DOUBLE | 2.905 / 23.817 | 19.248 / 26.317 | 1.953 / 12.628 |
| Floating math with CASE guards for non-finite inputs | 1.593 / 16.156 | 26.424 / 13.613 | 13.264 / 80.113 |

The direct angles are slower than stock in the 16-row batch. The CASE-heavy workload
over NaNs and infinities is slower than stock at both sizes and slower than the preceding
engine at 1,024 rows. The timed complete floating-math workload uses finite values and
direct projections with no CASE selection. The data includes timings and checksums for
both boundaries. [Individual trials](exact-scalar-extensions-2026-12-12.csv).

Reproduce the complete jobs with `SF_BENCHMARK=true`, Maven profiles `bench,benchmarks`,
`-Dtest=NativeExactScalarExtensionsBenchmark -Dbasic.rows=1000000 -Dbasic.warmup=1 -Dbasic.runs=3`.
Select `-Dnative.scalar.cases=text_decimal,float_cast,json_selection,json_constructor,fixed_math`.
Use `-Dbasic.expectNative=auto` when running the fixture on the preceding source.
For the prepared controls use the `integral_expression` release example with
`SF_INTEGRAL_WHOLE_CALC=1`, `SF_INTEGRAL_CORPUS=cast-text` for casts and `json-query`
for array selectors. The batch-size, loop, warmup and trial arguments are
`16 512 7 7` or `1024 64 7 7`. Use the preceding release encoder and binary
with `SF_INTEGRAL_PREVIOUS=1` for the preceding controls.

## Computed predicates in Boolean character casts

The FLOAT/DOUBLE and nullable DECIMAL predicate changes in `d368944b7b`
reuse the same native runtime as `19b3b012ae`. The comparison uses released
Flink 2.2.1, Temurin 17.0.17, UTC and release+mimalloc on Apple M4.
The preceding plan evaluates the CAST and TRY_CAST expressions through
Flink inside NativeCalc. The candidate lowers the arithmetic, predicates
and character formatting to the existing Rust kernels.

| Boundary | Workload | Preceding stock | Preceding StreamFusion | Candidate stock | Candidate StreamFusion |
| --- | --- | ---: | ---: | ---: | ---: |
| Complete job, 1,000,000 rows (s) | Floating predicates | 0.735 | 0.629 | 0.718 | 0.571 |
| Complete job, 1,000,000 rows (s) | DECIMAL predicates | 0.741 | 0.592 | 0.733 | 0.580 |
| Prepared, 16 rows per batch, 8,192 rows (ms) | Floating predicates | 0.409 | 16.900 | 0.269 | 1.474 |
| Prepared, 16 rows per batch, 8,192 rows (ms) | DECIMAL predicates | 0.258 | 7.134 | 0.540 | 0.963 |
| Prepared, 1,024 rows per batch, 65,536 rows (ms) | Floating predicates | 2.356 | 11.033 | 2.285 | 0.953 |
| Prepared, 1,024 rows per batch, 65,536 rows (ms) | DECIMAL predicates | 2.095 | 3.842 | 3.280 | 1.443 |

Complete jobs retain both Arrow transposes, with one warmup and three
alternating trials. The prepared driver verifies native CAST execution
with an empty evaluator list and compares equal output checksums. It uses
seven warmups and seven measured trials. Stock Flink is faster at 16 rows
per batch for both workloads. [Individual trials](exact-scalar-extensions-2026-12-12.csv).

Select `-Dnative.scalar.cases=floating_predicate_cast,decimal_predicate_cast`
for the complete jobs. For prepared runs, use DOUBLE with a secondary
DOUBLE column for
`CAST((v+n)/n > v AS STRING),TRY_CAST((v-n) <= (v*n) AS VARCHAR(4))`.
Use DECIMAL(18,3) without a secondary column for
`CAST((v+v) <= (v-v) AS STRING),TRY_CAST(((v*v)*v) IS NULL AS VARCHAR(4))`.
Use the nullable binary-row setup and trial sizes described above.

## ASCII character width casts

The prepared workload evaluates `TRY_CAST(CAST(v AS STRING) AS CHAR(8))`
over nullable INT input. The complete job also evaluates bounded VARCHAR
TRY_CAST alongside an ordinary CHAR CAST. The `9a1ff7e689` encoder rejects
the character TRY_CAST and the complete Calc runs in Flink. The `d305c1eff5`
change handles truncation and padding in Rust, using the same release
native library for both builds. Both used Flink 2.2.1 and Temurin
17.0.17+10 on Apple M4.

| Boundary | Preceding stock | Preceding StreamFusion | Candidate stock | Candidate StreamFusion |
| --- | ---: | ---: | ---: | ---: |
| Complete job, 1,000,000 rows (s) | 0.833 | 0.818 | 0.887 | 0.573 |
| Prepared, 16 rows per batch, 8,192 rows (ms) | 0.805 | 0.804 | 1.101 | 0.456 |
| Prepared, 1,024 rows per batch, 65,536 rows (ms) | 3.617 | 3.686 | 4.820 | 1.180 |

The preceding prepared control verifies the rejected signature, then runs
both controls through the released Flink evaluator on the same prebuilt
BinaryRowData. It alternates the labels and uses seven warmups and seven
measured trials. The native cohort uses the same logical rows in Arrow,
requires no registered evaluator and checks equal output checksums. The
complete jobs retain both Arrow transposes and use one warmup and three
alternating trials. [Individual trials](exact-scalar-extensions-2026-12-12.csv).

Select `-Dnative.scalar.cases=ascii_character_width` for the complete jobs.
The prepared runs use nullable binary INT input with
`SF_INTEGRAL_EXPRESSION='TRY_CAST(CAST(v AS STRING) AS CHAR(8))'`.

## Bounded character projections

`CAST(s AS CHAR(8))` and `TRY_CAST(s AS VARCHAR(4))` use ordinary UTF-8 Arrow
vectors at Calc output. The code-point truncation and space padding match the
released evaluator. Flink 1.18.1 and 2.2.1 exercise the result as an input to
native window and OVER aggregation, including distinct counts and value selection.

The measurements use Flink 2.2.1 and Temurin 17.0.17+10 on Apple M4. Both
cohorts use the same release native library. The `68a008edda` planner is the
preceding control.
Complete jobs include both Arrow conversions, nullable ASCII and supplementary
characters, two warmups and three alternating measured trials. Prepared runs
use nullable BinaryRowData and Arrow inputs with the existing mixed text corpus,
seven warmups and seven measured trials. Both engines and both builds agree on
output checksums.

| Boundary | Preceding stock | Preceding StreamFusion | Candidate stock | Candidate StreamFusion |
| --- | ---: | ---: | ---: | ---: |
| Complete job, 1,000,000 rows (s) | 0.799 | 0.696 | 0.801 | 0.668 |
| Prepared, 16 rows per batch, 8,192 rows (ms) | 1.127 | 1.267 | 1.301 | 0.615 |
| Prepared, 1,024 rows per batch, 65,536 rows (ms) | 10.331 | 2.618 | 10.113 | 2.013 |

With the verified UTF-8 input check in place, the same complete job used the native
projection and took 0.616 s against 0.789 s for stock Flink.

Select `-Dnative.scalar.cases=text_character_width` for complete jobs. For
prepared runs, use nullable binary `VARCHAR(4096)` with
`SF_INTEGRAL_EXPRESSION='CAST(v AS CHAR(8)),TRY_CAST(v AS VARCHAR(4))'`.
[Individual trials](exact-scalar-extensions-2026-12-12.csv).

## NOT NULL DECIMAL formatting

The workload formats `-ABS(d*d)` over DECIMAL(18,3) NOT NULL input. The
complete job also applies CHAR width handling and CHAR_LENGTH. The
`9a1ff7e689` build uses generated Flink evaluation for the computed
formatting. The `5e651acc27` Java encoder proves the product fits the
resolved precision and scale and uses the native arithmetic and string
kernels. Both cohorts use the same release native library.

| Boundary | Preceding stock | Preceding StreamFusion | Candidate stock | Candidate StreamFusion |
| --- | ---: | ---: | ---: | ---: |
| Complete job, 1,000,000 rows (s) | 0.985 | 0.845 | 0.958 | 0.624 |
| Prepared, 16 rows per batch, 8,192 rows (ms) | 1.868 | 10.760 | 3.553 | 0.517 |
| Prepared, 1,024 rows per batch, 65,536 rows (ms) | 13.615 | 15.536 | 13.883 | 1.617 |

The prepared comparison uses the single STRING projection on nonnullable
binary rows and matches output checksums. It uses seven warmups and seven
measured trials. The complete job uses one warmup and three alternating
trials, including both Arrow transposes. Flink 2.2.1 and Temurin 17.0.17+10
ran on Apple M4. [Individual trials](exact-scalar-extensions-2026-12-12.csv).

Select `-Dnative.scalar.cases=non_null_decimal_text` for the complete job.
The prepared runs use nonnullable binary DECIMAL(18,3) input and
`SF_INTEGRAL_EXPRESSION='CAST(-ABS(v*v) AS STRING)'`.

## Release JSON and DECIMAL expression comparisons

These jobs use released Flink 2.2.1, Temurin 17.0.17, and release+mimalloc on Apple M4.
Each complete job processes one million rows at parallelism 1 with a 2 GiB Java heap,
four active processors, two warmups and three measured trials for each engine. The
times include JNI and both RowData/Arrow conversions. Each StreamFusion job consumed
rows in NativeCalc. The candidate and preceding runs use the same SQL and fixture.
The candidate Rust library has SHA-256 prefix `7a7fc1997dab` and the preceding library
has prefix `1b2bf8622223`.

| Expression | Native job (s) | Stock job (s) | Preceding job (s) |
| --- | ---: | ---: | ---: |
| JSON filter equality and member projection | 0.945 | 1.688 | 1.863 |
| Two raw inputs in JSON_ARRAY | 1.122 | 1.366 | 1.681 |
| Runtime JSON_QUERY member unions and sizes | 0.984 | 1.223 | 1.580 |
| DECIMAL division and remainder | 0.936 | 1.620 | 1.545 |
| Mixed DECIMAL and integer arithmetic | 0.584 | 0.825 | 0.671 |

Prepared comparisons start inside the production evaluation paths, with prebuilt Arrow
and RowData and matching checksums, including the INT result from the DECIMAL
remainder length. Each run measures 8,192 rows at batch size 16 and 65,536 rows at
batch size 1,024. The numbers are median elapsed milliseconds for those complete
prepared runs, with seven warmup and seven measured trials per engine.

| Expression | Batch rows | Native (ms) | Stock (ms) | Preceding (ms) |
| --- | ---: | ---: | ---: | ---: |
| JSON filter equality and member projection | 16 | 3.872 | 9.989 | 26.503 |
| JSON filter equality and member projection | 1024 | 19.757 | 66.859 | 73.218 |
| Two raw inputs in JSON_ARRAY | 16 | 5.152 | 8.747 | 26.896 |
| Two raw inputs in JSON_ARRAY | 1024 | 39.152 | 55.991 | 66.433 |
| Runtime JSON_QUERY member unions and sizes | 16 | 2.152 | 8.663 | 16.316 |
| Runtime JSON_QUERY member unions and sizes | 1024 | 11.885 | 34.037 | 37.157 |
| DECIMAL division and remainder | 16 | 4.118 | 8.006 | 25.327 |
| DECIMAL division and remainder | 1024 | 25.409 | 51.720 | 54.149 |
| Mixed DECIMAL and integer arithmetic | 16 | 0.951 | 3.377 | 13.715 |
| Mixed DECIMAL and integer arithmetic | 1024 | 2.418 | 13.741 | 15.203 |

[Individual trials](exact-scalar-extensions-2026-12-12.csv).

## Verified Arm elementary math

The five-projection workload evaluates EXP, TAN, POWER, LOG10 and two-argument LOG
over runtime DOUBLE columns on Apple M4 with Temurin 17.0.17+10, Flink 2.2.1,
UTC and release+mimalloc. It compares the preceding `beef74c56c` build, which
evaluates these calls through Flink's generated code inside NativeCalc, with
`851471dfeb`, which runs the certified Rust kernels. The prepared run checks
the projected operations and absence of registered JNI evaluators, then
compares all output checksums with stock and preceding behavior.

| Boundary | Preceding stock | Preceding StreamFusion | Certified stock | Certified StreamFusion |
| --- | ---: | ---: | ---: | ---: |
| Complete job, 1,000,000 rows (s) | 0.677 | 0.588 | 0.673 | 0.502 |
| Prepared, 16 rows per batch, 8,192 rows (ms) | 0.275 | 22.285 | 0.944 | 0.746 |
| Prepared, 1,024 rows per batch, 65,536 rows (ms) | 2.379 | 8.253 | 2.256 | 1.611 |

The complete job includes both Arrow transposes. It uses one warmup and
three measured trials. Prepared operations use seven warmups and seven
measured trials. The two cohorts ran in separate JVMs. At 16 rows per
batch, the certified engine was slower than the preceding cohort's stock
control, whose times ranged from 0.256 to 0.396 ms. Each stock control and
measured trial is retained. [Individual trials](exact-scalar-extensions-2026-12-12.csv).

Select `-Dnative.scalar.cases=arm_math` for the complete jobs. For the prepared
comparison, use the same release driver, with `SF_INTEGRAL_SECONDARY_TYPE=DOUBLE`
and `SF_INTEGRAL_EXPRESSION='EXP(v),TAN(v),POWER(v,n),LOG10(v),LOG(v,n)'`.
Select `SF_INTEGRAL_PREVIOUS=1` with the preceding build or
`SF_INTEGRAL_WORKER_ARM_MATH=1` with the certified build.

### Exact numeric inputs

The `arm_decimal_math` fixture evaluates EXP, TAN, POWER, LOG10 and two-argument
LOG on runtime DECIMAL(18,3) and DOUBLE columns. It uses the same Apple M4,
Temurin 17.0.17+10, Flink 2.2.1, UTC and release+mimalloc configuration. The
`938a46c434` build evaluates these calls through Flink's generated code
inside NativeCalc. The `4e7e43d488` build coerces the DECIMAL column and
evaluates the math in Rust. The prepared driver verifies every intended
projection and the absence of a registered math evaluator, then compares
output checksums with stock and preceding execution.

| Boundary | Preceding stock | Preceding StreamFusion | Candidate stock | Candidate StreamFusion |
| --- | ---: | ---: | ---: | ---: |
| Complete job, 1,000,000 rows (s) | 0.700 | 0.619 | 0.686 | 0.530 |
| Prepared, 16 rows per batch, 8,192 rows (ms) | 0.510 | 33.641 | 0.382 | 1.179 |
| Prepared, 1,024 rows per batch, 65,536 rows (ms) | 3.184 | 11.208 | 3.595 | 3.336 |

The conversion-inclusive job uses one warmup and three measured trials.
Prepared runs use seven warmups and seven measured trials. Both stock
controls were faster at 16 rows per batch, and the median of the preceding
cohort's stock control was faster at 1,024 rows. All stock controls and
measured trials are retained. [Individual trials](exact-scalar-extensions-2026-12-12.csv).

Select `-Dnative.scalar.cases=arm_decimal_math` for the complete job.
Use the same prepared Arm driver with primary type `DECIMAL(18,3)`
and `SF_INTEGRAL_CORPUS=arm-decimal-math`.

### Computed half-power and standard deviation

The `arm_half_power` workload evaluates `POWER(x+y,0.5)` and
`POWER(x-y,0.5)` on runtime DOUBLE fields. The `arm_stddev` workload
evaluates STDDEV, STDDEV_POP and STDDEV_SAMP over runtime DOUBLE fields
and 64 groups, with mini-batching disabled. The preceding `9de0fbd910` build
uses Flink's generated half-power evaluator for these expressions. The
`0b8ca2dbed` build runs half-power in Rust on the same verified Arm worker.
Both use the Apple M4, Flink 2.2.1, Temurin 17.0.17+10 and release+mimalloc
configuration above.

| Boundary | Preceding stock | Preceding StreamFusion | Candidate stock | Candidate StreamFusion |
| --- | ---: | ---: | ---: | ---: |
| Complete half-power job, 1,000,000 rows (s) | 0.638 | 0.519 | 0.631 | 0.483 |
| Complete grouped standard deviation job, 1,000,000 rows (s) | 0.738 | 0.479 | 0.747 | 0.487 |
| Prepared half-power, 16 rows per batch, 8,192 rows (ms) | 0.130 | 13.240 | 0.394 | 0.743 |
| Prepared half-power, 1,024 rows per batch, 65,536 rows (ms) | 1.086 | 4.582 | 1.008 | 0.234 |

Complete jobs include both transposes, one warmup and three measured trials.
The grouped job requires consumed native group-aggregate work. Its measured
native range was 0.472–0.487 s with the new path and 0.475–0.482 s in the
preceding build. The candidate median was 0.008 s higher. The prepared driver
verifies both worker kernels with an empty evaluator registry and compares output checksums.
They use seven warmups and seven measured trials. Stock Flink remains faster
at 16 rows per batch. [Individual trials](exact-scalar-extensions-2026-12-12.csv).

Select `-Dnative.scalar.cases=arm_half_power,arm_stddev -Dbasic.miniBatch=false`
for the complete jobs. For the prepared half-power comparison, use the same
Arm DOUBLE fixture with `SF_INTEGRAL_EXPRESSION='POWER(v+n,0.5),POWER(v-n,0.5)'`.

The computed DOUBLE operand extension uses the same Flink 2.2.1, Temurin 17.0.17
and Apple M4 release+mimalloc setup. The SQL projects
`EXP(x+y), TAN(x-y), POWER(x+y,x-y), LOG10(x+y), LOG(x-y,x+y)`.
Both complete-job cohorts use 2 GiB Java heaps and four active processors, one million
rows, two warmup trials and five timed trials per engine in each process. Four
processes ran in previous/candidate/candidate/previous order, with Flink and
StreamFusion alternating within each process. Each run observed NativeCalc.
Candidate medians were **0.513 and 0.508 s**, preceding medians were **0.600 and
0.601 s**, and stock medians were **0.676–0.688 s**. These measurements include
JNI and the RowData/Arrow conversions. The first Maven-driven candidate runs were
slower than the preceding job while their stock baselines also increased. All trials
are retained, including those with the unstable stock baseline.

Prepared medians for 1,024-row batches were **2.039 ms native**, **2.344 ms stock**
and **8.939 ms preceding**, over 65,536 rows timed inside each engine. At 16 rows
per batch, with 8,192 rows per trial, they were **2.492 ms**, **0.278 ms** and
**23.805 ms**. Both batches matched checksums across all engines. The small-batch
case remains slower than prepared stock. The Rust runtime SHA-256 prefixes were
`b7a17ae7defb` for the candidate math implementation (`c6d11b3dc7`) and `19a46853` for the
preceding math path (`2fb239cc27`). The job fixtures use identical sources and
resources. [Individual trials](exact-scalar-extensions-2026-12-12.csv).

## Verified Arm sine and cosine and runtime JSON_VALUE selectors

The measured Arm cases use released Flink 2.2.1, Temurin 17.0.17 and Apple M4
with release+mimalloc. The candidate runtime SHA-256 prefix is `b57ffe33f41b`
and the preceding runtime prefix is `7a7fc1997dab`. Complete jobs process one
million rows with a 2 GiB heap, four active processors, two warmups and three
timed trials per engine. StreamFusion consumes the input in NativeCalc and includes
JNI and both perimeter conversions.

The trigonometry job projects `SIN(x), COS(x), SIN(x+y), COS(x-y)`.
The new JSON_VALUE job varies container size functions, bracket-quoted
members, wildcard and index-union paths across input rows. The two existing
runtime-path workloads retain their original fixtures as controls.

| Expression | Native job (s) | Stock job (s) | Preceding job (s) |
| --- | ---: | ---: | ---: |
| Arm sine and cosine | 0.493 | 0.655 | 0.551 |
| Runtime JSON_VALUE size and branching paths | 0.904 | 1.500 | 1.705 |
| Existing runtime JSON_VALUE control | 0.786 | 1.029 | 0.787 |
| Existing runtime JSON_QUERY control | 0.964 | 1.068 | 0.974 |

Prepared execution uses seven warmups and seven measured trials per engine.
Each trial processes 8,192 rows at batch size 16 or 65,536 at batch size 1,024.
The stock, preceding and candidate checksums match for each workload and size.

| Expression | Batch rows | Native (ms) | Stock (ms) | Preceding (ms) |
| --- | ---: | ---: | ---: | ---: |
| Arm sine and cosine | 16 | 1.053 | 0.266 | 20.055 |
| Arm sine and cosine | 1024 | 1.544 | 1.571 | 7.074 |
| Runtime JSON_VALUE size and branching paths | 16 | 2.233 | 10.035 | 15.441 |
| Runtime JSON_VALUE size and branching paths | 1024 | 13.532 | 43.697 | 47.550 |
| Existing runtime JSON_VALUE control | 16 | 1.499 | 7.447 | 1.486 |
| Existing runtime JSON_VALUE control | 1024 | 8.894 | 28.667 | 8.939 |
| Existing runtime JSON_QUERY control | 16 | 1.870 | 12.242 | 1.873 |
| Existing runtime JSON_QUERY control | 1024 | 12.005 | 31.891 | 11.919 |

[Individual trials](exact-scalar-extensions-2026-12-12.csv).

## Linux x86-64 half-power

The pinned Temurin 17.0.17+10 Linux x86-64 worker ran on Apple M4 under emulation.
The release+mimalloc runtime has SHA-256 prefix `4a46657d383f`. The preceding
Java encoder registers the released evaluator with the same runtime library.
The candidate skips that registration on this worker. Both released Flink
1.18.1 and 2.2.1 matched computed half-power and grouped STDDEV, STDDEV_POP
and STDDEV_SAMP. The native binding proof also covers integer input and
empty groups.

The Flink 2.2.1 complete jobs use a 2 GiB heap and four active processors. Each
million-row job includes two warmups and three timed trials per engine, with
the same input, JNI and both perimeter conversions. Computed half-power took
**0.954 s native**, **1.112 s stock** and **0.988 s preceding**. The 64-key grouped
job took **0.943 s native**, **1.731 s stock** and **0.955 s preceding**. Stock
grouped trials ranged from 1.558 to 1.917 s in the candidate process.

The prepared controls use prebuilt Arrow and released RowData, with both
cohorts using the same Java module and Arrow options. At 1,024 rows per batch,
processing 65,536 rows took **0.600 ms native**, **1.466 ms stock** and
**10.172 ms preceding**. At 16 rows per batch, processing 8,192 rows took
**1.566 ms**, **0.335 ms** and **20.697 ms**. Both boundaries have matching
checksums and seven timed trials following seven warmups. These timings
describe the emulated worker. [Individual trials](exact-scalar-extensions-2026-12-12.csv).

## Raw JSON input to JSON_ARRAY

The `raw_json` workload uses Flink 2.2.1 with Temurin 17.0.17+10, Apple M4,
UTC and release+mimalloc. A runtime character column supplies JSON objects
with nested arrays, a scaled decimal, strings and SQL NULLs. The preceding
`66e85615b9` implementation runs Flink's generated constructor evaluator
inside NativeCalc. The `8a8ffba80e` implementation uses the native parser
and serializer for the prepared and complete-job workload. The prepared
driver checks the intended hybrid plan and compares input-matched output
checksums with stock and preceding behavior. The compiled kernel test
evaluates an Arrow batch with no registered JVM evaluator.

| Boundary | Preceding stock | Preceding StreamFusion | Candidate stock | Candidate StreamFusion |
| --- | ---: | ---: | ---: | ---: |
| Complete job, 1,000,000 rows (s) | 1.152 | 1.270 | 1.196 | 0.923 |
| Prepared, 16 rows per batch, 8,192 rows (ms) | 4.263 | 25.639 | 7.238 | 2.588 |
| Prepared, 1,024 rows per batch, 65,536 rows (ms) | 33.212 | 42.855 | 33.542 | 18.608 |

Each complete job includes both Arrow transposes, one warmup and three
measured trials. Prepared operations use seven warmups and seven measured
trials. At 16 rows per batch, stock times ranged from 4.168 to 6.240 ms in the
preceding cohort and 4.990 to 8.340 ms in the candidate cohort. The comparison
covers the admitted documents. Other batches retain Flink evaluation.
[Individual trials](exact-scalar-extensions-2026-12-12.csv).

Select `-Dnative.scalar.cases=raw_json` for the complete jobs. For the prepared
runs, use `SF_INTEGRAL_CORPUS=json-raw`, `SF_INTEGRAL_EXPRESSION='JSON_ARRAY(JSON(v))'`,
and the same `VARCHAR(4096)`, nullable binary-row fixture and trial sizes
described above. Set `SF_INTEGRAL_PREVIOUS=1` with the preceding build.

## Raw JSON input to a single-key JSON_OBJECT

The workload evaluates `JSON_OBJECT('x' VALUE JSON(document))` over a
runtime character column with ASCII objects, numbers, arrays and SQL NULLs.
The `30077d5b15` build evaluates the object through Flink inside NativeCalc.
The `f305b3ab50` change parses and serializes the qualified input in Rust.
Both used the same Flink 2.2.1, Temurin 17.0.17+10, Apple M4 and release+mimalloc
configuration as the raw-array fixture.

| Boundary | Preceding stock | Preceding StreamFusion | Candidate stock | Candidate StreamFusion |
| --- | ---: | ---: | ---: | ---: |
| Complete job, 1,000,000 rows (s) | 1.234 | 1.333 | 1.225 | 0.952 |
| Prepared, 16 rows per batch, 8,192 rows (ms) | 4.277 | 23.029 | 6.939 | 2.749 |
| Prepared, 1,024 rows per batch, 65,536 rows (ms) | 34.455 | 43.411 | 35.058 | 19.229 |

Prepared runs preserve seven warmups and seven measured trials and match
output checksums. The complete jobs retain both row/Arrow transposes and use
one warmup and three alternating trials. [Individual trials](exact-scalar-extensions-2026-12-12.csv).

Select `-Dnative.scalar.cases=raw_json_object` for the complete jobs.
The prepared runs use the raw-array input `SF_INTEGRAL_CORPUS=json-raw`
with `SF_INTEGRAL_EXPRESSION="JSON_OBJECT('x' VALUE JSON(v))"`.

## Runtime paths in JSON_VALUE

The `runtime_json_path` workload evaluates `JSON_VALUE(s, p)` with separate
runtime JSON document and path columns. Its paths cover strict and lax mode,
object members, positive and negative indexes, and missing fields. The
preceding `7424e37885` build runs Flink's evaluator inside NativeCalc.
The `81e64571fc` build evaluates these paths in Rust using the same
Flink 2.2.1, Temurin 17.0.17+10, UTC and Apple M4 configuration as the raw
JSON comparison. Both builds use release+mimalloc.

| Boundary | Preceding stock | Preceding StreamFusion | Candidate stock | Candidate StreamFusion |
| --- | ---: | ---: | ---: | ---: |
| Complete job, 1,000,000 rows (s) | 1.033 | 1.229 | 1.047 | 0.803 |
| Prepared, 16 rows per batch, 8,192 rows (ms) | 5.632 | 26.013 | 7.650 | 1.485 |
| Prepared, 1,024 rows per batch, 65,536 rows (ms) | 29.092 | 37.447 | 29.249 | 8.885 |

The complete job retains both transposes with one warmup and three measured
trials. The prepared comparison verifies the hybrid plan and equal output
checksums across both cohorts. Seven warmups and seven measured trials are
recorded for each engine. At 16 rows per batch, the ranges of the two stock
controls were 3.742–5.792 ms and 7.136–9.482 ms. Other runtime path syntax
retains the Flink evaluator. [Individual trials](exact-scalar-extensions-2026-12-12.csv).

Use `-Dnative.scalar.cases=runtime_json_path` for the complete job. For the
prepared comparison, use `VARCHAR(4096)` with
`SF_INTEGRAL_SECONDARY_TYPE=VARCHAR(4096)`, `SF_INTEGRAL_CORPUS=json-runtime-path`
and `SF_INTEGRAL_EXPRESSION='JSON_VALUE(v,n)'`. Use the same nullable binary-row
fixture, trial sizes and preceding-build options as the raw JSON case.

### Runtime paths in JSON_QUERY

The `runtime_json_query` workload uses separate document and path columns,
the same prepared and complete-job boundaries, and Flink 2.2.1. The paths
select arrays, nested objects and missing members. The preceding build
`df3497e83e` evaluates the expression through Flink inside NativeCalc.
The `f87502b307` build uses the native runtime-path parser and renderer.

| Boundary | Preceding stock | Preceding StreamFusion | Candidate stock | Candidate StreamFusion |
| --- | ---: | ---: | ---: | ---: |
| Complete job, 1,000,000 rows (s) | 1.142 | 1.326 | 1.126 | 0.999 |
| Prepared, 16 rows per batch, 8,192 rows (ms) | 5.251 | 27.173 | 10.361 | 1.851 |
| Prepared, 1,024 rows per batch, 65,536 rows (ms) | 31.400 | 40.424 | 32.291 | 12.142 |

The first build (`52f583e789`) took 1.386 s versus 1.146 s for its stock job.
A task-thread sample showed that represented Arrow strings reached the
plain-UTF-8 input check and triggered the JVM evaluator. The corrected kernel
reads the represented text and original UTF-16 cache. A compiled-expression
test uses the production column layout and an empty evaluator registry.
The prepared timings compare equal output checksums across the plain Arrow
inputs. Both release attempts and all controls are retained.
[Individual trials](exact-scalar-extensions-2026-12-12.csv).

Select `-Dnative.scalar.cases=runtime_json_query` for the complete job. For
prepared runs use the same two character columns and batch sizes as
JSON_VALUE with `SF_INTEGRAL_CORPUS=json-runtime-query` and
`SF_INTEGRAL_EXPRESSION='JSON_QUERY(v,n)'`.

### Floating ROUND and TRUNCATE with runtime INT scales

This workload rounds and truncates runtime DOUBLE columns using positions
from -8 through 8. The preceding `9a1ff7e689` executes generated Flink
expressions inside NativeCalc. The initial `44dd8f7aac` uses the native
decimal renderer for every conversion. A three-second sample of the prepared
driver attributed 1,576 counts in the hot rounding stack to the JDK decimal
conversion. The `28c96322f3` build rounds from conservative binary bounds
and uses exact decimal rendering for inputs whose bounds disagree.

| Boundary | Preceding stock | Preceding StreamFusion | Initial stock | Initial StreamFusion | Optimized stock | Optimized StreamFusion |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Complete job, 1,000,000 rows (s) | 0.865 | 0.599 | 0.886 | 0.619 | 0.876 | 0.518 |
| Prepared, 16 rows per batch, 8,192 rows (ms) | 1.902 | 15.331 | 1.687 | 12.286 | 2.883 | 0.732 |
| Prepared, 1,024 rows per batch, 65,536 rows (ms) | 13.959 | 10.421 | 14.318 | 70.665 | 13.582 | 2.520 |

All runs used Flink 2.2.1, Temurin 17.0.17+10 and an Apple M4 with
release+mimalloc. Output checksums match across all prepared runs.
The complete jobs include both Arrow transposes, one warmup and three
alternating trials. Prepared runs use seven warmups and seven measured
trials. [Individual trials](exact-scalar-extensions-2026-12-12.csv).

Use `-Dnative.scalar.cases=floating_runtime_round` for the complete jobs.
For prepared comparisons use nullable binary DOUBLE and INT columns,
`SF_INTEGRAL_CORPUS=floating-runtime-round`, and
`SF_INTEGRAL_EXPRESSION='ROUND(v,n),TRUNCATE(v,n)'`.

### Numeric path filters in JSON_QUERY

Both fixtures select objects from an array using a numeric member and an INT
literal. The static fixture uses `$.a[?(@.z > 0)]`. The runtime fixture rotates
through all four supported comparisons, strict and lax modes, and a missing
parent. Rows also contain negative numbers and numeric-looking strings. The
preceding build, `01dd74b417`, calls the generated Flink evaluator for these
paths. The candidate, `d4707fbef4`, uses Rust after parsing the terminal filter.
Flink 2.2.1 and Temurin 17.0.17+10 ran on the same Apple M4 host with
release+mimalloc.

| Boundary | Path | Preceding stock | Preceding StreamFusion | Candidate stock | Candidate StreamFusion |
| --- | --- | ---: | ---: | ---: | ---: |
| Complete job, 1,000,000 rows (s) | Literal | 1.782 | 1.844 | 1.606 | 1.013 |
| Complete job, 1,000,000 rows (s) | Runtime | 1.773 | 2.009 | 1.719 | 1.225 |
| Prepared, 16 rows per batch, 8,192 rows (ms) | Literal | 9.236 | 27.562 | 10.415 | 4.118 |
| Prepared, 16 rows per batch, 8,192 rows (ms) | Runtime | 9.597 | 19.041 | 12.176 | 3.071 |
| Prepared, 1,024 rows per batch, 65,536 rows (ms) | Literal | 66.525 | 74.772 | 65.060 | 22.070 |
| Prepared, 1,024 rows per batch, 65,536 rows (ms) | Runtime | 62.810 | 66.931 | 62.257 | 19.506 |

Prepared runs compare the same checksums in both cohorts and retain seven
warmups and seven alternating trials. The literal path has no registered
evaluator. The runtime path carries the generated evaluator for unqualified
batches and has a Rust test that runs the qualified filter without it.
Complete jobs retain both row/Arrow transposes with one warmup and three
alternating trials. [Individual trials](exact-scalar-extensions-2026-12-12.csv).

Select `-Dnative.scalar.cases=json_numeric_filter,runtime_json_numeric_filter`
for the complete jobs. The prepared runs use `VARCHAR(4096)` input,
`SF_INTEGRAL_CORPUS=json-numeric-filter`, and
`SF_INTEGRAL_EXPRESSION="JSON_QUERY(v,'$.a[?(@.z > 0)]')"` for the literal
path. For the column path use a secondary `VARCHAR(4096)` field and
`SF_INTEGRAL_EXPRESSION='JSON_QUERY(v,n)'`.

### Terminal selectors supplied by a runtime column

The fixture rotates through a bracket wildcard, index union, slice, wildcard
member, existence filter and recursive descent. It uses the same document
shape, Flink 2.2.1 and Apple M4 release+mimalloc setup as the numeric filter
fixture. The `2fb239cc27` build evaluates these paths through Flink. The
`185f57fe25` build reads the runtime selector and renders the result in
native Calc.

| Boundary | Preceding stock | Preceding StreamFusion | Candidate stock | Candidate StreamFusion |
| --- | ---: | ---: | ---: | ---: |
| Complete job, 1,000,000 rows (s) | 1.510 | 1.782 | 1.490 | 1.211 |
| Prepared, 16 rows per batch, 8,192 rows (ms) | 7.089 | 18.822 | 10.413 | 3.400 |
| Prepared, 1,024 rows per batch, 65,536 rows (ms) | 56.817 | 61.208 | 55.466 | 21.095 |

Prepared runs use seven warmups and seven measured trials with equal output
checksums. Complete jobs retain both Arrow transposes with one warmup and
three alternating trials. [Individual trials](exact-scalar-extensions-2026-12-12.csv).

Select `-Dnative.scalar.cases=runtime_json_terminal_query` for the complete
job. For prepared runs use the two nullable binary `VARCHAR(4096)` columns,
`SF_INTEGRAL_CORPUS=json-terminal-selector`, and
`SF_INTEGRAL_EXPRESSION='JSON_QUERY(v,n)'`.

## Published section links

Existing bookmarks remain valid. Follow a section to its topic page.

<a id="extended-function-coverage"></a>

[Extended function coverage](scalar-functions-diagnostics.md#extended-function-coverage)

<a id="sqljson-native-first-routing-2026-09-18"></a>

[SQL/JSON native-first routing (2026-09-18)](scalar-functions-json.md#sqljson-native-first-routing-2026-09-18)

<a id="sqljson-jvm-bridge-prototype-2026-09-18"></a>

[SQL/JSON JVM bridge prototype (2026-09-18)](scalar-functions-json.md#sqljson-jvm-bridge-prototype-2026-09-18)

<a id="nested-sqljson-batch-boundaries-2026-09-19"></a>

[Nested SQL/JSON batch boundaries (2026-09-19)](scalar-functions-json.md#nested-sqljson-batch-boundaries-2026-09-19)

<a id="spaced-json-paths-diagnostic-2026-09-16"></a>

[Spaced JSON paths diagnostic (2026-09-16)](scalar-functions-json.md#spaced-json-paths-diagnostic-2026-09-16)

<a id="empty-json-member-diagnostic-2026-09-16"></a>

[Empty JSON member diagnostic (2026-09-16)](scalar-functions-json.md#empty-json-member-diagnostic-2026-09-16)

<a id="decimal-udf-consumer-diagnostic-2026-09-16"></a>

[DECIMAL UDF consumer diagnostic (2026-09-16)](scalar-functions-decimal.md#decimal-udf-consumer-diagnostic-2026-09-16)

<a id="floating-conversion-and-power-diagnostic-2026-09-16"></a>

[Floating conversion and POWER diagnostic (2026-09-16)](scalar-functions-diagnostics.md#floating-conversion-and-power-diagnostic-2026-09-16)

<a id="inputs"></a>

[Inputs](scalar-functions-diagnostics.md#inputs)

<a id="reproduce"></a>

[Reproduce](scalar-functions-diagnostics.md#reproduce)

<a id="raw-data"></a>

[Raw data](scalar-functions-diagnostics.md#raw-data)

<a id="ifnull-coverage-diagnostic-2026-09-16"></a>

[IFNULL coverage diagnostic (2026-09-16)](scalar-functions-diagnostics.md#ifnull-coverage-diagnostic-2026-09-16)

<a id="string-to-boolean-coverage-diagnostic-2026-09-16"></a>

[STRING to BOOLEAN coverage diagnostic (2026-09-16)](scalar-functions-strings.md#string-to-boolean-coverage-diagnostic-2026-09-16)

<a id="instr-overloads-diagnostic-2026-09-16"></a>

[INSTR overloads diagnostic (2026-09-16)](scalar-functions-diagnostics.md#instr-overloads-diagnostic-2026-09-16)

<a id="exact-decimal-coverage-diagnostic-2026-09-16"></a>

[Exact DECIMAL coverage diagnostic (2026-09-16)](scalar-functions-decimal.md#exact-decimal-coverage-diagnostic-2026-09-16)

<a id="startswith"></a>

[STARTSWITH](scalar-functions-strings.md#startswith)

<a id="endswith"></a>

[ENDSWITH](scalar-functions-strings.md#endswith)

<a id="instr"></a>

[INSTR](scalar-functions-strings.md#instr)

<a id="locate"></a>

[LOCATE](scalar-functions-strings.md#locate)

<a id="bin"></a>

[BIN](scalar-functions-strings.md#bin)

<a id="hex"></a>

[HEX](scalar-functions-strings.md#hex)

<a id="to_base64"></a>

[TO_BASE64](scalar-functions-strings.md#to_base64)

<a id="unhex"></a>

[UNHEX](scalar-functions-strings.md#unhex)

<a id="greatest"></a>

[GREATEST](scalar-functions-strings.md#greatest)

<a id="least"></a>

[LEAST](scalar-functions-strings.md#least)

<a id="initcap"></a>

[INITCAP](scalar-functions-strings.md#initcap)

<a id="translate"></a>

[TRANSLATE](scalar-functions-strings.md#translate)

<a id="btrim"></a>

[BTRIM](scalar-functions-strings.md#btrim)

<a id="elt"></a>

[ELT](scalar-functions-strings.md#elt)

<a id="url_encode"></a>

[URL_ENCODE](scalar-functions-strings.md#url_encode)

<a id="overlay"></a>

[OVERLAY](scalar-functions-strings.md#overlay)

<a id="url_decode"></a>

[URL_DECODE](scalar-functions-strings.md#url_decode)

<a id="encode"></a>

[ENCODE](scalar-functions-strings.md#encode)

<a id="decode"></a>

[DECODE](scalar-functions-strings.md#decode)

<a id="json_quote"></a>

[JSON_QUOTE](scalar-functions-json.md#json_quote)

<a id="json_unquote"></a>

[JSON_UNQUOTE](scalar-functions-json.md#json_unquote)

<a id="split"></a>

[SPLIT](scalar-functions-strings.md#split)

<a id="substring"></a>

[SUBSTRING](scalar-functions-strings.md#substring)

<a id="left"></a>

[LEFT](scalar-functions-strings.md#left)

<a id="right"></a>

[RIGHT](scalar-functions-strings.md#right)

<a id="lpad"></a>

[LPAD](scalar-functions-strings.md#lpad)

<a id="rpad"></a>

[RPAD](scalar-functions-strings.md#rpad)

<a id="split_index"></a>

[SPLIT_INDEX](scalar-functions-strings.md#split_index)

<a id="integer-delimiter-split-index"></a>

[Integer-Delimiter Split Index](scalar-functions-strings.md#integer-delimiter-split-index)

<a id="to_date"></a>

[TO_DATE](scalar-functions-temporal.md#to_date)

<a id="quarter"></a>

[QUARTER](scalar-functions-temporal.md#quarter)

<a id="week"></a>

[WEEK](scalar-functions-temporal.md#week)

<a id="dayofyear"></a>

[DAYOFYEAR](scalar-functions-temporal.md#dayofyear)

<a id="dayofweek"></a>

[DAYOFWEEK](scalar-functions-temporal.md#dayofweek)

<a id="runtime-sha2-widths"></a>

[Runtime SHA2 Widths](scalar-functions-strings.md#runtime-sha2-widths)

<a id="ltrim"></a>

[LTRIM](scalar-functions-strings.md#ltrim)

<a id="rtrim"></a>

[RTRIM](scalar-functions-strings.md#rtrim)

<a id="sqljson-measurements"></a>

[SQL/JSON measurements](scalar-functions-json.md#sqljson-measurements)

<a id="json_value"></a>

[JSON_VALUE](scalar-functions-json.md#json_value)

<a id="json_exists"></a>

[JSON_EXISTS](scalar-functions-json.md#json_exists)

<a id="to_base64-binary-input"></a>

[TO_BASE64 binary input](scalar-functions-strings.md#to_base64-binary-input)

<a id="encode-utf-16-charsets"></a>

[ENCODE UTF-16 charsets](scalar-functions-strings.md#encode-utf-16-charsets)

<a id="decode-utf-16-charsets"></a>

[DECODE UTF-16 charsets](scalar-functions-strings.md#decode-utf-16-charsets)

<a id="json_string-scalars"></a>

[JSON_STRING scalars](scalar-functions-json.md#json_string-scalars)

<a id="json_object-scalar-values"></a>

[JSON_OBJECT scalar values](scalar-functions-json.md#json_object-scalar-values)

<a id="trim-directions-and-literal-sets"></a>

[TRIM directions and literal sets](scalar-functions-strings.md#trim-directions-and-literal-sets)

<a id="sha1"></a>

[SHA1](scalar-functions-strings.md#sha1)

<a id="is-json-predicates"></a>

[IS JSON predicates](scalar-functions-json.md#is-json-predicates)

<a id="json_value-returning"></a>

[JSON_VALUE RETURNING](scalar-functions-json.md#json_value-returning)

<a id="temporal-coverage-diagnostic-2026-09-15"></a>

[Temporal coverage diagnostic (2026-09-15)](scalar-functions-temporal.md#temporal-coverage-diagnostic-2026-09-15)

<a id="byte-characters-and-json-extensions-2026-09-15"></a>

[Byte characters and JSON extensions (2026-09-15)](scalar-functions-json.md#byte-characters-and-json-extensions-2026-09-15)

<a id="ascii"></a>

[ASCII](scalar-functions-json.md#ascii)

<a id="chr"></a>

[CHR](scalar-functions-json.md#chr)

<a id="json_string-decimal"></a>

[JSON_STRING DECIMAL](scalar-functions-json.md#json_string-decimal)

<a id="json_object-decimal"></a>

[JSON_OBJECT DECIMAL](scalar-functions-json.md#json_object-decimal)

<a id="unicode-json-member-paths"></a>

[Unicode JSON member paths](scalar-functions-json.md#unicode-json-member-paths)

<a id="decimal-and-varbinary-scalar-udfs"></a>

[DECIMAL and VARBINARY scalar UDFs](scalar-functions-json.md#decimal-and-varbinary-scalar-udfs)

<a id="from_unixtime-literal-formats"></a>

[FROM_UNIXTIME literal formats](scalar-functions-temporal.md#from_unixtime-literal-formats)

<a id="json-string-consumers"></a>

[JSON string consumers](scalar-functions-json.md#json-string-consumers)

<a id="negative-json-array-indexes"></a>

[Negative JSON array indexes](scalar-functions-json.md#negative-json-array-indexes)

<a id="json_value-exception-parity-2026-09-19"></a>

[JSON_VALUE exception parity (2026-09-19)](scalar-functions-json.md#json_value-exception-parity-2026-09-19)

<a id="integer-array_distinct-2026-09-28"></a>

[Integer ARRAY_DISTINCT (2026-09-28)](scalar-functions-collections.md#integer-array_distinct-2026-09-28)

<a id="array-extrema-admission-experiment-2026-09-28"></a>

[Array extrema admission experiment (2026-09-28)](scalar-functions-collections.md#array-extrema-admission-experiment-2026-09-28)

<a id="double-truncate-consumer-and-nullable-workloads"></a>

[DOUBLE TRUNCATE consumer and nullable workloads](scalar-functions-integers.md#double-truncate-consumer-and-nullable-workloads)

<a id="rejected-manual-binary-exit-projection"></a>

[Rejected manual BINARY exit projection](scalar-functions-integers.md#rejected-manual-binary-exit-projection)

<a id="rejected-generated-binary-segment-projection"></a>

[Rejected generated BINARY segment projection](scalar-functions-integers.md#rejected-generated-binary-segment-projection)

<a id="map-sqljson-batch-boundaries-2026-09-19"></a>

[MAP SQL/JSON batch boundaries (2026-09-19)](scalar-functions-json.md#map-sqljson-batch-boundaries-2026-09-19)

<a id="map-scalar-callback-costs"></a>

[MAP scalar callback costs](scalar-functions-collections.md#map-scalar-callback-costs)

<a id="final-json_value-and-union-all-2026-10-22"></a>

[Final JSON_VALUE and UNION ALL (2026-10-22)](scalar-functions-json.md#final-json_value-and-union-all-2026-10-22)

<a id="exact-numeric-array-casts"></a>

[Exact numeric ARRAY casts](scalar-functions-collections.md#exact-numeric-array-casts)

<a id="standalone-collection-programs"></a>

[Standalone collection programs](scalar-functions-collections.md#standalone-collection-programs)

<a id="collection-character-casts"></a>

[Collection character casts](scalar-functions-collections.md#collection-character-casts)

<a id="fixed-binary-map-values"></a>

[Fixed BINARY map values](scalar-functions-collections.md#fixed-binary-map-values)

<a id="fixed-binary-map-keys"></a>

[Fixed BINARY map keys](scalar-functions-collections.md#fixed-binary-map-keys)

<a id="multiset-casts"></a>

[MULTISET casts](scalar-functions-collections.md#multiset-casts)

<a id="fixed-binary-multiset-elements"></a>

[Fixed BINARY MULTISET elements](scalar-functions-collections.md#fixed-binary-multiset-elements)

<a id="not-null-fixed-binary-map-leaves"></a>

[NOT NULL fixed BINARY map leaves](scalar-functions-collections.md#not-null-fixed-binary-map-leaves)

<a id="runtime-array_sort-options-2026-10-27"></a>

[Runtime ARRAY_SORT options (2026-10-27)](scalar-functions-collections.md#runtime-array_sort-options-2026-10-27)

<a id="integral-sign"></a>

[Integral SIGN](scalar-functions-integers.md#integral-sign)

<a id="integral-abs"></a>

[Integral ABS](scalar-functions-integers.md#integral-abs)

<a id="integral-unary-minus"></a>

[Integral unary minus](scalar-functions-integers.md#integral-unary-minus)

<a id="integer-floor"></a>

[Integer FLOOR](scalar-functions-integers.md#integer-floor)

<a id="integer-ceil-ceiling"></a>

[Integer CEIL / CEILING](scalar-functions-integers.md#integer-ceil-ceiling)

<a id="single-argument-integer-round"></a>

[Single-argument integer ROUND](scalar-functions-integers.md#single-argument-integer-round)

<a id="single-argument-integer-truncate"></a>

[Single-argument integer TRUNCATE](scalar-functions-integers.md#single-argument-integer-truncate)

<a id="decimal-abs"></a>

[DECIMAL ABS](scalar-functions-decimal.md#decimal-abs)

<a id="decimal-unary-minus"></a>

[DECIMAL unary minus](scalar-functions-decimal.md#decimal-unary-minus)

<a id="external-structured-collection-inputs"></a>

[External STRUCTURED collection inputs](scalar-functions-collections.md#external-structured-collection-inputs)

<a id="decimal-sign"></a>

[DECIMAL SIGN](scalar-functions-decimal.md#decimal-sign)

<a id="prepared-operation"></a>

[Prepared operation](scalar-functions-decimal.md#prepared-operation)

<a id="complete-row-source-job"></a>

[Complete row-source job](scalar-functions-decimal.md#complete-row-source-job)

<a id="validation-and-reproduction"></a>

[Validation and reproduction](scalar-functions-decimal.md#validation-and-reproduction)

<a id="fixed-binary-base64-encoding"></a>

[Fixed binary Base64 encoding](scalar-functions-strings.md#fixed-binary-base64-encoding)

<a id="from_base64"></a>

[FROM_BASE64](scalar-functions-strings.md#from_base64)

<a id="runtime-sql-trim"></a>

[Runtime SQL TRIM](scalar-functions-strings.md#runtime-sql-trim)

<a id="integer-round-with-a-literal-position"></a>

[Integer ROUND with a literal position](scalar-functions-integers.md#integer-round-with-a-literal-position)

<a id="integer-truncate-with-a-literal-position"></a>

[Integer TRUNCATE with a literal position](scalar-functions-integers.md#integer-truncate-with-a-literal-position)

<a id="decimal-to-string"></a>

[DECIMAL to STRING](scalar-functions-decimal.md#decimal-to-string)

<a id="binary-startswith"></a>

[Binary STARTSWITH](scalar-functions-strings.md#binary-startswith)

<a id="binary-endswith"></a>

[Binary ENDSWITH](scalar-functions-strings.md#binary-endswith)

<a id="binary-to-string"></a>

[Binary to STRING](scalar-functions-strings.md#binary-to-string)

<a id="complete-row-source-jobs"></a>

[Complete row-source jobs](scalar-functions-strings.md#complete-row-source-jobs)

<a id="profiling-and-validation"></a>

[Profiling and validation](scalar-functions-strings.md#profiling-and-validation)

<a id="reproduce_1"></a>

[Reproduce](scalar-functions-strings.md#reproduce_1)

<a id="modern-bounded-charvarchar-targets"></a>

[Modern bounded CHAR/VARCHAR targets](scalar-functions-strings.md#modern-bounded-charvarchar-targets)

<a id="latest-main-bounded-cast-requalification-2026-11-03"></a>

[Latest-main bounded-cast requalification (2026-11-03)](scalar-functions-strings.md#latest-main-bounded-cast-requalification-2026-11-03)

<a id="decimal-to-string-try_cast"></a>

[DECIMAL to STRING TRY_CAST](scalar-functions-decimal.md#decimal-to-string-try_cast)

<a id="string-is_alpha"></a>

[STRING IS_ALPHA](scalar-functions-strings.md#string-is_alpha)

<a id="string-is_digit"></a>

[STRING IS_DIGIT](scalar-functions-strings.md#string-is_digit)

<a id="string-is_decimal"></a>

[STRING IS_DECIMAL](scalar-functions-strings.md#string-is_decimal)

<a id="declared-not-null-classification-controls"></a>

[Declared NOT NULL classification controls](scalar-functions-strings.md#declared-not-null-classification-controls)

<a id="integer-abs-over-arithmetic"></a>

[Integer ABS over arithmetic](scalar-functions-integers.md#integer-abs-over-arithmetic)

<a id="integer-unary-minus-over-arithmetic"></a>

[Integer unary minus over arithmetic](scalar-functions-integers.md#integer-unary-minus-over-arithmetic)

<a id="integer-sign-over-arithmetic"></a>

[Integer SIGN over arithmetic](scalar-functions-integers.md#integer-sign-over-arithmetic)

<a id="integer-floor-over-arithmetic"></a>

[Integer FLOOR over arithmetic](scalar-functions-integers.md#integer-floor-over-arithmetic)

<a id="integer-ceil-over-arithmetic"></a>

[Integer CEIL over arithmetic](scalar-functions-integers.md#integer-ceil-over-arithmetic)

<a id="integer-round-over-arithmetic"></a>

[Integer ROUND over arithmetic](scalar-functions-integers.md#integer-round-over-arithmetic)

<a id="integer-truncate-over-arithmetic"></a>

[Integer TRUNCATE over arithmetic](scalar-functions-integers.md#integer-truncate-over-arithmetic)

<a id="numeric-is_alpha"></a>

[Numeric IS_ALPHA](scalar-functions-strings.md#numeric-is_alpha)

<a id="numeric-is_digit"></a>

[Numeric IS_DIGIT](scalar-functions-strings.md#numeric-is_digit)

<a id="numeric-is_decimal"></a>

[Numeric IS_DECIMAL](scalar-functions-decimal.md#numeric-is_decimal)

<a id="boolean-cast-to-character"></a>

[BOOLEAN CAST to character](scalar-functions-boolean.md#boolean-cast-to-character)

<a id="boolean-try_cast-to-character"></a>

[BOOLEAN TRY_CAST to character](scalar-functions-boolean.md#boolean-try_cast-to-character)

<a id="boolean-cast-over-logical-operands"></a>

[BOOLEAN CAST over logical operands](scalar-functions-boolean.md#boolean-cast-over-logical-operands)

<a id="boolean-try_cast-over-logical-operands"></a>

[BOOLEAN TRY_CAST over logical operands](scalar-functions-boolean.md#boolean-try_cast-over-logical-operands)

<a id="bounded-decimal-cast-to-character"></a>

[Bounded DECIMAL CAST to character](scalar-functions-decimal.md#bounded-decimal-cast-to-character)

<a id="bounded-decimal-try_cast-to-character"></a>

[Bounded DECIMAL TRY_CAST to character](scalar-functions-decimal.md#bounded-decimal-try_cast-to-character)

<a id="boolean-cast-over-integer-comparisons"></a>

[BOOLEAN CAST over integer comparisons](scalar-functions-boolean.md#boolean-cast-over-integer-comparisons)

<a id="boolean-try_cast-over-integer-comparisons"></a>

[BOOLEAN TRY_CAST over integer comparisons](scalar-functions-boolean.md#boolean-try_cast-over-integer-comparisons)

<a id="decimal-unary-cast-to-character"></a>

[DECIMAL unary CAST to character](scalar-functions-decimal.md#decimal-unary-cast-to-character)

<a id="decimal-unary-try_cast-to-character"></a>

[DECIMAL unary TRY_CAST to character](scalar-functions-decimal.md#decimal-unary-try_cast-to-character)

<a id="nullable-decimal-arithmetic-cast-to-character"></a>

[Nullable DECIMAL arithmetic CAST to character](scalar-functions-decimal.md#nullable-decimal-arithmetic-cast-to-character)

<a id="decimal-arithmetic-try_cast-to-character"></a>

[DECIMAL arithmetic TRY_CAST to character](scalar-functions-decimal.md#decimal-arithmetic-try_cast-to-character)

<a id="decimal-abs-over-arithmetic"></a>

[DECIMAL ABS over arithmetic](scalar-functions-decimal.md#decimal-abs-over-arithmetic)

<a id="decimal-negation-over-arithmetic"></a>

[DECIMAL negation over arithmetic](scalar-functions-decimal.md#decimal-negation-over-arithmetic)

<a id="decimal-sign-over-arithmetic"></a>

[DECIMAL SIGN over arithmetic](scalar-functions-decimal.md#decimal-sign-over-arithmetic)

<a id="mixed-exact-greatest"></a>

[Mixed exact GREATEST](scalar-functions-decimal.md#mixed-exact-greatest)

<a id="mixed-exact-least"></a>

[Mixed exact LEAST](scalar-functions-decimal.md#mixed-exact-least)

<a id="mixed-exact-if"></a>

[Mixed exact IF](scalar-functions-decimal.md#mixed-exact-if)

<a id="mixed-selection-latest-main-regression"></a>

[Mixed selection latest-main regression](scalar-functions-integers.md#mixed-selection-latest-main-regression)

<a id="utc-ltz-calendar-floor"></a>

[UTC LTZ calendar FLOOR](scalar-functions-temporal.md#utc-ltz-calendar-floor)

<a id="utc-ltz-calendar-ceil"></a>

[UTC LTZ calendar CEIL](scalar-functions-temporal.md#utc-ltz-calendar-ceil)

<a id="bigint-epoch-millisecond-conversion"></a>

[BIGINT epoch millisecond conversion](scalar-functions-temporal.md#bigint-epoch-millisecond-conversion)

<a id="function-allocator-provenance-and-matched-if-controls"></a>

[Function allocator provenance and matched IF controls](scalar-functions-integers.md#function-allocator-provenance-and-matched-if-controls)

<a id="bigint-epoch-second-conversion"></a>

[BIGINT epoch second conversion](scalar-functions-temporal.md#bigint-epoch-second-conversion)

<a id="retained-millisecond-controls"></a>

[Retained millisecond controls](scalar-functions-temporal.md#retained-millisecond-controls)

<a id="narrow-integer-epoch-conversion"></a>

[Narrow integer epoch conversion](scalar-functions-temporal.md#narrow-integer-epoch-conversion)

<a id="utc-ltz-fixed-unit-floor"></a>

[UTC LTZ fixed-unit FLOOR](scalar-functions-temporal.md#utc-ltz-fixed-unit-floor)

<a id="utc-ltz-fixed-unit-ceil"></a>

[UTC LTZ fixed-unit CEIL](scalar-functions-temporal.md#utc-ltz-fixed-unit-ceil)

<a id="computed-integer-epoch-conversion"></a>

[Computed integer epoch conversion](scalar-functions-temporal.md#computed-integer-epoch-conversion)

<a id="integer-round-with-a-bounded-runtime-position"></a>

[Integer ROUND with a bounded runtime position](scalar-functions-integers.md#integer-round-with-a-bounded-runtime-position)

<a id="integer-truncate-with-a-bounded-runtime-position"></a>

[Integer TRUNCATE with a bounded runtime position](scalar-functions-integers.md#integer-truncate-with-a-bounded-runtime-position)

<a id="integer-printf-with-a-literal-format"></a>

[Integer PRINTF with a literal format](scalar-functions-printf.md#integer-printf-with-a-literal-format)

<a id="integer-try_cast"></a>

[Integer TRY_CAST](scalar-functions-integers.md#integer-try_cast)

<a id="integer-boolean-printf-formats"></a>

[Integer boolean PRINTF formats](scalar-functions-printf.md#integer-boolean-printf-formats)

<a id="boolean-to-integer-try_cast"></a>

[BOOLEAN-to-integer TRY_CAST](scalar-functions-boolean.md#boolean-to-integer-try_cast)

<a id="integer-to-boolean-try_cast"></a>

[Integer-to-BOOLEAN TRY_CAST](scalar-functions-boolean.md#integer-to-boolean-try_cast)

<a id="character-consumers-of-integer-truth"></a>

[Character consumers of integer truth](scalar-functions-boolean.md#character-consumers-of-integer-truth)

<a id="decimal-to-boolean-try_cast"></a>

[DECIMAL-to-BOOLEAN TRY_CAST](scalar-functions-boolean.md#decimal-to-boolean-try_cast)

<a id="character-consumers-of-decimal-truth"></a>

[Character consumers of decimal truth](scalar-functions-boolean.md#character-consumers-of-decimal-truth)

<a id="character-consumers-of-direct-decimal-predicates"></a>

[Character consumers of direct decimal predicates](scalar-functions-boolean.md#character-consumers-of-direct-decimal-predicates)

<a id="runtime-integer-epoch-precision"></a>

[Runtime integer epoch precision](scalar-functions-temporal.md#runtime-integer-epoch-precision)

<a id="boolean-object-and-mixed-integer-printf"></a>

[Boolean-object and mixed integer PRINTF](scalar-functions-printf.md#boolean-object-and-mixed-integer-printf)

<a id="numeric-boolean-producers-for-printf"></a>

[Numeric Boolean producers for PRINTF](scalar-functions-printf.md#numeric-boolean-producers-for-printf)

<a id="length-of-primitive-ascii-printf"></a>

[Length of primitive ASCII PRINTF](scalar-functions-printf.md#length-of-primitive-ascii-printf)

<a id="comparisons-of-primitive-ascii-printf"></a>

[Comparisons of primitive ASCII PRINTF](scalar-functions-printf.md#comparisons-of-primitive-ascii-printf)

<a id="integer-text-producers-for-printf"></a>

[Integer text producers for PRINTF](scalar-functions-printf.md#integer-text-producers-for-printf)

<a id="primitive-text-upper"></a>

[Primitive text UPPER](scalar-functions-strings.md#primitive-text-upper)

<a id="primitive-text-lower"></a>

[Primitive text LOWER](scalar-functions-strings.md#primitive-text-lower)

<a id="integer-round-with-clamped-runtime-positions"></a>

[Integer ROUND with clamped runtime positions](scalar-functions-integers.md#integer-round-with-clamped-runtime-positions)

<a id="prepared-operation_1"></a>

[Prepared operation](scalar-functions-integers.md#prepared-operation_1)

<a id="complete-jobs-and-correctness"></a>

[Complete jobs and correctness](scalar-functions-integers.md#complete-jobs-and-correctness)

<a id="integer-truncate-with-clamped-runtime-positions"></a>

[Integer TRUNCATE with clamped runtime positions](scalar-functions-integers.md#integer-truncate-with-clamped-runtime-positions)

<a id="prepared-operation_2"></a>

[Prepared operation](scalar-functions-integers.md#prepared-operation_2)

<a id="complete-jobs-and-correctness_1"></a>

[Complete jobs and correctness](scalar-functions-integers.md#complete-jobs-and-correctness_1)

<a id="length-of-proven-primitive-case-results"></a>

[Length of proven primitive case results](scalar-functions-strings.md#length-of-proven-primitive-case-results)

<a id="functionality-gate"></a>

[Functionality gate](scalar-functions-strings.md#functionality-gate)

<a id="complete-jobs-and-correctness_2"></a>

[Complete jobs and correctness](scalar-functions-strings.md#complete-jobs-and-correctness_2)

<a id="utc-floor-over-integer-epochs"></a>

[UTC FLOOR over integer epochs](scalar-functions-temporal.md#utc-floor-over-integer-epochs)

<a id="utc-ceil-over-integer-epochs"></a>

[UTC CEIL over integer epochs](scalar-functions-temporal.md#utc-ceil-over-integer-epochs)

<a id="primitive-text-greatest"></a>

[Primitive-text GREATEST](scalar-functions-strings.md#primitive-text-greatest)

<a id="primitive-text-least"></a>

[Primitive-text LEAST](scalar-functions-strings.md#primitive-text-least)

<a id="shared-boolean-kernel-controls"></a>

[Shared Boolean kernel controls](scalar-functions-strings.md#shared-boolean-kernel-controls)

<a id="decimal-epoch-conversion"></a>

[DECIMAL epoch conversion](scalar-functions-temporal.md#decimal-epoch-conversion)

<a id="decimal-unary-epoch-producers"></a>

[DECIMAL unary epoch producers](scalar-functions-temporal.md#decimal-unary-epoch-producers)

<a id="decimal-from-proven-integer-text"></a>

[DECIMAL from proven integer text](scalar-functions-decimal.md#decimal-from-proven-integer-text)

<a id="default-numeric-epoch-precision"></a>

[Default numeric epoch precision](scalar-functions-temporal.md#default-numeric-epoch-precision)

<a id="numeric-date_format-calendar-correctness-2026-11-05"></a>

[Numeric DATE_FORMAT calendar correctness (2026-11-05)](scalar-functions-temporal.md#numeric-date_format-calendar-correctness-2026-11-05)

<a id="java-date_format-literal-syntax-2026-11-05"></a>

[Java DATE_FORMAT literal syntax (2026-11-05)](scalar-functions-temporal.md#java-date_format-literal-syntax-2026-11-05)

<a id="exact-utc-date_format-over-local-zoned-timestamps-2026-11-05"></a>

[Exact UTC DATE_FORMAT over local-zoned timestamps (2026-11-05)](scalar-functions-temporal.md#exact-utc-date_format-over-local-zoned-timestamps-2026-11-05)

<a id="decimal-abs-over-negative-producers-2026-11-05"></a>

[DECIMAL ABS over negative producers (2026-11-05)](scalar-functions-decimal.md#decimal-abs-over-negative-producers-2026-11-05)

<a id="decimal-negation-over-absolute-values-2026-11-05"></a>

[DECIMAL negation over absolute values (2026-11-05)](scalar-functions-decimal.md#decimal-negation-over-absolute-values-2026-11-05)

<a id="decimal-unary-arithmetic-try_cast-to-character-2026-11-05"></a>

[DECIMAL unary arithmetic TRY_CAST to character (2026-11-05)](scalar-functions-decimal.md#decimal-unary-arithmetic-try_cast-to-character-2026-11-05)

<a id="utc-date_format-over-verified-integer-epochs-2026-11-05"></a>

[UTC DATE_FORMAT over verified integer epochs (2026-11-05)](scalar-functions-temporal.md#utc-date_format-over-verified-integer-epochs-2026-11-05)

<a id="decimal-sign-over-verified-unary-producers-2026-11-05"></a>

[DECIMAL SIGN over verified unary producers (2026-11-05)](scalar-functions-decimal.md#decimal-sign-over-verified-unary-producers-2026-11-05)

<a id="utc-date_format-over-verified-decimal-epochs-2026-11-05"></a>

[UTC DATE_FORMAT over verified DECIMAL epochs (2026-11-05)](scalar-functions-temporal.md#utc-date_format-over-verified-decimal-epochs-2026-11-05)

<a id="utc-floor-over-verified-decimal-epochs-2026-11-05"></a>

[UTC FLOOR over verified DECIMAL epochs (2026-11-05)](scalar-functions-temporal.md#utc-floor-over-verified-decimal-epochs-2026-11-05)

<a id="utc-ceil-over-verified-decimal-epochs-2026-11-06"></a>

[UTC CEIL over verified DECIMAL epochs (2026-11-06)](scalar-functions-temporal.md#utc-ceil-over-verified-decimal-epochs-2026-11-06)

<a id="flat-scalar-json_array-2026-11-06"></a>

[Flat scalar JSON_ARRAY (2026-11-06)](scalar-functions-json.md#flat-scalar-json_array-2026-11-06)

<a id="definite-json_query-2026-11-06"></a>

[Definite JSON_QUERY (2026-11-06)](scalar-functions-json.md#definite-json_query-2026-11-06)

<a id="shared-json-reader-history-2026-11-06"></a>

[Shared JSON reader history (2026-11-06)](scalar-functions-json.md#shared-json-reader-history-2026-11-06)

<a id="arrayrow-json_string-2026-11-06"></a>

[ARRAY/ROW JSON_STRING (2026-11-06)](scalar-functions-json.md#arrayrow-json_string-2026-11-06)

<a id="byte-preserving-concat"></a>

[Byte-preserving CONCAT](scalar-functions-strings.md#byte-preserving-concat)

<a id="byte-preserving-concat_ws"></a>

[Byte-preserving CONCAT_WS](scalar-functions-strings.md#byte-preserving-concat_ws)

<a id="byte-preserving-digest-functions"></a>

[Byte-preserving digest functions](scalar-functions-strings.md#byte-preserving-digest-functions)

<a id="byte-preserving-to_base64"></a>

[Byte-preserving TO_BASE64](scalar-functions-strings.md#byte-preserving-to_base64)

<a id="byte-preserving-ascii"></a>

[Byte-preserving ASCII](scalar-functions-strings.md#byte-preserving-ascii)

<a id="literal-width-sha2-over-original-bytes"></a>

[Literal-width SHA2 over original bytes](scalar-functions-strings.md#literal-width-sha2-over-original-bytes)

<a id="byte-backed-strings-through-a-streaming-watermark"></a>

[Byte-backed strings through a streaming watermark](scalar-functions-strings.md#byte-backed-strings-through-a-streaming-watermark)

<a id="on-demand-utf-8-validation"></a>

[On-demand UTF-8 validation](scalar-functions-strings.md#on-demand-utf-8-validation)
