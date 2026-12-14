# Temporal functions

**Status: partial.** All Flink 2.2.1 temporal scalar families have expression implementations.
Timestamp results retain Flink's complete range. Pattern time functions still require the
unsupported `MATCH_RECOGNIZE` operator.

## DATE comparisons

`=`, `<>`, `<`, `<=`, `>` and `>=` between direct DATE columns and/or DATE literals
use the existing DataFusion comparison expressions over Arrow Date32 days. This
avoids generated JVM evaluators for simple date-range predicates in admitted
columnar pipelines. NULLs preserve SQL three-valued logic; no timezone conversion
or calendar arithmetic is introduced. Computed/cast temporal operands, mixed
temporal types, timestamp/time comparisons and null-safe distinctness retain
their existing generated-evaluation rules. This does not independently qualify
a cheap batch Calc pipeline for native admission.

The batch SQL control covers NULL pairs, reversed literals, pre-epoch dates,
leap days and calendar boundaries. A separate internal-DATE source exercises
signed-day extremes without passing through a text parser. The [TPC-H focused
comparison](../benchmarks/results/tpch-date-comparison-20261110.json) retains
remaining complete-job regressions rather than claiming that removal of callbacks
alone makes every query faster.

## Function inventory

| Functions | Execution and admission |
|---|---|
| `CURRENT_DATE`, `CURRENT_TIME`, `CURRENT_TIMESTAMP`, `LOCALTIME`, `LOCALTIMESTAMP`, `NOW()`, `CURRENT_ROW_TIMESTAMP()` | Rust clock functions; sampled during each batch evaluation, using the session zone for local fields. These nondeterministic functions are admitted by default. |
| `PROCTIME()`, internal `PROCTIME_MATERIALIZE` | Direct native calls and verified simple COALESCE selections use the Rust execution-time clock. Inside Flink-generated scalar or complete-Calc expressions, materialization reads the owning task's live processing-time service, bound at open and cleared at close. CASE/COALESCE input branches preserve their timestamp precision; materialized values follow Flink's millisecond clock and declared casts. See [generated processing time](calc-filter.md#generated-processing-time). |
| `EXTRACT`, `YEAR`, `QUARTER`, `MONTH`, `WEEK`, `DAYOFYEAR`, `DAYOFMONTH`, `DAYOFWEEK`, `HOUR`, `MINUTE`, `SECOND` | All forms Flink accepts for DATE, TIME, TIMESTAMP, TIMESTAMP_LTZ and intervals. DATE/plain-TIMESTAMP calendar fields and HOUR/MINUTE/SECOND over DATE, plain TIMESTAMP and TIME execute in Rust, preserving Java signed arithmetic. LTZ extraction uses the planning JDK's offset history for fixed, historical and verified recurring zones. Interval fields and unverified wrappers remain generated. |
| `TO_DATE(text)`, `TO_DATE(text, format)` | One-argument parsing and verified numeric formatted dates after the Gregorian cutover run in Rust. Other rows use Flink with its original NULL, leniency and failure behavior. |
| `TO_TIMESTAMP(text[, format])` | The Rust path accepts complete numeric dates and times for the verified default and explicit layouts, including dynamic format columns selecting those layouts. It preserves SMART calendar resolution and truncates to milliseconds. Remaining inputs and layouts use Flink parsing. |
| `TO_TIMESTAMP_LTZ` | Direct/literal integer epoch seconds or milliseconds with literal precision 0 or 3 execute in Rust. Ordinary Calc also admits verified CASE precision trees whose results are 0, 3 or NULL. TINYINT/SMALLINT/INT widen losslessly to BIGINT first. Verified integer arithmetic, widening and rounding trees also execute in Rust; widening happens after the computed integer result. Direct/literal DECIMAL epochs and verified alternating ABS/negation and same-scale-widening producers with literal precision 0/3 also execute in Rust in ordinary Calc, with the distinct released DECIMAL truncation/wrap contract below. On Flink 2.2 the string overloads also parse verified numeric layouts and fixed explicit offsets in Rust. Format-derived precision preserves up to nine fractional digits. Unverified precision, epoch producers, string layouts and regional parsing zones retain Flink evaluation. On Flink 2.2, omitted numeric precision uses the same verified integer/DECIMAL producer proofs with default precision 3. Flink 1.18 rejects this single-argument signature. Existing UNNEST coverage is unchanged. Released Flink validates explicit numeric precision (0 or 3). |
| `DATE_FORMAT`, `UNIX_TIMESTAMP(text[, format])`, `CONVERT_TZ` | Plain TIMESTAMP DATE_FORMAT uses Rust for verified literal and runtime numeric patterns. UTC UNIX_TIMESTAMP and fixed-zone CONVERT_TZ use Rust for verified numeric inputs after the Gregorian cutover. Other inputs use the released evaluator. Numeric DATE_FORMAT runs with Java year-of-era and proleptic Gregorian semantics across the full signed-millisecond range, including BCE and extended years. Its translator honors Java quoted literals and doubled quotes, including literal percent escaping, and prints 1–9 fraction digits without rounding. Optional sections, reserved/invalid syntax, patterns containing UTF-16 surrogate units and other unsupported patterns retain generated Flink evaluation. |
| `FROM_UNIXTIME` | Constant numeric formats with verified session-zone rules and runtime numeric formats in fixed-offset sessions execute in Rust. See the exact subset below. |
| `UNIX_TIMESTAMP()` | Rust current Unix-seconds clock. |
| `TIMESTAMPADD`, `TIMESTAMPDIFF` | Planner rewrites can use native interval arithmetic and comparisons. Verified runtime MONTH/DAY addition, MONTH difference and LTZ SECOND difference have no generated children; other rewrites retain their existing expression admission. Month-end and precision rules follow Flink. |
| `FLOOR(timepoint TO unit)`, `CEIL`, `CEILING` | DATE/plain-TIMESTAMP MONTH/YEAR and plain TIMESTAMP DAY/HOUR/MINUTE/SECOND/MILLISECOND use Rust kernels. LTZ rounding admits DAY through MILLENNIUM for the released units listed below, along with MINUTE/SECOND/MILLISECOND on 2.2. Fixed and verified regional zones use the planning JDK's offset at the input instant. The faster zero-offset paths remain specialized. Released 1.18 retains its code-generation failure for the three sub-hour LTZ units. |
| Temporal `CAST`, date/time/timestamp/interval literals, interval arithmetic, temporal comparisons, `OVERLAPS` | Timestamp +/- day-time/year-month intervals, DATE +/- month intervals and verified day literals, and TIME +/- day-time intervals execute in Rust. Timestamp results preserve nanoseconds. Matching temporal GREATEST/LEAST operands use native null-propagating comparisons. OVERLAPS can rewrite to native comparisons, including the verified runtime plain-timestamp/day-time-interval form. Complete numeric text casts to DATE, TIME, TIMESTAMP and UTC TIMESTAMP_LTZ use verified Rust paths. Plain timestamps and UTC TIMESTAMP_LTZ can render an unbounded STRING using the released Flink precision rules. Noncanonical inputs and unverified casts use Flink evaluation. Other comparisons and interval computations retain their existing expression admission. |
| `CURRENT_WATERMARK(time_attribute)` | Calc projections and predicates read the last watermark received by that operator; NULL before its first watermark. Join/UNNEST residuals without a Calc watermark context fall back. |
| `SOURCE_WATERMARK()` | Source declaration, not a scalar calculation. Existing DataStream/source watermarks are forwarded into the native pipeline. Native connector scan admission is unchanged. |
| `TUMBLE`, `HOP`, `CUMULATE`, `SESSION` | Native window implementations with released-Flink calendar conversion for regional LTZ zones and nonaligned fixed offsets; existing shape/changelog restrictions remain. See [window aggregate](window-aggregate.md) and [windowing TVF](window-aggregate.md#windowing-tvf-window-assignment). |
| `TUMBLE_START`, `TUMBLE_END`, `TUMBLE_ROWTIME`, `TUMBLE_PROCTIME`; corresponding `HOP_*` and `SESSION_*` helpers | Existing legacy window properties; see [window aggregate](window-aggregate.md). |
| `MATCH_ROWTIME`, `MATCH_PROCTIME` | Fall back with [MATCH_RECOGNIZE](unsupported.md). A scalar implementation cannot supply pattern-match context. |

Flink still rejects invalid signatures, invalid units and expressions outside their SQL context.
The inventory describes Flink's functions, not extra overloads supplied by other SQL dialects.

`DATE_FORMAT` also uses the exact numeric renderer for a direct TIMESTAMP_LTZ input column or
verified total integer/DECIMAL `TO_TIMESTAMP_LTZ` producer in ordinary Calc when the session zone
normalizes to a fixed zero offset. UTC, UTC aliases and
zero-offset sessions therefore preserve the full millisecond range and Java year-of-era without
a JVM evaluator or a timezone database conversion. This admits only the genuine released builtin
and supported literal numeric patterns, including quoted literals. The integer epoch proof keeps
resolved widths, original-unit bounds and NULLs through admitted arithmetic/rounding producers,
literal precision 0/3, verified runtime INT CASE precision 0/3/NULL, and the released 2.2 default
precision. Verified DECIMAL fields/literals, total ABS/negation chains and same-scale widening
also compose the renderer at literal precision 0/3 or the released 2.2 default. They retain
DECIMAL truncation, signed-long wrapping, wrapped seconds multiplication and final-millisecond
bounds rather than the integer original-unit check. No runtime kernel or JNI contract changes.
See the [DECIMAL composition qualification](../benchmarks/scalar-functions.md#utc-date_format-over-verified-decimal-epochs-2026-11-05).
Flink 1.18 still rejects that single-argument epoch signature. The same numeric patterns and
timestamp producers also run in Rust for fixed nonzero offsets and regional zones whose
`java.time.ZoneRules` history can be encoded. Historical offsets include local mean time before
1900. Recurring rules repeat on the Gregorian 400-year cycle. Offsets shift calendar days and
time of day independently so signed millisecond endpoints format without timestamp overflow.
Other derived timestamp producers, runtime DECIMAL precision, dynamic or unsupported patterns
and existing UNNEST contexts retain their generated routes. The explicit incompatible LTZ
formatter remains unchanged.

DATE `HOUR(d)`/`MINUTE(d)`/`SECOND(d)` and their EXTRACT aliases follow released Flink's physical-integer
arithmetic: `(epochDays % 86400000) / 3600000` for HOUR and
`(epochDays % 3600000) / 60000` for MINUTE, and `(epochDays % 60000) / 1000` for SECOND,
with signed remainder and truncation
towards zero. This can be nonzero for large internal DATE values; interpreting every DATE
as midnight would produce different results. The Arrow kernel preserves NULLs, sliced
offsets and empty batches without introducing a JVM callback. Runtime regression sources
carry internal DATE integers directly so the full signed range reaches SQL evaluation.
For example DATE '2024-01-31' produces SECOND 19 and DATE '0001-01-01' produces
MINUTE -11 and SECOND -59. These match both supported released Flink lines rather
than an assumed SQL-midnight interpretation.
The [correctness record](../benchmarks/results/date-clock-extraction-2026-11-02.json)
retains twelve failing before-fix assertions and twelve passing final SQL invocations across
Flink 1.18.1/2.2.1 and JDK 11/17, plus the unchanged released extraction oracle and 886
passing Rust core tests. This repairs existing native results; it is not an acceleration claim.

## Native BIGINT epoch milliseconds

`TO_TIMESTAMP_LTZ(n,3)` for a direct BIGINT column or literal reuses the existing epoch
millisecond kernel in ordinary Calc expressions. The conversion does not depend on the
session zone. Both supported released Flink lines return NULL outside the inclusive physical
millisecond range `[-62167219200000,253402300799999]`; the kernel preserves these exact
bounds, NULL inputs and declared TIMESTAMP_LTZ(3) output. It does not reinterpret them as
an assumed year-1-to-year-9999 proleptic range or wrap an invalid long into a valid timestamp.

The two-component Arrow timestamp shares the input's immutable millisecond buffer, creates
zero nanoseconds and keeps combined input/range validity on the parent. Non-null component
children remain consistent with the existing schema, including sliced inputs and empty
batches. No input bytes are modified and the output owns its retained Arrow buffer reference.
This removes temporary value vectors and their copies without changing JNI or timestamp
transport. The verified computed-integer subset below also uses this kernel. Unverified
producers, non-integer numeric types and runtime/other precisions keep their existing routes.
No production switch is added.

The [qualification](../benchmarks/scalar-functions.md#bigint-epoch-millisecond-conversion)
retains stock/actual-previous/native measurements, the initial slower pilot, profiling and
allocation evidence, and complete jobs with both transposes. Broader conversion work stays
in [#503](https://github.com/datafusion-contrib/StreamFusion/issues/503).

`TO_TIMESTAMP_LTZ(n,0)` also accepts direct BIGINT columns/literals. It checks the original
seconds against the inclusive released range `[-62167219200,253402300799]` before scaling
to milliseconds. In particular, an invalid long must not wrap into the timestamp range
when multiplied by 1000. It uses the same parent validity/two-component representation,
with a new immutable millisecond buffer and zero sub-millisecond nanos. Session zones do
not affect the numeric conversion. The admission does not extend computed UNNEST inputs,
numeric precision or the string/format overloads.

Direct TINYINT/SMALLINT/INT columns and literals also use these kernels for precision
0 and 3. A lossless signed Arrow cast supplies the existing BIGINT input contract;
there is no narrowing or floating conversion, and all such values fit both released
epoch ranges. Output remains TIMESTAMP_LTZ(3), with input NULLs retained. Both Flink
lines widen these inputs before applying their long-based timestamp conversion.
This direct-input extension leaves existing UNNEST admission unchanged; the additional
ordinary-Calc computed subset is specified below.
The BIGINT buffer-sharing and overflow-bound rules above remain unchanged.
The [narrow-integer qualification](../benchmarks/scalar-functions.md#narrow-integer-epoch-conversion)
records bulk function gains alongside slower tiny batches and complete jobs.

## Native DECIMAL epochs

In ordinary Calc, the genuine built-in `TO_TIMESTAMP_LTZ(d,0)` / `(d,3)` accepts
verified direct DECIMAL columns and literals, including precisions 1-38 and all
valid scales. The result remains TIMESTAMP_LTZ(3), independent of the session zone;
input NULLs propagate and filtered empty batches do not evaluate projections.

Released Flink 1.18.1 and 2.2.1 truncate the decimal toward zero, convert the
integral result using `BigDecimal.longValue()` (low signed 64 bits), then multiply
seconds by 1,000 with signed wrapping. Only the resulting milliseconds are tested
against `[-62167219200000,253402300799999]`; an out-of-range result is NULL. This
intentionally differs from the integer-seconds overload's original-unit check.
For example, DECIMAL value `18446744073709551617` at precision 0 wraps to one
second after the epoch; rejecting the original decimal magnitude would be wrong.
Negative fractional seconds truncate toward zero, rather than retaining a fraction.

Arrow unary truncates the coefficient directly into a millisecond buffer, using
64-bit division for compact DECIMAL and 128-bit division when required. The existing
epoch kernel builds the timestamp components and strict range/NULL validity without
introducing a different temporal representation or a JVM callback. Ordinary Calc also
accepts verified alternating chains of DECIMAL `ABS` and unary minus, and lossless
widening that keeps the scale. These children cannot overflow their resolved DECIMAL domain or
fail, so native evaluation preserves lazy and empty-batch behavior.
arithmetic, scale-changing/narrowing casts, runtime precision, UNNEST and surrounding
unverified consumers keep their preceding generated paths. A catalog function with the same name cannot acquire this
builtin proof. Other numeric overloads are not implied by this admission.
The [independent release qualification](../benchmarks/scalar-functions.md#decimal-epoch-conversion)
retains actual preceding controls, tiny/full-job losses and exact artifacts.
The separate [unary producer qualification](../benchmarks/scalar-functions.md#decimal-unary-epoch-producers)
records the bounded admission extension and its exact preceding encoder.

## Default numeric epoch precision on Flink 2.2

Released Flink 2.2 also accepts `TO_TIMESTAMP_LTZ(n)` and `TO_TIMESTAMP_LTZ(d)`.
These genuine built-in overloads delegate to precision 3, so ordinary Calc uses
the same integer/DECIMAL millisecond kernels and producer proofs described above.
The result is TIMESTAMP_LTZ(3). Integer inputs retain their resolved width and
millisecond range check; DECIMAL inputs retain truncation toward zero, low-signed-
64-bit wrapping and the final millisecond range check. NULLs, regional display,
lazy consumers and empty batches retain the same contracts. Verified integer
epochs can also feed the existing UTC FLOOR/CEIL proof.

Unverified numeric producers, floating inputs, text overloads and UNNEST keep
their previous routes. A same-named catalog function cannot acquire this built-in
proof. Flink 1.18 rejects the single-argument signature during SQL validation;
StreamFusion preserves that rejection rather than adding a new SQL overload.
The [separate release qualification](../benchmarks/scalar-functions.md#default-numeric-epoch-precision)
retains current native SQL evidence, the actual preceding evaluator, complete-job/tiny
losses and exact source/runtime provenance.

## Native computed integer epochs

Ordinary Calc also accepts verified integer trees as the first operand of
`TO_TIMESTAMP_LTZ(...,0)` or `(...,3)`: integer addition/subtraction/multiplication,
lossless widening, identity FLOOR/CEIL/ROUND, verified literal-position ROUND/TRUNCATE
(-38 through 38 or NULL), and bounded runtime-position ROUND/TRUNCATE. The latter accepts only
total CASE and verified GREATEST/LEAST clamp trees proven in that same range or NULL;
see the [ROUND contract](calc-filter.md#integer-round-with-a-bounded-runtime-position) and
[INT/BIGINT TRUNCATE subset](calc-filter.md#integer-truncate-with-a-bounded-runtime-position).
Every child must satisfy the same
recursive proof. Division, remainder, narrowing, unknown/stateful producers and other
signatures keep their existing correct evaluator. UNNEST admission is unchanged.

The integer child executes at its resolved width before any widening for the BIGINT
epoch kernel. This retains narrow and signed-long overflow, rounding NULLs and the
released epoch bounds. For example, an overflowing INT addition must wrap as an INT
before conversion; it must not become a wider addition. Existing millisecond/second
kernels retain their parent validity, range checks and timestamp schema. Session zones
do not affect the numeric conversion. LTZ extraction applies the session offset after
that conversion.

Epoch conversion itself reuses the existing kernels and verified integer proof without
a new switch, JNI bridge or transport. The
[computed-epoch qualification](../benchmarks/scalar-functions.md#computed-integer-epoch-conversion)
retains prepared stock/actual-previous/native controls and conversion-inclusive jobs.

## Native bounded runtime epoch precision

Ordinary Calc admits a runtime INT precision CASE when every result is a literal 0, 3 or
NULL, recursively through nested CASE branches. Conditions use the verified total BOOLEAN
proof: direct inputs/literals, logical/NULL wrappers and admitted integer comparisons.
The epoch operand uses the same verified integer proof as constant-precision conversion.
For example:

```sql
SELECT TO_TIMESTAMP_LTZ(n, CASE WHEN n < 0 THEN 0 ELSE 3 END) FROM src;
```

The native batch epoch kernel reads the verified CASE conditions and precision branches
directly while constructing one timestamp column. Scalar precision leaves use packed Arrow
masks, preserving the first true condition and treating NULL conditions as false. Nested
precision branches use the existing integer selector; millisecond-or-NULL literal branches
share the immutable millisecond buffer and change only parent validity. It preserves NULL precision,
NULL epochs, inclusive original-unit bounds, resolved integer overflow and the released
TIMESTAMP_LTZ(3) result. Conditions and epoch trees cannot fail or mutate state, so eager
precision-branch evaluation introduces no observable operand-evaluation effects. Existing NULL-aware
timestamp consumers retain parent validity and declared schemas. Numeric epoch conversion
is independent of the session zone; its downstream extraction/formatting retains its own
admission rules.

Arbitrary precision columns, unverified/computed precision results, invalid literal leaves,
fallible conditions or epoch operands, unknown/stateful functions and UNNEST keep their
preceding routes. This bounded proof does not change the accepted ROUND/TRUNCATE position
range. There is no new JNI contract or configuration switch.
The [runtime-precision measurements](../benchmarks/scalar-functions.md#runtime-integer-epoch-precision)
retain stock/actual-previous/native controls, development stages and complete jobs.

## Native UTC LTZ calendar rounding

FLOOR/CEIL to MONTH/YEAR over a direct LTZ input or literal reuses the plain-timestamp calendar
kernel when the configured session zone normalizes to the fixed UTC offset. This includes
UTC, Z and fixed zero-offset aliases; a regional zone with a current/raw offset of zero
does not qualify. Released Flink adds/subtracts no offset in these zones and uses the same
Julian-date arithmetic, including signed millisecond division, int overflow and the Gregorian
cutover. Output fractions are zero and the declared SQL precision is retained.

Other LTZ rounding uses the shared zone-aware path below. Fixed-unit zero-offset rounding
has its own specialized kernels.
In particular, fixed-unit LTZ CEIL has different submillisecond/overflow behavior from plain
TIMESTAMP CEIL, so the plain kernel is not a blanket replacement. Calendar admission adds
no new native kernel, JNI bridge or switch. The separate
[FLOOR](../benchmarks/scalar-functions.md#utc-ltz-calendar-floor) and
[CEIL](../benchmarks/scalar-functions.md#utc-ltz-calendar-ceil) qualifications record
stock/actual-previous/native timings and complete jobs with both transposes.

## Native UTC LTZ fixed-unit FLOOR

Direct/literal LTZ FLOOR reuses the existing plain-TIMESTAMP fixed-width kernel when
the configured zone normalizes to fixed UTC. DAY/HOUR qualify on both released Flink
lines; MINUTE/SECOND/MILLISECOND qualify only on 2.2. Released 1.18 generates invalid
Java casts for these three smaller LTZ units, so they keep the existing code-generation
failure through Flink fallback. A version capability preserves that released behavior;
it is not a runtime option.

With zero offset, Flink floors the signed millisecond field using Java remainder and
wrapping subtraction, and resets fractional nanoseconds to zero even for MILLISECOND.
The existing Rust kernel has the same floor behavior, including full signed-long
extrema; timestamp schema, declared precision and NULLs are unchanged. The extension
adds no new SQL kernel, JNI contract or transport. Fixed widths above one millisecond map
the internal millisecond buffer with Arrow unary and reuse the parent's sliced validity;
result fractions are zero. Other fixed-width paths use capacity-sized timestamp component
buffers instead of collecting and splitting a temporary vector. Arithmetic and validity
semantics are unchanged. Other supported LTZ operands use the zone-aware path below.
LTZ CEIL ignores fractional nanos
and uses different overflow arithmetic from plain TIMESTAMP CEIL; its separate kernel
below preserves those rules.
The [fixed-unit FLOOR qualification](../benchmarks/scalar-functions.md#utc-ltz-fixed-unit-floor)
retains bulk improvements, slower tiny controls and conversion-inclusive complete jobs.

## Native UTC LTZ fixed-unit CEIL

Direct/literal LTZ CEIL in a fixed-zero session zone uses a dedicated Rust kernel for
DAY/HOUR on both releases and MINUTE/SECOND/MILLISECOND on 2.2. The same source, zone
and released-version safeguards as fixed-unit FLOOR apply. Computed operands outside the verified integer CEIL epoch subset below, nonzero/
regional zones and other units retain their existing evaluation routes.

The kernel follows released `DateTimeUtils.timestampCeil`: take the original signed
millisecond remainder, subtract it, then add the width only for a positive remainder.
Subtraction/addition wrap as Java long arithmetic. Fractional nanos are discarded for
all admitted units, including MILLISECOND; an input millisecond of -1 with positive
fractional nanos still produces -1 milliseconds at that unit. With width 1, Long.MAX_VALUE
stays Long.MAX_VALUE. These differ from plain TIMESTAMP CEIL, whose original kernel is
unchanged. Output fractions are zero, input NULLs are retained and SQL precision stays
unchanged.

The UDF accepts the existing component and primitive Arrow timestamp inputs without
coercing primitives into ordinary ROW values. Scalar broadcasts, slices and empty arrays
use the existing timestamp helpers and return the normal component timestamp schema.
No JNI, transport, dependency or configuration switch changes.
The [fixed-unit CEIL qualification](../benchmarks/scalar-functions.md#utc-ltz-fixed-unit-ceil)
records bulk improvements and the slower tiny/complete-job controls.

## Native UTC FLOOR over integer epochs

In ordinary Calc, UTC LTZ FLOOR also accepts genuine built-in `TO_TIMESTAMP_LTZ` calls
whose integer operand satisfies the existing total integer producer proof. Precision must
be literal 0/3 or satisfy the separate runtime CASE proof for 0/3/NULL. Supported units
are YEAR/MONTH/DAY/HOUR on both releases and MINUTE/SECOND/MILLISECOND on 2.2. For example:

```sql
SELECT FLOOR(TO_TIMESTAMP_LTZ(n, 3) TO DAY) FROM src;
```

The existing integer, epoch and rounding kernels compose without a JVM callback.
Integer computation retains its resolved width before widening, epoch bounds are checked
in the original unit, NULL epoch/precision produces NULL, and the result keeps the declared
LTZ precision. Built-in identity is checked against each released planner API; a catalog
UDF named TO_TIMESTAMP_LTZ cannot acquire this proof. The zero-offset zone restriction
uses normalized rules, so a regional zone whose current offset happens to be zero is
insufficient. Fixed-unit rounding maps internal milliseconds and reuses parent validity;
remaining paths use the capacity-sized timestamp builder, avoiding a temporary vector
and repeated result-buffer growth. The arithmetic, JNI boundary,
timestamp transport and configuration remain unchanged.

The epoch conversion retains its separate admission checks for arbitrary or invalid precision,
narrowing, division/remainder and unknown or stateful producers. The zone-aware rounding path
also accepts the admitted epoch outputs. Lazy failing branches and empty batches keep their
existing semantics. The [qualification](../benchmarks/scalar-functions.md#utc-floor-over-integer-epochs)
records stock/actual-previous/native results and conversion-inclusive complete jobs.

## Native UTC FLOOR over DECIMAL epochs

Ordinary Calc FLOOR composes the existing exact epoch and rounding kernels for genuine
DECIMAL `TO_TIMESTAMP_LTZ` calls in session zones normalized to a fixed zero offset.
Direct fields/literals, total ABS/negation chains and same-scale widening qualify at
literal precision 0/3 or Flink 2.2's default precision. The decimal conversion retains
truncation toward zero, low signed-long and seconds-multiplication wrapping, and the final
millisecond bounds. YEAR/MONTH retain Flink's signed division and Julian/Gregorian calendar
rules; DAY/HOUR and 2.2's MINUTE/SECOND/MILLISECOND retain exact fixed-unit rounding.
NULLs, declared output precision, basic consumers and lazy/empty batches remain unchanged.

Flink 1.18 retains its absent default-precision signature and sub-hour code-generation
failures. Runtime DECIMAL precision, binary arithmetic, narrowing/rescaling, unknown or
fallible producers, regional/nonzero zones, unsupported units and UNNEST retain their
preceding routes. DECIMAL epoch CEIL/CEILING has its own qualification below. The
[independent qualification](../benchmarks/scalar-functions.md#utc-floor-over-verified-decimal-epochs-2026-11-05)
records complete parity and the stock/previous/native release timings.

## Native UTC CEIL over DECIMAL epochs

CEIL/CEILING composes the same verified total DECIMAL epoch producers as FLOOR in
ordinary Calc and fixed zero-offset session zones. The producer must be the genuine
built-in conversion over a direct field/literal, total ABS/negation chain or same-scale
precision widening. Precision is literal 0/3 or the released Flink 2.2 default.
YEAR/MONTH/DAY/HOUR qualify on both releases; MINUTE/SECOND/MILLISECOND are 2.2-only.

DECIMAL conversion first truncates toward zero, wraps the signed long and seconds
multiplication, then checks the final milliseconds. Every admitted non-NULL timestamp
therefore has zero fractional nanos and milliseconds in
`[-62167219200000,253402300799999]`. The existing calendar kernel preserves Flink's
signed-day and Julian/Gregorian rules. For fixed units, the existing bounded-epoch CEIL
kernel agrees with released LTZ rounding: adding at most one DAY cannot overflow long,
and there is no fractional component to discard. General LTZ columns/literals keep
their dedicated remainder/overflow kernel.

Runtime DECIMAL precision, arithmetic/narrowing/rescaling, unknown/fallible producers,
other zones/units and UNNEST keep their preceding routes. The absent 1.18 default
signature and sub-hour initialization failures are unchanged. The implementation adds
no Rust opcode, JNI boundary or configuration switch. The
[independent qualification](../benchmarks/scalar-functions.md#utc-ceil-over-verified-decimal-epochs-2026-11-06)
records complete parity and release stock/previous/native timings.

## Native UTC CEIL over integer epochs

CEIL/CEILING accepts the same total built-in integer epoch producers, precision proof,
fixed-zero zones and released units as FLOOR. MONTH/YEAR uses the existing calendar
rounding kernel. Fixed-unit rounding reuses the optimized plain-timestamp CEIL path:
numeric epoch conversion produces zero nanoseconds and either NULL or milliseconds in
`[-62167219200000,253402300799999]`. Adding at most DAY minus one cannot overflow a long,
so both released CEIL formulas produce the same result on every admitted non-NULL value.
The native epoch kernel checks the original seconds/milliseconds before conversion.

This proof does not apply to general LTZ columns/literals, whose fractional and full-long
overflow rules use the dedicated signed-remainder kernel. Precision and producer admission
for epoch conversion remain separate. UNNEST admission is unchanged. Native timestamps retain declared precision, parent validity and
zero result fractions, including a rounded result beyond the epoch parser's input bounds.
Profiling the first candidate found per-row timestamp/validity rebuilding slower than
stock on one prepared bulk control. Fixed component widths above one millisecond now
use Arrow unary on milliseconds and reuse the parent bitmap; wrapped arithmetic applies
even to masked payloads, and millisecond CEIL retains its fraction-aware path. There
is no new opcode, JNI contract, transport or option. The
[independent qualification](../benchmarks/scalar-functions.md#utc-ceil-over-integer-epochs)
retains actual previous controls, both aliases and all slower tiny/complete-job results.

## Native FROM_UNIXTIME

The default format and literal formats composed of `yyyy`, `MM`, `dd`, `HH`, `mm`, `ss`,
punctuation and quoted literals execute in Rust for integer epoch seconds with verified
fixed or regional TimeZone rules. This includes `yyyyMMddHHmm`, Unicode literals and doubled apostrophes.
The format is compiled once when constructing the expression; evaluation registers no JVM
callback and performs no Arrow/JVM handoff for formatting.

The native calendar reproduces Java's Julian/Gregorian cutover in October 1582, year-of-era
formatting before year 1, and the full BIGINT input range. Seconds-to-milliseconds conversion
wraps like Java long arithmetic; adding the zone offset retains the calendar's wider range.
NULL seconds produce NULL, including when the format is empty.

Runtime format columns use the same numeric formatting in fixed-offset sessions and compile
each distinct pattern once per batch. The worker must use a Gregorian calendar and ASCII
digits. Unsupported or invalid patterns and runtime patterns in regional sessions use Flink
evaluation. Constant patterns in verified regions use the planning JDK's zone rules and
formatter locale. Supported native formatting can feed
an outer host temporal evaluator without moving formatting itself back across the bridge.
The [release comparison](../benchmarks/native-sql-updates-2026-12-13.md#complete-streaming-jobs)
measures the runtime-format path with a row source and row sink.

## Exact evaluation and expression fusion

Temporal functions outside the native subsets use Flink 2.2.1's expression generator, compiled once when the native Calc is
planned. The generated evaluator travels in the existing serializable scalar-function binding,
opens on the task manager, and receives argument columns through the existing batched JVM upcall.
Native operators continue to exchange Arrow batches. No additional row/Arrow operators are inserted.
The relational node supplies the session zone and cast settings, including in filters and join residuals.

Adjacent temporal calls are fused into one generated evaluator. For example,
`DATE_FORMAT(TO_TIMESTAMP(text), pattern)` parses and formats inside one upcall, with only the
strings crossing the bridge. This preserves Flink's wider intermediate date range and avoids
marshalling an intermediate timestamp. Calendar arithmetic, fractions, NULLs, invalid patterns,
and DST rules follow the running Flink/JDK implementation.

The existing `DATE_FORMAT` and `EXTRACT` `allowIncompatible` options still select their limited
Rust LTZ fast paths when the exact kernels cannot be used. Dynamic patterns and unverified
units retain their function-specific Flink paths.

TIME columns use Arrow millisecond storage even for a declared `TIME(0)`, because Flink's internal
TIME values can retain milliseconds. This prevents precision loss during expression evaluation.

## Timestamp range

TIMESTAMP and TIMESTAMP_LTZ columns retain Flink's signed epoch milliseconds and nanoseconds within
the millisecond in separate Arrow buffers. Timestamp-producing expressions, literals and rounding
run by default across Flink's supported range, including years 0001 and 9999. The former
`TIMESTAMP_RANGE.allowIncompatible` option is no longer needed and has no effect.

Declared precision does not discard fractions already present in a runtime TimestampData value.
Event-time operations read milliseconds, while comparisons, expression results and payloads retain
both components. Other function-specific gates still apply. Pattern matching remains tracked in
[issue #78](https://github.com/datafusion-contrib/StreamFusion/issues/78).

## Validation and performance

Parity tests cover dynamic patterns and zones, NULLs and errors, pre-epoch fractions, leap days,
month ends, DST gaps/overlaps, temporal casts and intervals, filters, join predicates, grouping,
computed rowtime windows, and watermark timing. Expanded-year tests cover fused string/numeric
results and full-range timestamp outputs, grouping keys and window boundaries. Clock tests check execution-time
bounds rather than equality between two runs.

Regression tests also cover temporal admission alongside TRIM and JSON option symbols, text-field
DATE_FORMAT patterns through the upcall, and the legacy native timestamp-minus-interval encoding.
The day-time interval regressions cover signed/subsecond literals, nullable grouping keys,
filters after Top-N, and outer-join residual arithmetic. They retain canonical millisecond
integers throughout the native pipeline. Timestamp subtraction with nanosecond payloads and
year-month CASE results also pass released-Flink parity through the current temporal evaluator;
these forms no longer require the older duration/interval output fallbacks.

These changes expand the queries that can remain in an accelerated pipeline. They do not establish
that isolated temporal projections are faster than stock Flink. Release-mode measurements, including
both row/Arrow transposes, are on the [scalar benchmark page](../benchmarks/scalar-functions.md).

## LTZ rounding and extraction in regional zones

For supported LTZ FLOOR and CEIL units, StreamFusion adds the input instant's session-zone
offset, rounds the signed milliseconds, and subtracts the **same** offset. This follows Flink
when the rounded instant is across a daylight-saving boundary. Fixed units are DAY and HOUR,
plus MINUTE, SECOND and MILLISECOND on Flink 2.2. Calendar units are WEEK, MONTH, QUARTER, YEAR,
DECADE, CENTURY and MILLENNIUM. The calendar calculation retains Flink's Julian cutover,
signed division and overflow. Rounding clears submillisecond fractions.

The planner reads the legacy JDK `TimeZone` used by Flink. Fixed and finite histories retain their
exact transitions. For recurring rules the planner verifies two matching 400-year Gregorian cycles
and records the JDK's special offsets near the upper signed-long limit. Native LTZ extraction and
rounding reuse that descriptor. The released evaluator handles zones where an extreme
instant can affect the offset of a later row through the JDK's legacy timezone cache.

The [expanded route audit](../benchmarks/results/calendar-residual-routes-2026-11-02.json)
compares 128 independent queries, each with 5,003 runtime rows, across Flink 1.18.1/2.2.1,
JDK 11/17 and those four zones. It predates the bounded UTC calendar rounding admission;
its original CEIL(LTZ TO MONTH) route is retained as historical evidence.
Direct runtime TIMESTAMPADD(MONTH/DAY),
TIMESTAMPDIFF(MONTH), TIMESTAMPDIFF(SECOND over LTZ) and the inspected plain-timestamp
OVERLAPS form are already native, with complete parity, consumed Calc work, no fallback
and empty evaluators. The two TIMESTAMPDIFF arguments come from distinct runtime columns
so the difference cannot fold to zero. These forms are not remaining blanket gaps.

Other units, mixed temporal coercions, interval extraction and rowtime wrappers require their
own expression-route checks. A native outer arithmetic kernel does not establish that a
generated child also ran in Rust, and this audit does not qualify every possible rewrite.

Matching logical timestamp extrema accept both compact millisecond arrays and full
millisecond/nanosecond component arrays, including mixtures produced by collection expressions.

[Prepared native calendar measurements](../benchmarks/native-certified-scalars.md) include
YEAR(DATE), MONTH rounding, timestamp month arithmetic and matching-timestamp extrema.
They exclude perimeter transposes; the separate whole-job results retain those costs.
