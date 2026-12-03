# Scalar function allocation and text scans

These techniques describe the current function kernels inside native Calc. The
[scalar function benchmark page](../benchmarks/scalar-functions.md) reports Flink and native
complete-job results for the same workloads, including both row/Arrow transposes. Those
measurements do not isolate kernel cost, and native admission does not guarantee a speedup
for each standalone query.

The optional Criterion `scalar_functions` benchmark invokes production UDFs on 4,096-row Arrow
arrays, including scalar adaptation, NULL handling, and result allocation. Input creation,
planner coercion, JNI, and transposes are excluded from that diagnostic:

```sh
cargo bench --manifest-path native/Cargo.toml -p streamfusion --features mimalloc --bench scalar_functions
```

Run one benchmark at a time. Kernel diagnostics and complete SQL jobs measure different work.

The current planner admits verified binary ELT by default under its Rust/Arrow versus
Java/RowData functionality gate. Slower historical complete-job results remain diagnostics.
STRING ARRAY_DISTINCT uses released Flink generation under the
accepted default-enabled collection tradeoff. Measurements below preserve historical native
experiments; they do not imply that the direct STRING kernel is enabled. Boolean
ARRAY_DISTINCT, fixed binary casts, and the scale-dependent exact DOUBLE TRUNCATE helper
remain admitted. See [current Calc coverage](../operators/calc-filter.md).

## Pairwise string comparison

Intersect the original Java string cache validity masks for the two operands.
A batch with no pair of cached operands uses Arrow's Binary comparison over the
existing buffers. When every non-null pair has both caches, compare their UTF-16
units directly. Mixed batches dispatch per pair and write one Boolean bitmap
in row order. The kernel specializes equality and each ordering operation once
when the Calc is compiled. It avoids re-validating bytes and calling back into
the generated Flink evaluator for these comparisons.

The mixed-cache equality job took 181 ms, compared with 2,364 ms through the
previous adapter and 152 ms in stock Flink. For the comparable ordering job that
also computes both character lengths, times were 201 ms native, 223 ms on the
previous route and 227 ms stock. See the [comparison benchmark](../benchmarks/scalar-functions-strings.md#cache-aware-string-comparison)
for prepared-input measurements, trial ranges and the standalone costs that
limit ordering admission.

## Proven primitive case conversion

UPPER/LOWER prove a bounded primitive text producer before using the existing native kernels.
Signed integer CAST/TRY_CAST to unbounded STRING contains no letters, so its existing
native result is reused. BOOLEAN text writes its final case directly through
the existing BOOLEAN text writer. Qualified primitive ASCII PRINTF uses the Arrow case
kernel only when no literal lowercase `i` (UPPER) or uppercase `I` (LOWER) can observe Turkish/Azeri locale behavior;
primitive conversions cannot introduce that character. General STRING/Unicode and
representation-sensitive consumers retain Flink generation.

An initial extra case scan/buffer lost five of seven 16-row controls on Flink 2.2. A
native-only stack sample located generic scalar dispatch, casts and case conversion.
Eliding integer case work cuts one representative INT/16-row batch from 38 allocations
and 2,760 requested bytes to 33 and 2,208. Writing BOOLEAN text in its final case improves
the original tiny BOOLEAN control from 0.824x to 1.205x stock. All 56 final bulk controls
beat stock and previous, but seven of fourteen tiny controls remain slower than stock.
Three of eight complete jobs lose to stock, and one loses 2.4% to previous with overlapping
ranges. See the [full qualification, initial attempts and raw timings](../benchmarks/scalar-functions.md#primitive-text-upper).

LOWER reuses those identity/final-case optimizations. Its independent 56 bulk controls
beat stock by 1.508-21.269x and previous by 2.959-30.765x. Nine of fourteen tiny controls
and three of eight complete jobs still lose to stock; one complete median loses 1.0%
to previous with overlapping ranges. The [separate LOWER record](../benchmarks/scalar-functions.md#primitive-text-lower)
retains all 7,000 trials and revalidates both functions, including DECIMAL truth/predicate
producers. These bounded proofs do not replace general Java Unicode/locale semantics.

Direct CHAR_LENGTH/CHARACTER_LENGTH now compose with that same ASCII producer proof,
keeping verified UPPER/LOWER text in Arrow through the length kernel. Integer casing
still reuses its CAST buffer, and BOOLEAN writes its final case. General Unicode,
unverified producers and further dependent expressions keep Flink generation. The
[length-consumer qualification](../benchmarks/scalar-functions.md#length-of-proven-primitive-case-results)
uses the actual preceding encoder on the same release runtime and production TableConfig.
All 72 bulk cells beat stock by 1.437-16.236x and previous by 2.626-21.935x. Fifteen of
eighteen tiny controls lose to stock. Twelve measured complete jobs have native/stock
elapsed 0.329-0.998, but near-parity ranges overlap and two independent stock medians
beat native. Those controls remain; no stable full-job gain is claimed for them.

## DECIMAL formatting

Direct DECIMAL-to-STRING casts format the unscaled integer into reusable stack buffers, insert
the declared decimal point and zero padding, then append to Arrow's offset/value buffers.
The input validity buffer is shared, including sliced NULL masks. There is no floating conversion,
per-row String allocation or JVM callback. Array arguments bypass generic scalar-to-array
adaptation; scalar literals retain their ordinary scalar result and broadcast behavior.

The buffer-reuse structure follows Comet's decimal formatter, while Flink always requires plain
notation and retains trailing zeros. The initial generic Arrow cast matched those values but
lost to Flink; sampling identified per-value formatting/String allocation as its main cost.
The final prepared-input measurements at 1,024 rows are 2.82–6.44x stock across the two released
Flink lines. Sixteen-row results range from near parity to 2.36x; the smallest difference is
within timing variability. See the [fixtures, raw trials and full-job diagnostics](../benchmarks/scalar-functions.md#decimal-to-string).

## Typed DECIMAL arithmetic

Two DECIMAL Arrow arrays use typed iterators for addition, subtraction and
multiplication. Their exact iterator length reserves the output once; no per-row
input enum or fallible legacy-integer dispatch is needed. Scalars and mixed integer
operands retain their checked path. NULLs are skipped before arithmetic, sliced
offsets remain valid, and every node keeps its existing resolved precision/scale,
half-up rounding and overflow NULL. The batching structure follows typed Arrow
arithmetic loops; released Flink supplies the semantic rules.

A ten-second stack sample of the initial nested-arithmetic ABS control records
1,421 exclusive samples in decimal input lookup and 512 in the inapplicable legacy
integer check, against 5,095 samples in the selected native projection subtree.
Counts locate a bottleneck; they are not elapsed-time percentages. The initial
48 bulk controls include 11 slower cases. Final native
bulk medians improve 1.111-1.982x
over that initial attempt, with all trials and independent stock-process drift retained.
All 48 final bulk medians beat stock, but 12/16 tiny controls remain slower.
Prepared timing consumes ABS through a nullable BOOLEAN expression; it does not
time final DECIMAL output or establish universal complete-job acceleration.

See the [complete results and measured boundaries](../benchmarks/scalar-functions.md#decimal-abs-over-arithmetic).

## Proven DECIMAL selection

Mixed integer/DECIMAL IF proves that both branches are direct inputs/literals with lossless
conversion to Flink's resolved noncompact DECIMAL type (precision greater than 18).
A typed selector reads each condition once, takes
the selected value and rescales it directly into one output array. NULL conditions select ELSE;
NULL selected values stay NULL. Literals stay scalar, sliced offsets remain valid, and every
output retains the resolved precision/scale. No filtered RecordBatches, separate branch cast
arrays or generic merge are needed.

This follows Comet's CASE principle: bypass filtering only after proving that evaluating
branch inputs cannot introduce a failure or side effect. Our proof is intentionally limited
to exact numeric leaves; arbitrary CASE, computed mixed branches, UDFs and volatile calls
retain their existing paths. The existing typed DECIMAL expression encoding carries the
result metadata, and the kernel reuses the released-Flink decimal rescaler. This does not
generalize Spark coercion rules to Flink.

The initial generic CASE qualification had 16/48 bulk cells slower than stock. A five-second
process sample identifies CASE filtering/merge and MutableArrayData copies; a representative
1,024-row compact control requests 68,528 bytes in 109 allocations. Fusing the selector reduces
that control to 20,418 bytes in 56 allocations, but its 7.84 ns/row still loses to stock's
6.78 ns/row. Mixed normalization to a compact result therefore retains generated evaluation;
matching-type compact branches keep their existing native CASE path. The failed investigation,
all initial trials and final measurements remain in the
[separate qualification](../benchmarks/scalar-functions.md#mixed-exact-if).

## Certified string builtins

A verified ASCII batch runs regex, LIKE ESCAPE and SIMILAR matching in Rust. Its original
Java UTF-16 caches must agree with the Arrow bytes. An unverified batch keeps the released
Flink evaluator and its source caches; this avoids guessing Java regex or Formatter semantics.
Regex patterns compile once per distinct pattern in the batch. Java's empty-match progression
is explicit rather than delegated to Rust's non-overlapping iterator.

LIKE tokenizes SQL wildcards once per pattern. Exact/prefix/suffix/contains forms use byte
comparisons or memmem search; remaining forms use a wildcard matcher. The initial generic
regex implementation lost to stock on its prepared-input fixture, so it was replaced before
admission. The final 64/264-byte measurements are 2.11x/2.32x stock, while the full-job diagnostic
retains both transposes and startup. Exhaustive short-string/control-character tests check
specializations against the independent SQL-to-regex translation.

PARSE_URL reuses the parsed component for consecutive equal URL/part pairs. Query keys still
select separately per row, raw bytes are never normalized, and other pairs replace the cached
borrow immediately. The short repeated-URL fixture was initially tied with stock. Reuse raises
its final ratio to 2.65x; 1,024 distinct short URLs retain a 1.55x ratio without that reuse.

PRINTF builds verified integer/text formats directly in an Arrow string result, preserving
Locale.US case/sign/padding rules and released DecimalData behavior. Unverified conversions
retain Formatter. Its prepared BIGINT fixture is about 3.95x stock.

See [configuration, all trials and remaining boundaries](../benchmarks/native-certified-scalars.md).
These are bounded input measurements; they do not establish a gain for every native signature.

### Runtime SQL TRIM and cache checks

Direct SQL `TRIM` operands use a 128-bit ASCII character-set mask for BOTH, LEADING
and TRAILING scans. A whole-batch certificate first checks ASCII bytes against any
original Java UTF-16 cache. Empty sets and representation-sensitive inputs retain
the generated Flink evaluator; the kernel never returns a partially certified
batch. Multi-character sets starting with a space require the original decoded
cache because Flink's binary-only helper treats that case differently.

The shared ASCII cache check widens eight bytes into UTF-16 lanes per comparison,
then checks the tail and length. This exposes independent comparisons to LLVM
without skipping any character or allocating a decoded string. A CPU sample of
the initial wide-text implementation attributed 2,403 of 2,751 native invocation
samples to the certificate; these counts identify a bottleneck, not elapsed-time
shares. Regression tests change every lane and tail position and check unequal
lengths. The [SQL TRIM measurements](../benchmarks/scalar-functions.md#runtime-sql-trim)
retain the initial slow LEADING control alongside the optimized results.

## FROM_UNIXTIME

Literal numeric patterns in fixed-offset and finite-history regional zones compile to Rust
formatting tokens once per expression. Regional offsets come from the running JDK's
TimeZone at planning time, including its pre-1900 behavior; native execution does not
consult a separate tzdb. A batch reuses formatting scratch space and avoids repeating
calendar/number formatting for consecutive equal epoch seconds. This removes the scalar JVM callback and its Arrow export/import from the
formatting path. Integer calendar arithmetic preserves Java's historical calendar cutover
and overflow range. The formatter emits two-digit fields and ordinary four-digit years
directly. Wider years use decimal conversion. Offset arithmetic uses 64-bit addition
and widens on overflow. Unsupported formats and zones with recurring future rules use
the Flink evaluator.

For the same two-million-row queries with both transposes, two warmups and five measured
runs, switching from the previous JVM bridge to native formatting reduced the default-format
median from 1.696912s to 1.003518s (1.691x), and `yyyyMMddHHmm` from 1.543752s to 0.958994s
(1.610x). The identity control remained 0.655586s versus 0.651136s. These sequential native-only
comparisons are separate from the interleaved Flink/native measurements on the
[scalar benchmark page](../benchmarks/scalar-functions.md).

The [composite date-partition benchmark](../benchmarks/native-sync-calc.md) additionally
checks finite-history regional formatting and 107 passthrough columns on Flink 1.18.1 and
2.2.1. Including the production Calc's JNI and Arrow handoff, its varying-timestamp operator
median is 5.48x and 7.48x faster than stock respectively, and about 19.6x faster than the
previous whole-Calc JVM path. These are prepared columnar operator measurements, not remote
connector or complete-job throughput.

For the 131,072-row prepared date-partition Calc, direct digit output and narrower
offset arithmetic lowered the median from 30.43 ms to 19.78 ms. The matching checksums
and timing boundaries are recorded with the [date-partition Calc benchmark](../benchmarks/native-sync-calc.md#direct-numeric-formatting-follow-up).

## Integer bucket expressions

The native compiler fuses INT expressions such as `(value / 15) * 15` into the
existing integer round-to-multiple kernel. Flink's encoder wraps arithmetic
results in primitive casts even when their native type is already INT. The
matcher crosses only StreamFusion's own INT-to-INT result wrappers, after
proving both the target and its input have that exact type. The surrounding
result cast stays in place.

Genuine narrowing, including BIGINT-to-INT and INT-to-TINYINT, keeps its original
intermediate value. Zero divisors and unequal divisor/multiplier constants retain
the unfused expression and its original error behavior. The fused path retains
signed truncation, primitive overflow, NULLs, sliced arrays and empty batches.
No input range assumption, SQL rewrite or configuration switch is required.

The focused `calc_expressions` Criterion case `divide_multiply_planner` includes
the production encoder's inner and outer result wrappers. Its input and output
contracts match the existing unwrapped `divide_multiply_literal` control. This
checks the path real planner programs use rather than assuming a hand-built
unwrapped expression proves SQL fusion. Prepared-kernel results exclude JNI,
row/Arrow boundaries, sources, sinks and complete-job throughput.

A 2026-12-01 Linux x86-64 AVX2 release comparison on an Intel Xeon E5-2682 v4
used Rust 1.94.0, `codegen-units=1`, mimalloc and the default RocksDB feature.
The control is main `60c994099`; the candidate adds the identity-cast matcher.
The PR additionally integrates `3d023c635`, whose changes are documentation and
an unrelated VALUES SQL test. Both sides run the same updated benchmark harness.

| INT rows | Previous µs (range) | Fused µs (range) | Previous / fused |
| ---: | ---: | ---: | ---: |
| 1,024 | 8.749 (8.278–8.904) | 3.908 (3.877–3.931) | 2.24x |
| 16,384 | 43.094 (42.903–43.121) | 30.341 (30.243–30.391) | 1.42x |

Each row reports the median and range of three independent Criterion estimates,
with one CPU, one-second warmup, two-second measurement and 20 samples per run.
The order alternates old/new, new/old, old/new. Inputs are nullable signed INTs,
including the integer limits; outputs are checked before measurement. Fixture
preparation and compilation are outside timing. The production Calc allocates and
returns its result inside the timed Rust path. Allocation probes fall from 61 to
26 requests; requested bytes fall from 12,047 to 5,850 at 1,024 rows and from
134,927 to 67,290 at 16,384 rows. Output value-buffer size and shared validity are
unchanged. These probes describe allocation traffic, not peak RSS or an OOM guarantee.

The existing [prepared date-partition driver](../benchmarks/native-sync-calc.md)
also uses the real SQL encoder. With 131,072 rows, 1,024-row batches, no passthrough
strings and varying timestamps, its native median is 61.707 ms before and 60.740 ms
after (1.6% lower). Each native side has three alternating processes, five warmups
and nine measurements per process. Stock Flink 1.18.1 on JDK 11.0.22 has a 328.764 ms
median (324.060–4,653.593 ms). All trials have the same row count and checksum.
This timer starts on prepared RowData in stock Java and prepared Arrow in Rust,
consuming the same three output strings; it excludes perimeter JNI and transposes.

A separate complete-job control runs the unchanged minute projection in
`StringProjectionPipelineBenchmark` on 2,000,000 rows, parallelism one, a row source
and blackhole row sink. Both transposes, planning, execution and output discard
remain timed. Two fresh processes per engine run in reversed order with two warmups
and five measured jobs each, on the same four-CPU container allocation:

| Engine | Median seconds | Full measured range |
| --- | ---: | ---: |
| Stock Flink | 3.765 | 3.630–7.165 |
| Previous native | 1.338 | 1.249–5.051 |
| Fused native | 2.071 | 1.255–10.095 |

The complete-job samples are noisy and startup-sensitive. The candidate's measured
median is worse than the previous native control in this selection, although both
native medians beat stock. These samples do **not** establish a complete-job speedup
from the fusion or a connector TPS gain. Retain the unfavorable observations;
[structured trials](../benchmarks/results/integer-bucket-fusion-2026-12-01.json)
include every warmup and measured sample.

One bounded repeat tests whether additional JVM/job warmup reduces that noise.
It uses the same query, 2,000,000 rows, fresh processes, resource allocation and
reversed engine order, with five warmups and nine measured jobs per process:

| Engine | Median seconds | Full measured range |
| --- | ---: | ---: |
| Stock Flink | 3.521 | 3.468–3.645 |
| Previous native | 1.249 | 1.188–1.345 |
| Fused native | 1.248 | 1.173–1.325 |

The native medians converge to approximately 1.248 seconds; the change has no
material complete-job benefit in this warmed selection. Both native paths still
beat stock. The repeat narrows this observation, not the retained unfavorable
first selection, and does not establish deployment throughput or capacity.

Reproduce the native comparison with release builds of separate before/after
worktrees and the same benchmark addition:

```bash
cargo bench --manifest-path native/Cargo.toml -p streamfusion --features mimalloc \
  --bench calc_expressions -- engine/minute_casts_and_arithmetic/divide_multiply_planner \
  --warm-up-time 1 --measurement-time 2 --sample-size 20 --noplot
```

The recorded experiment reused each source-verified production release rlib and
compiled the unchanged benchmark and date driver with the same release flags,
linking their corresponding Arrow dependencies. This avoids recompiling the engine
with extra benchmark dependency features. The Cargo command above is the ordinary
portable entry point; keep its feature selection identical on both controls.
Use `-Pbench,benchmarks,flink-1.18` for the Java drivers. Select `sync.mode=stock`
and export `sync.export`, then run `native/target/release/examples/sync_date_partition`
inside Rust. For the complete-job control use `string.projection.part=minute`,
`string.projection.engine=flink/native` and the row/warmup/run counts above; select
the previous worktree's library for the old native control. No benchmark belongs
in the correctness CI gate.

## LOCATE

The two-argument form reverses operands into DataFusion strpos. The three-argument Rust kernel follows DataFusion's batch ASCII detection, one reusable memmem::Finder for literal needles, and memmem searches for column needles. Constant needles/starts stay scalar, following Comet's contains pattern. Shared positioning code preserves Flink's empty-needle and signed-start rules; no JVM callback is added.

[Complete-job Flink/native results](../benchmarks/scalar-functions.md#locate).

## GREATEST

Integer and matching-scale Decimal extrema use primitive Arrow comparison loops, folding constants once and combining validity masks. ASCII-provable string/Boolean extrema reuse DataFusion with Flink's strict NULL mask. This avoids intermediate Boolean selection arrays and expanded scalar arrays.

[Complete-job Flink/native results](../benchmarks/scalar-functions.md#greatest).

## LEAST

Reuses the shared extremum kernel with minimum comparison, including primitive Arrow loops, folded constants, and strict NULL masking. Matching decimal scale is preserved on the output.

[Complete-job Flink/native results](../benchmarks/scalar-functions.md#least).

## TRANSLATE

ASCII mappings use direct lookup; non-ASCII codepoints use the project's ahash map. Consecutive equal alphabets reuse the mapping. Duplicate source positions retain their first mapping, including deletion mappings.

[Complete-job Flink/native results](../benchmarks/scalar-functions.md#translate).

## BTRIM

Default and literal-set trimming both reuse DataFusion's btrim kernel. Keeping one implementation avoids a duplicate space-only scan while preserving the verified literal-set semantics.

[Complete-job Flink/native results](../benchmarks/scalar-functions.md#btrim).

## ELT

A scalar index returns the selected array with its buffers/NULL mask intact. Longer dynamic outputs are sized before writing; short strings keep a single writing pass to avoid a selection vector larger than their payload.

[Complete-job Flink/native results](../benchmarks/scalar-functions.md#elt).

## OVERLAY

Copies intact UTF-8 prefix/replacement/suffix slices when UTF-16 cuts align with codepoints; ASCII needs no UTF-16 conversion. Cuts inside surrogate pairs retain full UTF-16 reconstruction, recombined pairs, and Java's encoding of lone surrogates.

[Complete-job Flink/native results](../benchmarks/scalar-functions.md#overlay).

## ENCODE

The verified UTF-8 form reinterprets the same Arrow offsets, values, and validity as Binary, so the kernel copies no payload. The charset stays scalar through invocation, avoiding a full-length constant array; single-byte charsets reuse a scratch buffer.

[Complete-job Flink/native results](../benchmarks/scalar-functions.md#encode).

## DECODE

A successful safe Arrow Utf8 construction validates the BinaryArray once and reuses its buffers. Malformed byte sequences use the existing JDK-compatible replacement decoder and one reusable output buffer. This avoids per-row output allocation on valid UTF-8 without assuming that arbitrary bytes are valid.

[Complete-job Flink/native results](../benchmarks/scalar-functions.md#decode).

## JSON_UNQUOTE

Combines first-token JSON validation and unescaping in one scan, writes UTF-8 directly, and retains only a pending high surrogate instead of a whole intermediate UTF-16 vector. Flink's treatment of trailing text remains covered by SQL differential tests.

This kernel serves direct projections. JSON_UNQUOTE and its scalar consumers fuse into a Flink
expression when intermediate UTF-16 identity is observable; strings passed to another operator
fall back under the [Calc/filter restrictions](../operators/calc-filter.md#json_value).

[Complete-job Flink/native results](../benchmarks/scalar-functions.md#json_unquote).

## SPLIT

Single-byte separators use Rust's character searcher (memchr) instead of the general substring searcher. One Arrow List builder accumulates each batch; complete-job results also include materializing the array output back into Flink rows.

[Complete-job Flink/native results](../benchmarks/scalar-functions.md#split).

## Integer-Delimiter Split Index

The verified `(STRING, INT, INT)` overload borrows UTF-8 token spans and writes only the
requested field into one Arrow string builder. ASCII delimiters use `memchr`; Latin-1
delimiters use Rust's character searcher. Both stop at the requested field, avoiding the
complete token array allocated by Flink's released integer helper. Leading, consecutive
and trailing empty fields are preserved, and an empty input produces NULL.

Before using UTF-8, the kernel verifies any original Java UTF-16 source cache. The ASCII
comparison uses a byte/unit reduction; Unicode compares encoded UTF-16 units. A mismatch
retains the released evaluator and its original cache. The batch adapter borrows its three
array arguments and passes only the source cache, avoiding refcount changes, unused numeric
sidecars and generic scalar expansion on already-columnar inputs. No input-value cache or
performance switch is added.

See the [release matrix and full-pipeline diagnostic](../benchmarks/scalar-functions.md#integer-delimiter-split-index).

## SUBSTRING

ASCII uses byte offsets. Negative positions in Unicode strings traverse backward only to the requested start, replacing a full character count followed by a second forward scan. The selected UTF-8 span is borrowed and copied into the Arrow builder.

[Complete-job Flink/native results](../benchmarks/scalar-functions.md#substring).

## LPAD

Following Comet's padding structure, the kernel writes intact UTF-8 prefixes and repeated pattern spans directly into the Arrow builder. A small prefix object tracks UTF-16 units and a cut surrogate, avoiding three whole-row UTF-16 buffers. Unpaired high surrogates still become the JDK '?' replacement. The ASCII path computes prefix positions from byte offsets.

[Complete-job Flink/native results](../benchmarks/scalar-functions.md#lpad).

## RPAD

Reuses the same prefix and padding-span machinery on the right, including Flink's UTF-16 cut behavior. It avoids whole-row transcoding while retaining exact results for cuts through supplementary characters.

[Complete-job Flink/native results](../benchmarks/scalar-functions.md#rpad).

## QUARTER

Fuses timestamp unit conversion, Flink's truncating day calculation, and integer Julian-calendar extraction into one primitive Arrow mapping. Besides eliminating intermediate arrays, this preserves Flink's expanded-year integer arithmetic outside chrono's range.

[Complete-job Flink/native results](../benchmarks/scalar-functions.md#quarter).

## Legacy numeric casts

Direct legacy FLOAT/DOUBLE-to-DECIMAL and CHAR-to-DOUBLE casts have a conservative native
batch shortcut before the released Flink-generated expression. This removes the scalar
upcall and its Arrow export/import for proven batches while retaining the ordinary Calc
JNI entry and both perimeter transposes. No additional configuration controls this path.

For decimal output, the host widens FLOAT to DOUBLE and converts a round-tripping decimal
rendering of that value. Rather than choosing one JDK's renderer, the native kernel bounds
all possible renderings between adjacent binary values. Multiplication by exact powers
10^0 through 10^18 with outward rounding bounds the scaled result. If both bounds round
to the same HALF_UP integer of magnitude below 2^52, that result is exact; the declared
precision check then preserves NULL on overflow. Otherwise the entire batch uses Flink.
NaN/infinity failures and high scales therefore retain the running host's behavior.

Character conversion admits ordinary ASCII decimal text through correctly-rounded binary64
parsing. Hexadecimal forms, suffixes, special values, malformed text and Unicode keep the
released expression. Composed inputs are never replaced with direct reads, and multiple
fallible expressions retain row-major evaluation. The kernel caches no input values.

On Apple M4 Pro/Flink 2.2.1/JDK 17 with the release library, two warmups and five alternating
complete jobs, the two-million-row FLOAT, DOUBLE and CHAR cases run 1.39x, 1.12x and 1.17x
stock Flink. Ten-million-row cases with two million distinct inputs run 1.38x, 1.22x and
1.23x. The earlier generated-only implementation lost to stock. All trials, baseline controls,
resources and boundaries are in the [numeric cast measurements](../benchmarks/basic-type-coverage.md#legacy-floating-decimal-casts-2026-10-16).
These samples establish gains for the tested inputs, not for JVM-fallback-heavy batches.

## Integer/string casts

CAST and TRY_CAST between character strings and signed integers now build Arrow arrays directly.
This removes the previous host cast's per-batch JNI callback and Arrow export/import. Parsing
borrows each string, validates Flink's decimal-text grammar and appends the requested integer
width without a temporary array. Formatting widens primitive inputs to BIGINT, then reuses one
small decimal scratch string per batch before writing the final Arrow string buffer. Error mode
and output length are part of the immutable expression, following Comet's cast dispatch pattern.
The [coverage page](../operators/calc-filter.md#integerstring-casts) records Flink-specific semantics.

On September 16, 2026, Apple M1 Max, JDK 17, Flink 2.2.1, release Rust with mimalloc and one
codegen unit: 2,000,000 rows, parallelism 1, two warmups and five interleaved trials per engine,
separate JVMs before/after. The before code is `baf2aa63` plus the same benchmark cases. All plans
assert NativeCalc and both row/Arrow transposes; input remains a row source and output a row
blackhole sink. Median complete-job seconds:

| Expression | Flink before | Flink after | Native host cast before | Native kernel after | Native time reduction |
|---|---:|---:|---:|---:|---:|
| `CAST(s AS INT)` | 0.581 | 0.586 | 1.014 | 0.835 | 17.7% |
| `CAST(n AS STRING)` | 0.740 | 0.751 | 1.222 | 1.142 | 6.6% |

String-source native identity controls were 1.035s before and 1.049s after; integer-source controls
were 0.789s and 0.819s. Both cast jobs improve relative to the previous native implementation,
but remain slower than stock Flink (0.702x and 0.657x after). These figures do not isolate kernel
cost or establish an overall workload speedup. The string input cycles through signed extrema,
zero, ordinary digits and a space-padded signed decimal; its fixed values ignore `scalar.bytes`.

```sh
SF_BENCHMARK=true mvn -B -ntp -pl streamfusion-runtime -am test -Pbench \
  '-Dtest=ScalarFunctionBenchmark#individualFunctions' \
  -Dscalar.functions=STRING_TO_INT,INT_TO_STRING \
  -Dscalar.output=target/integer-string-casts.csv
```


## Integer ARRAY_DISTINCT

Integer arrays retain DataFusion's ordered-membership and batch-gather structure,
but use primitive integer membership rather than encoding each element into a
row. Arrays with at most eight elements use stack storage and a 64-bit fingerprint
that skips equality searches when the low six bits have not appeared. A
fingerprint collision always performs full integer equality, including signed
extrema. Larger arrays reuse a hash set across rows. NULL membership is tracked
separately, preserving its first occurrence.

One index vector gathers selected children for the entire batch; an already
unique visible batch shares the original buffers. List offsets and validity
preserve sliced input semantics. This changes no JNI or ownership boundary.
Profiling the initial generic kernel identified encoded-row/hash membership as
useful optimization targets, with the sampling limits documented alongside the
[whole-job measurements](../benchmarks/scalar-functions.md#integer-array_distinct-2026-09-28).

On Intel Core i7-12650H, Flink 2.2.1, release/mimalloc, 200,000 BIGINT arrays of
64 elements improved from the prior fallback's 1.049s to 0.310s; matched stock
Flink took 1.047s. The 256-element case took 0.924s versus stock 13.388s. With both
row/Arrow transposes retained, twenty million eight-element arrays were effectively
tied in the repeat (5.413s native, 5.430s stock). Small-array gains are not stable
across runs; the benchmark page retains the unfavorable intermediate results.

## Binary casts and selection

Binary casts and INT-indexed binary ELT operate on Arrow byte arrays. Casts truncate bytes,
zero-pad BINARY, and retain unpadded VARBINARY/legacy results. ELT copies only the selected
value into the output, preserving selected NULLs and out-of-range NULLs. Fixed and variable
binary inputs are borrowed directly during selection, avoiding a full fixed-to-variable
conversion of every input column. The existing result cast still enforces the declared width. Fixed results carry
their declared Arrow width, so the planner need not generate a whole Java Calc merely to
materialize that width. Flink evaluation remains responsible for expressions whose operands
can fail in ways requiring its rowwise evaluation order; fixed-binary TO_BASE64 retains its
verified generated path.

The previous cast decoded Arrow UTF-8 into a Java string and encoded it back into bytes.
A 20-second async-profiler CPU recording attributed 45% of samples to stacks containing
Flink's UTF-8 encoder, including both source conversion and callback work. The native cast
removes the callback conversion while retaining the source transpose. Released Flink's
StringToBinaryCastRule/BinaryToBinaryCastRule and EltFunction define the byte and index contracts.
The batch ownership model follows Comet's import/evaluate/export bridge; no ownership protocol changes.

Release+mimalloc, Core i7-12650H/Linux, JDK17/Flink2.2.1, 2 GiB heap, parallelism 1,
2M runtime rows, 264-byte text, no NULL injection, 1,024-row batches, two warmups and five
alternating trials. Row source, row sink and both transposes remain measured. Seconds:

| Query | Previous native median | Optimized native median (range) | Flink median (range) |
|---|---:|---:|---:|
| String to BINARY(16) | 1.748 | 0.969 (0.953–0.975) | 0.881 (0.857–0.889) |
| BINARY(16) ELT | 0.565 | 0.438 (0.431–0.440) | 0.312 (0.312–0.321) |

Native elapsed time improves 44.6% and 22.4%, respectively. Both remain slower than Flink;
these results do not establish merge readiness under the performance requirement. The same-run
identity controls are 1.012s native / 0.875s Flink for text and 0.407s / 0.314s for fixed binary.
The previous-run Flink medians were 0.906s and 0.330s; control variation does not explain the
large cast improvement but limits conclusions about small differences.

Reproduce with `ScalarFunctionBenchmark#individualFunctions`, `-Pbench`,
`-Dscalar.functions=TRY_STRING_TO_FIXED_BINARY,ELT_FIXED_BINARY`, `-Dscalar.rows=2000000`,
`-Dscalar.nullEvery=0`, `-Dscalar.warmup=2`, `-Dscalar.runs=5`,
`-Dsf.extraJvmArgs=-Xmx2g`, and `SF_BENCHMARK=true`.

A later ELT CPU profile (20 seconds per engine) attributed 2.4% of native samples to
fixed-to-variable binary conversion of input columns and 1.7% to the result conversion.
Removing the input conversions reduces the native ELT median from 0.420s (0.412–0.424)
to 0.399s (0.393–0.403), a 4.9% reduction with non-overlapping ranges. The matched Flink
control stays at 0.308s (previous 0.307–0.320, candidate 0.301–0.316). Both runs include the
[generated binary exit](zero-copy-exit-transpose.md#binary-output-measurements), so this
comparison isolates the additional input-copy removal. Native ELT still trails Flink by
about 30%; this is a partial optimization, not evidence that the PR is ready to merge.
The unchanged cast measures 0.926s native / 0.856s Flink. Identity controls remain unfavorable:
text 1.008s / 0.883s and fixed binary 0.374s / 0.308s. Configuration is unchanged from the
2M-row comparison above. [Raw trials](../benchmarks/scalar-binary-exit-2026-09-28.csv) include
both the exit-only and borrowed-input runs. Native tests cover mixed fixed/variable inputs,
slices, empty values, NULLs and invalid indexes.


### Binary keys composed with grouped counts

A September 28 follow-up measures `COUNT(*)` grouped by
`TRY_CAST(s AS BINARY(16))` or `ELT(n,b,X'00112233445566778899AABBCCDDEEFF')`.
It retains the source inputs from the standalone benchmark, yielding two text-cast
keys and three ELT groups (including the NULL group from invalid indexes). These
are low-cardinality composition diagnostics, not high-cardinality grouping results.
There is no additional NULL injection. Both engines use identical mini-batch settings
(1,024 rows, maximum latency five seconds). The native plan must include NativeCalc,
NativeColumnarGroupAggregate, and both row transposes. The release+mimalloc, Flink
2.2.1/JDK 17, parallelism one, 2 GiB heap, two warmups and five alternating trials
match the standalone configuration. Complete-job medians and trial ranges in seconds:

| Query | Rows | Native median (range) | Flink median (range) |
| --- | ---: | ---: | ---: |
| String to BINARY(16), grouped COUNT | 2M | 0.985 (0.960–0.986) | 1.217 (1.198–1.231) |
| BINARY(16) ELT, grouped COUNT | 2M | 0.431 (0.427–0.447) | 0.666 (0.647–0.693) |
| Text identity | 2M | 0.988 (0.985–1.014) | 0.872 (0.853–1.011) |
| Fixed binary identity | 2M | 0.388 (0.384–0.400) | 0.327 (0.307–0.330) |
| String to BINARY(16), grouped COUNT | 5M | 2.298 (2.281–2.314) | 2.962 (2.908–2.983) |
| BINARY(16) ELT, grouped COUNT | 5M | 1.180 (1.176–1.183) | 1.597 (1.574–1.689) |
| Text identity | 5M | 2.403 (2.357–2.419) | 2.097 (2.074–2.143) |
| Fixed binary identity | 5M | 0.820 (0.818–0.837) | 0.641 (0.641–1.021) |

The grouped queries take 19–35% less native elapsed time at 2M rows and 22–26%
less at 5M, with disjoint observed ranges. This benefit belongs to the complete
native expression-plus-aggregate pipeline. It does not erase the slower standalone
binary projections or identity controls, nor by itself measure a previous-StreamFusion composition baseline; the later
paired comparison below adds that missing evidence. The standalone performance requirement remains unresolved.

Grouped parity tests compare materialized results on NULLs, invalid ELT indexes,
non-text bytes, zero padding, UTF-8 truncation and multiple input batches. Both
cases pass on Flink 2.2; the cast case passes on 1.18, where ELT is unavailable and
its case is explicitly skipped. Existing tests retain failure and conditional-evaluation coverage;
independent competing exceptions need not be reported in stock Flink's order.

[Raw trials](../benchmarks/binary-composition-2026-09-28.csv) include both engines
and identity controls. Reproduce with the same `ScalarFunctionBenchmark#individualFunctions`
release command above, setting
`-Dscalar.functions=TRY_FIXED_BINARY_GROUPED_COUNT,ELT_FIXED_BINARY_GROUPED_COUNT`
and `-Dscalar.rows=2000000` or `5000000`. The Nexmark harness is unchanged.

## Direct fixed-binary output buffers

Fixed-result casts and ELT now produce the declared Arrow `FixedSizeBinary` array directly.
Previously the UDF built variable binary and Calc converted it again to fixed binary, allocating
an offsets buffer and copying the result payload twice. Fixed input casts also borrow their input
bytes rather than first materializing a variable-binary array. Casts truncate bytes into the final
buffer and extend zero padding directly there. A fixed cast with unchanged width retains the
original sliced array and validity bitmap. Variable/legacy results keep their existing representation.

The `binary_expressions` Criterion suite runs the production compiled Calc path and asserts result
bytes and fixed widths before measurement. The following comparison uses 1,024 sliced input rows,
width 16, non-null inputs, and the same system-allocator instrumentation in both runs. ELT includes
NULL results from invalid/null indices. Fixture construction and allocation-report traversal are
outside measurement; output disposal is inside. Standard Criterion sampling uses 100 samples,
three-second warmup, and five-second measurement per case.

| Operation | Previous warm Calc | Direct-buffer warm Calc | Previous allocation requests | Direct allocation requests |
| --- | ---: | ---: | ---: | ---: |
| String to fixed binary | 10.048 µs | 4.644 µs | 38,799 B | 17,843 B |
| Fixed binary width change | 13.064 µs | 3.666 µs | 107,571 B | 17,659 B |
| Fixed binary ELT | 10.654 µs | 5.486 µs | 38,361 B | 18,357 B |

Criterion reports time reductions of 53.8%, 72.0%, and 48.0%, respectively, with disjoint
confidence intervals. The result payload remains 16,384 bytes (ELT also has a 128-byte validity
bitmap); these are reductions in intermediate allocation and materialization, not elimination of
the necessary output buffer. Allocation requests do not measure peak memory or copied bytes.
All 72 fixtures across 16/1,024/16,384 rows, widths 1/16/256, input representations and null profiles
pass release smoke checks. These native timings do not establish an end-to-end Flink win; the
standalone and composition measurements above remain the admission evidence until rerun.

Reproduce the native comparison with
`python3 bin/bench-native.py --bench binary_expressions --filter '(string_cast|fixed_cast|elt)/1024/width=16/nulls=false'`
and `--save-baseline before` / `--baseline before`, applying the same production diff between runs.

## ARRAY_DISTINCT defers gather indices until a value is removed

The typed deduplication kernels share the input Arrow array when every visible element is already
distinct. They now also avoid constructing gather indices and normalized offsets in that case.
Until the first duplicate or nonempty NULL-container span, retained positions form a contiguous
visible prefix. Only at that first removal does the kernel materialize that prefix, then append
subsequent selected positions. Hidden child values belonging to NULL containers are excluded,
including after a sliced, unchanged prefix. Element order, field metadata, nullability, and the
existing Arrow gather path for changed arrays are preserved.

The `collection_expressions` release suite covers Boolean, integer and UTF-8 arrays, unique and
repeated values, sliced/null input, short/large lists, and narrow/wide strings. All 84 fixtures
pass after the change. The Boolean/string extension is under review; nine runtime SQL checks pass against released Flink 2.2.1; whole-job Flink evidence remains pending.

On Rust 1.94.0/Arrow 58.3.0, Linux/Core i7-12650H, sequential Criterion runs of warm compiled
Calc with 1,024 non-null arrays of 64 unique values report:

| Input | Previous mean | Lazy selection mean | Previous allocation requests | Lazy allocation requests |
| --- | ---: | ---: | ---: | ---: |
| INT | 347.785 µs | 340.647 µs | 268,819 B | 2,575 B |
| STRING, 264-byte suffix plus UTF-8/key prefix | 1.878 ms | 1.804 ms | 271,843 B | 5,599 B |

Criterion reports 2.1% and 3.9% lower time with disjoint 95% mean confidence intervals.
An earlier revision measured 3.3% and 12.2%; retain it in the CSV rather than selecting the
stronger preliminary result. The final revision avoids calling the prefix-building helper
again once selection has started. Hash-set seeding and timing variability remain relevant.
Both versions already share all output payload buffers for these unchanged arrays; this removes
index/offset allocation and filling, rather than a payload copy. Fixture construction and probe
traversal remain outside measurement. Counting uses the same benchmark system allocator in both
runs, with 100 samples, three-second warmup and five-second measurement per case.
[Mean confidence intervals and allocation probes](../benchmarks/recovered-historical-diagnostics-2026-10-01.txt)
are partially recoverable from the task log. The original complete CSV was lost during an environment reset. Reproduce using `--bench collection_expressions`,
`--filter '(integer|string)/1024/width=64/domain=64/bytes=(0|264)/nulls=false'`, and
`--save-baseline before` / `--baseline before`. Native timings do not establish an end-to-end
Flink speedup. Runtime SQL checks now pass; whole-job comparisons remain pending.

The environment reset removed temporary benchmark artifacts. Historical links above now point to surviving task-log excerpts; complete raw CSVs and Criterion samples must be regenerated.

## Boolean/string collection whole-job profiles

`DynamicCollectionBenchmark` accepts `collection.type=BOOLEAN|STRING|INT|BIGINT`; the
existing `collection.int` option retains its default mapping. ARRAY_DISTINCT measurements
use `collection.expression=ARRAY_DISTINCT(arr)` and `collection.map=false`, retaining the
runtime row source, blackhole sink, JNI and both transposes. `collection.width` and
`collection.domain` vary list width and duplicates; strings include Unicode and NUL with
`collection.bytes` suffix characters. The source reuses an immutable value catalogue equally
for both engines and constructs each row's array outside the expression evaluation.
`collection.nullEvery` and `collection.elementNullEvery` control NULL containers and elements,
with defaults 8 and 7. Set both to zero for unchanged unique-list profiles, where repeated
NULL elements would otherwise force a gather and hide the lazy-allocation benefit.
These controls extend the release benchmark; they do not establish a whole-job speedup.

Six 5,003-row fixture smoke checks pass on released Flink 2.2.1: Boolean and string short
and large lists, repeated wide strings, and truly unique non-null string/integer lists.
Those one-trial startup-dominated durations validate execution and route assertions only.
Repeated release performance measurements remain required for the new element types.

## Fixed-binary boundary CPU profile

Released async-profiler 4.5 records 20 seconds of repeated two-million-row native fixed-ELT
jobs after two warmups, using CPU sampling at 1 ms, production mimalloc, both transposes
and the runtime source/blackhole sink. Of 30,955 samples, 16,010 have a Flink StreamTask frame.
The Rust ELT evaluator is the leaf in 174 task samples (1.09%). Row-to-Arrow accounts for
56.01% inclusive, native Calc including its chained exit 42.88%, and Arrow-to-row including
its downstream copy 23.77%. These inclusive fractions overlap and must not be added.
[Profile counts](../benchmarks/fixed-binary-profile-2026-10-01.csv) characterize this workload;
other shared-host jobs were active, so this is attribution evidence rather than throughput
admission. The small kernel share redirects copy-removal work toward conversion and copying
at the row boundaries rather than another ELT kernel rewrite.


### Boolean whole-job diagnostic (2026-10-01)

At revision `6160a21b`, a release/mimalloc Flink 2.2.1 comparison of
`ARRAY_DISTINCT(arr)` uses two million runtime rows, 64 Boolean elements, nullable
containers every eight rows and nullable elements every seven positions. Parallelism
is one, the transpose batch is 1,024 rows, the JDK is 17 and the maximum heap is 8 GiB.
Both row/Arrow transposes, JNI and a blackhole row sink remain in the measured native
path, with plan and runtime checks. Two warmups precede five alternating measured
trials. Stock Flink's median is 3.428 s and native's 2.770 s (1.24x), but ranges are
3.187–4.344 s and 1.820–3.036 s respectively. Other jobs and a native build were active;
this is diagnostic evidence, not a controlled performance gate. The previous-production
comparison remains pending. [All trials](../benchmarks/array-distinct-boolean-wholejob-2026-10-01.csv)
are retained.

The 200,000-row, 64-element unique STRING comparison failed with a TaskManager
heartbeat timeout during severe shared-host memory pressure; it yields no timing result.
A retry uses a 2 GiB heap to bound this diagnostic's resource use. No speedup is inferred
from the failed run and no timeout or production setting was changed to hide the failure.


The 2 GiB retry completes with all plan/runtime checks: stock median 7.360150 s
(range 6.975453–8.098612 s), native median 7.358441 s (6.813871–9.192524 s),
effectively 1.00x. It uses 200,000 rows, 64 unique non-null strings per array,
264 suffix bytes plus the UTF-8/NUL/index prefix, two warmups and five alternating
trials. All other settings match the Boolean diagnostic. Other jobs were active;
[all retry trials](../benchmarks/array-distinct-string-unique-wholejob-2026-10-01.csv)
are retained. Reduced native gather allocations alone have not demonstrated an
end-to-end win for this wide unique-string workload. Do not promote the draft
admission based on the allocation witness.


The matching previous-production run uses `1b1b5ed8` (production main plus benchmark
foundation), with only the current fixture copied into the checkout. Planner and
runtime checks confirm the string expression falls back. The same 2 GiB configuration
produces stock median 7.418640 s (7.032609–8.228943 s) and previous StreamFusion
fallback median 6.951133 s (6.761622–7.371126 s). Candidate native's 7.358441 s
median therefore fails to demonstrate improvement against either required baseline.
Runs were sequential but other host jobs remained active; [all previous-version trials](../benchmarks/array-distinct-string-unique-previous-2026-10-01.csv)
are retained rather than treating this cross-run difference as a precise regression
estimate. The draft performance blocker remains.


### Fixed-BINARY exit projection experiment (2026-10-01)

A local ablation at `888f9ba2` removes BINARY/VARBINARY from the generated binary-row
exit projection, retaining the generic Arrow-backed row and Flink's normal downstream
copy. This changes only the two type entries in the projection whitelist; it does
not change row ownership or bypass either transpose. The same release native library
is retained. Measurements use released Flink 2.2.1/JDK 17, a 2 GiB heap, parallelism
one, two million rows, 1,024-row batches, two warmups and five alternating trials.
The query selects `ELT(n,b,X'00112233445566778899AABBCCDDEEFF')` from the fixed-byte
runtime source into a blackhole row sink; native plan/runtime checks include both
transposes. Source-matched fixed-byte identity controls are also retained.

With the generic exit, ELT medians are 0.331388 s stock and 0.404879 s native
(0.82x). Restoring the current generated projection gives 0.287855 s stock and
0.384462 s native (0.75x). Both lose to stock, and differing stock times plus a
4.36-second identity outlier expose shared-host variance; these sequential runs do
not establish a precise projection-only difference. [Generic-exit trials](../benchmarks/fixed-binary-generic-exit-2026-10-01.csv)
and [restored-projection trials](../benchmarks/fixed-binary-projected-exit-2026-10-01.csv)
retain every measurement, including the unfavorable identity results. The ablation
is reverted; production source matches the original generated projection. It does
not resolve the BINARY admission blocker or justify changing the default exit path.


A further configured-batch diagnostic retains the restored projection and sets
`streamfusion.transpose.batchRows=16384`, changing no default. Other query,
source/sink and measurement settings match the 2 GiB projection experiment.
ELT medians are 0.322973 s stock and 0.361688 s native (0.89x), still below the
required stock throughput. Identity medians are 0.280493 s and 0.570996 s, with a
4.54-second native outlier. [Every larger-batch trial](../benchmarks/fixed-binary-batch16384-2026-10-01.csv)
is retained; shared-host variation prevents attributing the cross-run difference
precisely to batching. Larger batches do not resolve this workload's performance
gate, and the default remains 1,024 rows with the existing latency backstop.


### Boolean previous-production comparison (2026-10-01)

A fresh paired comparison uses the same two million runtime rows, width 64,
Boolean domain two, container NULL every eight rows and element NULL every seven
rows. Both release runs retain two warmups, five alternating trials, a 2 GB JVM
heap, the runtime row source/blackhole sink and all actual execution costs. The
previous-production checkout changes only benchmark fixtures and verifies the
expected expression fallback; the candidate verifies native Calc and both
transposes at planning and runtime.

| Revision | Stock Flink median / range (s) | StreamFusion median / range (s) |
|---|---:|---:|
| Previous production | 2.122 / 1.926–2.148 | 2.040 / 1.955–2.060 (fallback) |
| Candidate | 1.945 / 1.920–1.977 | 1.502 / 1.488–1.542 (native) |

The candidate beats its same-run stock control by 1.294x and the measured previous
fallback by 1.358x. Stock timing also changes between runs, so these are shared-host
samples rather than proof of a quiet-host gate or all cardinalities. The earlier
wide-variance diagnostic remains retained.
[All fresh comparison trials](../benchmarks/array-distinct-boolean-recomparison-2026-10-01.csv)
include both stock controls; STRING still lacks a demonstrated win against both
baselines and the remaining collection coverage/performance gaps remain open.


### Paired BINARY composition comparison (2026-10-01)

The current candidate and the previous-production checkout repeat the existing
grouped-COUNT fixtures at two million rows, a 264-byte source budget and non-null
inputs. Both use release libraries, a 2 GB JVM heap, 1,024-row transpose batches,
two warmups and five alternating trials. Candidate plans require native Calc,
native columnar aggregation and both transposes; runtime substitution is verified.
Previous production changes only fixtures and verifies fallback for the unsupported
expression pipeline. Row sources and blackhole sinks remain in every measured run.

| Group key expression | Candidate-run stock (s) | Candidate native (s) | Previous fallback (s) | Previous-run stock (s) |
|---|---:|---:|---:|---:|
| String to BINARY(16) | 1.235 | 0.977 | 1.225 | 1.222 |
| BINARY(16) ELT | 0.644 | 0.442 | 0.633 | 0.641 |

Candidate ranges are 0.963–0.997 seconds for cast and 0.426–0.445 seconds for ELT.
Same-run stock ranges are 1.232–1.250 and 0.628–0.664 seconds; previous fallback
ranges are 1.213–1.245 and 0.625–0.692 seconds. These sampled complete pipelines
beat both baselines: 1.264x / 1.456x against same-run stock and 1.254x / 1.432x
against previous fallback. They support the composed native island, not standalone
BINARY projection acceleration. All identity controls and trials are retained in
[candidate results](../benchmarks/binary-composition-candidate-2026-10-01.csv) and
[previous results](../benchmarks/binary-composition-previous-2026-10-01.csv). Shared
host conditions and the separately documented standalone losses remain relevant
limits; fixed-BINARY admission/performance work stays draft.


### Duplicate-heavy STRING comparison (2026-10-02)

The paired release comparison uses 200,000 runtime rows, array width 64,
string domain eight, a 264-byte suffix with Unicode/NUL prefix, container NULL
every eight rows and element NULL every seven rows. Both revisions use two
warmups, five alternating trials and a 2 GB heap. The candidate verifies native
Calc and both transposes at planning and runtime; previous production verifies
expression fallback. All conversion and JNI costs remain in the measured path.

| Revision | Stock Flink median / range (s) | StreamFusion median / range (s) |
|---|---:|---:|
| Previous production | 3.152 / 3.119–3.180 | 3.172 / 3.149–3.178 (fallback) |
| Candidate | 3.295 / 3.282–3.317 | 3.494 / 3.440–3.579 (native) |

The candidate takes 6.0% longer than its stock control and 10.1% longer than
the previous fallback sample. Stock controls also drift by 4.5% between runs.
This duplicate-heavy workload fails the performance gate, extending the existing
unique-string limitation; native STRING coverage remains draft.
[All 20 comparison trials](../benchmarks/array-distinct-string-duplicates-2026-10-02.csv)
retain both stock controls and unfavorable results.


### Duplicate-heavy STRING CPU diagnostic (2026-10-02)

An async-profiler 4.5 CPU recording repeats the duplicate-heavy workload above
with the same saved release/mimalloc library, released Flink 2.2.1 and JDK 17.
This diagnostic uses one warmup and two alternating trials; its instrumented
timings are not performance-gate evidence. Sampling uses a 1 ms interval across
the test JVM, including startup, warmup and both engines. Analysis selects the
native operator task threads and removes the thread-name frame before matching
operator stacks: names themselves contain the full chained operator plan.
There are 10,314 native-task CPU samples.

| Inclusive stack match | Native-task samples | Share |
|---|---:|---:|
| Flink object-array conversion | 5,805 | 56.3% |
| Flink UTF-8 materialization | 4,488 | 43.5% |
| Entry transpose | 3,537 | 34.3% |
| Native Calc | 1,649 | 16.0% |
| Rust ARRAY_DISTINCT | 1,040 | 10.1% |
| Exit transpose | 381 | 3.7% |

These inclusive counts overlap and must not be added. Source-side Flink
conversion/materialization dominates this witness; removing a small exit copy
alone would not explain a large end-to-end win. The source and its wire conversion
remain in the benchmark. Kernel membership hashing still merits a bounded
experiment, with whole-job comparison required afterward.
[All matched sample counts](../benchmarks/array-distinct-string-cpu-2026-10-02.csv)
retain boundary and serializer details. Raw JFR and collapsed stacks are retained
in the task artifacts. A first recording was overwritten by a later Maven JVM
and is excluded; profiling outputs now include the process ID.


### Rejected adaptive membership experiment (2026-10-02)

Three removed variants keep the first eight distinct values on the stack even for
wide arrays, promoting to the existing hash set on the ninth value. They use
length-only, four-byte and eight-byte prefix fingerprints; equality always checks
the full value. Release Criterion compares 1,024-row, width-64 STRING batches
with domain four or 64, 264-byte suffixes and both NULL profiles. Original runs
precede each variant; each has one-second warmup, 30 samples and a two-second
measurement target on the shared host. All fixture output assertions pass.

The duplicate-heavy comparisons improve by roughly 50–60%, but non-null unique
strings regress by 6–9% in Criterion's comparison estimates. Nullable unique cases
vary from a small regression to an improvement. The final eight-byte variant
reports non-null unique time 1.917 ms (95% interval 1.883–1.948 ms), versus the
original 1.858 ms (1.759–1.947 ms). Criterion's distribution comparison reports
+8.45% (3.26–14.26%); that estimator differs from the displayed point timings.
This is a cardinality tradeoff, not a general STRING acceleration. No production
change is retained and no new whole-job win is claimed.
[Mean/slope estimates and confidence intervals for every variant](../benchmarks/array-distinct-adaptive-membership-prototype-2026-10-02.csv)
retain unfavorable controls. The per-profile allocations also remain in task logs.
See the scoped [rejection](https://github.com/datafusion-contrib/StreamFusion/blob/feat/recovered-goal-followups/.claude/wontdos/array-distinct-adaptive-membership.md).


### Exact Boolean membership bits (2026-10-02)

Boolean ARRAY_DISTINCT tracks `false` and `true` in two bits, with NULL handled
separately. The caller selects this path at compile time; integer and string
loops retain collision-checked membership. There is no hash allocation or equality
scan for Boolean membership, including wide arrays. Selection order, lazy gather
allocation, sliced inputs and declared child/container nullability are unchanged.

Release Criterion repeats 1,024-row Boolean fixtures at widths eight and 64,
with/without NULLs, two-second warmup, 50 samples and a three-second measurement
target. Original measurements precede the candidate on the same shared host.
All 84 collection output/allocation assertions pass in the final comparison.

| Width / NULL profile | Original estimate (µs) | Bit membership estimate (µs) |
|---|---:|---:|
| 8 / non-null | 21.012 | 17.286 |
| 8 / nullable | 23.086 | 21.050 |
| 64 / non-null | 205.950 | 95.898 |
| 64 / nullable | 188.310 | 113.200 |

Criterion's distribution comparisons report improvements of 18.0%, 8.9%, 53.6%
and 39.2%, respectively. These are kernel witnesses, not whole-job speedups.
[All original, stack-only, runtime-bit and compile-time-bit mean/slope estimates](../benchmarks/array-distinct-boolean-membership-2026-10-02.csv)
retain confidence intervals and the intermediate stack-only small-array regressions.
All nine SQL parity checks pass against both released Flink 2.2.1 and 1.18.1
with the final release/mimalloc library. They cover Boolean/string equality,
integer widths, nested DISTINCT/lookup, NULLs, schema and unsupported-type fallback.

Fresh whole-job comparisons retain two million runtime rows, domain two,
container NULL every eight rows and element NULL every seven rows, a 2 GB JVM
heap, 1,024-row batches, two warmups and five alternating trials. Candidate plans
and runtime checks require native Calc and both transposes; previous production
verifies whole-expression fallback. Source/blackhole and all conversion costs
remain measured. The candidate identifier is parent `3dc219af` plus this Boolean
bit specialization; previous production is `1b1b5ed8` with fixture-only updates.

| Width / revision | Stock median / range (s) | StreamFusion median / range (s) |
|---|---:|---:|
| 64 / previous production | 1.884 / 1.866–1.906 | 1.878 / 1.866–1.884 (fallback) |
| 64 / candidate | 1.887 / 1.861–1.901 | 1.264 / 1.258–1.297 (native) |
| 8 / previous production | 0.513 / 0.499–0.516 | 0.505 / 0.503–0.518 (fallback) |
| 8 / candidate | 0.568 / 0.556–0.676 | 0.568 / 0.548–0.575 (native) |

Width 64 beats stock and previous fallback by 1.493x and 1.486x, respectively.
Width eight ties its same-run stock control but takes 12.7% longer than the
previous fallback sample. Its stock control also moves by 10.7% between runs;
this variability is retained rather than used to claim a small-array win.
The shared-host small-array comparison does not pass both performance baselines.
[All 40 whole-job trials](../benchmarks/array-distinct-boolean-bits-wholejob-2026-10-02.csv)
include both stock controls. STRING and standalone BINARY gates also remain
unresolved; the PR stays draft. Kernel gains alone do not complete those gates.


### Small Boolean array follow-ups (2026-10-02)

To investigate the width-eight stock-control drift, fresh runs put previous
production before the candidate, reversing the earlier revision order. A second
pair increases the row count to ten million while retaining width eight, domain
two, the same NULL profiles, two warmups, five alternating trials, release/mimalloc,
2 GB heap and both rowwise boundaries. Candidate native plan/runtime and previous
fallback checks pass in all four runs; fixture sources and Maven POMs are identical
between the checkouts.

| Rows / revision | Stock median / range (s) | StreamFusion median / range (s) |
|---|---:|---:|
| 2m / previous first | 0.513 / 0.509–0.546 | 0.525 / 0.493–0.536 (fallback) |
| 2m / candidate second | 0.541 / 0.532–0.643 | 0.544 / 0.537–0.623 (native) |
| 10m / previous first | 2.237 / 2.197–2.281 | 2.246 / 2.206–2.291 (fallback) |
| 10m / candidate second | 2.491 / 2.469–2.584 | 2.497 / 2.456–2.698 (native) |

The two-million-row candidate takes 3.6% longer than the previous fallback
sample; the ten-million-row candidate takes 11.2% longer. Both tie their own stock
controls, whose medians also differ between revisions by 5.5% and 11.4%. These
measurements cannot separate shared-host/JVM effects from revision differences,
and no adjustment is used to claim an acceleration. Increasing workload duration
does not establish a small-array win against both baselines.
[All 40 follow-up trials](../benchmarks/array-distinct-boolean-small-followups-2026-10-02.csv)
retain the unfavorable results alongside the original comparison and wide-array
win. The unresolved signal warrants boundary profiling rather than further
kernel-only claims or silently enabling the feature as complete.


### Small Boolean array boundary profile (2026-10-02)

An async-profiler 4.5 CPU recording uses ten million rows with the same width-eight
NULL/domain configuration and saved final release/mimalloc library. One warmup and
two alternating trials provide a diagnostic, not gate timings. The 1 ms recording
includes both engines; analysis selects native operator task threads and excludes
the thread-name frame before matching stacks. Of 7,955 native-task CPU samples,
Rust ARRAY_DISTINCT accounts for 689 (8.7%), row serialization for 2,691 (33.8%),
and the exit transpose for 1,709 (21.5%). Entry transpose 4,475 (56.3%) and Native
Calc 3,056 (38.4%) include downstream chained execution: inclusive counts overlap
and cannot be added. [All sample counts](../benchmarks/array-distinct-boolean-small-cpu-2026-10-02.csv)
retain source/array-writer detail; raw JFR and collapsed stacks remain in task
artifacts. Process-specific filenames prevent later Maven JVMs overwriting them.

A removed prototype extends the existing generated binary-row projection to
Boolean arrays. Reference-first inspection of Comet's `CometColumnarToRowExec`
confirms generated row projection at this boundary; the prototype uses released
Flink projection/array serialization and preserves the existing owned-copy rules.
It passes 26 checks on Flink 2.2.1, including object reuse on/off, NULL containers
and elements, empty arrays, all row kinds, multiple closed Arrow batches, 8,192
elements to force payload growth, and the nine existing SQL parity checks.

The ten-million-row release comparison retains two warmups, five alternating
trials and both transposes. Prototype median is 2.362853 s (2.347223–2.364031),
stock 2.281326 s (2.246154–2.336978): 3.6% slower. It also takes 5.2% longer than
the preceding previous-production fallback sample (2.245811 s). Earlier candidate
controls differ, so the lower absolute native time is not a controlled improvement.
[All ten prototype trials](../benchmarks/boolean-array-exit-prototype-2026-10-02.csv)
are retained. Code and prototype-only ownership tests were removed after this
failed gate; Flink 1.18 prototype validation was not run. This rejects the specific
projection extension, not future ownership-preserving boundary optimizations.

## Synchronous entry follow-up

The measurements above precede the consumer-local entry serializer. The
[entry transpose ledger](projection-pruning-transpose.md#borrowing-at-the-synchronous-consumer)
records the updated complete-job comparisons and all trials. The non-null standalone
STRING-to-fixed-BINARY cast now beats stock and previous production, and the small nullable
Boolean ARRAY_DISTINCT case does so in two sustained candidate runs. Standalone ELT remains
slower, including at ten million rows. Duplicate-heavy STRING ARRAY_DISTINCT now takes 3.160 seconds native versus 3.150 stock;
overlapping trials do not establish a win against both baselines. The [quiet-host unique-string comparison](#quiet-host-unique-string-control-2026-10-02)
below subsequently measures improvement against both baselines. Duplicate-heavy coverage
still lacks a demonstrated win. Earlier rejected exit projections and membership
experiments remain rejected.

### Preserve ELT literal cardinality

ELT's released DataFusion scalar adapter previously repeated each binary literal into an
array as long as the runtime batch. Mixed scalar/array calls now use `AcceptsSingular` for
value arguments: the index still supplies the batch-length loop, and a literal's bytes or
NULL are borrowed from its one-row adapted array once. Selection writes only the chosen
bytes into the declared output builder. Original argument representation identifies a
scalar; array length one never implies scalar semantics. All-scalar calls keep the released
adapter's scalar extraction, and array-only/all-scalar calls allocate no hint vector.

This preserves the existing cast and output-width checks, invalid-index/NULL behavior and
owning output buffers. It changes neither JNI nor the row/Arrow boundary. Release Rust
tests cover sliced binary values and 48 empty/one-row mixed-call combinations, including
scalar versus array indices and NULL literals; the Criterion matrix checks 960 complete
values/types and all-scalar representation contracts.

For a non-null 1,024-row width-16 dynamic-index call with a variable-binary literal,
requested Rust bytes drop from 37,972 to 17,579, while allocation calls increase from 17
to 18 and the 16,512 output Arrow buffer bytes stay unchanged. The removed allocation
volume is repeated literal storage, not a measurement of every copied byte. A revised
candidate averages 4.992 microseconds against a fresh published-code control's 5.724,
but pre-expanded controls drift by a similar amount (4.883 versus 5.535); these sequential
measurements do not support a precise throughput percentage. An initial unconditional-hint
version is replaced because its hint allocation is unnecessary outside mixed calls.

The [Criterion methodology and retained evidence](../benchmarks/native-criterion.md#scalar-preserving-adapter-measurements)
include all 960 allocation probes, 12 estimates with 95% intervals and 1,200 raw samples,
including both candidates and the published-code control. This bounded kernel change alone
does not resolve the previously measured standalone ELT deficit against stock Flink.

Fresh release/mimalloc whole-job runs on Flink 2.2.1/JDK 17 use the identical row-fed
`ELT(n,b,X'00112233445566778899AABBCCDDEEFF')` query, BINARY(16) source/result, blackhole
sink, one worker, 2 GiB heap, batch limit 1,024, two warmups and five measured runs per engine.
Plans require NativeCalc and both transposes, with runtime substitution checks. The
pre-kernel control uses the saved production library from before scalar preservation;
previous production uses main `0b38269e` plus benchmark-only foundation `1b1b5ed8`, its
matching Java/native code, and explicit expected-ELT-fallback checks. Source/query fixtures
in the previous-production worktree are byte-identical to the current diagnostic fixtures.

| Rows / source NULL interval | Revised native / stock seconds | Before kernel native / stock | Previous-production fallback / stock |
| --- | ---: | ---: | ---: |
| 10M / none | 1.272 / 1.009 | 1.280 / 1.019 | 1.198 / 1.199 |
| 2M / every seventh | 0.316 / 0.284 | 0.325 / 0.282 | 0.310 / 0.313 |

[All 120 identity/function trials](../benchmarks/binary-elt-singular-whole-job-2026-10-02.csv)
are retained. Ten-million-row native function ranges overlap (revised 1.266–1.288 seconds,
pre-kernel 1.274–1.331); its identity medians also shift by roughly eight milliseconds
(1.159 versus 1.167), limiting attribution of the function difference to this kernel.
Nullable two-million-row function ranges overlap too (0.314–0.321 versus 0.317–0.330).
Previous-production stock controls drift substantially, so they cannot establish a precise
cross-worktree speed ratio. Revised ELT still loses to its own stock control and the
previous-production fallback in both shapes. The change is retained for eliminating
batch-length literal storage, with no claimed standalone acceleration or resolved admission
gate. Release fixed-BINARY SQL checks pass 17/17 on Flink 2.2.1 and 11/17 on 1.18.1,
with six explicit unavailable-stock-ELT skips. The added runtime-source cases cover widths
1/16/256 across complete and partial batches, NULL literals, padding/truncation of hex and
UTF-8 literals and a narrower declared NULL-literal width. All 960 final Criterion smoke
fixtures and three release Rust tests pass.

With the scalar diagnostic's configurable width set to 256, two million non-null source
rows give ELT native/stock medians 0.435/0.307 seconds versus the pre-kernel control's
0.448/0.304 and previous-production fallback/stock 0.336/0.350. Candidate and pre-kernel
native ranges overlap (0.433–0.449 versus 0.441–0.451). Native identity controls are
0.451/0.444 seconds, so the function difference is not simply an identical shift in the
identity cost; its magnitude remains uncertain. [All 60 wide identity/function trials](../benchmarks/binary-elt-singular-wide-whole-job-2026-10-02.csv)
are retained, with matched schema/literal widths and the same resources/warmups/repetitions
as above. Width 256 still fails the standalone stock and previous-production performance
gate; no admission or default change is justified by these measurements.


### Quiet-host unique STRING control (2026-10-02)

A fresh sequential comparison uses the same 200,000-row, width/domain-64,
264-byte-suffix non-null STRING fixture, released Flink 2.2.1, JDK 17, a
2 GiB heap, two warmups and five alternating stock/native trials. No other
local compilation or timing jobs overlap the measured trials. Both checkouts
use byte-identical fixtures; native uses the saved production release/mimalloc
library rather than the Criterion counting-allocator library. Plan checks retain
the row-fed source, blackhole sink and both transposes, and runtime checks verify
acceleration for the candidate and fallback for previous production.

Candidate median is 5.906901 seconds (5.712531–5.939868), versus its stock
control at 6.427183 (6.420305–6.460492): 8.1% less elapsed time. Previous
production fallback measures 6.255865 (6.168646–6.276111), with its stock
control at 6.220809 (6.163930–6.361735). Candidate is 5.6% faster than the
previous fallback median. The stock controls differ by 3.3%, so retain both
and do not interpret the sequential comparison as a precise universal gain.
[All 20 trials and actual native-library hashes](../benchmarks/array-distinct-string-unique-quiet-2026-10-02.csv)
are retained. This supplies positive evidence for the unique-string workload;
it does not erase the earlier confounded results, demonstrate a win for the
duplicate-heavy profile, or complete the collection-family admission gate.


### Quiet-host duplicate STRING control (2026-10-02)

The matching duplicate-heavy comparison keeps 200,000 rows, width 64, suffix
264, two warmups, five alternating trials, 2 GiB heap and the same release
libraries. Domain is eight, containers are NULL every eight rows and elements
NULL every seven positions. Candidate and previous production run sequentially
with the same plan/runtime route checks and no overlapping local benchmark or
compilation jobs during measured trials.

| Revision | Stock median / range (s) | StreamFusion median / range (s) |
| --- | ---: | ---: |
| Candidate | 3.339411 / 3.300283–3.366571 | 3.271065 / 3.173405–3.417530 |
| Previous production | 3.142147 / 3.140216–3.212720 | 3.169808 / 3.152526–3.214228 (fallback) |

Candidate's median is 2.0% lower than its stock control, with overlapping trial
ranges, and 3.2% higher than previous production. Stock controls drift 6.3%
between runs. This does not demonstrate improvement against both baselines and
keeps the duplicate-heavy STRING performance gate unresolved. The unique-string
win above must not be generalized into an unrestricted STRING admission claim.
[All 20 duplicate-heavy trials and native-library hashes](../benchmarks/array-distinct-string-duplicates-quiet-2026-10-02.csv)
retain the unfavorable control. No production kernel change is made by these
remeasurements.


### Remaining STRING exit copies

The current Arrow VARCHAR column adapter obtains a heap byte array from
`VarCharVector.get` for every string access. Released Flink 2.2.1 and 1.18.1
`RowDataSerializer` copy each field through its type serializer;
`ArrayDataSerializer` similarly copies columnar-array elements, and
`StringDataSerializer` calls `BinaryStringData.copy`. Thus retained string
outputs pay for the temporary Arrow-to-heap bytes and the subsequently owned
string bytes. This finding comes from inspecting the released artifact
bytecode, rather than assuming the development checkout matches either release.

Flink's `ColumnarRowData` and `ColumnarArrayData` are final on both releases.
An alternate borrowed-string row view would need a different implementation and
may lose the existing columnar-array serializer branch. Removing the temporary
copy therefore needs a measured design that preserves synchronous consumption,
retained rows after batch close, fan-out and network serialization, rather than
changing the existing adapter to expose a buffer whose lifetime it cannot
guarantee. No ownership change or allocation saving is claimed here. The entry
VARCHAR writer already copies heap binary-string segments directly into Arrow,
following Comet's buffer-based writer pattern; that existing optimization also
applies to nested array elements.


### Scalar-index binary ELT array reuse (prototype)

The candidate returns a selected immutable Arrow array directly when ELT's index
is a positive INT scalar, the selected value is an array of exactly the declared
result type, all array arguments have the expected batch length, and all value
arguments are binary. This avoids index expansion and rebuilding the selected
payload. Other indexes and type adaptation keep the original path. Array output
representation, slices and NULLs are preserved, including empty and single-row
batches. The retained Arrow reference owns its buffers after the argument batch
is dropped; no Java or native handover contract changes. Comet's existing
expression and schema-cast paths similarly return an `Arc` clone when input
already satisfies the result contract.

All four targeted release tests pass, including 12 buffer-ownership cases.
The runtime SQL width-1/16/256 fixture now also selects runtime columns with
constant first/second indexes across 1,033 rows and includes a NULL unselected
literal. The release/mimalloc candidate library passes all 32 selected Flink
2.2 tests: 17 fixed-BINARY SQL cases, 10 pruned-transpose ownership cases and
five synchronous Arrow-input cases. These include stock/native values, types
and operator checks. The matching Flink 1.18 suite passes 26 cases and explicitly
skips six unavailable-function cases; it does not prove ELT parity on that
release. Exception correctness uses full stack traces on Flink 1.18; all
three targeted Flink 2.2 failing-index, input-failure and unselected-input
short-circuit checks also pass with full stack traces enabled. `ELT_FIXED_BINARY_FIRST` adds the matching scalar-index
query to the row-fed whole-job harness, retaining its existing transposes and
blackhole sink. Eight original Criterion baselines are
retained before the change, with 100 samples each: 16,384 rows, widths 16/256,
nullable/non-null inputs and scalar/dynamic index controls. The existing full
960-profile binary suite also includes invalid/NULL indexes, literal selection,
expanded controls and all-scalar calls. The candidate passes all 960 fixture checks. Allocation requests fall in 180
profiles and remain equal in 780; none increase. Four scalar-index timing
controls fall from 62.847–203.860 microseconds to 0.127–0.134 microseconds,
removing over 99% of kernel time by returning the selected array.

The first non-null width-256 dynamic-index control regresses 4.6% (95% change
interval 3.7–5.5%), while its nullable counterpart improves 4.8%. Other dynamic
controls vary between a 1.4% improvement and a 0.3% change with an interval
including zero. Preserve this unfavorable control and repeat the dynamic
comparisons before accepting the change.
[All eight comparison estimates](../benchmarks/binary-elt-array-selection-comparison-2026-10-02.csv),
[16 original/candidate timing estimates](../benchmarks/binary-elt-array-selection-timing-2026-10-02.csv)
and [all 1,600 samples](../benchmarks/binary-elt-array-selection-samples-2026-10-02.csv)
retain the complete first comparison. The repeated and pinned controls below retain the uncertain comparisons;
whole-job validation remains pending. The standalone SQL gate uses a dynamic index and
will not be fixed by this scalar-index branch. No acceleration claim is made
from the prototype alone.

A second candidate run does not reproduce the first width-256 non-null
regression: its mean is 164.495 microseconds, a -0.4% change with a 95% interval
including zero. The nullable width-256 case instead rises to 186.696 microseconds,
+12.6% (11.8–13.3%), after improving in the first run. Narrow dynamic controls
remain close to their earlier results. These opposite wide-case outcomes leave
the dynamic comparison unresolved; do not dismiss either unfavorable run.
[All four repeat estimates](../benchmarks/binary-elt-array-selection-dynamic-repeat-comparison-2026-10-02.csv)
and [all 400 repeat samples](../benchmarks/binary-elt-array-selection-dynamic-repeat-samples-2026-10-02.csv)
are retained. The fresh pinned comparisons below extend this check with reversed run
order; acceptance still requires the remaining validation.

Two fresh rounds pin the unchanged original and saved candidate executables to
CPU 0, reverse their execution order and use the same four dynamic controls,
3-second warmups, 5-second measurement targets and 100 samples per case.

| Width / nullable | Candidate change in mean, original first | Candidate change in mean, candidate first |
| --- | ---: | ---: |
| 16 / false | -1.8% | -1.2% |
| 16 / true | -1.5% | -0.8% |
| 256 / false | -10.1% | +4.4% |
| 256 / true | -9.6% | -1.7% |

The unchanged wide non-null original varies from 178.981 to 159.990
microseconds between rounds. CPU affinity alone has not settled the wide-case
comparison; retain the +4.4% result alongside the improvements.
[All 16 paired timing estimates and confidence intervals](../benchmarks/binary-elt-array-selection-pinned-timing-2026-10-02.csv)
and [all 1,600 paired samples](../benchmarks/binary-elt-array-selection-pinned-samples-2026-10-02.csv)
are retained. Production-allocator JNI and whole-job validation are next; the
prototype remains unaccepted and the existing dynamic-index SQL gate unresolved.


The first release/mimalloc whole-job comparison uses 2 million row-fed
BINARY(16) records, NULL every seventh row, a 2 GiB heap, two warmups and five
alternating stock/native measurements. The native plan includes both transposes
and drains to blackhole. The same benchmark fixtures run against previous
production, where this query falls back. All 40 measured trials, including the
identity controls, are [retained](../benchmarks/binary-elt-scalar-wholejob-2026-10-02.csv).

| Build | Stock median / range (s) | Native or fallback median / range (s) |
| --- | --- | --- |
| Array-reuse candidate | 0.294 / 0.270–0.335 | 0.311 / 0.305–0.312 (native) |
| Previous production | 0.320 / 0.311–0.356 | 0.321 / 0.317–0.344 (fallback) |

The candidate is 5.7% slower than its stock control and 3.1% faster than
previous production. Stock controls themselves differ by 8.8%, and measured
ranges overlap. Identity medians are 0.277/0.322 seconds stock/native for the
candidate and 0.318/0.398 seconds for previous production. This narrow-payload
profile does not establish acceleration despite the kernel allocation saving.
The completed width-256 comparison retains all
[60 measured trials](../benchmarks/binary-elt-scalar-wide-wholejob-2026-10-02.csv)
under the same configuration, adding the prior candidate without array reuse.

| Build, width 256 | Stock median / range (s) | Native or fallback median / range (s) |
| --- | --- | --- |
| Array-reuse candidate | 0.331 / 0.316–0.356 | 0.432 / 0.429–0.440 (native) |
| Prior candidate without reuse | 0.341 / 0.316–0.373 | 0.473 / 0.458–0.560 (native) |
| Previous production | 0.349 / 0.336–0.363 | 0.346 / 0.338–0.369 (fallback) |

Array reuse reduces wide-query elapsed time by 8.7% against the prior candidate,
whose measured native range is higher, but remains 30.6% slower than its stock
control and 24.8% slower than previous production. Stock medians differ by up to
5.6%. Identity stock/native medians are 0.317/0.457 seconds for the candidate,
0.324/0.451 for the prior candidate, and 0.345/0.513 for previous production.
The copy removal therefore helps an existing draft kernel but does not clear
the end-to-end acceleration gate. The prototype remains unaccepted; conversion
costs require further profiling and optimization before shipping the feature.


A separate 45-second CPU profile of the width-256 candidate job, after two
warmups, records 56,885 samples using async-profiler 4.5 at a 1 ms interval.
It repeatedly executes whole jobs, so planning, startup, source conversion,
GC and shutdown remain in the recording. Classifying each stack by its deepest
entry, native Calc or exit process/flush frame avoids counting chained downstream
work twice: entry owns 10,507 samples (18.5%), native Calc 3,141 (5.5%), exit
12,516 (22.0%), and other work 30,721 (54.0%).
[Sample attribution](../benchmarks/binary-elt-scalar-wide-cpu-profile-2026-10-02.csv)
is diagnostic CPU evidence, not an elapsed-time or allocation benchmark.

Fixed-width buffer initialization under entry writer creation is a material
subset of entry samples: allocation zeroes the default capacity each batch.
This wide-payload evidence motivates revisiting batch-capacity sizing, whose
previous narrow-row experiment failed to demonstrate a speedup. The earlier
rejection remains valid for that workload; no new capacity change or win is
claimed yet. Exit projection and Arrow binary getters also copy payloads, but
previous direct-exit experiments already failed their whole-job gates.

### Scale-dependent DOUBLE TRUNCATE domain (prototype)

The proposed guard replaces the uniform magnitude limit with
`abs(value) <= 1e15 / 10^max(scale,0)` for scales -6 through 6. It preserves
the bounded decimal-coefficient limit while allowing larger magnitudes at
coarser scales, including the measured slow 1e12 workload at small positive
scales. Other domains retain released Flink evaluation. All seven Flink 2.2
oracle tests pass, including 130,234 new comparisons of large magnitudes,
scale-dependent boundaries and adjacent doubles. All seven matching Flink
1.18 oracle tests also pass. All 21 generated-evaluation and SQL cases pass
on each released version, including three 5,003-row large-boundary query forms
and preserved NULL/error/short-circuit behavior. The strengthened signed
boundary cases also pass on Flink 2.2. The matched whole-job comparison below
clears these measured profiles. All 144 release JNI fixtures also pass,
comparing exact bits, NULL positions and schemas across reflective, generated
and borrowed evaluators. The loaded candidate class is verified by bytecode
and source/class hashes. Final correctness/Javadoc, documentation and formatting
checks pass; CI and the broader issue gates remain pending.


The release/mimalloc comparison retains 2 million rows, NULL every seventh
value, a 2 GiB heap, two warmups and five alternating stock/native measurements
per query. Runtime scales range from -3 through 3 except the ambiguous profile's
fixed scale 1. The large profile alternates signed values around 1e12. Every
intended native plan executes Calc with both transposes and a blackhole sink.
Candidate and prior helper use the same native library and capacity policy;
previous production uses its saved release library and explicitly verified
fallback for these queries. Fixtures are byte-identical across worktrees.
[All 210 trials](../benchmarks/double-truncate-scale-bound-wholejobs-2026-10-02.csv)
include three source-matched identity controls for each build.

| Profile | Candidate stock / native median (s) | Prior helper native median (s) | Previous production fallback median (s) |
| --- | --- | --- | --- |
| Large | 0.903 / 0.479 | 0.945 | 0.916 |
| Bounded | 0.650 / 0.379 | 0.383 | 0.662 |
| Ambiguous | 0.607 / 0.387 | 0.394 | 0.625 |
| CASE | 0.473 / 0.396 | 0.396 | 0.489 |

Large-profile native elapsed time falls 49.3% against the prior helper, 46.9%
against stock and 47.7% against previous production. Its candidate range is
0.474–0.494 seconds, prior-helper range 0.927–0.958, stock range 0.882–0.913,
and previous fallback range 0.903–0.938. Large stock medians are 0.903, 0.895
and 0.913 seconds across builds, limiting drift to about 2%. Bounded, ambiguous
and CASE candidate ranges are 0.371–0.390, 0.385–0.390 and 0.387–0.398
seconds respectively; prior-helper ranges overlap these controls. Each beats
its stock and previous-production controls, whose complete ranges are retained
in the CSV. This fixes the measured large-domain regression and establishes a
CASE win for this configuration; it does not prove every fallback domain or
unregistered floating-function family accelerated.


### Sustained dynamic fixed-binary ELT control

The retained dynamic-index gate also runs at 20 million non-null BINARY(16)
rows, released Flink 2.2.1/JDK 17, release Rust with mimalloc, 2 GiB heap,
parallelism one, two warmups and five alternating stock/native trials. Both
transposes and the blackhole sink remain in the timed complete job. Query and
source fixtures are byte-identical in the current and previous-production
worktrees; the previous revision explicitly verifies fallback for ELT.

| Revision / order | Stock ELT median (range), s | Native-enabled ELT median (range), s |
| --- | --- | --- |
| Current, first | 2.057 (2.026–2.095) | 2.442 (2.390–2.462) |
| Previous production | 2.384 (2.356–2.425) | 2.400 (2.344–2.441), fallback |
| Current, last | 2.016 (1.984–2.080) | 2.526 (2.509–2.548) |

Current native execution loses to its matched stock controls by 18.7% and
25.3%. The identity query also loses: current native/stock medians are
2.306/1.971 seconds initially and 2.299/1.990 seconds afterward. This supports
investigating conversion costs rather than attributing the full gap to startup.
Previous-production stock controls differ substantially, so these runs do not
establish a clean cross-revision improvement or explain that variation.
[All 60 trials, including identity controls](../benchmarks/fixed-binary-elt-sustained-2026-10-02.csv)
retain unfavorable results. Those complete-job measurements did not justify default
admission at that revision. Current binary ELT admission follows the later
[Rust-side functionality gate](../operators/calc-filter.md#binary-elt-default-admission-2026-10-20);
the conversion-inclusive costs above remain unresolved diagnostics.

### Generated segment-copy exit rejected (2026-10-04)

A prototype retained Flink's generated projection while exposing batch-scoped
Arrow byte segments to the shared binary/string row writer. It removed an
intermediate payload array and preserved SQL binary types and owned output rows.
It passed 37 released Flink 2.2.1 wire, transpose and SQL cases; Flink 1.18.1
passed 31 and explicitly skipped six unavailable ELT cases.

An exit-only comparison held the release/mimalloc native library identical and
kept both transposes, a rowwise blackhole sink, 20 million nullable BINARY(256)
rows, two warmups and five measured trials. Uniform-first native medians were
3.4689 seconds candidate and 3.5598 prior; mixed medians were 3.4257 candidate
and 3.3924 prior. Stock medians ranged from 2.4059 to 2.5017. Native remained
slower than stock, mixed regressed about 1%, ranges overlapped and stock times
drifted. The small uniform improvement does not establish a safe acceleration.
The prototype is rejected and removed; the prior generated exit remains in use.
[All 80 trials](../benchmarks/generated-segment-wholejob-trials-2026-10-04.csv)
and [16 summaries](../benchmarks/generated-segment-wholejob-summary-2026-10-04.csv)
retain the identity controls and unfavorable results. This does not resolve the
fixed-BINARY performance gate or reopen the rejected manual per-field projection.

## Native binary prefix and suffix comparison

Binary `STARTSWITH` and `ENDSWITH` compare Arrow byte slices without decoding or constructing strings.
The released Flink implementation supplies the semantic oracle; DataFusion's use of Arrow
comparison kernels supplies the batch structure. The first Arrow matcher implementation
established the byte contract, but its dynamic-column loop checked both inputs' validity on
every row. The current kernel builds comparison bits independently and unions validity once.
Comparing bytes beneath NULLs cannot fail and those result bits remain unobservable.

FixedSizeBinary inputs reuse their values and sliced validity while constructing variable
offsets; they do not pass through Arrow's copying fixed-to-variable cast. Scalar operands
remain scalars. A shared kernel selects the leading or trailing bytes without reversing or
copying the input. The production expression, output bitmap allocation and equivalent checksum
are retained in the prepared measurement.

On released Flink 2.2.1/JDK 17, the 1,024-row BinaryRowData controls improve 3.878–62.816x
over stock and 8.338–70.478x over the preceding JVM callback. GenericRowData already owns byte
arrays and remains faster than native in those same cheap comparisons; small batches also
retain Calc setup/allocation overhead. A complete million-row job improves 16.4% over the
callback but remains 9.8% slower than stock with both transposes. Full configurations,
variability and raw trials are on the [function benchmark page](../benchmarks/scalar-functions.md#binary-startswith).

The suffix controls use the same matrix and boundaries. At 1,024 rows with BinaryRowData,
ENDSWITH improves 3.677–62.521x over stock and 8.218–68.381x over the preceding callback.
Its GenericRowData stock/native range is 0.571–1.223x. The complete job takes 16.5% less
time than the callback but 11.6% more than stock. The
[suffix benchmark record](../benchmarks/scalar-functions.md#binary-endswith) retains every
trial and the slower controls; neither comparison is a universal complete-job speedup.

## Share epoch millisecond buffers and pack validity

Verified BIGINT epoch-millisecond conversion retains the input's immutable Arrow value buffer
as the timestamp's non-null millisecond component. Only zero nanoseconds and the parent's
combined input/range validity are materialized. Packed range bits and wordwise NULL
intersection avoid per-row Option handling and repeated value-vector growth/copies. Slices
retain their aligned value ranges; the output owns its buffer reference after inputs are dropped.
This follows Comet's immutable Arrow-buffer ownership pattern while retaining Flink's own
inclusive conversion bounds and NULL semantics, rather than Spark's timestamp conversion rules.
JNI and the existing two-component timestamp contract do not change.

A 1,024-row IS NULL probe reduces 55 allocation requests/28,575 requested bytes to 31/6,231.
The initial nullable Flink 1.18 pilot takes 4.490 native versus 3.160 stock ns/row; after
buffer sharing and packed validity the final native pilot takes 1.269 ns/row. Allocation
counts alone were insufficient: an intermediate 29-request version retained per-row NULL
checks and one isolated pilot still lost to stock. Final release/System qualification has
all 32 bulk medians faster than stock (1.343-5.014x) and actual previous (5.438-42.181x).
All eight tiny controls remain slower than stock, and complete million-row jobs retain
native/stock elapsed ratios 1.021-1.150 with both transposes. Full provenance, variability,
failed/intermediate trials and measured limits are on the
[scalar benchmark page](../benchmarks/scalar-functions.md#bigint-epoch-millisecond-conversion).

Direct BIGINT epoch-second conversion uses the same packed parent validity but materializes
scaled milliseconds. Its fixed original-second bounds are specialized by unit before scaling;
moving the scaled buffer avoids an extra immutable-buffer reference clone. The
[seconds qualification](../benchmarks/scalar-functions.md#bigint-epoch-second-conversion)
retains the first implementation, final stock/prior-encoder/native trials and retained
millisecond controls. All 32 final bulk cells beat stock by 1.342-4.511x, while tiny controls
and all measured complete seconds jobs still lose to stock. One final millisecond NULL probe
also remains 6.7% slower than retained native; no universal unchanged-path speedup is claimed.

## Select bounded integer rounding positions without CASE scattering

For integer ROUND and INT/BIGINT TRUNCATE, the planner can prove a CASE position returns only INT literals in
-38..38 or NULL and that every condition/result is failure-free. This narrower contract
allows eager condition evaluation and a single typed Arrow selection pass. It avoids
generic CASE filtering, branch materialization and scattering while preserving first-TRUE
selection, NULL conditions and selected NULL results. General lazy CASE remains unchanged.
Borrowed predicates/positions keep constants scalar and avoid per-row type dispatch.

The integer kernel consumes the selected position column. Precomputed positive i64 powers
replace per-row i128 exponentiation/remainder; signed remainder and wrapping increments
preserve Flink's integer result width. The only nonzero result beyond a signed-long power,
rounding to 10^19, has a separate exact threshold/wrapping case. Larger powers yield zero.
Literal-position fast paths remain separate and retain their existing buffer sharing.

The initial nullable three-branch INT pilot requests 147 allocations/58,661 bytes per
1,024-row batch; typed selection reduces this to 48/16,231. Selection alone still loses
one nullable INT/short GenericRowData qualification (10.452 native versus 9.433 stock
ns/row), so it is not shipped as the final implementation. After signed-64-bit arithmetic,
the eight-cell pilot measures 8.286-10.004 native ns/row and beats its paired stock by
1.393-2.004x. Independent stock drift and both failed/intermediate versions remain in the
[full qualification](../benchmarks/scalar-functions.md#integer-round-with-a-bounded-runtime-position),
alongside the final bulk matrix, tiny controls, literal-path rechecks and conversion-inclusive
complete jobs. Allocation reductions and this pilot alone do not establish a job speedup.

INT/BIGINT TRUNCATE reuses the same selector and toward-zero kernel branch without a
new native implementation. Its [separate qualification](../benchmarks/scalar-functions.md#integer-truncate-with-a-bounded-runtime-position)
compares the actual preceding encoder, whose bounded runtime TRUNCATE still calls the JVM,
on the same release runtime and fixture. The ROUND measurements above retain their own
original scope and provenance. All 40 TRUNCATE bulk cells beat paired stock by
3.801-16.393x and the previous evaluator by 6.796-20.044x. Four of eight tiny controls
still lose to stock. All eight measured complete jobs retain both transposes and improve
over stock (native/stock elapsed 0.764-0.928); this does not imply a universal job gain.

The selector also accepts integer ROUND positions conservatively bounded through built-in
GREATEST/LEAST and CASE. Planning propagates intervals, treating wrapping integer producers
as the full INT range until an extremum bounds them. NULL-only branches do not widen CASE
intervals, and all arguments still require a total-expression proof. Existing extrema and
selection kernels produce the position array without a JVM callback or generic CASE
scattering; epoch precision retains its separate discrete proof.
The [clamped ROUND qualification](../benchmarks/scalar-functions.md#integer-round-with-clamped-runtime-positions)
uses identical release runtime artifacts for actual-prior and candidate encoders. All 64
bulk cells beat stock by 2.052-20.494x and previous by 6.389-29.439x; negative-clamp controls
execute nontrivial rounding rather than only saturated zero/identity paths. Twelve of
sixteen tiny controls and three of eight complete jobs still lose to stock. Complete-job
native/stock elapsed is 0.878-1.057; no universal full-job gain is claimed.

INT/BIGINT TRUNCATE reuses that clamped-position proof with its existing toward-zero
kernel. The [independent qualification](../benchmarks/scalar-functions.md#integer-truncate-with-clamped-runtime-positions)
compares its actual preceding ROUND-only encoder on byte-identical runtime artifacts.
All 32 bulk cells beat paired stock by 6.593-28.118x and previous by 11.913-36.111x.
Three of eight tiny controls still lose to stock. All eight measured complete jobs
beat stock (native/stock elapsed 0.765-0.888) and previous (0.687-0.777); ranges and
independent stock controls remain in the record. No universal job gain is inferred.


## Reuse the primitive formatter's literal and conversion buffers

A verified literal integer PRINTF binds no JVM evaluator and borrows its format once per
batch. Reusable row and conversion Strings write each formatted row into one Arrow StringBuilder;
there is no repeated-format StringArray or separate output String per row. Shared Java
Formatter-compatible parsing preserves signed widths, NULL text, padding, precision and
indexing. The planner uses the running JDK to validate formats during planning, with conservative
bounds and an explicit index-zero exclusion for JDK 11/17 differences. Other formats and
representation-sensitive consumers retain their previous routes. Integer decimal digits use
the existing `itoa` buffer; numeric signs, hexadecimal/octal digits, ASCII characters and
Boolean/NULL words append into the reusable conversion String. General certified DECIMAL
string conversion retains its owned result without a redundant copy. Parsing remains
rowwise; this is not yet a compiled-format-token engine.

The initial evaluator-free prototype did not consistently beat the existing certified Rust
path (previous/native 0.968-1.033x), so buffer reuse is part of the final implementation.
A nullable INT short-format allocation probe drops from 4,136 requests/
195,476 requested bytes to 3,102/91,842 per 1,024-row batch.
Final 40-cell bulk qualification beats stock by 2.532-5.180x and
actual preceding encoder by 1.072-5.250x. Earlier direct compatible
batches could already execute certified Rust despite retaining a JVM descriptor. Raw
initial/optimized pilots, independent stock, tiny and retained-formatter controls, and
conversion-inclusive jobs remain in the [full qualification](../benchmarks/scalar-functions.md#integer-printf-with-a-literal-format).
Allocation reductions alone are not a claim of universal job acceleration.
Integer `%b`/`%B` also reuses this path: non-NULL objects, including zero, produce true;
NULL produces false. Width, precision, case and indexing remain the Formatter contract.
Its [separate qualification](../benchmarks/scalar-functions.md#integer-boolean-printf-formats)
replays the original encoder/DSO and retains shared numeric-format controls.

Verified BOOLEAN objects and mixed integer/BOOLEAN arguments use the same buffers with
argument-specific Java Formatter validation at planning time. Integer-only and
Boolean-capable loops are compiled separately and selected once per batch, keeping new
Boolean dispatch out of the existing integer loop. `%b` observes actual BOOLEAN values,
while any non-NULL integer object remains true. The
[BOOLEAN-object qualification](../benchmarks/scalar-functions.md#boolean-object-and-mixed-integer-printf)
retains the first slower shared-loop version, the intermediate specialization and
reversed numeric controls, final allocation probes and complete jobs. Earlier measurements
above retain their original source/runtime provenance.

An unbounded STRING CAST/TRY_CAST of a verified total integer producer can be elided
inside the primitive formatter. Format validation still observes the logical STRING type,
so numeric conversions remain invalid. Its general string/Boolean conversions consume the
underlying integer directly, avoiding intermediate text and a generated evaluator. Bounded
text, BOOLEAN/DECIMAL text and unverified/failing producers retain their previous paths.
The [integer-text qualification](../benchmarks/scalar-functions.md#integer-text-producers-for-printf)
replays the actual preceding encoder/helper and byte-identical runtime: all 28 bulk cells
beat stock **2.059-7.947x** and previous **3.023-8.367x**; seven tiny controls also improve.
Four complete million-row jobs keep both transposes with native/stock elapsed **0.342-0.844**.
The record preserves independent controls and variability; this does not resolve the earlier
small-batch comparison loss or establish universal gains.

General certified batches whose formats are equal and non-NULL also borrow the format once
and reuse these buffers. The complete-batch ASCII/cache identity checks still run first;
invalid formats reject the entire certificate, and varying/NULL formats keep row handling.
This removes per-row output String materialization without admitting new argument families
or removing the general evaluator. All eight measured DECIMAL controls improve over the
actual preceding whole runtime by **1.103-1.214x**. Existing integer controls improve by
**1.285-1.440x**; the nullable BIGINT padded 1,024-row allocation probe drops from 2,489
requests / 80,164 requested bytes to 29 / 48,687. These are allocation traffic, not peak
memory. New BOOLEAN/mixed bulk controls beat stock **4.930-7.627x**, and four complete
million-row jobs retain both transposes with native/stock elapsed **0.309-0.640**. The
qualification retains full variability, previous runtimes, tiny controls and slower prototypes.


## Elide proven integer text before DECIMAL conversion

The same total integer-text producer proof used by PRINTF also avoids the
format/parse roundtrip before an exact decimal cast when the resolved decimal's
integral capacity covers the complete signed integer width. Both released parser
branches are equivalent for these canonical ASCII integer strings; arbitrary source
text is deliberately outside this proof. The existing typed numeric kernel scales
the integer directly, retaining its original width and NULLs without allocating
an intermediate string or calling a generated JVM evaluator. No bridge/runtime
changes or performance switches are introduced.

The [independent qualification](../benchmarks/scalar-functions.md#decimal-from-proven-integer-text)
replays the actual preceding encoder on the same release runtime. All 96 bulk cells
beat stock 6.574-23.579x and previous
12.440-35.978x. Tiny/full-job losses, independent
stock controls, previous-native descriptors and complete artifact provenance remain
in the record; these results do not imply gains for generic text parsing.


## Map primitive integer casts without widening

The shared integer narrowing kernel uses Arrow's typed unary value mapping directly from
the original integer width, carrying the immutable validity buffer into the result. This
follows Comet's legacy integer-cast structure: infallible low-bit narrowing needs no NULL
branch per row. It removes the intermediate i64 column and rebuilding validity with
Option iteration. Flink wraps integer overflow in both cast modes; Spark's ANSI/try error
policy is not reused. Same-width arrays retain the existing identity fast path. Decimal
and floating conversions keep their separate contracts.

The first integer TRY_CAST admission reused the old narrowing kernel; four independent
previous medians were lower despite all paired-stock bulk wins. The final nullable INT
probe drops from 28 allocations/11,007 requested bytes to
21/2,279 per 1,024-row batch. Final 112 bulk cells beat stock by
2.463-15.672x. Ordinary integer CAST controls isolate a 4.190-8.023x
initial/current kernel gain on the same encoder and final fixture. Tests cover signed
wrapping, all six narrowing pairs, sliced/empty/shared NULL buffers, scalar materialization,
input immutability and shared ARRAY casts. Initial losing controls, tiny batches, separate
DECIMAL controls, independent previous stock fallback and conversion-inclusive jobs remain
in the [full qualification](../benchmarks/scalar-functions.md#integer-try_cast).

## Compose verified epoch rounding

Verified UTC FLOOR/CEIL keeps the integer epoch conversion and timestamp round in
Arrow instead of materializing the nested temporal result through a generated evaluator.
A total producer/precision proof and released built-in identity allow the existing kernels
to compose. Fixed component widths above one millisecond map values with Arrow unary and
reuse parent validity, avoiding per-row NULL/fraction appends. Other paths retain
capacity-sized component builders. Specializing the five verified scalar widths avoids
runtime division and scalar-column broadcasts; nonzero/regional zones and unverified
inputs keep Flink. This follows Comet's timestamp unary/bitmap pattern while preserving
Flink's millisecond/nanosecond representation and rounding arithmetic.

The [CEIL qualification](../benchmarks/scalar-functions.md#utc-ceil-over-integer-epochs)
retains a profiled initial bulk loss (0.943x stock) before bitmap reuse. All 32 final bulk
cells beat stock by 1.085-3.083x and actual previous behavior by 2.614-8.457x. A representative
batch drops from 92 allocation requests/39,541 bytes to 88/39,165 bytes. All eight tiny
controls and six complete jobs still lose to stock; complete jobs beat the prior evaluator
path, retaining both transposes and JNI. The earlier
[FLOOR qualification](../benchmarks/scalar-functions.md#utc-floor-over-integer-epochs)
preserves its own builder/constant-width measurements and artifacts. Those historical
timings are not relabeled as measurements of the newer bitmap-sharing runtime.


## Proven ASCII string extrema

GREATEST/LEAST prove their primitive text producers before using UTF-8 byte ordering; arbitrary
source strings retain Java representation semantics. A typed pass selects borrowed slices
into one offset/value buffer, with the strict union NULL bitmap. When one input wins every
valid row, the result shares that input's immutable payload and only changes validity.
Matching Boolean-text casts select the Boolean extremum first and format once. Integer
formatting uses the existing itoa stack-buffer pattern and shares sliced input validity,
preserving bounded truncation and CHAR padding. This removes intermediate comparison/zip
arrays, redundant Boolean strings, generic Display formatting and per-row bitmap rebuilding.

The initial INT pair process sample has 927 extrema frames, including 681 zip frames,
and an integer-format subtree with 698 formatting frames. Counts locate work; they are
not elapsed-time percentages. Initial builder/buffer attempts and slower controls remain in
the [complete qualification](../benchmarks/scalar-functions.md#primitive-text-greatest).


LEAST uses the same text producer proof. A measured BOOLEAN-pair loss prompted a
native Boolean specialization: maximum is OR and minimum is AND over packed value
bitmaps, with a separate union of argument NULLs. Constant identities reuse the input
bitmap and absorbing constants construct only a constant value bitmap. Unlike the
generic DataFusion comparison/zip route, this avoids selecting Boolean bits row by row.
The [independent qualification](../benchmarks/scalar-functions.md#primitive-text-least)
retains the initial loss, process profile, actual preceding controls and slower tiny/full-job
results. It reruns both string extrema against released Flink after the shared kernel change.


## Prepare nested JSON writers once per batch

ARRAY/ROW JSON_STRING prepares borrowed child columns, NULL masks and escaped/sorted ROW keys
once for each Arrow batch. Recursive writers reuse original list offsets and append directly
into the output string builder; they do not build a per-row JSON DOM or serialized child
columns. The existing scalar formatter supplies Flink-compatible leaves. This follows
Comet's schema-preparation pattern while retaining Flink's NULL fields, control escaping,
UTF-16 key order and verified decimal rendering. Existing cache/identity gates keep mixed
materializing readers on generated evaluation.

The [release qualification](../benchmarks/scalar-functions.md#arrayrow-json_string-2026-11-06)
records **1.663-12.285x** stock and **2.647-13.266x** preceding
behavior across 40 bulk cells. These operator-format results start with prepared Arrow input.
Wide string-array complete jobs remain slower than stock with the production conversions
and both transposes; the report retains all scalar, tiny, initial and complete-job costs.
