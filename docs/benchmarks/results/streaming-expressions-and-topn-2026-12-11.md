# Streaming expressions and Top-N, 2026-12-11

Measurements use released Flink 2.2.1 and JDK 17 on an Apple M4 with release Rust and
mimalloc. Benchmarks run at parallelism one. Complete jobs read runtime row sources
and write to a row blackhole sink, retaining startup, JNI and both transposes. Each
job uses 300,000 rows, two warmup pairs and five timed pairs, alternating execution
order. Bounds use one hour of TTL so the measurement includes cache maintenance
without depending on elapsed-time expiration.

The preceding controls use the planner and operators at canonical commit
`f3a47b896cb02fe8137745edc3e9c624479df937` with the same
release library and benchmark data. Its changing-bound Top-N selects the whole-query
Flink fallback, as do its grouped LPAD and dynamic JSON join queries. Its scalar
projections use native Calc with the preceding evaluator paths.
The controls marked † use the
later canonical commit `e1f878575e352965aa791f8faaf75ac5b82778f1`
and the same release library as their candidate controls.
Values are seconds, shown as median and observed minimum–maximum.

| Workload | Stock Flink | Current native | Previous native-enabled | Previous stock |
| --- | ---: | ---: | ---: | ---: |
| Changing update-fast bound with TTL, unique sort order | 0.811 (0.787–0.825) | 0.222 (0.214–0.224) | 0.798 (0.791–0.815) | 0.802 (0.796–0.820) |
| Changing update-fast bound with TTL, tied heap keys | 3.861 (3.678–4.338) | 3.698 (3.498–4.294) | 3.900 (3.789–4.066) | 3.841 (3.683–4.443) |
| Changing bound after two-phase COUNT † | 0.240 (0.227–0.288) | 0.224 (0.220–0.251) | 0.227 (0.220–0.241) | 0.230 (0.224–0.237) |
| Dynamic Unicode `PRINTF` | 0.200 (0.200–0.205) | 0.119 (0.116–0.125) | 0.205 (0.197–0.208) | 0.203 (0.198–0.208) |
| Unicode `PRINTF('%6.1s', value)` † | 0.237 (0.236–0.286) | 0.207 (0.204–0.239) | 0.267 (0.260–0.270) | 0.227 (0.221–0.232) |
| Unicode `PRINTF` with CASE-selected string precision † | 0.238 (0.234–0.239) | 0.207 (0.205–0.211) | 0.305 (0.299–0.305) | 0.227 (0.223–0.231) |
| `CHAR_LENGTH(PRINTF('%c', n))` † | 0.241 (0.239–0.249) | 0.103 (0.097–0.105) | 0.259 (0.257–0.268) | 0.234 (0.234–0.238) |
| `CAST(FLOOR(n) AS BIGINT)`, DECIMAL(38,9) † | 0.106 (0.104–0.108) | 0.099 (0.098–0.104) | 0.113 (0.111–0.125) | 0.110 (0.101–0.123) |
| `CAST(ROUND(n, digits) AS BIGINT)` † | 0.138 (0.136–0.139) | 0.112 (0.106–0.116) | 0.121 (0.114–0.128) | 0.128 (0.122–0.135) |
| `CAST(FLOOR(n) AS STRING)`, DECIMAL(38,9) | 0.124 (0.123–0.134) | 0.111 (0.106–0.117) | 0.147 (0.144–0.150) | 0.127 (0.124–0.147) |
| `CAST(CEIL(n) AS STRING)`, DECIMAL(38,9) | 0.127 (0.124–0.129) | 0.107 (0.107–0.109) | 0.147 (0.145–0.152) | 0.129 (0.127–0.132) |
| Unicode LPAD grouping with SUM | 0.380 (0.378–0.394) | 0.355 (0.347–0.362) | 0.327 (0.318–0.334) | 0.326 (0.316–0.330) |
| Dynamic JSON_VALUE null-safe join | 0.303 (0.300–0.335) | 0.262 (0.219–0.282) | 0.305 (0.293–0.354) | 0.297 (0.289–0.307) |
| Runtime DECIMAL ROUND then CAST(38,8) | 0.117 (0.111–0.122) | 0.113 (0.106–0.120) | 0.131 (0.127–0.135) | 0.120 (0.115–0.121) |
| Runtime DECIMAL TRUNCATE then CAST(38,8) | 0.115 (0.111–0.118) | 0.111 (0.107–0.118) | 0.133 (0.127–0.134) | 0.114 (0.113–0.115) |
| Compact DECIMAL/INT IF with BOOLEAN consumer | 0.108 (0.104–0.108) | 0.111 (0.105–0.127) | 0.116 (0.111–0.121) | 0.106 (0.103–0.125) |
| Composed integral TRUNCATE with narrowing, modulo, ABS and negation | 0.114 (0.106–0.119) | 0.095 (0.092–0.098) | 0.117 (0.115–0.123) | 0.124 (0.117–0.133) |
| BIGINT identity | 0.105 (0.092–0.108) | 0.094 (0.088–0.097) | 0.093 (0.091–0.096) | 0.106 (0.101–0.124) |
| DECIMAL identity | 0.104 (0.095–0.107) | 0.108 (0.098–0.111) | 0.105 (0.104–0.108) | 0.104 (0.090–0.106) |

Grouped LPAD uses the serialized string result without allocating an outgoing
UTF-16 cache. An earlier run retaining that allocation measured 0.367 s native
and 0.368 s stock. The independent preceding control ran materially faster than
the paired stock control, so these samples do not establish an absolute grouped
LPAD gain over the preceding implementation. The JSON join measures the complete
job, including released generated residual evaluation.

For tied integral update-fast keys on native RocksDB, the 300,000-row job with
positive TTL took 1.133 s (1.123–1.142) native and 6.783 s (6.603–8.300) on
stock. The preceding whole-query fallback took 7.046 s (6.321–9.346), with
independent stock at 6.164 s (5.872–7.433). Enable `-Dvariabletopn.tiedRocks=true`
in addition to the changing-bound and TTL options below. Controlled recovery tests
exercise expiry and restoration independently of throughput.

For the equivalent heap workload use `-Dvariabletopn.tiedSort=true`. The initial
implementation issued separate JVM calls for edit, publish and eviction of row-key
metadata. It measured 4.287 s (4.003–5.240) against 3.828 s (3.778–3.949) on stock.
The combined call measured 3.691 s (3.564–4.251), against 3.861 s (3.815–3.903)
on stock. The final route also matches Flink's heap partition hash during incremental
TTL cleanup. Its timing range overlaps stock and the preceding fallback.

For the two-phase COUNT workload use `-Dvariabletopn.countMiniBatch=true`.
The logical bundle is 128 rows and the rank uses each group's key as its proposed
bound. Both native aggregate phases and Top-N must appear in the candidate plan.
The preceding planner falls back to Flink, selected with
`-Dvariabletopn.expectNative=false`. Before optimization, the native candidate
took 0.298 s (0.279–0.319), versus 0.243 s (0.231–0.338) on stock. A worker
profile showed repeated rank-window copies and row-key scans. Reusing the rank
buffers, retaining the updated row's position and merging exact integral partials
in place reduced the candidate median. The final stock, native and preceding
ranges overlap. At 1.2 million rows with seven timed pairs, the optimized job takes
0.655 s (0.645–0.657), against 0.683 s (0.654–0.741) on paired stock.

Select `-Dscalar.functions=INTEGRAL_TRUNCATE_COMPOSED` for the composed integer
workload. The previous native-enabled planner evaluates the full expression using
released Flink generation within native Calc.

Select `-Dscalar.functions=PRINTF_TEXT_PREFIX` with `-Dscalar.unicode=true` for the
literal single-argument precision comparison. Its data includes precision cuts in
supplementary characters. The other † controls use `PRINTF_TEXT_PREFIX_DYNAMIC`,
`PRINTF_CHARACTER_LENGTH`, `DECIMAL_FLOOR_BIGINT` and
`DECIMAL_ROUND_RUNTIME_BIGINT`. The character control applies `MOD(n,1114112)`
to the input before formatting. The previous planner used released evaluation in
native Calc. The integral FLOOR control is close to its identity baseline.

The prepared dynamic `PRINTF` control uses 262,144 rows per trial, three warmups,
and five measurements. Stock starts from prebuilt `BinaryRowData` and uses the
released `Formatter(Locale.US)` call. Native starts with Arrow, with only parsing,
formatting and output consumption timed in Rust. Both paths produce checksum
`-1336410821664044544`. Stock takes 0.09209 s (0.09151–0.09274), and Rust takes
0.01513 s (0.01486–0.01543), a 6.09× ratio.

The prepared compact IF matrix uses `DECIMAL(4,2)` and `DECIMAL(18,2)`, each
paired with TINYINT, SMALLINT or INT in both branch orders. Inputs are nullable
with signed extrema. Stock begins on `BinaryRowData` and native begins on
matching Arrow buffers. Each cell has 131,072 logical rows per trial, 16 warmups
and nine alternating measurements. The BOOLEAN consumer is
`IF(n>=0,v,n)>0 OR CAST(NULL AS BOOLEAN)` or its branch reversal.
All stock, previous and native checksums agree.

| Prepared batch | Cells | Stock elapsed / native | Previous elapsed / native |
| --- | ---: | ---: | ---: |
| 1,024 rows | 12 | 4.790–6.182× | 8.940–19.643× |
| 16 rows | 12 | 0.091–0.146× | 7.620–9.025× |

The complete compact IF job retains both transposes and is slightly slower than
paired stock. Reproduce it with `IntegralExpressionPipelineBenchmark`,
`-Dsf.integral.decimalPrecision=4`, `-Dsf.integral.decimalScale=2`,
`-Dsf.integral.secondaryType=INT` and `-Dintegral.expression.rows=300000`.
Prepared comparisons use `integral_expression` with `SF_INTEGRAL_SECONDARY_TYPE`
and `SF_INTEGRAL_EXPRESSION`, and `SF_INTEGRAL_PREVIOUS=true` on the preceding
encoder.

Run the complete controls with `SF_BENCHMARK=true`, `-Pbench,benchmarks`,
`ScalarFunctionBenchmark#individualFunctions` and `VariableTopNBenchmark#variableTopN`.
Select `-Dscalar.functions=PRINTF_RUNTIME_UNICODE,DECIMAL_FLOOR_STRING,DECIMAL_CEIL_STRING`,
`-Dscalar.rows=300000`, `-Dscalar.nullEvery=7`,
`-Dvariabletopn.rows=300000`, `-Dvariabletopn.updateFast=true`,
`-Dvariabletopn.changingBound=true` and `-Dvariabletopn.ttlMillis=3600000`.
Run `CertifiedScalarBenchmark#preparedProductionFunctions` with
`-Dcertified.rows=262144` and `certified_scalars 262144 3 5 264 1` for the prepared comparison.

For the grouped string control select `-Dscalar.functions=LPAD_GROUPED_SUM` and
`-Dscalar.unicode=true`. For the dynamic join use
`NullSafeJoinBenchmark#nullSafeJoin` with `-Djoin.jsonResidual=true` and
`-Djoin.rows=300000`.

Select `-Dscalar.functions=DECIMAL_ROUND_RUNTIME_CAST,DECIMAL_TRUNCATE_RUNTIME_CAST`
for the runtime-scale decimal casts. The stock and native ranges overlap in both
comparisons. The prior planner uses generated Flink evaluation inside native Calc.
