# The ingest text envelope: Flink-exact parsers, and the residual leniencies

## Context

Flink's JSON and CSV formats funnel string-positioned values through one converter family
(`JsonToRowDataConverters` / `CsvToRowDataConverters`): Java `parseLong`/`parseDouble`/
`parseBoolean` over trimmed text, `new BigDecimal(String)` + `DecimalData.fromBigDecimal`
(HALF_UP rescale, **null** — not an error — on precision overflow) for decimals, and the
`TimeFormats` formatters for temporals. The native decode originally leaned on arrow-csv /
arrow-cast for these conversions, whose envelope differs from Flink's **on valid data**: arrow-csv
turns an empty string field into NULL where Flink produces `""`, truncates extra decimal fraction
digits where Flink rounds HALF_UP, and errors on the padded numbers (`" 12 "`), `Infinity`
spellings, and `1.5d` suffixes Java accepts. None of that is configurable from the outside.

## Decision

The decoders parse text with our own Flink-exact parsers (`native/bridge/src/flink_text.rs`), and the CSV
decode splits records with `csv-core` configured like Flink's Jackson `CsvSchema`
(`native/csv/src/csv.rs`) instead of using arrow-csv. The JSON simd-path appenders follow the same
converters — string-encoded numbers with a trim, floats truncating toward zero into INT/BIGINT
columns (TINYINT/SMALLINT reject float tokens: their converters fall through to `parseByte` over
the raw literal), never-failing booleans, the strict `ISO_LOCAL_DATE`, and the table's
`timestamp-format.standard` (SQL or ISO-8601) — and the JSON `ignore-parse-errors` reproduces
Flink's per-FIELD granularity at every nesting level (a bad value nulls just that value; only a
structurally bad document drops the message). DECIMAL-bearing JSON schemas use the raw-token
walk and the same column appenders. The walk retains the number's digits until the decimal
converter applies Flink's `BigDecimal` and HALF_UP-or-NULL rules.

Decimal text accepts Java BMP decimal digits in coefficients and exponents, bounds the exponent
and resulting source scale like `BigDecimal(String)`, and preserves deterministic Java scale/power
range errors. Zero rescaling returns immediately. Nonzero rescaling bounds powers of ten by input
digit count and target precision, so extreme exponents cannot allocate exponent-sized integers
when the rounded value or precision overflow is already known. CSV decimal text remains untrimmed;
JSON decimal strings use Java `trim()` (characters through U+0020).

The same reasoning holds on the way OUT: the Kafka sink's CSV encode (`native/kafka/src/csv_encode.rs`)
is hand-rolled against Jackson's `CsvEncoder` semantics rather than arrow-csv's writer, whose
envelope cannot be configured into Jackson's — Jackson's "loose" quote decision (25+ UTF-16 units
always quote; anything at or below `max(delimiter, quote)`, the escape char, or a bare backslash
quotes), raw never-quoted numbers/booleans/null-literals, doubled quote and escape characters,
and the joined-array single-field form have no arrow-csv counterparts. Pinned byte-for-byte
against `CsvRowDataSerializationSchema` in `NativeKafkaCsvEncoderTest`. FLOAT/DOUBLE columns
spell through a byte-exact port of the legacy (JDK ≤ 18) `Double.toString`/`Float.toString`
algorithm (`native/bridge/src/jdk_double.rs`) on both the CSV and JSON sinks. The spelling is
JDK-version-dependent — JDK 19 switched to shortest-representation digits, which differ from the
legacy output on ~0.3% of random doubles and ~11% of random floats — so a runtime probe spells a
fixed corpus (seeded with values where the two algorithms disagree) on both sides at plan time
and declines the column on mismatch; the parity target is JDK 17. The float-to-string CAST still
stays on the host — a separate follow-up.

The envelope — what parses, what fails, and the produced value — is pinned message-by-message
against Flink's own deserializers (`CsvDecodeParityTest` / `JsonDecodeParityTest`, no containers
needed: Flink's format classes are on the test classpath and referee every scenario). Those tests
are how the non-obvious behaviors were settled: Java's `appendFraction(…, 0, 9, true)` accepts a
bare trailing decimal point in a timestamp, `java.sql.Date.valueOf` leniently normalizes a day past
the month's end (`2020-02-31` → `2020-03-02`), java.time's SMART resolver reads hour 24 as
midnight (rolling a timestamp to the next day, leaving a bare TIME at 00:00), TIME silently
discards a parsed fraction (`toSecondOfDay() * 1000`), and JSON's skip mode keeps a row whose
field failed — all reproduced. SQL timestamps and ISO-8601 timestamps with a trailing `Z`
use SMART day clamping and midnight rollover. Plain ISO-8601 timestamps resolve strictly.
Both timestamp modes use the signed expanded year syntax of `ISO_LOCAL_DATE`.

## Deliberate residual divergences

Most are **accept-where-Flink-rejects** (or the reverse) on data that never decodes to a different
value — a strict job that runs on both engines produces identical results. The residuals that
differ even then, or that skip a different amount than Flink under `ignore-parse-errors`, say so.

- **A trailing `Z` is tolerated on any timestamp column.** Flink's `*_WITH_LOCAL_TIMEZONE` formats
  *require* the literal `Z` and the plain-timestamp formats *forbid* it, but the Arrow boundary
  schema maps `TIMESTAMP` and `TIMESTAMP_LTZ` to the same millisecond/fraction type, so the decoder cannot
  tell the columns apart. The decoder accepts the union of both shapes and uses the suffix to
  select the ISO-8601 formatter, so a plain column with `Z` can also receive the LTZ formatter's
  SMART clamping and midnight rollover.
- **Java hex float literals are rejected**: `0x1.8p1` fails natively where Java parses it.
- **An unterminated quote parses as field content** (csv-core prefers *a* parse over *no* parse)
  where Jackson throws on EOF inside a quote.
- **A message holding several CSV records emits only the first** — same as Flink (Jackson's
  `readValue` reads one), noted here because the pre-rewrite native decode emitted them all.
- **A float token under a JSON STRING column fails loudly on the simd path instead of echoing.**
  Flink echoes the producer's raw literal (`1.50` stays `"1.50"`), but the tape parse discards it
  and Flink's own two decode paths already disagree on the rendering (the parser path echoes raw,
  the tree path re-renders via `Double.toString`), so the native decode fails the job rather than
  silently pick one. Integer, boolean, and float-free container values echo exactly (containers
  serialize to Jackson's compact form, duplicate keys collapsing last-value-first-position). Under
  `ignore-parse-errors` the field nulls — a null where Flink keeps a value, a lenient-mode value
  divergence. On the Jackson-faithful retry walk (below) the raw literal IS available, so a float
  token at a scalar STRING position echoes exactly there; a float inside an echoed *container* keeps
  this rule on the plain JSON paths (the tree rendering re-spells it). CDC schemas containing
  DECIMAL render scalar and nested floating-point tokens using Jackson's normalized BigDecimal text.
- **The Jackson-faithful retry covers the plain `json` format only.** Messages simd-json rejects
  but Jackson tokenizes — out-of-range number literals (converted per field from the raw text),
  raw control characters inside strings (`ALLOW_UNESCAPED_CONTROL_CHARS`), content trailing the
  root document (never read) — re-decode through a token walk that ports Flink's converters
  (`native/json/src/json_retry.rs`) and rewrite into sanitized rows for the fast-path appenders. The
  CDC envelope dialects keep the spec-strict parse (their `old`-presence pre-scans mirror the
  skip conditions row for row), so a Jackson-only CDC message still fails/drops as before; for
  the same reason a FLOAT physical column in a CDC envelope without a DECIMAL column keeps the
  tape's f64-then-narrow rounding, which is one ULP off Jackson's
  direct-to-float parse exactly when the f64 lands on an f32 rounding midpoint — the plain
  `json` format re-decodes those messages with the raw literal. Two
  tokenizer residuals, both message-level failures exactly like before the retry existed: an
  unpaired `\u` surrogate escape is rejected (Jackson carries the lone surrogate in its UTF-16
  text, which Rust strings cannot hold), and invalid UTF-8 stays rejected.
- **A converter walk that runs past end-of-input fails/drops the message instead of hanging.**
  Certain cursor drifts make Flink's object loop poll a null token forever (`nextToken()` at
  end-of-input never yields the END_OBJECT the loop exits on) — a hung job. The native walk
  detects the overrun and fails the message in strict mode / drops it in skip mode; any output
  at all diverges from a hang, and a loud failure is the sane floor.
- **Top-level JSON arrays fan out with the tree walk's element granularity.** Flink's `json`
  format turns an array-rooted message into one row per element, and the native decode does the
  same. The SIMD tape walk fans elements out directly, and the decimal-bearing path retains the raw
  tokens while converting each element. On a
  bad ELEMENT the two Flink paths disagree: in strict mode both fail the message (reproduced — a
  non-object element or a failing value fails the job); under `ignore-parse-errors` the tree path
  drops the element alone (its `result != null` filter) while the parser path hands the collector
  a null row whose fate is pipeline wiring — the standard non-upsert Kafka collector throws, and
  the deserializer's catch then swallows the REST of the message, keeping only the prefix. The
  native decode pins the tree path's deterministic per-element drop (a bad value inside an
  element stays the usual per-field null). One parser-path artifact is deliberately not
  reproduced: a malformed array document keeps its already-collected prefix elements in Flink
  (natively the whole message drops, like any structurally bad document). On the SIMD path, a
  nested-array element replays the message through Flink's cursor walk. On the decimal-bearing
  path, each element has its own token boundary, so a nested-array element follows the same rule
  as any other non-object element.
- **Jackson's quote-consuming base64 shapes drop the whole message under `ignore-parse-errors`.**
  A base64 group cut after one character or after a single `=` makes Jackson's streaming decoder
  read — and consume — the string's closing quote before throwing; the corrupted parser then
  fails outside Flink's per-field catch and the deserializer's message-level catch swallows the
  document. Parity-pinned and reproduced on the plain JSON path by a pre-scan (lenient, BINARY-bearing
  schemas only) that drops such a message before anything is appended.

## Options gated to fallback (not divergences — the query runs on Flink)

- `csv.escape-character`: Jackson unescapes in *unquoted* fields too (parity-pinned); csv-core's
  escape is quoted-context only, so the option is refused rather than half-reproduced.
- A non-ASCII `field-delimiter`/`quote-character` (csv-core splits on bytes), a `null-literal`
  containing a newline, and ARRAY/ROW CSV columns (Jackson's `array-element-delimiter` layer).
- `json.fail-on-missing-field = true`: a missing field is null natively (Flink's default mode);
  the fail mode isn't modeled.
