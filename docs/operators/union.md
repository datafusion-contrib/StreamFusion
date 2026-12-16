# Union

**Status:** native, with boundary restrictions.

For bounded execution, see the separate [batch SQL admission](batch.md).

`UNION ALL` substitutes to a native `Union` operator that simply concatenates its inputs' Arrow
batches — no state, no key. It admits any row type the columnar boundary can carry.

Append-only and updating branches can share a union. Each input retains its physical RowKind
and Java string-cache sidecars. Before a downstream keyed operator coalesces these batches,
native code aligns logical columns by position and sidecars by identity: missing RowKind tags
become INSERT, while missing string caches remain absent values. UPDATE_BEFORE, UPDATE_AFTER
and DELETE tags are preserved. Logical arity/type mismatches fail before Arrow concatenation.
No row conversion is added inside the island.

Batch unions give their branches the same field names and nullability before forwarding their
batches. The header adjustment retains Arrow vectors, physical types and field metadata; it does
not transpose rows or copy column buffers. Downstream bounded operators therefore see one schema
when input aliases differ, including when `UNION` adds a deduplication aggregate.

## Byte-backed STRING

A streaming UNION ALL can forward Arrow Binary for logical STRING when every branch carries
the same byte-backed column positions. If those columns reach a row exit, each branch must
produce them in a Calc without forwarding a Java string cache. This covers byte results from
CONCAT and other qualified byte operations. A union of Binary and Utf8 for the same logical
column, or a potentially cached string forwarded to the row exit, retains Flink evaluation.

## Final JSON_VALUE projections

Direct character JSON_VALUE projections can feed a final UNION ALL and row sink when the JSON
argument is an input column or a CASE over literal documents and the existing native
path/default-policy rules admit the call. A branch with direct scalar JSON_VALUE projections
can also use Flink's generated path and policy evaluation. Its scalar result is materialized
as serialized STRING bytes at the UNION boundary, including Flink's replacement of isolated
surrogates.
Multiple JSON_VALUE outputs, nested unions and ordinary STRING branches are covered. A producing
JSON Calc may also project safe character literals, direct character references from a
UTF-8-verified producer, typed NULLs and non-character values that do not consume character
inputs. Additional character computations, character-dependent filters and user-defined
function callbacks remain outside this admission.

The JSON input retains original Java UTF-16 until native parsing finishes. The output is ordinary
UTF-8, matching Flink's row serialization on the fan-in edge. In the released-Flink SQL tests,
an isolated surrogate becomes `?` before the row sink observes it; preserving that surrogate
through Arrow IPC would change the sink's observed value. The tests capture code units inside
a row sink, before result collection can hide a mismatch. Fused scalar consumers still retain
original UTF-16 inside their generated expression as described in [Calc](calc-filter.md#json_value).
Direct binary-to-character CAST and TRY_CAST use the same serialized boundary. An implicit
VARCHAR widening in a UNION branch keeps the bounded cast's result before serialization.
Padding and overlay projections also use this row-sink boundary and retain their native Calc.
Both branches can feed a grouping exchange when their edited keys satisfy the
[serialized grouping contract](group-by.md). The native union forwards each branch's
rows without changing their representation.
Affected legacy `BINARY(n)` casts and Flink 1.18 `ENCODE` can forward their physical variable-width
vectors through the final union. The row sink sees the actual bytes and the original SQL type.


At the entry transpose, a parse-only document marker allows redundant caches to be omitted:
valid lazy Java strings encode losslessly, and materialized ASCII strings must match their bytes
exactly. Malformed UTF-16 and mismatched caches retain their original units. This marker is internal,
is distinct in the planner's reuse digest, and does not change general string or collection handling.

A non-final optimizer block, a consumer above a JSON-derived union, JSON_QUERY, composed character
results, or a native columnar sink retains the identity fallback. Stock Flink can distinguish
surrogate keys from a literal `?` during grouping even when their final sink encodings match.
JSON-derived STRING grouping, joining and sorting retain Flink's evaluation. See
[#239](https://github.com/datafusion-contrib/StreamFusion/issues/239) for the wider SQL/JSON scope.

## Fallback

- **An inconvertible row type** — a column (or nested leaf) outside the Arrow boundary's supported
  types falls the operator back, dragging the whole query with it per the
  [all-or-nothing island rule](index.md#the-all-or-nothing-island).

## Not a fallback: `UNION` (distinct)

Plain `UNION` isn't planned as this operator at all — Flink's own optimizer rewrites duplicate
elimination into a `GROUP BY` before the plan reaches us, so a distinct union accelerates through
the [GROUP BY](group-by.md) path instead. It never reaches the `Union` matcher, so there's nothing
here for it to decline.
