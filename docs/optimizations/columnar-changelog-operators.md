# All native operators are columnar; changelog operators converted

**Applies to:** GROUP BY aggregate, updating join, Top-N, compatible Calc/watermark chains

A row-fed native operator forces a transpose on every batch even inside an all-native chain, so
Arrow-in/Arrow-out is the standing rule and the row-fed GROUP BY / updating join / Top-N variants
were deleted once columnar ones existed.

The relational planner builds columnar islands. Captured stock-plan lowering can retain host
operators when their contracts are unverified, so its actual runtime boundaries must also be
checked; a native-looking relational plan alone does not prove an uninterrupted columnar chain.

## Restore rowtime binding without a row round trip

Stock ExecNodes describe physical timestamp fields, while their captured Rex references can
still carry the rowtime indicator. Comparing those two types literally kept the projection
after a native watermark on Flink, with Arrow-to-row and row-to-Arrow conversions around it.
JFR showed row getters and RowData copying in this retained host segment.

Restore the captured indicator in the expression input schema only when its ordinary timestamp
matches the physical field in precision, nullability and time-zone family. Keep processing-time,
conflicting references and real type differences guarded. The timestamp buffers, string/cache
transport and watermark emission boundaries do not change. Require consumed work in both
pre-watermark and post-watermark Calcs to prevent the extra boundary from returning.

The [initial complete-job follow-up](../benchmarks/json-string-consumers.md#rowtime-binding-follow-up)
reduced the million-row nested-time/window median from 1,455 ms to 798 ms, versus paired stock
1,070 ms: 1.82x over the preceding native route and 1.34x over stock. Both perimeter conversions
remain included. The 100,000-row job still loses to stock, 167 ms versus 129 ms; the measurement
does not establish a latency win for short jobs.

The [subsequent ROW-payload correctness follow-up](../benchmarks/json-string-consumers.md#row-payload-preservation-follow-up)
retains authoritative binary ROW bytes as well as nested strings without reintroducing the
interior host boundary. Its separate cohort records 777 ms versus paired stock 842 ms at a
million rows (about 1.08x), and 164 ms versus stock 118 ms for the short job. Keep both cohorts:
the stock controls differ across JVM runs, so their ratios do not isolate a sidecar cost or gain.

## Stateless changelog filtering

DropUpdateBefore remains inside the Arrow chain. A borrowed row-kind scan forwards an unchanged
batch without spending a shared consumer's ownership, entering JNI or allocating Arrow buffers.
A fully discarded batch closes its owned input directly. Mixed batches use one Arrow mask across
all columns and sidecars, retaining stream timestamps and selecting row lineage consistently.

A row source feeding only this filter and a row sink stays on Flink by default. CPU profiling of
the initial implementation showed column conversion, field access and Arrow filtering/copy work
around a predicate Flink evaluates directly on RowData. Avoiding that whole round trip is cheaper
than optimizing the mask alone; the explicit standalone opt-in remains available for evaluation.

Six complete updating UNNEST jobs improve 1.08–1.70× over stock and 1.08–1.95× over the preceding
revision. The original blocked DATE-array workload moves from 2.196 s prior StreamFusion to
1.466 s native (paired stock 2.311 s). The initial lone-filter result loses, 0.713 s native versus
0.476 s stock, so that path is not the default. Full configuration, ranges and all 150 trials live
on the [operator page](../operators/drop-update-before.md#validation-and-measurement) and in its
linked raw artifact; the table includes both Arrow boundaries and all startup costs.
