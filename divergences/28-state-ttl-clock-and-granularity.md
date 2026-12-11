# 28 — State TTL: clock sampling and expiry granularity

Native idle-state TTL (`table.exec.state.ttl`) replicates Flink's `StateTtlConfig` as the table
runtime configures it — `OnCreateAndWrite`, `NeverReturnExpired`, expired ⟺ `last_write + ttl <=
now` — but diverges from Flink's mechanics in five deliberate ways. All five are invisible outside
timing windows that wall-clock TTL already makes non-deterministic in Flink itself.

## Per-call clock sampling

Flink reads `System.currentTimeMillis()` inside every state access (`TtlTimeProvider.DEFAULT`).
The native operators sample the clock once per ingest call — the host passes its
`ProcessingTimeService` reading (the same wall clock in production) as a JNI argument, and every
row of the batch shares it. The difference is bounded by one batch's processing time, well inside
the run-to-run jitter Flink's own per-access reads have. The win: the test harness steers the
service's clock, so expiry is deterministically testable at the operator level with no test-only
hooks. Corollary: the mini-batch flush paths replay staged work under the bundle's last ingest
clock instead of widening the flush ABI with a second clock argument.


Grouped retracting FIRST/LAST uses that same sampled clock for its arrival-order buckets.
Flink samples `System.currentTimeMillis()` inside the aggregate; a native Arrow call shares
one order clock while preserving row order within its bucket. Value-to-order and order-to-value
entries still own independent write timestamps, and expiry leaves the cached selected scalar
unchanged. This does not substitute a whole-group lifetime for those supporting maps. The
controlled operator tests separate host arrival-clock samples and independently steer the TTL
provider; native unit checks cover equal-clock buckets and their survivor refresh behavior.

Scalar/numeric single-phase DISTINCT membership uses that sampled clock with independent
per-value deadlines shared by filtered aggregates over the same argument. Expiry leaves
cached inner aggregates unchanged. Append-only duplicate reads do not refresh membership;
setting another filter bit does. Retracting counters write on admitted updates. Native raw
keyed snapshots preserve both the shared deadlines and cached values independently.

## Unbounded OVER: independent accumulator and DISTINCT view lifetimes

Released Flink 2.2.1 puts value TTL on the processing-time unbounded OVER accumulator but
opens its DISTINCT MapViews without TTL. Native expiry therefore resets only scalar folds;
existing memberships continue suppressing duplicates. Untouched raw scalar ages remain intact
and membership-only keys need no synthetic accumulator. Memory checkpoints distinguish their
absent scalar through a nullable TTL clock; persistent membership tables survive without a fold
row. Old pre-TTL snapshots adopt the restore clock, while an explicitly absent accumulator does
not. The stock canonical adapter keeps the released state schemas and serializers unchanged.
This follows Flink's lifecycle within the existing incremental OVER architecture rather than
Arroyo's per-timestamp window-execution retention. Benchmarking is deferred under #569.

## Temporal join and OVER: lazy check for the cleanup timer

Flink retention-bounds the temporal join not with per-value TTL but with one per-key
processing-time cleanup timer (deadline `now + 1.5×retention`, moved under a hysteresis rule,
clearing the key's whole state when it fires). The operator runtime now schedules one callback
for the minimum native per-key deadline. Each callback expires all keys due at its timestamp,
then schedules the next minimum. Moving the minimum cancels the prior callback. Cleanup remains
silent; retained per-key clocks re-arm native checkpoint recovery without a second persisted host
timer. The zero-or-one deadline result keeps `Long.MIN_VALUE` valid. Processing clock additions
and the planner-derived max retention preserve released Java-long wraparound.

Callback-driven execution disables lazy touch/sweep expiry, preserving mailbox input/callback
ordering. Native standalone callers retain lazy enforcement unless they bind host cleanup timers.
Both stores force expiry independently of event time when the callback fires. Finish retains
updated native deadlines without re-registering callbacks on a stopped processing-time service.

Both stores now refresh cleanup on actual event callbacks, including build-only callbacks.
Independent event callback ownership survives cleanup and recovery. Watermarks without callbacks
do not prune build versions; this preserves released Flink behavior for late probes. Native
checkpoints preserve signed per-key probe cursors, registered event values and orphan callbacks,
including metadata-only key groups. Representative released 2.2.1 temporal canonical transfer is verified directly from live state;
the stock compiled-plan loader now binds it automatically, while complete-job qualification
remains unfinished.

The OVER aggregate's rowtime deadline shapes retain the same lazy + sweep substitution. Flink's fired timer defers a rowtime key that still has buffered rows
awaiting a watermark, re-registering from the fire time (`fire + max`); our deferral re-arm runs
at the next lazy check or sweep instead (`check-time now + max`), which keeps the state
marginally longer — silent, and bounded by the lazy-check granularity. Bounded RANGE over rowtime
takes no retention because Flink's own function accepts none: its cleanup is the event-time frame
eviction derived from the frame bound, which the native buffer already applies.

Processing-time bounded ROWS now uses host processing-time callbacks in the operator runtime.
A single scheduled callback tracks the minimum of its native per-key cleanup deadlines; moving
that minimum cancels the prior callback. Each callback clears all keys due at its timestamp,
then re-arms the next deadline. This is equivalent to the released per-key queue because cleanup
is silent and these admitted aggregates have no user cleanup callbacks. The native state retains
all per-key deadlines, so native file/key-group restore and stock canonical import re-arm the
correct timer without adding a second persisted global timer. A zero-or-one JNI deadline result
keeps `Long.MIN_VALUE` valid. Callback-driven mode disables lazy touch/sweep expiration, preventing
premature cleanup of a newly registered past timer at the same host clock tick. Original native
standalone callers retain their lazy mode. The processing-time ROWS path also preserves Java's
wrapping retention/deadline arithmetic. Its stock canonical adapter exports the actual cleanup
ValueState and Void timer; idle state is already retired when a savepoint barrier arrives.

## Retracting Top-N: whole-buffer expiry

Flink's `RetractableTopNFunction` splits its state: a `ValueState<SortedMap>` treemap written on
every record for the partition, and a per-sort-key `MapState` written only when that sort key is
touched. Under TTL the two halves can expire independently, leaving internally inconsistent state
whose observable output is a hardcoded-lenient warn-and-skip. We model the treemap's clock only:
the whole buffer expires atomically on a head-entry timestamp refreshed by every processed record.
A partition idle past the retention loses everything at once (a stale retraction then finds
nothing and emits nothing — the same observable as Flink's lenient path); a partition Flink would
half-expire keeps its rows here. Hidden-rank OFFSET now retains independent sort-key counts because failed full-row retractions
change them even without TTL. Its expiry still follows the whole-buffer rule above; independent
per-sort-key TTL clocks are not modeled.

## Partition-derived variable Top-N bounds

Flink gives a variable rank bound its own first-value state and TTL. For all three rank strategies, the planner can avoid that extra state when a non-null bound is proven
to depend only on the partition keys: expiry and recreation must produce the same value. The
ranker reads the bound from input or retained payloads and keeps its existing row-state TTL and
checkpoint formats. Mini-batch flushes recover the bound from a retained row; an empty buffer
has no selected output.

Independently changing non-null bounds use first-bound state for all three rank strategies.
The update-fast path is admitted only with TTL disabled. There is no corresponding Arroyo Top-N operator to reuse. The native store packs the bound and its creation
timestamp beside the ranked rows in one partition value, while preserving Flink's independently
expiring clocks. Bound-only values survive checkpoints and rescaling. The RocksDB storage TTL
prefix uses the newest row or bound write: only when both have expired may it drop the whole value.
Per-value checks still expire the bound without refreshing it when rows change. The canonical
snapshot carries optional bound metadata and a key-only row for an empty ranked buffer; row-only
snapshots retain their existing layout. Projected ranks retain Flink's overflow tie group because
an independently expiring bound may subsequently widen. The general retracting buffer retains
all rows, and a last-row deletion preserves the bound-only value. A first retraction initializes
the bound even when it finds no row. Its row TTL still uses the whole-buffer model above, while
the bound expires independently.

Following Comet's batch JNI boundary, each ingest returns the bound-mismatch count alongside
its existing Arrow export instead of calling Java for each row. Arrow ownership is unchanged.
This path preserves per-record output even under mini-batching: a net diff after bound expiry
would manufacture deletions absent from Flink's stream. Mini-batched stateful producers also stay
on Flink when they can reorder which proposal establishes the bound; source changelogs through
row-local transformations and exchanges are supported. The update-fast persistent buffer uses
this same optional bound trailer and canonical metadata, preserving the old row-only codec.

The controlled-clock update-fast oracle shows that a row ingested at 5000 with 1000 ms TTL
and first flushed by a checkpoint at 5750 remains in Flink's map state at 6000. The bound
written at 5000 expires at 6000. The native ranker matches those separate clocks for changing
bounds with a unique sort key, including when a checkpoint or a size eviction refreshes a dirty row.
The cache itself expires on the worker's monotonic timer and can discard unflushed copies.
For tied integral keys on native RocksDB, the last serialized key wins at a duplicate inner
rank after restore. Native state also retains each hidden row for unique-key lookup, matching
Flink's separate row map. Heap tie recovery retains stock execution while its iteration order
remains unverified. Nullable fixed-width bounds use zero at a verified serialized input while
retaining SQL NULL in the payload. The remaining carrier and tie cases are tracked in
[#104](https://github.com/datafusion-contrib/StreamFusion/issues/104).

## Proctime keep-last dedup: which Flink to match

Flink's identical-row suppression in proctime keep-last dedup compares `RowKind` through its
generated equaliser, and its heap state backend aliases the stored row with the emitted one — so a
key suppresses duplicates only until its first update mutates the stored kind to `UPDATE_AFTER`,
after which identical rows re-emit forever. On RocksDB the stored bytes keep the pre-mutation
kind and suppression keeps working. Flink's own output therefore differs across its state
backends; we match the heap backend (the one the parity harness runs against), and persist the
stored kind in snapshots as the heap backend effectively does.

## No resurrection when the retention grows across a restore

Physical cleanup (the memory sweep or RocksDB compaction filter) removes rows that
were expired under the retention in force at the time. Restoring with a larger
`table.exec.state.ttl` cannot bring them back. Flink documents the identical caveat for its
RocksDB compaction filter; keeping the retention out of the persistent table schema (it is passed
per session, never stamped) ensures a stale value can at least never drive future drops.
