use crate::*;
use arrow::array::{Float32Array, Float64Array, Int32Builder, Int8Builder};

mod window_canonical;
mod window_output;

mod append_top1;
mod canonical;
#[cfg(test)]
mod first_bound_tests;
#[cfg(test)]
mod non_time_row_number_tests;
mod retract_offset;
mod retract_state;
#[cfg(all(test, feature = "rocksdb-state"))]
mod rocks_memory_tests;
#[cfg(test)]
mod stock_state_tests;
mod update_cache;

fn canonical_partition_input(
    batch: &RecordBatch,
    columns: &[usize],
    descriptor: &[i32],
) -> Result<Option<RecordBatch>, DataFusionError> {
    if descriptor.first() != Some(&i32::MIN)
        || columns.iter().any(|&column| column >= batch.num_columns())
        || !columns
            .iter()
            .any(|&column| crate::flink_key::binary_row_payload(batch.column(column).data_type()))
    {
        return Ok(None);
    }
    crate::flink_key::canonical_stock_row_key_batch(batch.clone(), columns, descriptor).map(Some)
}

fn sort_array(array: &ArrayRef) -> ArrayRef {
    use arrow::array::AsArray;
    use arrow::datatypes::{Float32Type, Float64Type};
    match array.data_type() {
        DataType::Float32 => Arc::new(
            array
                .as_primitive::<Float32Type>()
                .unary::<_, Float32Type>(|v| if v == 0.0 { 0.0 } else { v }),
        ),
        DataType::Float64 => Arc::new(
            array
                .as_primitive::<Float64Type>()
                .unary::<_, Float64Type>(|v| if v == 0.0 { 0.0 } else { v }),
        ),
        _ => streamfusion_bridge::ordering::canonical_ordering_column(array),
    }
}

fn floating_group_start(row: &TopNRow) -> bool {
    row.sort_count.is_some_and(|count| count < -1)
}

fn floating_group_size(row: &TopNRow) -> usize {
    let tagged = row.sort_count.expect("floating ROW_NUMBER group header");
    assert!(tagged < -2, "invalid floating ROW_NUMBER group length");
    (-tagged - 2) as usize
}

struct FloatingRowNumberOrder {
    bounds: arrow::row::Rows,
}

impl FloatingRowNumberOrder {
    fn new(sort: &RowConverter, data_type: &DataType) -> Self {
        let values: ArrayRef = match data_type {
            DataType::Float32 => Arc::new(Float32Array::from(vec![
                None,
                Some(f32::NEG_INFINITY),
                Some(f32::INFINITY),
            ])),
            DataType::Float64 => Arc::new(Float64Array::from(vec![
                None,
                Some(f64::NEG_INFINITY),
                Some(f64::INFINITY),
            ])),
            _ => unreachable!(),
        };
        Self {
            bounds: sort
                .convert_columns(&[values])
                .expect("floating rank bounds"),
        }
    }

    fn is_nan(&self, key: arrow::row::Row<'_>) -> bool {
        key < self.bounds.row(1) || key > self.bounds.row(2)
    }

    fn compare(&self, left: arrow::row::Row<'_>, right: arrow::row::Row<'_>) -> std::cmp::Ordering {
        let null = self.bounds.row(0);
        if left != null && right != null && (self.is_nan(left) || self.is_nan(right)) {
            std::cmp::Ordering::Equal
        } else {
            left.cmp(&right)
        }
    }

    fn position(
        &self,
        buffer: &[TopNRow],
        incoming: arrow::row::Row<'_>,
    ) -> (usize, Option<usize>) {
        let mut start = 0;
        while start < buffer.len() {
            let end = start + floating_group_size(&buffer[start]);
            // Flink scans groups in their retained order and replaces a matching group's
            // comparison key with the latest row's key. NaN makes this order non-transitive.
            match self.compare(buffer[end - 1].sort.row(), incoming) {
                std::cmp::Ordering::Equal => return (end, Some(start)),
                std::cmp::Ordering::Greater => return (start, None),
                std::cmp::Ordering::Less => start = end,
            }
        }
        (start, None)
    }
}

fn normalize_restored_sort_keys(buffer: &mut [TopNRow], sort: &RowConverter) {
    let arrays = sort
        .convert_rows(buffer.iter().map(|entry| entry.sort.row()))
        .expect("decode restored sort keys");
    let arrays: Vec<_> = arrays.iter().map(sort_array).collect();
    let keys = sort
        .convert_columns(&arrays)
        .expect("normalize restored sort keys");
    for (row, entry) in buffer.iter_mut().enumerate() {
        entry.sort = keys.row(row).owned();
    }
    if !buffer.iter().any(floating_group_start) {
        buffer.sort_by(|a, b| a.sort.cmp(&b.sort));
    }
}

/// One ORDER BY column for the Top-N comparator: which column, ascending vs descending, and whether
/// nulls sort first (independent of direction, as in SQL `NULLS FIRST`/`LAST`).
#[derive(Clone)]
pub(crate) struct SortColumn {
    pub(crate) index: usize,
    pub(crate) ascending: bool,
    pub(crate) nulls_first: bool,
}

/// Orders two rows by the sort columns, returning the first column's decision. Null placement
/// follows `nulls_first` and is not flipped by `ascending`; the value comparison is.
pub(crate) fn compare_rows(
    a: &[ScalarValue],
    b: &[ScalarValue],
    sort: &[SortColumn],
) -> std::cmp::Ordering {
    use std::cmp::Ordering::Equal;
    for s in sort {
        let (x, y) = (&a[s.index], &b[s.index]);
        let ord = match (x.is_null(), y.is_null()) {
            (true, true) => Equal,
            (true, false) => {
                if s.nulls_first {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Greater
                }
            }
            (false, true) => {
                if s.nulls_first {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Less
                }
            }
            (false, false) => {
                let c = match (x, y) {
                    (ScalarValue::Float32(Some(x)), ScalarValue::Float32(Some(y))) => {
                        x.partial_cmp(y).unwrap_or(Equal)
                    }
                    (ScalarValue::Float64(Some(x)), ScalarValue::Float64(Some(y))) => {
                        x.partial_cmp(y).unwrap_or(Equal)
                    }
                    _ => x.partial_cmp(y).unwrap_or(Equal),
                };
                if s.ascending {
                    c
                } else {
                    c.reverse()
                }
            }
        };
        if ord != Equal {
            return ord;
        }
    }
    Equal
}

/// Append-only streaming Top-N (`ROW_NUMBER() OVER (PARTITION BY … ORDER BY …) <= N`). Per partition
/// it keeps the top `limit` rows sorted by the order keys (ties in arrival order), exactly the host's
/// append-only bounded buffer.
///
/// With the rank number **not** projected (`output_rank_number = false`): on each input row it
/// inserts into the buffer; if that overflows the limit it drops the last (rank N+1) — emitting
/// nothing if the new row is the one dropped, else a DELETE of the displaced row — and otherwise
/// emits the new row as an INSERT. Output is the input columns plus the `$row_kind$` byte.
///
/// With the rank number projected (`output_rank_number = true`): a row entering at rank `r` shifts
/// everyone below it down by one, so the operator emits the cascade Flink's `AppendOnlyTopNFunction`
/// does — for each rank from `r` to the buffer end, UPDATE_BEFORE(old occupant)/UPDATE_AFTER(new
/// occupant), and an INSERT for the row taking a brand-new rank; a row pushed past `limit` is
/// retracted by the UPDATE_BEFORE at the last rank (no separate delete). Output appends the rank
/// (a bigint) before the `$row_kind$` byte.
/// arrow-row encoders for a Top-N, built once from the first batch's column types and reused: the
/// partition key, the memcomparable sort key (per-column ASC/DESC + null placement), and the
/// value-encoded full row.
pub(crate) struct TopNConverters {
    partition: RowConverter,
    // Arc-shared: the state codec re-derives sort keys and payload rows on hydration, and
    // arrow-row rejects rows decoded by a different converter INSTANCE — the codec and the
    // operator must literally share these two.
    sort: Arc<RowConverter>,
    payload: Arc<RowConverter>,
    floating_sort: bool,
}

impl TopNConverters {
    /// Builds the three arrow-row converters from a batch's column types.
    pub(crate) fn build(
        batch: &RecordBatch,
        arity: usize,
        partition_columns: &[usize],
        sort_columns: &[SortColumn],
    ) -> Self {
        Self::try_build(batch, arity, partition_columns, sort_columns).expect("top-n converters")
    }

    fn try_build(
        batch: &RecordBatch,
        arity: usize,
        partition_columns: &[usize],
        sort_columns: &[SortColumn],
    ) -> Result<Self, DataFusionError> {
        if arity > batch.num_columns()
            || partition_columns.iter().any(|&column| column >= arity)
            || sort_columns.iter().any(|column| column.index >= arity)
        {
            return Err(DataFusionError::Execution(
                "invalid Top-N column layout".into(),
            ));
        }
        let payload = RowConverter::new(
            (0..arity)
                .map(|i| SortField::new(batch.column(i).data_type().clone()))
                .collect(),
        )?;
        // A plain LIMIT (no ORDER BY) has zero sort columns; like the empty partition key, encode a
        // constant dummy so all rows compare equal and the buffer preserves arrival order (Flink's
        // first-n by arrival). With sort columns present, encode them memcomparable with their options.
        let sort = if sort_columns.is_empty() {
            RowConverter::new(vec![SortField::new(DataType::Boolean)])?
        } else {
            RowConverter::new(
                sort_columns
                    .iter()
                    .map(|s| {
                        SortField::new_with_options(
                            batch.column(s.index).data_type().clone(),
                            SortOptions {
                                descending: !s.ascending,
                                nulls_first: s.nulls_first,
                            },
                        )
                    })
                    .collect(),
            )?
        };
        // A global Top-N (LIMIT / SortLimit with no PARTITION BY) has zero partition columns; arrow-row
        // can't encode N rows of no columns, so key on a constant dummy column (all rows → one group),
        // exactly as the group-aggregate keying does.
        let partition = RowConverter::new(if partition_columns.is_empty() {
            vec![SortField::new(DataType::Boolean)]
        } else {
            partition_columns
                .iter()
                .map(|&column| SortField::new(batch.column(column).data_type().clone()))
                .collect()
        })?;
        Ok(TopNConverters {
            partition,
            sort: Arc::new(sort),
            payload: Arc::new(payload),
            floating_sort: sort_columns.iter().any(|s| {
                matches!(
                    batch.column(s.index).data_type(),
                    DataType::Float32 | DataType::Float64
                )
            }),
        })
    }

    /// Builds the converter set from the operator's declared input type — the persistent path,
    /// which must share these instances with its state codec before any batch arrives.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn from_declared(
        schema: &SchemaRef,
        partition_columns: &[usize],
        sort_columns: &[SortColumn],
    ) -> Self {
        let empty = RecordBatch::new_empty(schema.clone());
        Self::build(&empty, empty.num_columns(), partition_columns, sort_columns)
    }
}

/// A buffered Top-N row as compact arrow-row bytes: its memcomparable sort key and the value-encoded
/// full row. No per-cell `ScalarValue`, so a buffer insert and the rank cascade move/clone a single
/// byte buffer rather than deep-cloning every column (notably the heap strings that dominated the
/// `ScalarValue` path's malloc/clone churn). `OwnedRow` is `Ord`/`Eq` by those bytes, so ordering and
/// the full-row equality the eviction needs are byte compares.
/// A buffered Top-N row: the memcomparable sort key and the value-encoded full row. The payload is an
/// `Arc` because the with-rank cascade emits the same buffered row multiple times (as a `-U` at one
/// rank and a `+U` at the next); sharing it makes those emits refcount bumps rather than a byte-buffer
/// clone each — the allocator churn a differential profile pinned as the Top-N's cost over Flink (which
/// reuses `BinaryRowData`). The decode back to Arrow still happens once per emitted row, on flush.
#[derive(Clone)]
pub(crate) struct TopNRow {
    pub(crate) sort: OwnedRow,
    pub(crate) payload: Arc<OwnedRow>,
    // Hidden-rank emissions mutate Flink's retained RowData header. The first row of each
    // sort-key list also carries its independent count; None denotes the legacy list length.
    pub(crate) stored_kind: i8,
    pub(crate) sort_count: Option<i64>,
    /// Wall-clock millis of the entry's last write (Flink state-TTL); stays 0 while TTL is off.
    /// Append-only granularity is the sort-key list (Flink's `MapState<sortKey, List<row>>`): every
    /// write to a list refreshes all its rows, so byte-equal sort keys always share one timestamp.
    /// The retracting ranker instead expires the WHOLE buffer on the head entry's clock (see the
    /// divergence note on its push).
    pub(crate) ts_ms: i64,
}

#[derive(Clone, Copy)]
struct FirstRankEnd {
    value: i64,
    written_at: i64,
}

#[derive(Clone)]
pub(crate) struct TopNPartition<R = TopNRow> {
    rows: Vec<R>,
    first_rank_end: Option<FirstRankEnd>,
    retract: Option<Box<retract_state::RetractingState>>,
}

impl<R> Default for TopNPartition<R> {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            first_rank_end: None,
            retract: None,
        }
    }
}

impl<R> std::ops::Deref for TopNPartition<R> {
    type Target = Vec<R>;

    fn deref(&self) -> &Self::Target {
        &self.rows
    }
}

impl<R> std::ops::DerefMut for TopNPartition<R> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.rows
    }
}

impl<R> TopNPartition<R> {
    fn has_state(&self) -> bool {
        !self.rows.is_empty()
            || self.first_rank_end.is_some()
            || self.retract.as_ref().is_some_and(|state| state.has_state())
    }

    fn expire_rank_end(&mut self, ttl: StateTtl) {
        if self
            .first_rank_end
            .is_some_and(|bound| ttl.expired(bound.written_at))
        {
            self.first_rank_end = None;
        }
    }

    fn rank_end(&mut self, proposed: i64, ttl: StateTtl, invalid: &mut u64) -> i64 {
        self.expire_rank_end(ttl);
        let bound = self.first_rank_end.get_or_insert(FirstRankEnd {
            value: proposed,
            written_at: ttl.now(),
        });
        if bound.value != proposed {
            *invalid += 1;
        }
        bound.value
    }
}

const TOPN_BOUND_BYTES: usize = std::mem::size_of::<Option<FirstRankEnd>>()
    + std::mem::size_of::<Option<Box<retract_state::RetractingState>>>();
const FIRST_BOUND_MAGIC: &[u8; 8] = b"SFRANK01";
const RAW_RANK_END: &str = "$rank_end$";
const RAW_RANK_END_TS: &str = "$rank_end_ts$";
const RAW_RETRACT_STATE: &str = "$retract_state$";

fn topn_staged_entry_bytes(key: &ByteKey, old: &Vec<Arc<OwnedRow>>) -> usize {
    // The key is owned once by the lookup map and once by the deterministic first-touch vector.
    byte_key_bytes(&key.0)
        + key.len()
        + std::mem::size_of::<ByteKey>()
        + std::mem::size_of::<Vec<Arc<OwnedRow>>>()
        + old.capacity() * std::mem::size_of::<Arc<OwnedRow>>()
}

fn topn_staged_resident_bytes(key: &ByteKey, old: &Vec<Arc<OwnedRow>>) -> usize {
    // A replaced winner can survive only through its preimage. Shared payloads are conservatively
    // counted here too, rather than losing their reservation when a read-through store releases them.
    topn_staged_entry_bytes(key, old)
        + old
            .iter()
            .map(|row| {
                row.row().data().len()
                    + std::mem::size_of::<OwnedRow>()
                    + 2 * std::mem::size_of::<usize>()
            })
            .sum::<usize>()
}

fn account_topn_state<V>(
    memory: &mut OperatorMemory,
    store: &mut impl KeyedStateStore<V>,
    delta: isize,
    staged_bytes: impl FnOnce() -> usize,
) -> Result<(), DataFusionError> {
    let store_delta = store.footprint_delta();
    store.account_memory()?;
    if memory.tracking() {
        if store.owns_memory() {
            memory.set(staged_bytes());
        } else if let Some(resident) = store.resident_bytes() {
            memory.set(resident + staged_bytes());
        } else {
            memory.record(delta + store_delta);
        }
        memory.account()?;
    }
    Ok(())
}

pub(crate) struct TopNRanker<S: KeyedStateStore<TopNPartition> = MemoryTopNStore> {
    partition_columns: Vec<usize>,
    key_timestamp_precisions: Vec<i32>,
    sort_columns: Vec<SortColumn>,
    limit: i64,
    rank_end_column: Option<usize>,
    first_bound: bool,
    non_time_row_number: bool,
    invalid_top_size: u64,
    generate_update_before: bool,
    output_rank_number: bool,
    // Mini-batch mode: emit the NET rank diff per logical bundle (old top-N vs new top-N for each
    // touched partition) instead of the host's per-record -U/+U cascade. Gated on the host plan
    // running mini-batch, whose parity contract is the collapsed changelog — which the diff
    // preserves exactly — rather than the per-record byte sequence (see divergences/20).
    net_diff: bool,
    top1_fast: bool,
    // Idle-state retention millis (0 = off — Flink's default). Expiry is silent: downstream only
    // ever saw +I's from the append-only ranker, and Flink emits nothing when rank state expires.
    ttl_ms: i64,
    // When the last full expiry sweep ran; the sweep reclaims partitions never touched again, at
    // most once per TTL period (expiry itself is enforced lazily at each partition touch).
    last_sweep_ms: i64,
    schema: Option<SchemaRef>,
    converters: Option<TopNConverters>,
    // Keyed by the partition key's Flink BinaryRow bytes — the encoding every keyed store speaks
    // (its hash IS the Flink key group) — probed borrowed, so a row for an existing partition (or
    // one dropped at rank > N) allocates nothing.
    groups: S,
    // Transient mini-batch preimages, captured once per partition in deterministic first-touch
    // order and drained at the next logical boundary.
    staged_order: Vec<ByteKey>,
    // None marks a first touch whose Top-1 winner is still unchanged; capture only on a later change.
    staged_old_tops: HashMap<ByteKey, Option<Vec<Arc<OwnedRow>>>>,
    pub(crate) memory: OperatorMemory,
}

/// The resident default backend for the Top-N buffer store (see `state/` for the seam).
pub(crate) type MemoryTopNStore = MemoryStateStore<TopNPartition>;

/// Estimated footprint of one buffered Top-N entry (sort key + payload row + container overhead).
pub(crate) fn topn_entry_bytes(entry: &TopNRow) -> usize {
    entry.sort.row().as_ref().len()
        + entry.payload.row().as_ref().len()
        + GROUP_ENTRY_OVERHEAD
        + std::mem::size_of::<(Option<i64>, i8)>()
}

/// The Top-N buffer's persistent backend: the generic persistent store under the raw whole-list
/// codec — one RocksDB value per partition key holding the ordered buffer.
#[cfg(feature = "rocksdb-state")]
pub(crate) type RocksTopNStore = crate::state::RocksStore<TopNStateCodec>;

/// The Top-N value codec for the persistent store: raw — `[n_rows: u32 LE]`, then per buffered row
/// `[sort_len: u32 LE][sort][payload_len: u32 LE][payload][ts_ms: i64 LE]`, in buffer order. The
/// element order IS the ranker's sort-plus-arrival invariant, so the round trip must not reorder;
/// the sort and payload bytes are the ranker's own arrow-row encodings, parsed back through the
/// SAME converter instances the operator ranks with (arrow-row rejects rows from another
/// instance). The store-level TTL prefix carries the buffer's NEWEST row clock, so compaction only
/// drops a value once every row expired; per-row expiry stays the ranker's lazy prune, exactly as
/// on the memory backend.
/// Hidden-rank OFFSET appends a per-row `(kind: i8, sort_count: i64)` trailer; -1 means no explicit
/// count. An absent trailer restores legacy INSERT kinds and implicit list-length counts.
#[cfg(feature = "rocksdb-state")]
pub(crate) struct TopNStateCodec {
    sort: Arc<RowConverter>,
    payload: Arc<RowConverter>,
    floating_sort: bool,
}

#[cfg(feature = "rocksdb-state")]
impl TopNStateCodec {
    pub(crate) fn new(converters: &TopNConverters) -> Self {
        TopNStateCodec {
            sort: Arc::clone(&converters.sort),
            payload: Arc::clone(&converters.payload),
            floating_sort: converters.floating_sort,
        }
    }
}

#[cfg(feature = "rocksdb-state")]
impl crate::state::RocksStateCodec for TopNStateCodec {
    type Value = TopNPartition;
    fn resident_bytes(&self, value: &TopNPartition) -> usize {
        std::mem::size_of::<TopNPartition>()
            + value
                .retract
                .as_ref()
                .map_or(0, |state| state.resident_bytes())
            + value.capacity() * std::mem::size_of::<TopNRow>()
            + value
                .iter()
                .map(|entry| {
                    entry.sort.row().data().len()
                        + entry.payload.row().data().len()
                        + std::mem::size_of::<OwnedRow>()
                        + 2 * std::mem::size_of::<usize>()
                })
                .sum::<usize>()
    }

    fn supported(&self) -> bool {
        true
    }
    fn value_fields(&self) -> Vec<(String, DataType)> {
        vec![("rows".to_string(), DataType::Binary)]
    }
    fn value_bytes(&self, value: &TopNPartition) -> usize {
        if let Some(state) = &value.retract {
            return state.encoded_bytes();
        }
        4 + if value.first_rank_end.is_some() {
            24
        } else {
            0
        } + value
            .iter()
            .map(|entry| 16 + entry.sort.row().data().len() + entry.payload.row().data().len())
            .sum::<usize>()
            + if value
                .iter()
                .any(|row| row.sort_count.is_some() || row.stored_kind != 0)
            {
                9 * value.len()
            } else {
                0
            }
    }
    fn write_ms(&self, value: &TopNPartition) -> i64 {
        if let Some(state) = &value.retract {
            return state.write_ms();
        }
        value
            .iter()
            .map(|entry| entry.ts_ms)
            .chain(value.first_rank_end.map(|bound| bound.written_at))
            .max()
            .unwrap_or(0)
    }
    fn raw(&self) -> bool {
        true
    }
    fn raw_write(&self, value: &TopNPartition, out: &mut Vec<u8>) {
        if let Some(state) = &value.retract {
            assert!(value.rows.is_empty() && value.first_rank_end.is_none());
            state.write_encoded(out).expect("valid retracting state");
            return;
        }
        out.extend_from_slice(&(value.len() as u32).to_le_bytes());
        for entry in value.iter() {
            write_length_prefixed(out, entry.sort.row().data());
            write_length_prefixed(out, entry.payload.row().data());
            out.extend_from_slice(&entry.ts_ms.to_le_bytes());
        }
        if value
            .iter()
            .any(|row| row.sort_count.is_some() || row.stored_kind != 0)
        {
            for entry in value.iter() {
                out.push(entry.stored_kind as u8);
                out.extend_from_slice(&entry.sort_count.unwrap_or(-1).to_le_bytes());
            }
        }
        if let Some(bound) = value.first_rank_end {
            out.extend_from_slice(FIRST_BOUND_MAGIC);
            out.extend_from_slice(&bound.value.to_le_bytes());
            out.extend_from_slice(&bound.written_at.to_le_bytes());
        }
    }
    fn raw_decoded_bytes(&self, bytes: &[u8]) -> usize {
        if bytes.starts_with(retract_state::STATE_VERSION) {
            return bytes.len().saturating_mul(4);
        }
        let count = u32::from_le_bytes(bytes[..4].try_into().expect("top-n row count")) as usize;
        bytes
            .len()
            .saturating_add(count.saturating_mul(
                std::mem::size_of::<TopNRow>()
                    + 2 * std::mem::size_of::<OwnedRow>()
                    + 2 * std::mem::size_of::<usize>(),
            ))
            .saturating_add(std::mem::size_of::<TopNPartition>())
    }

    fn from_raw(&self, bytes: &[u8]) -> TopNPartition {
        if bytes.starts_with(retract_state::STATE_VERSION) {
            return TopNPartition {
                retract: Some(Box::new(
                    retract_state::RetractingState::decode(bytes, &self.sort, &self.payload)
                        .expect("valid persisted retracting state"),
                )),
                ..Default::default()
            };
        }
        let mut cursor = RawListCursor::new(bytes);
        let sort_parser = self.sort.parser();
        let payload_parser = self.payload.parser();
        let mut buffer: Vec<_> = (0..cursor.u32())
            .map(|_| TopNRow {
                stored_kind: 0,
                sort_count: None,
                sort: sort_parser.parse(cursor.bytes()).owned(),
                payload: Arc::new(payload_parser.parse(cursor.bytes()).owned()),
                ts_ms: cursor.i64(),
            })
            .collect();
        if !buffer.is_empty()
            && (cursor.bytes.len() == 9 * buffer.len()
                || cursor.bytes.len() == 9 * buffer.len() + 24)
        {
            for entry in &mut buffer {
                entry.stored_kind = cursor.bytes[0] as i8;
                cursor.bytes = &cursor.bytes[1..];
                let count = cursor.i64();
                entry.sort_count = (count != -1).then_some(count);
            }
        }
        let first_rank_end = if cursor.bytes.is_empty() {
            None
        } else {
            assert_eq!(cursor.bytes.len(), 24, "invalid first-bound state trailer");
            assert_eq!(
                &cursor.bytes[..8],
                FIRST_BOUND_MAGIC,
                "unknown first-bound state version"
            );
            cursor.bytes = &cursor.bytes[8..];
            Some(FirstRankEnd {
                value: cursor.i64(),
                written_at: cursor.i64(),
            })
        };
        if self.floating_sort && !buffer.is_empty() {
            normalize_restored_sort_keys(&mut buffer, &self.sort);
        }
        TopNPartition {
            rows: buffer,
            first_rank_end,
            retract: None,
        }
    }
}

#[cfg(feature = "rocksdb-state")]
fn write_length_prefixed(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

/// Reads a raw list layout back: length-prefixed byte slices and fixed-width integers, in exactly
/// the order the writer appended them.
#[cfg(feature = "rocksdb-state")]
struct RawListCursor<'a> {
    bytes: &'a [u8],
}

#[cfg(feature = "rocksdb-state")]
impl<'a> RawListCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        RawListCursor { bytes }
    }

    fn u32(&mut self) -> usize {
        let (head, rest) = self.bytes.split_at(4);
        self.bytes = rest;
        u32::from_le_bytes(head.try_into().expect("u32 field")) as usize
    }

    fn i64(&mut self) -> i64 {
        let (head, rest) = self.bytes.split_at(8);
        self.bytes = rest;
        i64::from_le_bytes(head.try_into().expect("i64 field"))
    }

    fn bytes(&mut self) -> &'a [u8] {
        let len = self.u32();
        let (head, rest) = self.bytes.split_at(len);
        self.bytes = rest;
        head
    }
}

/// Refreshes the whole tie group of the row just inserted at `pos`. Flink's append-only Top-N
/// state is `MapState<sortKey, List<row>>` and every insert writes the ENTIRE sort-key list back
/// (`dataState.put(sortKey, inputs)` in `AppendOnlyTopNFunction.processElement`), so all buffered
/// rows with a byte-equal sort key take this write's timestamp together. Ties sit contiguously
/// below the insertion point (`partition_point` places a new row after its equals), so the
/// downward walk covers the list.
fn refresh_sort_key_ties(buffer: &mut [TopNRow], pos: usize, now_ms: i64) {
    buffer[pos].ts_ms = now_ms;
    let mut i = pos;
    while i > 0 && buffer[i - 1].sort == buffer[pos].sort {
        i -= 1;
        buffer[i].ts_ms = now_ms;
    }
}

/// Refreshes the rows still sharing the evicted row's sort key: when eviction trims (rather than
/// empties) the last sort-key list, Flink writes the trimmed list back (`updateState` in
/// `AppendOnlyTopNHelper.processElementWithoutRowNumber`), refreshing it; a sole-member list is
/// removed with no write. Only the without-rank-number algorithm rewrites on eviction — the
/// with-rank path (`processElementWithRowNumber`) only removes sort keys wholly past the rank end.
fn refresh_evicted_ties(buffer: &mut [TopNRow], evicted: &TopNRow, now_ms: i64) {
    let mut i = buffer.len();
    while i > 0 && buffer[i - 1].sort == evicted.sort {
        i -= 1;
        buffer[i].ts_ms = now_ms;
    }
}

fn append_rank_state_end(buffer: &[TopNRow], limit: usize) -> usize {
    let mut end = limit.min(buffer.len());
    if end < buffer.len() {
        let overflow = &buffer[end].sort;
        while end < buffer.len() && buffer[end].sort == *overflow {
            end += 1;
        }
    }
    end
}

/// Drops a buffer's expired rows (Flink's expired map-state entries read as absent), returning the
/// reclaimed bytes when `track`. Silent by contract: expiry emits nothing downstream.
fn prune_expired_topn_rows(buffer: &mut Vec<TopNRow>, ttl: StateTtl, track: bool) -> isize {
    let mut reclaimed = 0isize;
    buffer.retain(|entry| {
        if ttl.expired(entry.ts_ms) {
            if track {
                reclaimed += topn_entry_bytes(entry) as isize;
            }
            false
        } else {
            true
        }
    });
    reclaimed
}

fn integral_rank_ends(array: &ArrayRef) -> Int64Array {
    arrow::compute::cast(array, &DataType::Int64)
        .expect("planner admitted an integral rank bound")
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("cast rank bound to BIGINT")
        .clone()
}

fn rank_end_at(ends: &Int64Array, row: usize) -> i64 {
    if ends.is_null(row) {
        // The released rank's primitive getter reads the zeroed BinaryRow slot.
        0
    } else {
        ends.value(row)
    }
}

impl TopNRanker {
    pub(crate) fn new(
        partition_columns: Vec<usize>,
        sort_columns: Vec<SortColumn>,
        limit: i64,
        output_rank_number: bool,
        net_diff: bool,
    ) -> Self {
        let key_arity = partition_columns.len();
        TopNRanker {
            partition_columns,
            key_timestamp_precisions: vec![-1; key_arity],
            sort_columns,
            limit,
            rank_end_column: None,
            first_bound: false,
            non_time_row_number: false,
            invalid_top_size: 0,
            generate_update_before: true,
            output_rank_number,
            net_diff,
            top1_fast: true,
            ttl_ms: 0,
            last_sweep_ms: 0,
            schema: None,
            converters: None,
            groups: MemoryTopNStore::default(),
            staged_order: Vec::new(),
            staged_old_tops: HashMap::default(),
            memory: OperatorMemory::unaccounted(),
        }
    }

    /// Bounds the per-partition buffers by the operator's task off-heap budget (negative =
    /// unaccounted), accounting any restored buffers immediately.
    pub(crate) fn with_memory_budget(mut self, budget_bytes: i64) -> Result<Self, DataFusionError> {
        let state: usize = self
            .groups
            .iter()
            .map(|(key, buffer)| {
                byte_key_bytes(&key.0)
                    + TOPN_BOUND_BYTES
                    + buffer.iter().map(topn_entry_bytes).sum::<usize>()
            })
            .sum();
        self.memory.attach("top-n", budget_bytes, state)?;
        Ok(self)
    }
}

impl<S: KeyedStateStore<TopNPartition>> TopNRanker<S> {
    fn account(&mut self, delta: isize) -> Result<(), DataFusionError> {
        account_topn_state(&mut self.memory, &mut self.groups, delta, || {
            self.staged_old_tops
                .iter()
                .map(|(key, old)| {
                    topn_staged_resident_bytes(key, old.as_ref().unwrap_or(&Vec::new()))
                })
                .sum()
        })
    }

    pub(crate) fn with_generate_update_before(mut self, enabled: bool) -> Self {
        self.generate_update_before = enabled;
        self
    }

    pub(crate) fn with_top1_fast(mut self, enabled: bool) -> Self {
        self.top1_fast = enabled;
        self
    }
    pub(crate) fn enable_first_bound(&mut self, generate_update_before: bool) {
        assert!(
            self.rank_end_column.is_some(),
            "first-bound state requires a variable bound"
        );
        self.first_bound = true;
        self.generate_update_before = generate_update_before;
        self.net_diff = false;
    }

    /// Selects a non-null integral bound column. Partition-invariant bounds need no extra state;
    /// changing bounds additionally enable the independent first-bound state.
    pub(crate) fn with_rank_end_column(mut self, column: i32) -> Self {
        self.rank_end_column = (column >= 0).then_some(column as usize);
        self
    }

    pub(crate) fn enable_non_time_row_number(&mut self) {
        assert!(self.limit == i64::MAX && self.output_rank_number);
        assert!(!self.net_diff && !self.first_bound && self.rank_end_column.is_none());
        assert_eq!(self.ttl_ms, 0);
        self.non_time_row_number = true;
    }

    /// Moves this freshly built (empty, memory-backed) ranker's configuration onto another state
    /// backend; construction goes through `new` + builders first so backend choice stays
    /// orthogonal to the shape builders.
    pub(crate) fn with_backend<T: KeyedStateStore<TopNPartition>>(
        self,
        groups: T,
    ) -> TopNRanker<T> {
        TopNRanker {
            partition_columns: self.partition_columns,
            key_timestamp_precisions: self.key_timestamp_precisions,
            sort_columns: self.sort_columns,
            limit: self.limit,
            rank_end_column: self.rank_end_column,
            first_bound: self.first_bound,
            non_time_row_number: self.non_time_row_number,
            invalid_top_size: self.invalid_top_size,
            generate_update_before: self.generate_update_before,
            output_rank_number: self.output_rank_number,
            net_diff: self.net_diff,
            top1_fast: self.top1_fast,
            ttl_ms: self.ttl_ms,
            last_sweep_ms: self.last_sweep_ms,
            schema: self.schema,
            converters: self.converters,
            groups,
            staged_order: self.staged_order,
            staged_old_tops: self.staged_old_tops,
            memory: self.memory,
        }
    }

    /// Attaches the task off-heap budget for a backend that starts with nothing resident (a
    /// read-through store hydrates on demand; there is no restored map to pre-account).
    pub(crate) fn with_read_through_budget(
        mut self,
        budget_bytes: i64,
    ) -> Result<Self, DataFusionError> {
        self.memory.attach("top-n", budget_bytes, 0)?;
        self.groups.attach_memory(self.memory.state_memory());
        if self.top1_fast && self.limit == 1 && self.rank_end_column.is_none() {
            self.groups
                .enable_resident_cache(64 * 1024 * 1024, self.memory.temporary_reservation());
        }
        Ok(self)
    }

    /// The backing store, for backend-specific control paths (checkpointing a persistent store).
    pub(crate) fn store_mut(&mut self) -> &mut S {
        &mut self.groups
    }

    pub(crate) fn with_key_timestamp_precisions(
        mut self,
        key_timestamp_precisions: Vec<i32>,
    ) -> Self {
        self.key_timestamp_precisions = key_timestamp_precisions;
        self
    }

    /// Pre-installs a converter set built from declared types (the persistent path, which must share
    /// the codec's converters); the lazy first-batch build then never runs.
    pub(crate) fn with_converters(mut self, converters: TopNConverters) -> Self {
        self.converters = Some(converters);
        self
    }

    /// Pre-installs the payload schema alongside `with_converters` on the persistent path, so
    /// canonical snapshots work before the first input batch arrives.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn with_payload_schema(mut self, schema: SchemaRef) -> Self {
        self.schema = Some(schema);
        self
    }

    /// Builds the three arrow-row converters from a batch's column types, once.
    fn ensure_converters(&mut self, batch: &RecordBatch, arity: usize) {
        if self.converters.is_none() {
            self.converters = Some(TopNConverters::build(
                batch,
                arity,
                &self.partition_columns,
                &self.sort_columns,
            ));
        }
    }

    /// Sets the idle-state retention (`table.exec.state.ttl`) in millis; 0 (Flink's default)
    /// disables expiry.
    pub(crate) fn with_state_ttl(mut self, ttl_ms: i64) -> Self {
        self.ttl_ms = ttl_ms.max(0);
        self
    }

    /// Reclaims every buffered row whose TTL elapsed with no further touch of its partition — the
    /// lazy first-touch prune never sees such a partition again. Silent, like Flink's background
    /// cleanup.
    fn sweep_expired(&mut self, ttl: StateTtl) {
        let track = self.memory.tracking();
        let mut reclaimed = 0isize;
        self.groups.retain_live(&mut |key, buffer| {
            reclaimed += prune_expired_topn_rows(buffer, ttl, track);
            buffer.expire_rank_end(ttl);
            if !buffer.has_state() {
                if track {
                    reclaimed += (key.len() + GROUP_ENTRY_OVERHEAD + TOPN_BOUND_BYTES) as isize;
                }
                false
            } else {
                true
            }
        });
        if reclaimed != 0 {
            self.memory.record(-reclaimed);
        }
    }

    /// `now_ms` is the host's wall-clock reading for this call (only read when state TTL is on).
    pub(crate) fn push(
        &mut self,
        batch: &RecordBatch,
        now_ms: i64,
    ) -> Result<RecordBatch, DataFusionError> {
        let canonical = canonical_partition_input(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        )?;
        let batch = canonical.as_ref().unwrap_or(batch);
        if self.top1_fast && self.limit == 1 && self.rank_end_column.is_none() {
            return self.push_top1(batch, now_ms);
        }
        if self.net_diff {
            return self.push_net_diff(batch, now_ms);
        }
        let arity = data_arity(batch);
        self.schema = Some(data_schema(batch));
        self.ensure_converters(batch, arity);
        let ttl = StateTtl::new(self.ttl_ms, now_ms);
        if ttl.enabled() && now_ms >= self.last_sweep_ms + self.ttl_ms {
            self.sweep_expired(ttl);
            self.last_sweep_ms = now_ms;
        }
        self.groups.begin_batch(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        )?;
        let conv = self.converters.as_ref().expect("converters set");
        // Encode the sort key and full-row payload columnar->row in two vectorized passes; the
        // partition key encodes per row into the BinaryRow encoder's reused buffer.
        let mut parts = BinaryRowBatchEncoder::new(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        );
        let sort_arrays: Vec<ArrayRef> = self
            .sort_columns
            .iter()
            .map(|s| sort_array(batch.column(s.index)))
            .collect();
        let data_arrays: Vec<ArrayRef> = (0..arity).map(|i| batch.column(i).clone()).collect();
        let keys = encode_group_keys(&conv.sort, &sort_arrays, batch.num_rows());
        // A fixed append-only bound only improves within this batch. A row already worse than
        // its full partition cannot enter later; TTL and changing bounds must inspect all rows.
        let needs_payloads = self.first_bound
            || self.rank_end_column.is_some()
            || self.non_time_row_number
            || ttl.enabled()
            || (0..batch.num_rows()).any(|row| {
                let part = parts.encode(row);
                self.groups.get(part).is_none_or(|buffer| {
                    buffer.len() < self.limit.max(0) as usize
                        || buffer
                            .last()
                            .is_none_or(|last| keys.row(row) < last.sort.row())
                })
            });
        if !needs_payloads {
            self.groups.end_bundle()?;
            self.memory.record(self.groups.footprint_delta());
            self.memory.account()?;
            return Ok(self.emit(Vec::new(), Vec::new(), Vec::new()));
        }
        let payloads = conv
            .payload
            .convert_columns(&data_arrays)
            .expect("encode payload");

        let rank_ends = self
            .rank_end_column
            .map(|index| integral_rank_ends(batch.column(index)));
        let output_rank = self.output_rank_number;
        let floating_row_number = (self.non_time_row_number
            && conv.floating_sort
            && self.sort_columns.len() == 1)
            .then(|| {
                FloatingRowNumberOrder::new(
                    &conv.sort,
                    batch.column(self.sort_columns[0].index).data_type(),
                )
            });
        let track = self.memory.tracking();
        let mut delta = 0isize;
        let groups = &mut self.groups;
        // Partitions already pruned by this call: expiry is enforced once per partition per push
        // (before any preimage or rank read), not re-walked for every row.
        let mut pruned: HashSet<ByteKey> = HashSet::default();
        let mut out_rows: Vec<Arc<OwnedRow>> = Vec::new();
        let mut out_kinds: Vec<i8> = Vec::new();
        let mut out_ranks: Vec<i64> = Vec::new();

        for row in 0..batch.num_rows() {
            let proposed = rank_ends
                .as_ref()
                .map_or(self.limit, |ends| rank_end_at(ends, row));
            // Compare the memcomparable sort key by borrow — no per-row `owned()` alloc until the row
            // is known to enter (the common case for a bounded Top-N is a row that does not).
            let key_row = keys.row(row);
            // Borrowed partition-key probe; the key bytes are copied only when a partition first
            // appears (buffers never empty out).
            let part = parts.encode(row);
            let buffer = match groups.get_mut(part) {
                Some(buffer) => buffer,
                None => {
                    if track {
                        delta += (part.len() + GROUP_ENTRY_OVERHEAD + TOPN_BOUND_BYTES) as isize;
                    }
                    groups.insert(ByteKey::from(part), TopNPartition::default())
                }
            };
            let rank_end = if self.first_bound {
                buffer.rank_end(proposed, ttl, &mut self.invalid_top_size)
            } else {
                proposed
            };
            let limit = rank_end.max(0) as usize;
            // Expired rows vanish silently — no -D (downstream only ever saw +I's, and Flink emits
            // nothing when rank state expires); the rest of the row ranks against the survivors.
            if ttl.enabled() && !pruned.contains(part) {
                delta -= prune_expired_topn_rows(buffer, ttl, track);
                pruned.insert(ByteKey::from(part));
            }
            // Insert after any rows that order equal-or-before, preserving arrival order for ties
            // (byte compare of the memcomparable sort key).
            if rank_ends.is_some()
                && buffer.len() >= 100
                && buffer.last().is_some_and(|last| key_row >= last.sort.row())
            {
                continue;
            }
            if rank_ends.is_none()
                && output_rank
                && !self.non_time_row_number
                && buffer.len() >= limit
                && buffer.last().is_some_and(|last| key_row >= last.sort.row())
            {
                continue;
            }
            let (pos, floating_group) = floating_row_number.as_ref().map_or_else(
                || (buffer.partition_point(|e| e.sort.row() <= key_row), None),
                |order| order.position(buffer, key_row),
            );

            if output_rank {
                if pos >= limit && !self.first_bound && rank_ends.is_some() {
                    continue; // beyond rank N — the new row never enters the top-N (nothing allocated)
                }
                let old_len = buffer.len();
                let sort_count = if floating_row_number.is_some() {
                    if let Some(start) = floating_group {
                        let size = floating_group_size(&buffer[start]) + 1;
                        buffer[start].sort_count = Some(-(size as i64) - 2);
                        None
                    } else {
                        // Negative lengths distinguish retained floating OVER groups from
                        // nonnegative OFFSET counts; -1 remains the absent-value sentinel.
                        Some(-3)
                    }
                } else {
                    None
                };
                buffer.insert(
                    pos,
                    TopNRow {
                        stored_kind: 0,
                        sort_count,
                        sort: key_row.owned(),
                        payload: Arc::new(payloads.row(row).owned()),
                        ts_ms: 0,
                    },
                );
                if track {
                    delta += topn_entry_bytes(&buffer[pos]) as isize;
                }
                if ttl.enabled() {
                    refresh_sort_key_ties(buffer, pos, ttl.now());
                }
                if self.non_time_row_number {
                    // Non-time OVER updates the same row's rank, rather than replacing the
                    // occupant of a Top-N slot. The inserted row precedes shifted-row updates.
                    out_rows.push(buffer[pos].payload.clone());
                    out_kinds.push(0);
                    out_ranks.push((pos + 1) as i64);
                    for (index, shifted) in buffer.iter().enumerate().skip(pos + 1) {
                        out_rows.push(shifted.payload.clone());
                        out_kinds.push(1);
                        out_ranks.push(index as i64);
                        out_rows.push(shifted.payload.clone());
                        out_kinds.push(2);
                        out_ranks.push((index + 1) as i64);
                    }
                } else {
                    // Cascade from the new row's rank to the buffer end (capped at the limit): each rank's
                    // occupant changes, so retract the old and append the new; a brand-new rank inserts.
                    let upper = (old_len + 1).min(limit); // highest 1-based rank to emit
                    for rank in (pos + 1)..=upper {
                        let new_occupant = buffer[rank - 1].payload.clone();
                        if rank <= old_len {
                            if self.generate_update_before {
                                out_rows.push(buffer[rank].payload.clone()); // old occupant, shifted down
                                out_kinds.push(1); // -U
                                out_ranks.push(rank as i64);
                            }
                            out_rows.push(new_occupant);
                            out_kinds.push(2); // +U
                            out_ranks.push(rank as i64);
                        } else {
                            out_rows.push(new_occupant);
                            out_kinds.push(0); // +I a brand-new rank
                            out_ranks.push(rank as i64);
                        }
                    }
                }
                // The stock with-rank algorithm retains the whole first overflow sort group,
                // including fixed bounds. These rows remain part of durable managed state.
                let keep = if self.first_bound {
                    if rank_end < 0 {
                        0
                    } else {
                        append_rank_state_end(buffer, limit)
                    }
                } else if rank_ends.is_none() && !self.non_time_row_number {
                    if self.limit == 1 {
                        limit
                    } else {
                        append_rank_state_end(buffer, limit)
                    }
                } else {
                    limit
                };
                if buffer.len() > keep {
                    if track {
                        delta -=
                            buffer[keep..].iter().map(topn_entry_bytes).sum::<usize>() as isize;
                    }
                    buffer.truncate(keep);
                }
            } else {
                let fast_top1 = self.limit == 1 && rank_ends.is_none();
                let mut replaced = false;
                let payload = Arc::new(payloads.row(row).owned());
                buffer.insert(
                    pos,
                    TopNRow {
                        stored_kind: 0,
                        sort_count: None,
                        sort: key_row.owned(),
                        payload: Arc::clone(&payload),
                        ts_ms: 0,
                    },
                );
                if track {
                    delta += topn_entry_bytes(&buffer[pos]) as isize;
                }
                if ttl.enabled() {
                    refresh_sort_key_ties(buffer, pos, ttl.now());
                }
                if buffer.len() > limit {
                    let evicted = buffer.pop().expect("buffer over limit is non-empty");
                    if track {
                        delta -= topn_entry_bytes(&evicted) as isize;
                    }
                    if ttl.enabled() {
                        refresh_evicted_ties(buffer, &evicted, ttl.now());
                    }
                    if *evicted.payload == *payload {
                        continue; // the new row was itself rank N+1 — it never entered the top-N
                    }
                    if !fast_top1 || self.generate_update_before {
                        out_rows.push(evicted.payload);
                        out_kinds.push(if fast_top1 { 1 } else { 3 });
                    }
                    replaced = true;
                }
                out_rows.push(payload);
                out_kinds.push(if fast_top1 && replaced { 2 } else { 0 });
            }
        }
        self.account(delta)?;
        let output = self.emit(out_rows, out_kinds, out_ranks);
        self.groups.end_bundle()?;
        self.account(0)?;
        Ok(output)
    }

    pub(crate) fn staged_partitions(&self) -> usize {
        self.staged_order.len()
    }

    pub(crate) fn staging_bytes(&self) -> usize {
        self.staged_old_tops
            .iter()
            .map(|(key, old)| topn_staged_entry_bytes(key, old.as_ref().unwrap_or(&Vec::new())))
            .sum()
    }

    /// Folds one physical batch into a logical mini-batch. The first touch of a partition captures
    /// its preimage; output is deferred until `flush_net_diff`, so Arrow batch boundaries are not
    /// observable in the collapsed changelog.
    fn push_net_diff(
        &mut self,
        batch: &RecordBatch,
        now_ms: i64,
    ) -> Result<RecordBatch, DataFusionError> {
        let arity = data_arity(batch);
        self.schema = Some(data_schema(batch));
        self.ensure_converters(batch, arity);
        let ttl = StateTtl::new(self.ttl_ms, now_ms);
        // The sweep must not run mid-bundle: removing a staged partition's rows would surface at
        // the flush as a spurious diff instead of silent expiry.
        if ttl.enabled()
            && self.staged_old_tops.is_empty()
            && now_ms >= self.last_sweep_ms + self.ttl_ms
        {
            self.sweep_expired(ttl);
            self.last_sweep_ms = now_ms;
        }
        // The mini-batch bundle spans pushes: hydrated partitions stay resident until the flush
        // ends the bundle, so the staged preimages' re-probes there stay truthful.
        self.groups.begin_batch(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        )?;
        let conv = self.converters.as_ref().expect("converters set");
        let mut parts = BinaryRowBatchEncoder::new(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        );
        let sort_arrays: Vec<ArrayRef> = self
            .sort_columns
            .iter()
            .map(|s| sort_array(batch.column(s.index)))
            .collect();
        let data_arrays: Vec<ArrayRef> = (0..arity).map(|i| batch.column(i).clone()).collect();
        let keys = encode_group_keys(&conv.sort, &sort_arrays, batch.num_rows());
        let payloads = conv
            .payload
            .convert_columns(&data_arrays)
            .expect("encode payload");

        let rank_ends = self
            .rank_end_column
            .map(|index| integral_rank_ends(batch.column(index)));
        let output_rank = self.output_rank_number;
        let track = self.memory.tracking();
        let mut delta = 0isize;
        let groups = &mut self.groups;

        let staged_order = &mut self.staged_order;
        let staged_old_tops = &mut self.staged_old_tops;
        for row in 0..batch.num_rows() {
            let limit = rank_ends
                .as_ref()
                .map_or(self.limit, |ends| rank_end_at(ends, row))
                .max(0) as usize;
            let key_row = keys.row(row);
            let part = parts.encode(row);
            let buffer = match groups.get_mut(part) {
                Some(buffer) => buffer,
                None => {
                    if track {
                        delta += (part.len() + GROUP_ENTRY_OVERHEAD + TOPN_BOUND_BYTES) as isize;
                    }
                    groups.insert(ByteKey::from(part), TopNPartition::default())
                }
            };
            if !staged_old_tops.contains_key(part) {
                // Expiry is enforced only on the bundle's first touch, BEFORE the preimage
                // capture: pruning silently here keeps the expired rows out of the flush diff,
                // while pruning mid-bundle would surface them as spurious deletes.
                if ttl.enabled() {
                    delta -= prune_expired_topn_rows(buffer, ttl, track);
                }
                let key = ByteKey::from(part);
                let visible = if output_rank && rank_ends.is_none() {
                    limit
                } else {
                    usize::MAX
                };
                let old: Vec<Arc<OwnedRow>> = buffer
                    .iter()
                    .take(visible)
                    .map(|e| e.payload.clone())
                    .collect();
                if track {
                    delta += topn_staged_entry_bytes(&key, &old) as isize;
                }
                staged_order.push(key.clone());
                staged_old_tops.insert(key, Some(old));
            }
            if rank_ends.is_some()
                && buffer.len() >= 100
                && buffer.last().is_some_and(|last| key_row >= last.sort.row())
            {
                continue;
            }
            let pos = buffer.partition_point(|e| e.sort.row() <= key_row);
            if output_rank && rank_ends.is_none() {
                if buffer.len() >= limit
                    && buffer.last().is_some_and(|last| key_row >= last.sort.row())
                {
                    continue;
                }
            } else if pos >= limit {
                continue; // beyond rank N — never enters (a buffer never exceeds the limit)
            }
            buffer.insert(
                pos,
                TopNRow {
                    stored_kind: 0,
                    sort_count: None,
                    sort: key_row.owned(),
                    payload: Arc::new(payloads.row(row).owned()),
                    ts_ms: 0,
                },
            );
            if track {
                delta += topn_entry_bytes(&buffer[pos]) as isize;
            }
            if ttl.enabled() {
                refresh_sort_key_ties(buffer, pos, ttl.now());
            }
            if output_rank && rank_ends.is_none() {
                let keep = if self.limit == 1 {
                    limit
                } else {
                    append_rank_state_end(buffer, limit)
                };
                if buffer.len() > keep {
                    if track {
                        delta -=
                            buffer[keep..].iter().map(topn_entry_bytes).sum::<usize>() as isize;
                    }
                    buffer.truncate(keep);
                }
            } else if buffer.len() > limit {
                let evicted = buffer.pop().expect("buffer over limit is non-empty");
                if track {
                    delta -= topn_entry_bytes(&evicted) as isize;
                }
                if ttl.enabled() && !output_rank {
                    refresh_evicted_ties(buffer, &evicted, ttl.now());
                }
            }
        }
        self.account(delta)?;

        Ok(self.emit(Vec::new(), Vec::new(), Vec::new()))
    }

    /// Emits one final diff per partition touched since the preceding logical boundary.
    pub(crate) fn flush_net_diff(&mut self) -> RecordBatch {
        if !self.net_diff {
            return self.emit(Vec::new(), Vec::new(), Vec::new());
        }
        let staged_bytes = if self.memory.tracking() {
            self.staging_bytes()
        } else {
            0
        };
        let touched = std::mem::take(&mut self.staged_order);
        let old_tops = std::mem::take(&mut self.staged_old_tops);
        let mut out_rows: Vec<Arc<OwnedRow>> = Vec::new();
        let mut out_kinds: Vec<i8> = Vec::new();
        let mut out_ranks: Vec<i64> = Vec::new();
        for part in touched {
            let Some(old) = &old_tops[&part] else {
                continue;
            };
            if self.limit == 1 && self.rank_end_column.is_none() {
                let new = self.groups.get(&part.0).expect("staged partition resident");
                let new = new.first().map(|entry| &entry.payload);
                if self.output_rank_number {
                    diff_top(
                        true,
                        self.generate_update_before,
                        0,
                        old,
                        new.map_or(&[], std::slice::from_ref),
                        &mut out_rows,
                        &mut out_kinds,
                        &mut out_ranks,
                    );
                } else if old.first().map(|row| row.row()) != new.map(|row| row.row()) {
                    if let Some(row) = old.first() {
                        if self.generate_update_before || new.is_none() {
                            out_rows.push(Arc::clone(row));
                            out_kinds.push(if new.is_some() { 1 } else { 3 });
                        }
                    }
                    if let Some(row) = new {
                        out_rows.push(Arc::clone(row));
                        out_kinds.push(if old.is_empty() { 0 } else { 2 });
                    }
                }
                continue;
            }
            let new: Vec<Arc<OwnedRow>> = self
                .groups
                .get(&part.0)
                .expect("staged partition resident")
                .iter()
                .take(
                    if self.output_rank_number && self.rank_end_column.is_none() {
                        self.limit.max(0) as usize
                    } else {
                        usize::MAX
                    },
                )
                .map(|e| Arc::clone(&e.payload))
                .collect();
            if self.output_rank_number {
                diff_top(
                    true,
                    true,
                    0,
                    old,
                    &new,
                    &mut out_rows,
                    &mut out_kinds,
                    &mut out_ranks,
                );
            } else {
                // Preserve append-only Top-N's delete-before-insert ordering at a bundle boundary.
                let mut counts: HashMap<&[u8], i64> = HashMap::default();
                for row in old {
                    *counts.entry(row.row().data()).or_insert(0) += 1;
                }
                for row in &new {
                    *counts.entry(row.row().data()).or_insert(0) -= 1;
                }
                for row in old {
                    let count = counts.get_mut(row.row().data()).expect("counted");
                    if *count > 0 {
                        *count -= 1;
                        out_rows.push(Arc::clone(row));
                        out_kinds.push(3);
                    }
                }
                for row in &new {
                    let count = counts.get_mut(row.row().data()).expect("counted");
                    if *count < 0 {
                        *count += 1;
                        out_rows.push(Arc::clone(row));
                        out_kinds.push(0);
                    }
                }
            }
        }
        let output = self.emit(out_rows, out_kinds, out_ranks);
        drop(old_tops);
        self.groups.end_bundle().expect("end top-n bundle");
        self.account(-(staged_bytes as isize))
            .expect("released top-n bundle cannot grow its reservation");
        output
    }

    fn emit(
        &self,
        out_rows: Vec<Arc<OwnedRow>>,
        out_kinds: Vec<i8>,
        out_ranks: Vec<i64>,
    ) -> RecordBatch {
        emit_changelog(
            self.schema.as_ref(),
            self.converters.as_ref(),
            self.output_rank_number,
            out_rows,
            out_kinds,
            out_ranks,
        )
    }
}

/// The Top-N raw snapshot adds the memcomparable sort key between the shared key/row columns;
/// the schema's metadata carries the typed payload schema so converters can be rebuilt before
/// any input arrives.
const RAW_SNAPSHOT_SORT: &str = "__sort__";

/// One side's buffers as raw state bytes, one IPC blob per key group, buffer order preserved.
/// Snapshotting decodes nothing: the group is one hash of the stored partition key's bytes per
/// bucket (that encoding's hash IS Flink's key-group input). The TTL timestamps ride a trailing
/// column only while TTL is on, so a TTL-off snapshot stays byte-identical to the pre-TTL format;
/// buffer order is preserved, so the retracting ranker's head clock round-trips on the head row.
fn raw_topn_snapshot_groups(
    groups: &MemoryTopNStore,
    schema: Option<&SchemaRef>,
    max_parallelism: usize,
    ttl_on: bool,
) -> BTreeMap<i32, Vec<u8>> {
    let Some(schema) = schema else {
        return BTreeMap::new();
    };
    let mut partitions: BTreeMap<i32, Vec<(&ByteKey, &TopNPartition)>> = BTreeMap::new();
    for (key, buffer) in groups.iter() {
        if !buffer.has_state() {
            continue;
        }
        let group = flink_key_group(hash_bytes_by_words(&key.0), max_parallelism) as i32;
        partitions.entry(group).or_default().push((key, buffer));
    }
    partitions
        .into_iter()
        .map(|(group, entries)| {
            (
                group,
                write_raw_topn_snapshot_partition(entries.into_iter(), schema, ttl_on),
            )
        })
        .collect()
}

fn write_raw_topn_snapshot_partition<'a>(
    entries: impl Iterator<Item = (&'a ByteKey, &'a TopNPartition)>,
    schema: &SchemaRef,
    ttl_on: bool,
) -> Vec<u8> {
    let entries: Vec<_> = entries.collect();
    let has_bounds = entries
        .iter()
        .any(|(_, state)| state.first_rank_end.is_some());
    let has_retract = entries.iter().any(|(_, state)| state.retract.is_some());
    let mut retract_states = BinaryBuilder::new();
    let mut bounds = Int64Builder::new();
    let mut bound_timestamps = Int64Builder::new();
    let mut keys = BinaryBuilder::new();
    let mut sorts = BinaryBuilder::new();
    let mut rows = BinaryBuilder::new();
    let mut write_timestamps = Int64Builder::new();
    let mut stored_kinds = arrow::array::Int8Builder::new();
    let mut sort_counts = Int64Builder::new();
    let mut offset_state = false;
    for (key, buffer) in entries {
        if let Some(state) = &buffer.retract {
            assert!(buffer.rows.is_empty() && buffer.first_rank_end.is_none());
            keys.append_value(&key.0);
            sorts.append_null();
            rows.append_null();
            write_timestamps.append_value(0);
            stored_kinds.append_value(0);
            sort_counts.append_null();
            bounds.append_null();
            bound_timestamps.append_null();
            retract_states.append_value(state.encode().expect("valid retracting state"));
            continue;
        }
        if buffer.is_empty() && buffer.first_rank_end.is_some() {
            retract_states.append_null();
            keys.append_value(&key.0);
            sorts.append_null();
            rows.append_null();
            write_timestamps.append_value(0);
            stored_kinds.append_value(0);
            sort_counts.append_null();
            bounds.append_value(buffer.first_rank_end.unwrap().value);
            bound_timestamps.append_value(buffer.first_rank_end.unwrap().written_at);
        }
        for (index, entry) in buffer.iter().enumerate() {
            retract_states.append_null();
            let bound = buffer.first_rank_end.filter(|_| index == 0);
            bounds.append_option(bound.map(|bound| bound.value));
            bound_timestamps.append_option(bound.map(|bound| bound.written_at));
            keys.append_value(&key.0);
            sorts.append_value(entry.sort.row().data());
            rows.append_value(entry.payload.row().data());
            write_timestamps.append_value(entry.ts_ms);
            stored_kinds.append_value(entry.stored_kind);
            sort_counts.append_option(entry.sort_count);
            offset_state |= entry.sort_count.is_some() || entry.stored_kind != 0;
        }
    }
    let mut fields = vec![
        Field::new(RAW_SNAPSHOT_KEY, DataType::Binary, false),
        Field::new(
            RAW_SNAPSHOT_SORT,
            DataType::Binary,
            has_bounds || has_retract,
        ),
        Field::new(
            RAW_SNAPSHOT_ROW,
            DataType::Binary,
            has_bounds || has_retract,
        ),
    ];
    if has_retract {
        fields.push(Field::new(RAW_RETRACT_STATE, DataType::Binary, true));
    }
    if ttl_on {
        fields.push(Field::new(TTL_TS_COLUMN, DataType::Int64, false));
    }
    if offset_state {
        fields.push(Field::new("$stored_kind$", DataType::Int8, false));
        fields.push(Field::new("$sort_count$", DataType::Int64, true));
    }
    if has_bounds {
        fields.push(Field::new(RAW_RANK_END, DataType::Int64, true));
        fields.push(Field::new(RAW_RANK_END_TS, DataType::Int64, true));
    }
    let raw_schema = Arc::new(Schema::new_with_metadata(
        fields,
        std::collections::HashMap::from([(
            RAW_SNAPSHOT_PAYLOAD_SCHEMA.to_string(),
            encode_schema_metadata(schema),
        )]),
    ));
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(keys.finish()),
        Arc::new(sorts.finish()),
        Arc::new(rows.finish()),
    ];
    if has_retract {
        columns.push(Arc::new(retract_states.finish()));
    }
    if ttl_on {
        columns.push(Arc::new(write_timestamps.finish()));
    }
    if offset_state {
        columns.push(Arc::new(stored_kinds.finish()));
        columns.push(Arc::new(sort_counts.finish()));
    }
    if has_bounds {
        columns.push(Arc::new(bounds.finish()));
        columns.push(Arc::new(bound_timestamps.finish()));
    }
    let batch = RecordBatch::try_new(raw_schema, columns).expect("raw top-n snapshot batch");
    write_ipc(&batch)
}

/// Commits a persistent Top-N store and exports every non-empty buffer in the raw key-group
/// encoding the memory snapshots write, for backend-independent canonical savepoints. Empty
/// Bound-only keys survive even when no rows are selected.
#[cfg(feature = "rocksdb-state")]
fn rocks_canonical_partitions<C: crate::state::RocksStateCodec>(
    groups: &mut crate::state::RocksStore<C>,
    has_state: impl Fn(&C::Value) -> bool,
    write_partition: impl Fn(&[(&ByteKey, &C::Value)]) -> Vec<u8>,
) -> Result<BTreeMap<i32, Vec<u8>>, DataFusionError> {
    let keys = groups.canonical_keys_by_group()?;
    let mut partitions = BTreeMap::new();
    for (&group, selected) in &keys {
        let entries: Vec<(&ByteKey, &C::Value)> = selected
            .iter()
            .map(|key| {
                (
                    key,
                    groups.get(&key.0).expect("canonical key remains resident"),
                )
            })
            .filter(|(_, buffer)| has_state(buffer))
            .collect();
        if !entries.is_empty() {
            partitions.insert(group, write_partition(&entries));
        }
    }
    groups.finish_canonical_scan();
    Ok(partitions)
}

/// Commits the persistent store and exports the complete logical table in the same raw key-group
/// encoding the memory snapshot writes, for backend-independent canonical savepoints.
#[cfg(feature = "rocksdb-state")]
impl TopNRanker<RocksTopNStore> {
    pub(crate) fn canonical_partitions(
        &mut self,
    ) -> Result<BTreeMap<i32, Vec<u8>>, DataFusionError> {
        let schema = self
            .schema
            .clone()
            .expect("declared schema installed on the persistent path");
        let ttl_on = self.ttl_ms > 0;
        rocks_canonical_partitions(&mut self.groups, TopNPartition::has_state, |entries| {
            write_raw_topn_snapshot_partition(
                entries.iter().map(|&(key, buffer)| (key, buffer)),
                &schema,
                ttl_on,
            )
        })
    }
}

/// See [`TopNRanker::canonical_partitions`]; the retracting buffers share the raw encoding.
#[cfg(feature = "rocksdb-state")]
impl RetractableTopNRanker<RocksTopNStore> {
    pub(crate) fn canonical_partitions(
        &mut self,
    ) -> Result<BTreeMap<i32, Vec<u8>>, DataFusionError> {
        let schema = self
            .schema
            .clone()
            .expect("declared schema installed on the persistent path");
        let ttl_on = self.ttl_ms > 0;
        rocks_canonical_partitions(&mut self.groups, TopNPartition::has_state, |entries| {
            write_raw_topn_snapshot_partition(
                entries.iter().map(|&(key, buffer)| (key, buffer)),
                &schema,
                ttl_on,
            )
        })
    }
}

/// Immutable append-only Top-N view captured at an aligned checkpoint barrier. Payload rows are
/// shared through their existing Arcs; only the small partition and sort keys are copied. IPC is
/// deliberately deferred until Flink's heap-state serializer runs on the async checkpoint thread.
struct AppendTopNSnapshot {
    schema: SchemaRef,
    ttl_on: bool,
    partitions: BTreeMap<i32, Vec<(ByteKey, TopNPartition)>>,
}

impl AppendTopNSnapshot {
    fn capture(ranker: &TopNRanker, max_parallelism: usize) -> Option<Self> {
        let schema = ranker.schema.clone()?;
        let mut partitions: BTreeMap<i32, Vec<(ByteKey, TopNPartition)>> = BTreeMap::new();
        for (key, buffer) in ranker.groups.iter() {
            if !buffer.has_state() {
                continue;
            }
            let group = flink_key_group(hash_bytes_by_words(&key.0), max_parallelism) as i32;
            partitions
                .entry(group)
                .or_default()
                .push((key.clone(), buffer.clone()));
        }
        Some(Self {
            schema,
            ttl_on: ranker.ttl_ms > 0,
            partitions,
        })
    }

    fn encode(&self, key_group: i32) -> Option<Vec<u8>> {
        let entries = self.partitions.get(&key_group)?;
        Some(write_raw_topn_snapshot_partition(
            entries.iter().map(|(key, rows)| (key, rows)),
            &self.schema,
            self.ttl_on,
        ))
    }
}

/// The raw keyed-state snapshot/restore surface exists only on the memory backend — a persistent
/// store checkpoints through its own commit path instead of materializing the key space.
impl TopNRanker {
    /// Serializes the buffered rows in per-partition buffer order (partition derivable from the row).
    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> Vec<u8> {
        raw_topn_snapshot_groups(&self.groups, self.schema.as_ref(), 1, self.ttl_ms > 0)
            .remove(&0)
            .unwrap_or_default()
    }

    pub(crate) fn snapshot_partitions(&self, max_parallelism: usize) -> BTreeMap<i32, Vec<u8>> {
        raw_topn_snapshot_groups(
            &self.groups,
            self.schema.as_ref(),
            max_parallelism,
            self.ttl_ms > 0,
        )
    }

    /// `restored_at_ms` stamps rows from a snapshot carrying no TTL timestamps (a pre-TTL or
    /// TTL-off writer) — a full retention from the restore, Flink's enable-TTL migration.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn restore(
        partition_columns: Vec<usize>,
        key_timestamp_precisions: Vec<i32>,
        sort_columns: Vec<SortColumn>,
        limit: i64,
        output_rank_number: bool,
        net_diff: bool,
        bytes: &[u8],
        restored_at_ms: i64,
    ) -> Self {
        Self::restore_partitions(
            partition_columns,
            key_timestamp_precisions,
            sort_columns,
            limit,
            output_rank_number,
            net_diff,
            &[bytes.to_vec()],
            restored_at_ms,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn restore_partitions(
        partition_columns: Vec<usize>,
        key_timestamp_precisions: Vec<i32>,
        sort_columns: Vec<SortColumn>,
        limit: i64,
        output_rank_number: bool,
        net_diff: bool,
        snapshots: &[Vec<u8>],
        restored_at_ms: i64,
    ) -> Self {
        let mut ranker = TopNRanker::new(
            partition_columns,
            sort_columns,
            limit,
            output_rank_number,
            net_diff,
        )
        .with_key_timestamp_precisions(key_timestamp_precisions);
        for bytes in snapshots {
            ranker.load_snapshot(bytes, restored_at_ms);
        }
        ranker
    }
}

/// Blob decode shared by the memory rebuild and the typed persistent import: every load goes
/// through the state seam only.
impl<S: KeyedStateStore<TopNPartition>> TopNRanker<S> {
    fn load_snapshot(&mut self, bytes: &[u8], restored_at_ms: i64) {
        for batch in read_ipc_if_present(bytes) {
            if batch.schema_ref().field(0).name() == RAW_SNAPSHOT_KEY {
                load_topn_batch_raw(
                    &mut self.schema,
                    &mut self.converters,
                    &mut self.groups,
                    &self.partition_columns,
                    &self.sort_columns,
                    &batch,
                    restored_at_ms,
                );
            } else {
                self.load_batch_decoded(&batch, restored_at_ms);
            }
        }
    }

    /// Snapshots written before the raw format decoded the buffers to typed columns; kept so
    /// existing savepoints keep restoring. The format predates TTL, so every row is stamped with
    /// the restore time (the enable-TTL migration).
    fn load_batch_decoded(&mut self, batch: &RecordBatch, restored_at_ms: i64) {
        let arity = batch.num_columns();
        self.schema = Some(batch.schema());
        self.ensure_converters(batch, arity);
        let conv = self.converters.as_ref().expect("converters set");
        let mut parts = BinaryRowBatchEncoder::new(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        );
        let sort_arrays: Vec<ArrayRef> = self
            .sort_columns
            .iter()
            .map(|s| sort_array(batch.column(s.index)))
            .collect();
        let data_arrays: Vec<ArrayRef> = (0..arity).map(|i| batch.column(i).clone()).collect();
        let keys = encode_group_keys(&conv.sort, &sort_arrays, batch.num_rows());
        let payloads = conv
            .payload
            .convert_columns(&data_arrays)
            .expect("encode payload");
        let groups = &mut self.groups;
        for row in 0..batch.num_rows() {
            let part = parts.encode(row);
            let buffer = match groups.get_mut(part) {
                Some(buffer) => buffer,
                None => groups.insert(ByteKey::from(part), TopNPartition::default()),
            };
            buffer.push(TopNRow {
                stored_kind: 0,
                sort_count: None,
                sort: keys.row(row).owned(),
                payload: Arc::new(payloads.row(row).owned()),
                ts_ms: restored_at_ms,
            });
        }
    }
}

/// Raw-format rows carry the stored partition key, sort key, and payload bytes verbatim —
/// restoring wraps the bytes back into rows with the ranker's own converters (no decode, no
/// re-encode, and no cross-converter mixing since every blob parses through the same instances).
/// The TTL timestamps are read by name when the writer had TTL on; a snapshot without them stamps
/// every row with `restored_at_ms` (Flink's enable-TTL migration).
fn load_topn_batch_raw(
    schema: &mut Option<SchemaRef>,
    converters: &mut Option<TopNConverters>,
    groups: &mut impl KeyedStateStore<TopNPartition>,
    partition_columns: &[usize],
    sort_columns: &[SortColumn],
    batch: &RecordBatch,
    restored_at_ms: i64,
) {
    if schema.is_none() {
        let payload_schema =
            decode_schema_metadata(batch).expect("raw top-n snapshot payload schema");
        let empty = RecordBatch::new_empty(payload_schema.clone());
        *converters = Some(TopNConverters::build(
            &empty,
            empty.num_columns(),
            partition_columns,
            sort_columns,
        ));
        *schema = Some(payload_schema);
    }
    let conv = converters.as_ref().expect("converters set");
    let sort_parser = conv.sort.parser();
    let payload_parser = conv.payload.parser();
    let keys = column_binary(batch, RAW_SNAPSHOT_KEY);
    let sorts = column_binary(batch, RAW_SNAPSHOT_SORT);
    let normalized_sorts = conv.floating_sort.then(|| {
        let arrays = conv
            .sort
            .convert_rows(
                (0..batch.num_rows())
                    .filter(|&row| !sorts.is_null(row))
                    .map(|row| sort_parser.parse(sorts.value(row))),
            )
            .expect("decode snapshot sort keys");
        let arrays: Vec<_> = arrays.iter().map(sort_array).collect();
        conv.sort
            .convert_columns(&arrays)
            .expect("normalize snapshot sort keys")
    });
    let rows = column_binary(batch, RAW_SNAPSHOT_ROW);
    let retract_states = batch
        .column_by_name(RAW_RETRACT_STATE)
        .map(|_| column_binary(batch, RAW_RETRACT_STATE));
    let stored_kinds = batch.column_by_name("$stored_kind$").map(|array| {
        array
            .as_any()
            .downcast_ref::<Int8Array>()
            .expect("stored row kinds")
    });
    let sort_counts = batch.column_by_name("$sort_count$").map(|array| {
        array
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sort-key counts")
    });
    let write_timestamps = batch
        .column_by_name(TTL_TS_COLUMN)
        .is_some()
        .then(|| column_i64(batch, TTL_TS_COLUMN));
    let bounds = batch
        .column_by_name(RAW_RANK_END)
        .map(|_| column_i64(batch, RAW_RANK_END));
    let bound_timestamps = batch
        .column_by_name(RAW_RANK_END_TS)
        .map(|_| column_i64(batch, RAW_RANK_END_TS));
    let mut payload_index = 0;
    for row in 0..batch.num_rows() {
        let part = keys.value(row);
        let buffer = match groups.get_mut(part) {
            Some(buffer) => buffer,
            None => groups.insert(ByteKey::from(part), TopNPartition::default()),
        };
        if let Some(states) = retract_states
            .as_ref()
            .filter(|states| !states.is_null(row))
        {
            assert!(
                !buffer.has_state(),
                "duplicate retracting checkpoint partition"
            );
            let mut state = retract_state::RetractingState::decode(
                states.value(row),
                &conv.sort,
                &conv.payload,
            )
            .expect("valid retracting checkpoint partition");
            if write_timestamps.is_none() {
                state.migrate_clocks(restored_at_ms);
            }
            buffer.retract = Some(Box::new(state));
            continue;
        }
        if let Some(bounds) = bounds.as_ref().filter(|bounds| !bounds.is_null(row)) {
            buffer.first_rank_end = Some(FirstRankEnd {
                value: bounds.value(row),
                written_at: if write_timestamps.is_some() {
                    bound_timestamps
                        .as_ref()
                        .expect("rank bound clock")
                        .value(row)
                } else {
                    restored_at_ms
                },
            });
        }
        if rows.is_null(row) {
            continue;
        }
        let entry = TopNRow {
            stored_kind: stored_kinds.map_or(0, |kinds| kinds.value(row)),
            sort_count: sort_counts
                .and_then(|counts| (!counts.is_null(row)).then(|| counts.value(row))),
            sort: normalized_sorts.as_ref().map_or_else(
                || sort_parser.parse(sorts.value(row)).owned(),
                |keys| keys.row(payload_index).owned(),
            ),
            payload: Arc::new(payload_parser.parse(rows.value(row)).owned()),
            ts_ms: write_timestamps
                .as_ref()
                .map_or(restored_at_ms, |ts| ts.value(row)),
        };
        payload_index += 1;
        if conv.floating_sort
            && !floating_group_start(&entry)
            && !buffer.first().is_some_and(floating_group_start)
        {
            let position = buffer.partition_point(|existing| existing.sort <= entry.sort);
            buffer.insert(position, entry);
        } else {
            buffer.push(entry);
        }
    }
}

/// Decodes an emitted Top-N changelog — rows as Arc-shared payload byte rows — into the output
/// batch. A cascade/diff emits the same buffered row at many positions (often the same hot top-N
/// rows across every mutation in the batch), so each distinct row decodes once and the emitted
/// positions are rebuilt with a take: the row->columnar decode (the dominant cost in the q19
/// profile) shrinks from O(emitted) to O(distinct).
fn emit_changelog(
    schema: Option<&SchemaRef>,
    converters: Option<&TopNConverters>,
    output_rank_number: bool,
    out_rows: Vec<Arc<OwnedRow>>,
    out_kinds: Vec<i8>,
    out_ranks: Vec<i64>,
) -> RecordBatch {
    if out_rows.is_empty() {
        return RecordBatch::new_empty(Arc::new(Schema::empty()));
    }
    let schema = schema.expect("schema set once a row was processed");
    let conv = converters.expect("converters set");
    let mut index_of: HashMap<*const OwnedRow, u32> = HashMap::default();
    let mut distinct: Vec<&Arc<OwnedRow>> = Vec::new();
    let mut positions: Vec<u32> = Vec::with_capacity(out_rows.len());
    for row in &out_rows {
        let idx = *index_of.entry(Arc::as_ptr(row)).or_insert_with(|| {
            distinct.push(row);
            (distinct.len() - 1) as u32
        });
        positions.push(idx);
    }
    let decoded: Vec<ArrayRef> = conv
        .payload
        .convert_rows(distinct.iter().map(|r| r.row()))
        .expect("decode top-n payloads");
    let indices = UInt32Array::from(positions);
    let mut columns: Vec<ArrayRef> = decoded
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| {
            let aligned = streamfusion_bridge::timestamp::cast_array(column, field.data_type())
                .expect("align top-n payload fields");
            take(&aligned, &indices, None).expect("gather top-n payloads")
        })
        .collect();
    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    if output_rank_number {
        fields.push(Field::new("w0$o0", DataType::Int64, false));
        columns.push(Arc::new(Int64Array::from(out_ranks)));
    }
    fields.push(Field::new(ROW_KIND_COLUMN, DataType::Int8, false));
    columns.push(Arc::new(Int8Array::from(out_kinds)));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .expect("failed to build top-n changelog batch")
}

/// Retracting streaming Top-N — Flink's `RetractableTopNFunction`: a `ROW_NUMBER() OVER (PARTITION BY
/// … ORDER BY …) <= N` over a **changelog** input (e.g. a Top-N of a GROUP BY result). Unlike the
/// append-only ranker it keeps the **full** sorted buffer per key (never truncated to N), so when a
/// top-N row is retracted the row that was at rank N+1 can be promoted into the top-N.
///
/// Hidden-rank OFFSET uses Flink's retained-kind cascade and independent sort-key counts (see
/// `retract_offset`), since an output mutation changes later full-row equality. Other modes:
/// each input row accumulates (`+I`/`+U`) by inserting into the sorted buffer or retracts (`-U`/`-D`)
/// by removing the first full-row-equal match. Without OFFSET, each mutation emits the selected-row
/// removal/promotion or every shifted rank's update pair, including byte-identical duplicate
/// replacements. Projected OFFSET compares the visible positions. Logical mini-batches instead
/// emit the net difference between the first preimage and the final selected rows.
pub(crate) struct RetractableTopNRanker<S: KeyedStateStore<TopNPartition> = MemoryTopNStore> {
    partition_columns: Vec<usize>,
    key_timestamp_precisions: Vec<i32>,
    sort_columns: Vec<SortColumn>,
    /// Rank window: output ranks `[offset+1, limit]` (1-based), i.e. buffer indices `[offset, limit)`.
    /// `offset = rankStart - 1` (0 for the common no-`OFFSET` case); `limit = rankEnd`.
    offset: i64,
    limit: i64,
    rank_end_column: Option<usize>,
    first_bound: bool,
    invalid_top_size: u64,
    output_rank_number: bool,
    generate_update_before: bool,
    net_diff: bool,
    stock_state: bool,
    // Idle-state retention millis (0 = off). Expiry granularity is the WHOLE buffer, clocked on
    // the head entry's `ts_ms` — see the invariant documented on `push`.
    ttl_ms: i64,
    last_sweep_ms: i64,
    schema: Option<SchemaRef>,
    converters: Option<TopNConverters>,
    // The append-only ranker's byte-row state (see TopNRow): partition probes by borrowed bytes,
    // rows as (memcomparable sort key, Arc-shared payload) — no per-cell `ScalarValue`, and the
    // before/after top-N snapshots the diff reads are refcount bumps, not row deep-clones.
    groups: S,
    staged_order: Vec<ByteKey>,
    staged_old_tops: HashMap<ByteKey, Vec<Arc<OwnedRow>>>,
    pub(crate) memory: OperatorMemory,
}

impl RetractableTopNRanker {
    pub(crate) fn new(
        partition_columns: Vec<usize>,
        sort_columns: Vec<SortColumn>,
        offset: i64,
        limit: i64,
        output_rank_number: bool,
    ) -> Self {
        let key_arity = partition_columns.len();
        RetractableTopNRanker {
            partition_columns,
            key_timestamp_precisions: vec![-1; key_arity],
            sort_columns,
            offset,
            limit,
            rank_end_column: None,
            first_bound: false,
            invalid_top_size: 0,
            output_rank_number,
            generate_update_before: true,
            net_diff: false,
            stock_state: false,
            ttl_ms: 0,
            last_sweep_ms: 0,
            schema: None,
            converters: None,
            groups: MemoryTopNStore::default(),
            staged_order: Vec::new(),
            staged_old_tops: HashMap::default(),
            memory: OperatorMemory::unaccounted(),
        }
    }

    /// Bounds the full per-partition buffers by the operator's task off-heap budget (negative =
    /// unaccounted), accounting any restored buffers immediately.
    fn with_memory_budget(mut self, budget_bytes: i64) -> Result<Self, DataFusionError> {
        let state: usize = self
            .groups
            .iter()
            .map(|(key, buffer)| {
                byte_key_bytes(&key.0)
                    + TOPN_BOUND_BYTES
                    + buffer
                        .retract
                        .as_ref()
                        .map_or(0, |state| state.resident_bytes())
                    + buffer.iter().map(topn_entry_bytes).sum::<usize>()
            })
            .sum();
        self.memory
            .attach("retracting-top-n", budget_bytes, state)?;
        Ok(self)
    }
}

impl<S: KeyedStateStore<TopNPartition>> RetractableTopNRanker<S> {
    fn account(&mut self, delta: isize) -> Result<(), DataFusionError> {
        account_topn_state(&mut self.memory, &mut self.groups, delta, || {
            self.staged_old_tops
                .iter()
                .map(|(key, old)| topn_staged_resident_bytes(key, old))
                .sum()
        })
    }

    /// Variable bounds are partition-invariant unless first-bound state is enabled.
    pub(crate) fn with_rank_end_column(mut self, column: i32) -> Self {
        self.rank_end_column = (column >= 0).then_some(column as usize);
        self
    }

    pub(crate) fn enable_first_bound(&mut self, generate_update_before: bool) {
        assert!(self.rank_end_column.is_some() && self.offset == 0);
        self.first_bound = true;
        self.generate_update_before = generate_update_before;
        self.net_diff = false;
    }

    pub(crate) fn with_generate_update_before(mut self, enabled: bool) -> Self {
        self.generate_update_before = enabled;
        self
    }

    pub(crate) fn with_net_diff(mut self, net_diff: bool) -> Self {
        self.net_diff = net_diff && (self.output_rank_number || self.offset == 0);
        self
    }

    /// Moves this freshly built (empty, memory-backed) ranker's configuration onto another state
    /// backend (see the append-only ranker's `with_backend`).
    pub(crate) fn with_backend<T: KeyedStateStore<TopNPartition>>(
        self,
        groups: T,
    ) -> RetractableTopNRanker<T> {
        RetractableTopNRanker {
            partition_columns: self.partition_columns,
            key_timestamp_precisions: self.key_timestamp_precisions,
            sort_columns: self.sort_columns,
            offset: self.offset,
            limit: self.limit,
            rank_end_column: self.rank_end_column,
            first_bound: self.first_bound,
            invalid_top_size: self.invalid_top_size,
            output_rank_number: self.output_rank_number,
            generate_update_before: self.generate_update_before,
            net_diff: self.net_diff,
            stock_state: self.stock_state,
            ttl_ms: self.ttl_ms,
            last_sweep_ms: self.last_sweep_ms,
            schema: self.schema,
            converters: self.converters,
            groups,
            staged_order: self.staged_order,
            staged_old_tops: self.staged_old_tops,
            memory: self.memory,
        }
    }

    /// Attaches the task off-heap budget for a backend that starts with nothing resident.
    pub(crate) fn with_read_through_budget(
        mut self,
        budget_bytes: i64,
    ) -> Result<Self, DataFusionError> {
        self.memory.attach("retracting-top-n", budget_bytes, 0)?;
        self.groups.attach_memory(self.memory.state_memory());
        Ok(self)
    }

    /// The backing store, for backend-specific control paths (checkpointing a persistent store).
    pub(crate) fn store_mut(&mut self) -> &mut S {
        &mut self.groups
    }

    pub(crate) fn with_key_timestamp_precisions(
        mut self,
        key_timestamp_precisions: Vec<i32>,
    ) -> Self {
        self.key_timestamp_precisions = key_timestamp_precisions;
        self
    }

    /// Pre-installs a converter set built from declared types (the persistent path, which must share
    /// the codec's converters); the lazy first-batch build then never runs.
    pub(crate) fn with_converters(mut self, converters: TopNConverters) -> Self {
        self.converters = Some(converters);
        self
    }

    /// Pre-installs the payload schema alongside `with_converters` on the persistent path, so
    /// canonical snapshots work before the first input batch arrives.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn with_payload_schema(mut self, schema: SchemaRef) -> Self {
        self.schema = Some(schema);
        self
    }

    /// Sets the idle-state retention (`table.exec.state.ttl`) in millis; 0 (Flink's default)
    /// disables expiry.
    pub(crate) fn with_state_ttl(mut self, ttl_ms: i64) -> Self {
        self.ttl_ms = ttl_ms.max(0);
        self
    }

    /// Reclaims expired rows and independently expired bounds, including empty partitions.
    fn sweep_expired(&mut self, ttl: StateTtl) {
        let track = self.memory.tracking();
        let mut reclaimed = 0isize;
        self.groups.retain_live(&mut |key, buffer| {
            reclaimed += Self::expire_whole_buffer(buffer, ttl, track);
            buffer.expire_rank_end(ttl);
            if !buffer.has_state() {
                if track {
                    reclaimed += (key.len() + GROUP_ENTRY_OVERHEAD + TOPN_BOUND_BYTES) as isize;
                }
                false
            } else {
                true
            }
        });
        if reclaimed != 0 {
            self.memory.record(-reclaimed);
        }
    }

    /// Clears the buffer if its head clock expired, before anything reads it. Silent: a stale
    /// retraction then finds nothing and emits nothing (Flink's lenient warn-and-skip), and the
    /// next accumulate seeds a fresh buffer through the normal diff.
    fn expire_whole_buffer(buffer: &mut Vec<TopNRow>, ttl: StateTtl, track: bool) -> isize {
        if !buffer.first().is_some_and(|head| ttl.expired(head.ts_ms)) {
            return 0;
        }
        let reclaimed = if track {
            buffer.iter().map(topn_entry_bytes).sum::<usize>() as isize
        } else {
            0
        };
        buffer.clear();
        reclaimed
    }

    /// `now_ms` is the host's wall-clock reading for this call (only read when state TTL is on).
    ///
    /// TTL model — a DELIBERATE divergence from Flink's mixed granularity: Flink keeps a
    /// `ValueState<SortedMap>` treemap it rewrites on EVERY record for the key plus a per-sort-key
    /// `MapState`, so in practice the treemap's TTL governs the partition. We model exactly that
    /// whole-buffer clock, carried on the head entry: after ANY mutation of a non-empty buffer
    /// (accumulate or retract, anywhere in it), `buffer[0].ts_ms = now`; expiry clears the whole
    /// buffer at once.
    pub(crate) fn push(
        &mut self,
        batch: &RecordBatch,
        now_ms: i64,
    ) -> Result<RecordBatch, DataFusionError> {
        let canonical = canonical_partition_input(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        )?;
        let batch = canonical.as_ref().unwrap_or(batch);
        if self.stock_state {
            return self.push_stock_state(batch, now_ms);
        }
        if self.net_diff {
            return self.push_net_diff(batch, now_ms);
        }
        let arity = data_arity(batch);
        self.schema = Some(data_schema(batch));
        if self.converters.is_none() {
            self.converters = Some(TopNConverters::build(
                batch,
                arity,
                &self.partition_columns,
                &self.sort_columns,
            ));
        }
        let ttl = StateTtl::new(self.ttl_ms, now_ms);
        if ttl.enabled() && now_ms >= self.last_sweep_ms + self.ttl_ms {
            self.sweep_expired(ttl);
            self.last_sweep_ms = now_ms;
        }
        self.groups.begin_batch(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        )?;
        let conv = self.converters.as_ref().expect("converters set");
        // Encode the sort key and full-row payload columnar->row in two vectorized passes; the
        // partition key encodes per row into the BinaryRow encoder's reused buffer.
        let mut parts = BinaryRowBatchEncoder::new(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        );
        let sort_arrays: Vec<ArrayRef> = self
            .sort_columns
            .iter()
            .map(|s| sort_array(batch.column(s.index)))
            .collect();
        let data_arrays: Vec<ArrayRef> = (0..arity).map(|i| batch.column(i).clone()).collect();
        let keys = encode_group_keys(&conv.sort, &sort_arrays, batch.num_rows());
        let payloads = conv
            .payload
            .convert_columns(&data_arrays)
            .expect("encode payload");

        let row_kinds = row_kind_column(batch);
        let rank_ends = self
            .rank_end_column
            .map(|index| integral_rank_ends(batch.column(index)));
        // Output window: buffer indices [offset, limit) = ranks [offset+1, limit], clamped to len.
        let offset = self.offset as usize;
        let (rank_output, rank_base) = (self.output_rank_number || self.offset > 0, self.offset);
        let track = self.memory.tracking();
        let mut delta = 0isize;
        let serialized_state = self.groups.serializes_values();
        let groups = &mut self.groups;

        let mut out_rows: Vec<Arc<OwnedRow>> = Vec::new();
        let mut out_kinds: Vec<i8> = Vec::new();
        let mut out_ranks: Vec<i64> = Vec::new();

        for row in 0..batch.num_rows() {
            let proposed = rank_ends
                .as_ref()
                .map_or(self.limit, |ends| rank_end_at(ends, row));
            // Borrowed partition-key probe; the key bytes are copied only when a partition first
            // appears (a full retracting buffer never removes its partition entry).
            let part = parts.encode(row);
            let buffer = match groups.get_mut(part) {
                Some(buffer) => buffer,
                None => {
                    if track {
                        delta += (part.len() + GROUP_ENTRY_OVERHEAD + TOPN_BOUND_BYTES) as isize;
                    }
                    groups.insert(ByteKey::from(part), TopNPartition::default())
                }
            };
            let limit = if self.first_bound {
                buffer.rank_end(proposed, ttl, &mut self.invalid_top_size)
            } else {
                proposed
            }
            .max(0) as usize;
            // Whole-buffer expiry precedes the preimage capture, so the diff never surfaces the
            // expired rows. Re-checking per row is a head compare and stays a no-op once any
            // mutation refreshed the head to this call's clock.
            if ttl.enabled() {
                delta -= Self::expire_whole_buffer(buffer, ttl, track);
            }
            if self.offset > 0 && !self.output_rank_number {
                let change = retract_offset::push(
                    buffer,
                    TopNRow {
                        sort: keys.row(row).owned(),
                        payload: Arc::new(payloads.row(row).owned()),
                        stored_kind: 0,
                        sort_count: None,
                        ts_ms: 0,
                    },
                    matches!(row_kinds.map(|k| k.value(row)).unwrap_or(0), 1 | 3),
                    self.offset,
                    self.limit,
                    self.generate_update_before,
                    serialized_state,
                    &mut out_rows,
                    &mut out_kinds,
                );
                if track {
                    delta += change;
                }
                if ttl.enabled() {
                    if let Some(head) = buffer.first_mut() {
                        head.ts_ms = ttl.now();
                    }
                }
                continue;
            }
            // The top-N window before the mutation: Arc bumps of the payloads, not row clones.
            let old_top: Vec<Arc<OwnedRow>> = buffer
                [offset.min(buffer.len())..limit.min(buffer.len())]
                .iter()
                .map(|e| Arc::clone(&e.payload))
                .collect();
            // +I(0)/+U(2) accumulate; -U(1)/-D(3) retract.
            let retract = matches!(row_kinds.map(|k| k.value(row)).unwrap_or(0), 1 | 3);
            let mut changed_position = None;
            if retract {
                // Remove the first full-row-equal match — a byte compare of the value-encoded
                // payload (the append-only ranker's equality trade).
                let full = payloads.row(row);
                if let Some(pos) = buffer.iter().position(|e| e.payload.row() == full) {
                    changed_position = Some(pos);
                    if track {
                        delta -= topn_entry_bytes(&buffer[pos]) as isize;
                    }
                    buffer.remove(pos);
                }
            } else {
                // Insert after any rows that order equal-or-before, preserving arrival order for
                // ties (byte compare of the memcomparable sort key).
                let key_row = keys.row(row);
                let pos = buffer.partition_point(|e| e.sort.row() <= key_row);
                changed_position = Some(pos);
                buffer.insert(
                    pos,
                    TopNRow {
                        stored_kind: 0,
                        sort_count: None,
                        sort: key_row.owned(),
                        payload: Arc::new(payloads.row(row).owned()),
                        ts_ms: 0,
                    },
                );
                if track {
                    delta += topn_entry_bytes(&buffer[pos]) as isize;
                }
            }
            // The head-clock invariant: Flink ends EVERY processElement with treeMap.update —
            // even a stale retraction's warn-and-skip — and any ValueState write refreshes its
            // TTL, so every processed record refreshes the partition's whole-buffer clock.
            if ttl.enabled() {
                if let Some(head) = buffer.first_mut() {
                    head.ts_ms = ttl.now();
                }
            }
            let new_top: Vec<Arc<OwnedRow>> = buffer
                [offset.min(buffer.len())..limit.min(buffer.len())]
                .iter()
                .map(|e| Arc::clone(&e.payload))
                .collect();
            if self.offset == 0 {
                if let Some(position) = changed_position {
                    emit_retracting_topn_mutation(
                        position,
                        retract,
                        limit,
                        self.output_rank_number,
                        self.generate_update_before,
                        &old_top,
                        &new_top,
                        &mut out_rows,
                        &mut out_kinds,
                        &mut out_ranks,
                    );
                }
                continue;
            }
            diff_top(
                rank_output,
                true,
                rank_base,
                &old_top,
                &new_top,
                &mut out_rows,
                &mut out_kinds,
                &mut out_ranks,
            );
        }
        self.account(delta)?;
        let output = emit_changelog(
            self.schema.as_ref(),
            self.converters.as_ref(),
            self.output_rank_number,
            out_rows,
            out_kinds,
            out_ranks,
        );
        self.groups.end_bundle()?;
        self.account(0)?;
        Ok(output)
    }

    pub(crate) fn staged_partitions(&self) -> usize {
        self.staged_order.len()
    }

    pub(crate) fn staging_bytes(&self) -> usize {
        self.staged_old_tops
            .iter()
            .map(|(key, old)| topn_staged_entry_bytes(key, old))
            .sum()
    }

    /// Applies a changelog batch to the full retracting buffers while retaining only the first
    /// visible Top-N preimage for each partition touched in the current logical mini-batch.
    fn push_net_diff(
        &mut self,
        batch: &RecordBatch,
        now_ms: i64,
    ) -> Result<RecordBatch, DataFusionError> {
        let arity = data_arity(batch);
        self.schema = Some(data_schema(batch));
        if self.converters.is_none() {
            self.converters = Some(TopNConverters::build(
                batch,
                arity,
                &self.partition_columns,
                &self.sort_columns,
            ));
        }
        let ttl = StateTtl::new(self.ttl_ms, now_ms);
        // The sweep must not run mid-bundle: dropping a staged partition's buffer would surface
        // at the flush as a spurious diff instead of silent expiry.
        if ttl.enabled()
            && self.staged_old_tops.is_empty()
            && now_ms >= self.last_sweep_ms + self.ttl_ms
        {
            self.sweep_expired(ttl);
            self.last_sweep_ms = now_ms;
        }
        // The mini-batch bundle spans pushes: hydrated partitions stay resident until the flush
        // ends the bundle, so the staged preimages' re-probes there stay truthful.
        self.groups.begin_batch(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        )?;
        let conv = self.converters.as_ref().expect("converters set");
        let mut parts = BinaryRowBatchEncoder::new(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        );
        let sort_arrays: Vec<ArrayRef> = self
            .sort_columns
            .iter()
            .map(|s| sort_array(batch.column(s.index)))
            .collect();
        let data_arrays: Vec<ArrayRef> = (0..arity).map(|i| batch.column(i).clone()).collect();
        let keys = encode_group_keys(&conv.sort, &sort_arrays, batch.num_rows());
        let payloads = conv
            .payload
            .convert_columns(&data_arrays)
            .expect("encode payload");
        let row_kinds = row_kind_column(batch);
        let rank_ends = self
            .rank_end_column
            .map(|index| integral_rank_ends(batch.column(index)));
        let offset = self.offset as usize;
        let track = self.memory.tracking();
        let mut delta = 0isize;
        let groups = &mut self.groups;

        let staged_order = &mut self.staged_order;
        let staged_old_tops = &mut self.staged_old_tops;
        for row in 0..batch.num_rows() {
            let limit = rank_ends
                .as_ref()
                .map_or(self.limit, |ends| rank_end_at(ends, row))
                .max(0) as usize;
            let part = parts.encode(row);
            let buffer = match groups.get_mut(part) {
                Some(buffer) => buffer,
                None => {
                    if track {
                        delta += (part.len() + GROUP_ENTRY_OVERHEAD + TOPN_BOUND_BYTES) as isize;
                    }
                    groups.insert(ByteKey::from(part), TopNPartition::default())
                }
            };
            if !staged_old_tops.contains_key(part) {
                // Whole-buffer expiry only on the bundle's first touch, BEFORE the preimage
                // capture — silent in the flush diff (see push_net_diff on the append-only ranker).
                if ttl.enabled() {
                    delta -= Self::expire_whole_buffer(buffer, ttl, track);
                }
                let key = ByteKey::from(part);
                let old = buffer[offset.min(buffer.len())..limit.min(buffer.len())]
                    .iter()
                    .map(|e| Arc::clone(&e.payload))
                    .collect();
                if track {
                    delta += topn_staged_entry_bytes(&key, &old) as isize;
                }
                staged_order.push(key.clone());
                staged_old_tops.insert(key, old);
            }

            let retract = matches!(row_kinds.map(|k| k.value(row)).unwrap_or(0), 1 | 3);
            let mut mutated = false;
            if retract {
                let full = payloads.row(row);
                if let Some(pos) = buffer.iter().position(|e| e.payload.row() == full) {
                    if track {
                        delta -= topn_entry_bytes(&buffer[pos]) as isize;
                    }
                    buffer.remove(pos);
                    mutated = true;
                }
            } else {
                let key_row = keys.row(row);
                let pos = buffer.partition_point(|e| e.sort.row() <= key_row);
                buffer.insert(
                    pos,
                    TopNRow {
                        stored_kind: 0,
                        sort_count: None,
                        sort: key_row.owned(),
                        payload: Arc::new(payloads.row(row).owned()),
                        ts_ms: 0,
                    },
                );
                if track {
                    delta += topn_entry_bytes(&buffer[pos]) as isize;
                }
                mutated = true;
            }
            if ttl.enabled() && mutated {
                if let Some(head) = buffer.first_mut() {
                    head.ts_ms = ttl.now();
                }
            }
        }
        self.account(delta)?;
        Ok(emit_changelog(
            self.schema.as_ref(),
            self.converters.as_ref(),
            self.output_rank_number,
            Vec::new(),
            Vec::new(),
            Vec::new(),
        ))
    }

    pub(crate) fn flush_net_diff(&mut self) -> RecordBatch {
        if !self.net_diff {
            return emit_changelog(
                self.schema.as_ref(),
                self.converters.as_ref(),
                self.output_rank_number,
                Vec::new(),
                Vec::new(),
                Vec::new(),
            );
        }
        let staged_bytes = if self.memory.tracking() {
            self.staging_bytes()
        } else {
            0
        };
        let touched = std::mem::take(&mut self.staged_order);
        let old_tops = std::mem::take(&mut self.staged_old_tops);
        let offset = self.offset as usize;
        let mut out_rows = Vec::new();
        let mut out_kinds = Vec::new();
        let mut out_ranks = Vec::new();
        for part in touched {
            let buffer = self.groups.get(&part.0).expect("staged partition resident");
            let limit = if let Some(column) = self.rank_end_column {
                buffer.first().map_or(0, |row| {
                    let values = self
                        .converters
                        .as_ref()
                        .expect("converters set")
                        .payload
                        .convert_rows(std::iter::once(row.payload.row()))
                        .expect("decode rank bound");
                    rank_end_at(&integral_rank_ends(&values[column]), 0).max(0) as usize
                })
            } else {
                self.limit.max(0) as usize
            };
            let new_top: Vec<Arc<OwnedRow>> = buffer
                [offset.min(buffer.len())..limit.min(buffer.len())]
                .iter()
                .map(|e| Arc::clone(&e.payload))
                .collect();
            diff_top(
                self.output_rank_number || self.offset > 0,
                true,
                self.offset,
                &old_tops[&part],
                &new_top,
                &mut out_rows,
                &mut out_kinds,
                &mut out_ranks,
            );
        }
        let output = emit_changelog(
            self.schema.as_ref(),
            self.converters.as_ref(),
            self.output_rank_number,
            out_rows,
            out_kinds,
            out_ranks,
        );
        drop(old_tops);
        self.groups
            .end_bundle()
            .expect("end retracting top-n bundle");
        self.account(-(staged_bytes as isize))
            .expect("released retracting top-n bundle cannot grow its reservation");
        output
    }
}

/// The raw keyed-state snapshot/restore surface exists only on the memory backend — a persistent
/// store checkpoints through its own commit path instead of materializing the key space.
impl RetractableTopNRanker {
    /// Serializes the buffered rows in per-partition buffer order (partition derivable from the row).
    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> Vec<u8> {
        raw_topn_snapshot_groups(&self.groups, self.schema.as_ref(), 1, self.ttl_ms > 0)
            .remove(&0)
            .unwrap_or_default()
    }

    fn snapshot_partitions(&self, max_parallelism: usize) -> BTreeMap<i32, Vec<u8>> {
        raw_topn_snapshot_groups(
            &self.groups,
            self.schema.as_ref(),
            max_parallelism,
            self.ttl_ms > 0,
        )
    }

    /// `restored_at_ms` stamps rows from a snapshot carrying no TTL timestamps (a pre-TTL or
    /// TTL-off writer) — the enable-TTL migration; with timestamps present, buffer order is
    /// preserved so the head clock round-trips.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn restore(
        partition_columns: Vec<usize>,
        key_timestamp_precisions: Vec<i32>,
        sort_columns: Vec<SortColumn>,
        offset: i64,
        limit: i64,
        output_rank_number: bool,
        bytes: &[u8],
        restored_at_ms: i64,
    ) -> Self {
        Self::restore_partitions(
            partition_columns,
            key_timestamp_precisions,
            sort_columns,
            offset,
            limit,
            output_rank_number,
            &[bytes.to_vec()],
            restored_at_ms,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn restore_partitions(
        partition_columns: Vec<usize>,
        key_timestamp_precisions: Vec<i32>,
        sort_columns: Vec<SortColumn>,
        offset: i64,
        limit: i64,
        output_rank_number: bool,
        snapshots: &[Vec<u8>],
        restored_at_ms: i64,
    ) -> Self {
        let mut ranker = RetractableTopNRanker::new(
            partition_columns,
            sort_columns,
            offset,
            limit,
            output_rank_number,
        )
        .with_key_timestamp_precisions(key_timestamp_precisions);
        for bytes in snapshots {
            ranker.load_snapshot(bytes, restored_at_ms);
        }
        ranker
    }
}

/// Blob decode shared by the memory rebuild and the typed persistent import: every load goes
/// through the state seam only.
impl<S: KeyedStateStore<TopNPartition>> RetractableTopNRanker<S> {
    fn load_snapshot(&mut self, bytes: &[u8], restored_at_ms: i64) {
        for batch in read_ipc_if_present(bytes) {
            if batch.schema_ref().field(0).name() == RAW_SNAPSHOT_KEY {
                if batch.column_by_name(RAW_RETRACT_STATE).is_some() {
                    self.stock_state = true;
                }
                load_topn_batch_raw(
                    &mut self.schema,
                    &mut self.converters,
                    &mut self.groups,
                    &self.partition_columns,
                    &self.sort_columns,
                    &batch,
                    restored_at_ms,
                );
            } else {
                self.load_batch_decoded(&batch, restored_at_ms);
            }
        }
    }

    /// Snapshots written before the raw format decoded the buffers to typed columns; kept so
    /// existing savepoints keep restoring. The format predates TTL, so every row is stamped with
    /// the restore time (the enable-TTL migration).
    fn load_batch_decoded(&mut self, batch: &RecordBatch, restored_at_ms: i64) {
        let arity = batch.num_columns();
        self.schema = Some(batch.schema());
        if self.converters.is_none() {
            self.converters = Some(TopNConverters::build(
                batch,
                arity,
                &self.partition_columns,
                &self.sort_columns,
            ));
        }
        let conv = self.converters.as_ref().expect("converters set");
        let mut parts = BinaryRowBatchEncoder::new(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        );
        let sort_arrays: Vec<ArrayRef> = self
            .sort_columns
            .iter()
            .map(|s| sort_array(batch.column(s.index)))
            .collect();
        let data_arrays: Vec<ArrayRef> = (0..arity).map(|i| batch.column(i).clone()).collect();
        let keys = encode_group_keys(&conv.sort, &sort_arrays, batch.num_rows());
        let payloads = conv
            .payload
            .convert_columns(&data_arrays)
            .expect("encode payload");
        let groups = &mut self.groups;
        for row in 0..batch.num_rows() {
            let part = parts.encode(row);
            let buffer = match groups.get_mut(part) {
                Some(buffer) => buffer,
                None => groups.insert(ByteKey::from(part), TopNPartition::default()),
            };
            buffer.push(TopNRow {
                stored_kind: 0,
                sort_count: None,
                sort: keys.row(row).owned(),
                payload: Arc::new(payloads.row(row).owned()),
                ts_ms: restored_at_ms,
            }); // buffer order
        }
    }
}

// Per-record membership changes remain observable when an identical duplicate takes the place
// of a retracted row. Bundle-level diffs may cancel those pairs, but Flink's raw cascade does not.
#[allow(clippy::too_many_arguments)]
fn emit_retracting_topn_mutation(
    position: usize,
    retract: bool,
    limit: usize,
    output_rank: bool,
    generate_update_before: bool,
    old_top: &[Arc<OwnedRow>],
    new_top: &[Arc<OwnedRow>],
    rows: &mut Vec<Arc<OwnedRow>>,
    kinds: &mut Vec<i8>,
    ranks: &mut Vec<i64>,
) {
    if position >= limit {
        return;
    }
    let mut emit = |row: &Arc<OwnedRow>, kind: i8, rank: usize| {
        rows.push(Arc::clone(row));
        kinds.push(kind);
        if output_rank {
            ranks.push(rank as i64 + 1);
        }
    };
    if output_rank {
        for rank in position..old_top.len().max(new_top.len()) {
            match (old_top.get(rank), new_top.get(rank)) {
                (Some(old), Some(new)) => {
                    if generate_update_before {
                        emit(old, 1, rank);
                    }
                    emit(new, 2, rank);
                }
                (Some(old), None) => emit(old, 3, rank),
                (None, Some(new)) => emit(new, 0, rank),
                (None, None) => {}
            }
        }
    } else if retract {
        emit(&old_top[position], 3, position);
        if new_top.len() == limit {
            emit(&new_top[limit - 1], 0, limit - 1);
        }
    } else {
        if old_top.len() == limit {
            emit(&old_top[limit - 1], 3, limit - 1);
        }
        emit(&new_top[position], 0, position);
    }
}

/// Appends the changelog transitioning a partition's top-N from `old_top` to `new_top` (see the
/// retracting ranker's doc). An offset preserves every positional transition, even between equal
/// payloads; without an offset, payload-byte equality suppresses no-op transitions. An `Arc`
/// pointer check skips unchanged buffered rows in either case.
fn diff_top(
    positional_updates: bool,
    generate_update_before: bool,
    rank_base: i64,
    old_top: &[Arc<OwnedRow>],
    new_top: &[Arc<OwnedRow>],
    out_rows: &mut Vec<Arc<OwnedRow>>,
    out_kinds: &mut Vec<i8>,
    out_ranks: &mut Vec<i64>,
) {
    if positional_updates {
        for i in 0..old_top.len().max(new_top.len()) {
            let rank = rank_base + i as i64 + 1; // window position i is rank offset+i+1
            match (old_top.get(i), new_top.get(i)) {
                (Some(o), Some(n))
                    if !Arc::ptr_eq(o, n) && (rank_base > 0 || o.row() != n.row()) =>
                {
                    if generate_update_before {
                        out_rows.push(Arc::clone(o));
                        out_kinds.push(1); // -U the old occupant of this rank
                        out_ranks.push(rank);
                    }
                    out_rows.push(Arc::clone(n));
                    out_kinds.push(2); // +U the new occupant
                    out_ranks.push(rank);
                }
                (Some(_), Some(_)) => {} // rank unchanged
                (Some(o), None) => {
                    out_rows.push(Arc::clone(o));
                    out_kinds.push(3); // -D a rank that lost its occupant
                    out_ranks.push(rank);
                }
                (None, Some(n)) => {
                    out_rows.push(Arc::clone(n));
                    out_kinds.push(0); // +I a newly-occupied rank
                    out_ranks.push(rank);
                }
                (None, None) => {}
            }
        }
    } else {
        // No projected rank or offset — diff the two row multisets by payload bytes.
        let mut old_counts: HashMap<&[u8], i32> = HashMap::default();
        for r in old_top {
            *old_counts.entry(r.row().data()).or_insert(0) += 1;
        }
        let mut entered = Vec::new();
        for r in new_top {
            match old_counts.get_mut(r.row().data()) {
                Some(c) if *c > 0 => *c -= 1, // still present — no change
                _ => entered.push(Arc::clone(r)),
            }
        }
        // Flink retracts the row leaving the rank window before inserting its replacement. The
        // order matters to upsert sinks when both rows have the same downstream key.
        for r in old_top {
            let count = old_counts.get_mut(r.row().data()).expect("counted");
            if *count > 0 {
                *count -= 1;
                out_rows.push(Arc::clone(r));
                out_kinds.push(3); // -D a row that left the top-N
            }
        }
        for row in entered {
            out_rows.push(row);
            out_kinds.push(0); // +I a row that entered the top-N
        }
    }
}

/// Update-fast streaming Top-N — Flink's `UpdatableTopNFunction` (and `FastTop1Function` for
/// a constant `limit == 1`): rows are replaced in place by a unique key containing the partition
/// key, with a sort key the planner proved monotonic, so no retraction ever
/// arrives — an update is just a new version of its row key. Hidden-rank constant bounds keep
/// only the top-N rows. Projected ranks also retain the first overflow sort group. Variable bounds
/// use Flink's 100-row admission threshold; with a projected rank, they
/// retain the first sort-key group beyond N as well. A retained row's later versions preserve its
/// update identity even while outside the visible ranks. The emitted changelog is the per-input-row diff of the top-N before vs after the mutation — the
/// retracting ranker's contract, materially identical to Flink's cascade. A tracked row whose sort
/// key moves the wrong way (possible when upstream state expired) re-sorts like any change —
/// Flink's lenient path.
///
/// A constant `limit == 1` replicates `FastTop1Function`, which never consults the unique key:
/// a record that does not strictly improve on the current top-1 is dropped without touching state or output, so
/// a same-sort-key update keeps the stale payload. Matching Flink's materialized result means
/// reproducing exactly that.
#[derive(Clone)]
pub(crate) struct UpdatableRow {
    pub(crate) sort: OwnedRow,
    pub(crate) payload: Arc<OwnedRow>,
    pub(crate) row_key: ByteKey,
    pub(crate) stored_kind: i8,
    /// Wall-clock millis of the entry's last write (Flink state-TTL); stays 0 while TTL is off.
    /// Granularity is the row key (Flink's `MapState<rowKey, …>` / the top-1 `ValueState`):
    /// refreshed by an in-place replace, a move, or an insert.
    pub(crate) ts_ms: i64,
    pub(crate) inner_rank: i32,
    pub(crate) dirty: bool,
}

pub(crate) fn updatable_entry_bytes(entry: &UpdatableRow) -> usize {
    entry.sort.row().as_ref().len()
        + entry.payload.row().as_ref().len()
        + entry.row_key.len()
        + GROUP_ENTRY_OVERHEAD
}

type UpdatableTopNPartition = TopNPartition<UpdatableRow>;

/// The update-fast buffer's persistent backend: the generic persistent store under the raw
/// whole-list codec.
#[cfg(feature = "rocksdb-state")]
pub(crate) type RocksUpdatableTopNStore = crate::state::RocksStore<UpdatableTopNStateCodec>;

/// [`TopNStateCodec`] for the update-fast buffer: each row additionally carries its unique-key
/// bytes — `[sort_len: u32 LE][sort][payload_len: u32 LE][payload][row_key_len: u32 LE][row_key]
/// [ts_ms: i64 LE]` per row after the `u32` row count.
#[cfg(feature = "rocksdb-state")]
pub(crate) struct UpdatableTopNStateCodec {
    sort: Arc<RowConverter>,
    payload: Arc<RowConverter>,
}

#[cfg(feature = "rocksdb-state")]
impl UpdatableTopNStateCodec {
    pub(crate) fn new(converters: &TopNConverters) -> Self {
        UpdatableTopNStateCodec {
            sort: Arc::clone(&converters.sort),
            payload: Arc::clone(&converters.payload),
        }
    }
}

#[cfg(feature = "rocksdb-state")]
impl crate::state::RocksStateCodec for UpdatableTopNStateCodec {
    type Value = UpdatableTopNPartition;
    fn resident_bytes(&self, value: &UpdatableTopNPartition) -> usize {
        std::mem::size_of::<UpdatableTopNPartition>()
            + value.capacity() * std::mem::size_of::<UpdatableRow>()
            + value
                .iter()
                .map(|entry| {
                    entry.sort.row().data().len()
                        + entry.payload.row().data().len()
                        + entry.row_key.len()
                        + std::mem::size_of::<OwnedRow>()
                        + 2 * std::mem::size_of::<usize>()
                })
                .sum::<usize>()
    }
    fn supported(&self) -> bool {
        true
    }
    fn value_fields(&self) -> Vec<(String, DataType)> {
        vec![("rows".to_string(), DataType::Binary)]
    }
    fn value_bytes(&self, value: &UpdatableTopNPartition) -> usize {
        4 + if value.first_rank_end.is_some() {
            24
        } else {
            0
        } + if value.iter().any(|entry| entry.stored_kind != 0) {
            8 + value.len()
        } else {
            0
        } + if value.iter().any(|entry| entry.inner_rank != 0) {
            8 + 4 * value.len()
        } else {
            0
        } + value
            .iter()
            .map(|entry| {
                20 + entry.sort.row().data().len()
                    + entry.payload.row().data().len()
                    + entry.row_key.len()
            })
            .sum::<usize>()
    }
    fn write_ms(&self, value: &UpdatableTopNPartition) -> i64 {
        value
            .iter()
            .map(|entry| entry.ts_ms)
            .chain(value.first_rank_end.map(|bound| bound.written_at))
            .max()
            .unwrap_or(0)
    }
    fn raw(&self) -> bool {
        true
    }
    fn raw_write(&self, value: &UpdatableTopNPartition, out: &mut Vec<u8>) {
        out.extend_from_slice(&(value.len() as u32).to_le_bytes());
        for entry in value.iter() {
            write_length_prefixed(out, entry.sort.row().data());
            write_length_prefixed(out, entry.payload.row().data());
            write_length_prefixed(out, &entry.row_key.0);
            out.extend_from_slice(&entry.ts_ms.to_le_bytes());
        }
        if let Some(bound) = value.first_rank_end {
            out.extend_from_slice(FIRST_BOUND_MAGIC);
            out.extend_from_slice(&bound.value.to_le_bytes());
            out.extend_from_slice(&bound.written_at.to_le_bytes());
        }
        if value.iter().any(|entry| entry.inner_rank != 0) {
            out.extend_from_slice(b"UPRANK01");
            for entry in value.iter() {
                out.extend_from_slice(&entry.inner_rank.to_le_bytes());
            }
        }
        if value.iter().any(|entry| entry.stored_kind != 0) {
            out.extend_from_slice(b"UPKIND01");
            out.extend(value.iter().map(|entry| entry.stored_kind as u8));
        }
    }
    fn raw_decoded_bytes(&self, bytes: &[u8]) -> usize {
        let count = u32::from_le_bytes(bytes[..4].try_into().expect("top-n row count")) as usize;
        bytes
            .len()
            .saturating_add(count.saturating_mul(
                std::mem::size_of::<UpdatableRow>()
                    + 2 * std::mem::size_of::<OwnedRow>()
                    + 2 * std::mem::size_of::<usize>(),
            ))
            .saturating_add(std::mem::size_of::<UpdatableTopNPartition>())
    }

    fn from_raw(&self, bytes: &[u8]) -> UpdatableTopNPartition {
        let mut cursor = RawListCursor::new(bytes);
        let sort_parser = self.sort.parser();
        let payload_parser = self.payload.parser();
        let mut rows: Vec<_> = (0..cursor.u32())
            .map(|_| UpdatableRow {
                sort: sort_parser.parse(cursor.bytes()).owned(),
                payload: Arc::new(payload_parser.parse(cursor.bytes()).owned()),
                row_key: ByteKey::from(cursor.bytes()),
                stored_kind: 0,
                ts_ms: cursor.i64(),
                inner_rank: 0,
                dirty: false,
            })
            .collect();
        let first_rank_end = if cursor.bytes.starts_with(FIRST_BOUND_MAGIC) {
            cursor.bytes = &cursor.bytes[8..];
            Some(FirstRankEnd {
                value: cursor.i64(),
                written_at: cursor.i64(),
            })
        } else {
            None
        };
        if cursor.bytes.starts_with(b"UPRANK01") {
            cursor.bytes = &cursor.bytes[8..];
            for row in &mut rows {
                row.inner_rank = cursor.u32() as i32;
            }
        }
        if !cursor.bytes.is_empty() {
            assert_eq!(
                cursor.bytes.len(),
                8 + rows.len(),
                "invalid update row-kind trailer"
            );
            assert_eq!(
                &cursor.bytes[..8],
                b"UPKIND01",
                "unknown update state trailer"
            );
            for (entry, kind) in rows.iter_mut().zip(&cursor.bytes[8..]) {
                entry.stored_kind = *kind as i8;
            }
        }
        TopNPartition {
            rows,
            first_rank_end,
            retract: None,
        }
    }
}

/// [`prune_expired_topn_rows`] for the update-fast buffer: per-row-key entry expiry. Silent — the
/// next record for an expired row key is treated as a fresh insert (for `limit == 1` that means
/// even a strictly worse row becomes the new top-1, exactly Flink's expired `ValueState` read).
fn prune_expired_updatable_rows(
    buffer: &mut UpdatableTopNPartition,
    ttl: StateTtl,
    track: bool,
) -> isize {
    let mut reclaimed = 0isize;
    buffer.retain(|entry| {
        if ttl.expired(entry.ts_ms) {
            if track {
                reclaimed += updatable_entry_bytes(entry) as isize;
            }
            false
        } else {
            true
        }
    });
    reclaimed
}

/// The raw update-fast snapshot stores the row's unique-key bytes alongside the shared
/// key/sort/row columns, so restore stays a byte wrap like the other rankers'.
const RAW_SNAPSHOT_ROW_KEY: &str = "__row_key__";

pub(crate) struct UpdatableTopNRanker<
    S: KeyedStateStore<UpdatableTopNPartition> = MemoryUpdatableTopNStore,
> {
    partition_columns: Vec<usize>,
    key_timestamp_precisions: Vec<i32>,
    row_key_columns: Vec<usize>,
    row_key_timestamp_precisions: Vec<i32>,
    sort_columns: Vec<SortColumn>,
    limit: i64,
    rank_end_column: Option<usize>,
    first_bound: bool,
    invalid_top_size: u64,
    offset: i64,
    output_rank_number: bool,
    generate_update_before: bool,
    // Idle-state retention millis (0 = off); per-row-key entry expiry, like Flink's MapState TTL.
    ttl_ms: i64,
    ttl_cache: Option<update_cache::UpdateCache>,
    last_sweep_ms: i64,
    schema: Option<SchemaRef>,
    converters: Option<TopNConverters>,
    // Keyed like the other rankers' stores (see TopNRanker::groups); the buffer stays a Vec
    // sorted by the memcomparable sort key — the binary-searched hot path — on every backend.
    groups: S,
    pub(crate) memory: OperatorMemory,
}

/// The resident default backend for the update-fast buffer store (see `state/` for the seam).
pub(crate) type MemoryUpdatableTopNStore = MemoryStateStore<UpdatableTopNPartition>;

impl UpdatableTopNRanker {
    pub(crate) fn new(
        partition_columns: Vec<usize>,
        key_timestamp_precisions: Vec<i32>,
        row_key_columns: Vec<usize>,
        row_key_timestamp_precisions: Vec<i32>,
        sort_columns: Vec<SortColumn>,
        limit: i64,
        output_rank_number: bool,
        generate_update_before: bool,
    ) -> Self {
        UpdatableTopNRanker {
            partition_columns,
            key_timestamp_precisions,
            row_key_columns,
            row_key_timestamp_precisions,
            sort_columns,
            limit,
            rank_end_column: None,
            first_bound: false,
            invalid_top_size: 0,
            offset: 0,
            output_rank_number,
            generate_update_before,
            ttl_ms: 0,
            ttl_cache: None,
            last_sweep_ms: 0,
            schema: None,
            converters: None,
            groups: MemoryStateStore::default(),
            memory: OperatorMemory::unaccounted(),
        }
    }
}

impl<S: KeyedStateStore<UpdatableTopNPartition>> UpdatableTopNRanker<S> {
    pub(crate) fn enable_first_bound(&mut self, generate_update_before: bool) {
        assert!(
            self.rank_end_column.is_some(),
            "first-bound state requires a variable bound"
        );
        self.first_bound = true;
        self.generate_update_before = generate_update_before;
    }

    pub(crate) fn with_rank_end_column(mut self, column: i32) -> Self {
        self.rank_end_column = (column >= 0).then_some(column as usize);
        self
    }

    pub(crate) fn with_offset(mut self, offset: i64) -> Self {
        assert!(
            offset >= 0 && offset <= self.limit,
            "invalid update-fast rank offset"
        );
        self.offset = offset;
        self
    }

    /// Moves this freshly built (empty, memory-backed) ranker's configuration onto another state
    /// backend (see the append-only ranker's `with_backend`).
    pub(crate) fn with_backend<T: KeyedStateStore<UpdatableTopNPartition>>(
        self,
        groups: T,
    ) -> UpdatableTopNRanker<T> {
        UpdatableTopNRanker {
            partition_columns: self.partition_columns,
            key_timestamp_precisions: self.key_timestamp_precisions,
            row_key_columns: self.row_key_columns,
            row_key_timestamp_precisions: self.row_key_timestamp_precisions,
            sort_columns: self.sort_columns,
            limit: self.limit,
            rank_end_column: self.rank_end_column,
            first_bound: self.first_bound,
            invalid_top_size: self.invalid_top_size,
            offset: self.offset,
            output_rank_number: self.output_rank_number,
            generate_update_before: self.generate_update_before,
            ttl_ms: self.ttl_ms,
            ttl_cache: self.ttl_cache,
            last_sweep_ms: self.last_sweep_ms,
            schema: self.schema,
            converters: self.converters,
            groups,
            memory: self.memory,
        }
    }

    /// Attaches the task off-heap budget for a backend that starts with nothing resident.
    pub(crate) fn with_read_through_budget(
        mut self,
        budget_bytes: i64,
    ) -> Result<Self, DataFusionError> {
        self.memory.attach("update-fast-top-n", budget_bytes, 0)?;
        self.groups.attach_memory(self.memory.state_memory());
        Ok(self)
    }

    /// The backing store, for backend-specific control paths (checkpointing a persistent store).
    pub(crate) fn store_mut(&mut self) -> &mut S {
        &mut self.groups
    }

    /// Pre-installs a converter set built from declared types (the persistent path, which must share
    /// the codec's converters); the lazy first-batch build then never runs.
    pub(crate) fn with_converters(mut self, converters: TopNConverters) -> Self {
        self.converters = Some(converters);
        self
    }

    /// Pre-installs the payload schema alongside `with_converters` on the persistent path, so
    /// canonical snapshots work before the first input batch arrives.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn with_payload_schema(mut self, schema: SchemaRef) -> Self {
        self.schema = Some(schema);
        self
    }

    /// Sets the idle-state retention (`table.exec.state.ttl`) in millis; 0 (Flink's default)
    /// disables expiry.
    pub(crate) fn with_state_ttl(mut self, ttl_ms: i64) -> Self {
        self.ttl_ms = ttl_ms.max(0);
        self
    }

    fn enable_stock_ttl_cache(
        &mut self,
        policy: jni::objects::GlobalRef,
        serialized_order: bool,
        heap_order: Option<jni::objects::GlobalRef>,
    ) {
        assert!(self.first_bound && self.ttl_ms > 0);
        self.ttl_cache = Some(update_cache::UpdateCache::new(
            policy,
            serialized_order,
            heap_order,
        ));
    }

    fn flush_stock_ttl_cache(&mut self, now_ms: i64) -> Result<(), DataFusionError> {
        if let Some(cache) = self.ttl_cache.as_mut() {
            let delta = cache.checkpoint(&mut self.groups, now_ms, self.memory.tracking())?;
            account_topn_state(&mut self.memory, &mut self.groups, delta, || cache.bytes)?;
        }
        Ok(())
    }

    /// Reclaims every entry whose TTL elapsed with no further touch of its partition. Silent,
    /// like Flink's background cleanup.
    fn sweep_expired(&mut self, ttl: StateTtl) {
        let track = self.memory.tracking();
        let mut reclaimed = 0isize;
        self.groups.retain_live(&mut |key, buffer| {
            reclaimed += prune_expired_updatable_rows(buffer, ttl, track);
            buffer.expire_rank_end(ttl);
            if !buffer.has_state() {
                if track {
                    reclaimed += (key.len() + GROUP_ENTRY_OVERHEAD + TOPN_BOUND_BYTES) as isize;
                }
                false
            } else {
                true
            }
        });
        if reclaimed != 0 {
            self.memory.record(-reclaimed);
        }
    }

    /// `now_ms` is the host's wall-clock reading for this call (only read when state TTL is on).
    pub(crate) fn push(
        &mut self,
        batch: &RecordBatch,
        now_ms: i64,
    ) -> Result<RecordBatch, DataFusionError> {
        let canonical = canonical_partition_input(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        )?;
        let batch = canonical.as_ref().unwrap_or(batch);
        let arity = data_arity(batch);
        let input_kinds = row_kind_column(batch);
        self.schema = Some(data_schema(batch));
        if self.converters.is_none() {
            self.converters = Some(TopNConverters::build(
                batch,
                arity,
                &self.partition_columns,
                &self.sort_columns,
            ));
        }
        let ttl = StateTtl::new(self.ttl_ms, now_ms);
        if ttl.enabled() && now_ms >= self.last_sweep_ms + self.ttl_ms {
            self.sweep_expired(ttl);
            self.last_sweep_ms = now_ms;
        }
        self.groups.begin_batch(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        )?;
        let conv = self.converters.as_ref().expect("converters set");
        let mut parts = BinaryRowBatchEncoder::new(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        );
        let mut row_keys = BinaryRowBatchEncoder::new(
            batch,
            &self.row_key_columns,
            &self.row_key_timestamp_precisions,
        );
        let sort_arrays: Vec<ArrayRef> = self
            .sort_columns
            .iter()
            .map(|s| sort_array(batch.column(s.index)))
            .collect();
        let data_arrays: Vec<ArrayRef> = (0..arity).map(|i| batch.column(i).clone()).collect();
        let keys = encode_group_keys(&conv.sort, &sort_arrays, batch.num_rows());
        let payloads = conv
            .payload
            .convert_columns(&data_arrays)
            .expect("encode payload");

        let rank_ends = self
            .rank_end_column
            .map(|index| integral_rank_ends(batch.column(index)));
        let top1 = self.rank_end_column.is_none() && self.limit == 1;
        let offset = self.offset as usize;
        let positional_updates = self.output_rank_number || offset > 0;
        let track = self.memory.tracking();
        let mut delta = 0isize;
        let mut cache_delta = 0isize;
        let mut removal_delta = 0isize;
        let groups = &mut self.groups;
        let cache_mode = self.ttl_cache.is_some();
        let heap_tracking = self
            .ttl_cache
            .as_ref()
            .is_some_and(update_cache::UpdateCache::tracks_heap_order);
        let mut touched_heap_keys = HashSet::default();
        let mut actions = match self.ttl_cache.as_ref() {
            Some(cache) => {
                let actions = cache.plan(&mut parts, batch.num_rows())?;
                cache.prepare_evictions(&actions, groups)?;
                actions.into_iter()
            }
            None => Vec::new().into_iter(),
        };
        // Partitions already pruned by this call (see the append-only push).
        let mut pruned: HashSet<ByteKey> = HashSet::default();
        // Every state write (replace, move, insert) stamps the entry's clock; 0 with TTL off so
        // the TTL-off state stays byte-identical.
        let stamp = if ttl.enabled() { ttl.now() } else { 0 };
        let mut out_rows: Vec<Arc<OwnedRow>> = Vec::new();
        let mut out_kinds: Vec<i8> = Vec::new();
        let mut out_ranks: Vec<i64> = Vec::new();
        let mut old_top = Vec::new();
        let mut new_top = Vec::new();
        let capture_top = |buffer: &[UpdatableRow], limit: usize, rows: &mut Vec<Arc<OwnedRow>>| {
            rows.extend(
                buffer[offset.min(buffer.len())..]
                    .iter()
                    .take(limit.saturating_sub(offset))
                    .map(|entry| Arc::clone(&entry.payload)),
            );
        };

        for row in 0..batch.num_rows() {
            old_top.clear();
            new_top.clear();
            let proposed = rank_ends
                .as_ref()
                .map_or(self.limit, |ends| rank_end_at(ends, row));
            // Flink's projected-rank iteration never visits a sort-key group for negative N.
            if proposed < 0 && positional_updates && !self.first_bound {
                continue;
            }
            let key_row = keys.row(row);
            let part = parts.encode(row);
            let cache_token = if let Some(cache) = self.ttl_cache.as_mut() {
                let token = actions.next().expect("active Top-N cache token");
                let removed = actions.next().expect("Top-N cache eviction count");
                for _ in 0..removed {
                    cache.remove(
                        actions.next().expect("evicted Top-N cache token"),
                        groups,
                        stamp,
                        &mut delta,
                        &mut cache_delta,
                        track,
                    )?;
                }
                Some(token)
            } else {
                None
            };
            let durable = match groups.get_mut(part) {
                Some(buffer) => buffer,
                None => {
                    if track {
                        delta += (part.len() + GROUP_ENTRY_OVERHEAD + TOPN_BOUND_BYTES) as isize;
                    }
                    groups.insert(ByteKey::from(part), UpdatableTopNPartition::default())
                }
            };
            let rank_end = if self.first_bound {
                durable.rank_end(proposed, ttl, &mut self.invalid_top_size)
            } else {
                proposed
            };
            let limit = rank_end.max(0) as usize;
            // Per-row-key expiry, enforced before the preimage capture: an expired entry reads as
            // absent, so its row key's next record takes the fresh-insert path below.
            if ttl.enabled() && !pruned.contains(part) {
                delta -= prune_expired_updatable_rows(durable, ttl, track);
                pruned.insert(ByteKey::from(part));
            }
            let (buffer, mut durable, row_delta, mut shadowed, mut key_edits) =
                if let (Some(cache), Some(token)) = (self.ttl_cache.as_mut(), cache_token) {
                    let cached =
                        cache.working(token, part, durable, ttl, &mut cache_delta, track)?;
                    (
                        &mut cached.working,
                        Some(durable),
                        &mut cache_delta,
                        Some(&mut cached.shadowed),
                        heap_tracking.then_some(&mut cached.key_edits),
                    )
                } else {
                    (durable, None, &mut delta, None, None)
                };
            // UpdatableTopNFunction treats a new version of an already-buffered unique key as an
            // UPDATE, even when its sort position changes. Preserve that changelog identity instead
            // of reducing the transition to an anonymous membership delete/insert pair.
            let mut direct_update: Option<(Arc<OwnedRow>, Arc<OwnedRow>, i64)> = None;
            let mut trim_overflow = false;
            if top1 {
                capture_top(buffer, limit, &mut old_top);
                // FastTop1Function: only a strict improvement replaces the buffered row.
                match buffer.first() {
                    None => {
                        let entry = UpdatableRow {
                            sort: key_row.owned(),
                            payload: Arc::new(payloads.row(row).owned()),
                            row_key: ByteKey::from(row_keys.encode(row)),
                            stored_kind: input_kinds.map_or(0, |kinds| kinds.value(row)),
                            ts_ms: stamp,
                            inner_rank: 0,
                            dirty: false,
                        };
                        if track {
                            *row_delta += updatable_entry_bytes(&entry) as isize;
                        }
                        buffer.push(entry);
                    }
                    Some(current) if key_row < current.sort.row() => {
                        let old_payload = Arc::clone(&current.payload);
                        if track {
                            *row_delta -= updatable_entry_bytes(&buffer[0]) as isize;
                        }
                        buffer[0] = UpdatableRow {
                            sort: key_row.owned(),
                            payload: Arc::new(payloads.row(row).owned()),
                            row_key: ByteKey::from(row_keys.encode(row)),
                            stored_kind: input_kinds.map_or(0, |kinds| kinds.value(row)),
                            ts_ms: stamp,
                            inner_rank: 0,
                            dirty: false,
                        };
                        if track {
                            *row_delta += updatable_entry_bytes(&buffer[0]) as isize;
                        }
                        direct_update = Some((old_payload, Arc::clone(&buffer[0].payload), 1));
                    }
                    _ => continue, // equal or worse — dropped, state and output untouched
                }
            } else {
                let row_key = row_keys.encode(row);
                if let Some(shadowed) = shadowed.as_mut() {
                    if let Some(index) = shadowed
                        .iter()
                        .position(|entry| &*entry.row_key.0 == row_key)
                    {
                        // Flink retains the duplicate in rowKeyMap even when the sorted cache
                        // lost that inner rank. Projected-rank updates require a visible position.
                        if positional_updates {
                            return Err(DataFusionError::Execution(
                                "Failed to find the sortKey, rowkey in the buffer. This should never happen"
                                    .into(),
                            ));
                        }

                        let old = Arc::clone(&shadowed[index].payload);
                        let new = Arc::new(payloads.row(row).owned());
                        let stored_kind = input_kinds.map_or(0, |kinds| kinds.value(row));
                        if track {
                            *row_delta += new.row().as_ref().len() as isize
                                - old.row().as_ref().len() as isize;
                        }
                        shadowed[index].payload = Arc::clone(&new);
                        shadowed[index].stored_kind = stored_kind;
                        shadowed[index].dirty = true;
                        if shadowed[index].sort.row() != key_row {
                            let mut entry = shadowed.remove(index);
                            update_cache::refresh_peers(buffer, &entry.sort);
                            if track {
                                *row_delta += key_row.as_ref().len() as isize
                                    - entry.sort.row().as_ref().len() as isize;
                            }
                            entry.sort = key_row.owned();
                            let position =
                                buffer.partition_point(|peer| peer.sort.row() <= key_row);
                            buffer.insert(position, entry);
                            buffer[position].inner_rank =
                                update_cache::inner_rank(buffer, position);
                        }
                        if self.generate_update_before {
                            out_rows.push(old);
                            out_kinds.push(1);
                        }
                        out_rows.push(new);
                        out_kinds.push(2);
                        continue;
                    }
                }
                match buffer.iter().position(|e| &*e.row_key.0 == row_key) {
                    Some(index) => {
                        capture_top(buffer, limit, &mut old_top);
                        trim_overflow = positional_updates
                            && index >= limit
                            && key_row < buffer[index].sort.row();
                        let old_payload = Arc::clone(&buffer[index].payload);
                        let updated = if buffer[index].sort.row() == key_row {
                            // Same sort key: replace the payload in place, preserving the row's
                            // position among sort-key ties (Flink's innerRank).
                            let payload = Arc::new(payloads.row(row).owned());
                            if track {
                                *row_delta += payload.row().as_ref().len() as isize
                                    - buffer[index].payload.row().as_ref().len() as isize;
                            }
                            buffer[index].payload = payload;
                            buffer[index].stored_kind =
                                input_kinds.map_or(0, |kinds| kinds.value(row));
                            buffer[index].ts_ms = stamp;
                            if cache_mode {
                                if positional_updates {
                                    buffer[index].inner_rank =
                                        update_cache::inner_rank(buffer, index);
                                }
                                buffer[index].dirty = true;
                            }
                            index
                        } else {
                            let previous = buffer.remove(index);
                            if track {
                                *row_delta -= updatable_entry_bytes(&previous) as isize;
                            }
                            let pos = buffer.partition_point(|e| e.sort.row() <= key_row);
                            buffer.insert(
                                pos,
                                UpdatableRow {
                                    sort: key_row.owned(),
                                    payload: Arc::new(payloads.row(row).owned()),
                                    row_key: previous.row_key,
                                    stored_kind: input_kinds.map_or(0, |kinds| kinds.value(row)),
                                    ts_ms: stamp,
                                    inner_rank: 0,
                                    dirty: cache_mode,
                                },
                            );
                            if track {
                                *row_delta += updatable_entry_bytes(&buffer[pos]) as isize;
                            }
                            if cache_mode {
                                buffer[pos].inner_rank = update_cache::inner_rank(buffer, pos);
                                update_cache::refresh_peers(buffer, &previous.sort);
                            }
                            pos
                        };
                        direct_update = Some((
                            old_payload,
                            Arc::clone(&buffer[updated].payload),
                            index as i64 + 1,
                        ));
                    }
                    None => {
                        let admission = if rank_ends.is_some() { 100 } else { limit };
                        if buffer.len() >= admission
                            && buffer.last().is_some_and(|last| key_row >= last.sort.row())
                        {
                            continue;
                        }
                        capture_top(buffer, limit, &mut old_top);
                        let pos = buffer.partition_point(|e| e.sort.row() <= key_row);
                        let input = Arc::new(payloads.row(row).owned());
                        buffer.insert(
                            pos,
                            UpdatableRow {
                                sort: key_row.owned(),
                                payload: Arc::clone(&input),
                                row_key: ByteKey::from(row_key),
                                stored_kind: input_kinds.map_or(0, |kinds| kinds.value(row)),
                                ts_ms: stamp,
                                inner_rank: 0,
                                dirty: cache_mode,
                            },
                        );
                        if track {
                            *row_delta += updatable_entry_bytes(&buffer[pos]) as isize;
                        }
                        if cache_mode {
                            buffer[pos].inner_rank = update_cache::inner_rank(buffer, pos);
                        }
                        if let Some(key_edits) = key_edits.as_mut() {
                            let edit = update_cache::KeyEdit {
                                key: buffer[pos].row_key.clone(),
                                insert: true,
                            };
                            if track {
                                *row_delta += edit.bytes() as isize;
                            }
                            key_edits.push(edit);
                            if key_edits.len() == update_cache::MAX_PENDING_KEY_EDITS {
                                touched_heap_keys
                                    .insert(cache_token.expect("heap rank cache token"));
                            }
                        }
                        if positional_updates {
                            trim_overflow = true;
                        } else {
                            if buffer.len() > limit {
                                let evicted = buffer.pop().expect("buffer over limit is non-empty");
                                if let Some(key_edits) = key_edits.as_mut() {
                                    let edit = update_cache::KeyEdit {
                                        key: evicted.row_key.clone(),
                                        insert: false,
                                    };
                                    if track {
                                        *row_delta += edit.bytes() as isize;
                                    }
                                    key_edits.push(edit);
                                    if key_edits.len() == update_cache::MAX_PENDING_KEY_EDITS {
                                        touched_heap_keys
                                            .insert(cache_token.expect("heap rank cache token"));
                                    }
                                }
                                if cache_mode {
                                    update_cache::remove_durable(
                                        &mut durable,
                                        &evicted.row_key,
                                        &mut removal_delta,
                                        track,
                                    );
                                }
                                if rank_ends.is_some() {
                                    out_rows.push(Arc::clone(&evicted.payload));
                                    out_kinds.push(3);
                                }
                                if track {
                                    *row_delta -= updatable_entry_bytes(&evicted) as isize;
                                }
                            }
                            if rank_ends.is_some() {
                                // Even an immediately evicted input produces DELETE then INSERT in
                                // Flink's variable-bound path without a projected row number.
                                out_rows.push(input);
                                out_kinds.push(0);
                                continue;
                            }
                        }
                    }
                }
            }
            // Flink retains the first sort-key group beyond N after a new arrival or an
            // improvement from outside N. Equal-sort updates and moves within N keep the buffer.
            if trim_overflow && buffer.len() > limit {
                let keep = if rank_end < 0 {
                    0
                } else {
                    let boundary = buffer[limit].sort.row();
                    buffer.partition_point(|entry| entry.sort.row() <= boundary)
                };
                for evicted in buffer.drain(keep..) {
                    if let Some(key_edits) = key_edits.as_mut() {
                        let edit = update_cache::KeyEdit {
                            key: evicted.row_key.clone(),
                            insert: false,
                        };
                        if track {
                            *row_delta += edit.bytes() as isize;
                        }
                        key_edits.push(edit);
                        if key_edits.len() == update_cache::MAX_PENDING_KEY_EDITS {
                            touched_heap_keys.insert(cache_token.expect("heap rank cache token"));
                        }
                    }
                    if cache_mode {
                        update_cache::remove_durable(
                            &mut durable,
                            &evicted.row_key,
                            &mut removal_delta,
                            track,
                        );
                    }
                    if track {
                        *row_delta -= updatable_entry_bytes(&evicted) as isize;
                    }
                }
            }
            if !positional_updates {
                if let Some((old, new, _)) = &direct_update {
                    if self.generate_update_before {
                        out_rows.push(Arc::clone(old));
                        out_kinds.push(1); // -U old version of the same unique key
                    }
                    out_rows.push(Arc::clone(new));
                    out_kinds.push(2); // +U new version
                    continue;
                }
            }
            capture_top(buffer, limit, &mut new_top);
            let output_start = out_rows.len();
            diff_top(
                positional_updates,
                self.generate_update_before,
                self.offset,
                &old_top,
                &new_top,
                &mut out_rows,
                &mut out_kinds,
                &mut out_ranks,
            );
            // Flink treats every record for an existing unique key as an update. In particular,
            // recovery may replay an UPDATE_AFTER whose projected values equal the restored row;
            // UpdatableTopNFunction still emits the update pair instead of suppressing it as a
            // value-level no-op.
            if positional_updates && out_rows.len() == output_start {
                if let Some((old, new, old_rank)) = &direct_update {
                    if *old_rank <= self.offset || *old_rank > limit as i64 {
                        continue;
                    }
                    if self.generate_update_before {
                        out_rows.push(Arc::clone(old));
                        out_kinds.push(1);
                        out_ranks.push(*old_rank);
                    }
                    out_rows.push(Arc::clone(new));
                    out_kinds.push(2);
                    out_ranks.push(*old_rank);
                }
            }
            // Flink first retracts the row displaced at the new rank, then retracts the updated
            // unique key at its old rank, and only then emits the first UPDATE_AFTER. Move that
            // old-rank preimage immediately behind the first displaced-row preimage. If the new
            // rank is hidden by OFFSET, that first preimage is filtered out and the old-rank
            // preimage must precede every visible transition instead.
            if positional_updates {
                if let Some((old, new, old_rank)) = &direct_update {
                    if let Some(index) = (output_start..out_rows.len()).find(|&index| {
                        out_kinds[index] == 1
                            && out_ranks[index] == *old_rank
                            && out_rows[index].row() == old.row()
                    }) {
                        let hidden = buffer[..offset.min(buffer.len())]
                            .iter()
                            .any(|row| Arc::ptr_eq(&row.payload, new));
                        let destination = output_start + usize::from(!hidden);
                        if index > destination {
                            let row = out_rows.remove(index);
                            let kind = out_kinds.remove(index);
                            let rank = out_ranks.remove(index);
                            out_rows.insert(destination, row);
                            out_kinds.insert(destination, kind);
                            out_ranks.insert(destination, rank);
                        }
                    }
                }
            }
        }
        let cache_bytes = if let Some(cache) = self.ttl_cache.as_mut() {
            cache.limit_pending_edits(touched_heap_keys, stamp, &mut cache_delta, track)?;
            cache.bytes = cache.bytes.saturating_add_signed(cache_delta);
            cache.bytes
        } else {
            0
        };
        account_topn_state(
            &mut self.memory,
            &mut self.groups,
            delta + cache_delta + removal_delta,
            || cache_bytes,
        )?;
        let output = emit_changelog(
            self.schema.as_ref(),
            self.converters.as_ref(),
            self.output_rank_number,
            out_rows,
            out_kinds,
            out_ranks,
        );
        self.groups.end_bundle()?;
        account_topn_state(&mut self.memory, &mut self.groups, 0, || cache_bytes)?;
        Ok(output)
    }
}

/// One key group's raw update-fast snapshot blob, buffer order preserved. The TTL timestamps ride
/// a trailing column only while TTL is on, so a TTL-off snapshot stays byte-identical to the
/// pre-TTL format.
fn write_raw_updatable_snapshot_partition<'a>(
    entries: impl Iterator<Item = (&'a ByteKey, &'a UpdatableTopNPartition)>,
    schema: &SchemaRef,
    ttl_on: bool,
) -> Vec<u8> {
    let entries: Vec<_> = entries.collect();
    let has_bounds = entries
        .iter()
        .any(|(_, state)| state.first_rank_end.is_some());
    let has_kinds = entries
        .iter()
        .any(|(_, state)| state.iter().any(|row| row.stored_kind != 0));
    let has_inner_ranks = entries
        .iter()
        .any(|(_, state)| state.iter().any(|row| row.inner_rank != 0));
    let mut stored_kinds = Int8Builder::new();
    let mut inner_ranks = Int32Builder::new();
    let mut bounds = Int64Builder::new();
    let mut bound_timestamps = Int64Builder::new();
    let mut keys = BinaryBuilder::new();
    let mut sorts = BinaryBuilder::new();
    let mut row_keys = BinaryBuilder::new();
    let mut rows = BinaryBuilder::new();
    let mut write_timestamps = Int64Builder::new();
    for (key, buffer) in entries {
        if buffer.is_empty() && buffer.first_rank_end.is_some() {
            stored_kinds.append_value(0);
            inner_ranks.append_value(0);
            keys.append_value(&key.0);
            sorts.append_null();
            row_keys.append_null();
            rows.append_null();
            write_timestamps.append_value(0);
            bounds.append_value(buffer.first_rank_end.unwrap().value);
            bound_timestamps.append_value(buffer.first_rank_end.unwrap().written_at);
        }
        for (index, entry) in buffer.iter().enumerate() {
            stored_kinds.append_value(entry.stored_kind);
            inner_ranks.append_value(entry.inner_rank);
            let bound = buffer.first_rank_end.filter(|_| index == 0);
            bounds.append_option(bound.map(|bound| bound.value));
            bound_timestamps.append_option(bound.map(|bound| bound.written_at));
            keys.append_value(&key.0);
            sorts.append_value(entry.sort.row().data());
            row_keys.append_value(&entry.row_key.0);
            rows.append_value(entry.payload.row().data());
            write_timestamps.append_value(entry.ts_ms);
        }
    }
    let mut fields = vec![
        Field::new(RAW_SNAPSHOT_KEY, DataType::Binary, false),
        Field::new(RAW_SNAPSHOT_SORT, DataType::Binary, has_bounds),
        Field::new(RAW_SNAPSHOT_ROW_KEY, DataType::Binary, has_bounds),
        Field::new(RAW_SNAPSHOT_ROW, DataType::Binary, has_bounds),
    ];
    if has_kinds {
        fields.push(Field::new("$stored_kind$", DataType::Int8, false));
    }
    if has_inner_ranks {
        fields.push(Field::new("$inner_rank$", DataType::Int32, false));
    }
    if ttl_on {
        fields.push(Field::new(TTL_TS_COLUMN, DataType::Int64, false));
    }
    if has_bounds {
        fields.push(Field::new(RAW_RANK_END, DataType::Int64, true));
        fields.push(Field::new(RAW_RANK_END_TS, DataType::Int64, true));
    }
    let raw_schema = Arc::new(Schema::new_with_metadata(
        fields,
        std::collections::HashMap::from([(
            RAW_SNAPSHOT_PAYLOAD_SCHEMA.to_string(),
            encode_schema_metadata(schema),
        )]),
    ));
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(keys.finish()),
        Arc::new(sorts.finish()),
        Arc::new(row_keys.finish()),
        Arc::new(rows.finish()),
    ];
    if has_kinds {
        columns.push(Arc::new(stored_kinds.finish()));
    }
    if has_inner_ranks {
        columns.push(Arc::new(inner_ranks.finish()));
    }
    if ttl_on {
        columns.push(Arc::new(write_timestamps.finish()));
    }
    if has_bounds {
        columns.push(Arc::new(bounds.finish()));
        columns.push(Arc::new(bound_timestamps.finish()));
    }
    let batch =
        RecordBatch::try_new(raw_schema, columns).expect("raw update-fast top-n snapshot batch");
    write_ipc(&batch)
}

/// See [`TopNRanker::canonical_partitions`]; the update-fast buffers use their own raw encoding.
#[cfg(feature = "rocksdb-state")]
impl UpdatableTopNRanker<RocksUpdatableTopNStore> {
    pub(crate) fn canonical_partitions(
        &mut self,
    ) -> Result<BTreeMap<i32, Vec<u8>>, DataFusionError> {
        let schema = self
            .schema
            .clone()
            .expect("declared schema installed on the persistent path");
        let ttl_on = self.ttl_ms > 0;
        rocks_canonical_partitions(
            &mut self.groups,
            |rows| rows.has_state(),
            |entries| {
                write_raw_updatable_snapshot_partition(
                    entries.iter().map(|&(key, buffer)| (key, buffer)),
                    &schema,
                    ttl_on,
                )
            },
        )
    }
}

/// The raw keyed-state snapshot/restore surface exists only on the memory backend — a persistent
/// store checkpoints through its own commit path instead of materializing the key space.
impl UpdatableTopNRanker {
    /// Bounds the per-partition buffers by the operator's task off-heap budget (negative =
    /// unaccounted), accounting any restored buffers immediately.
    fn with_memory_budget(mut self, budget_bytes: i64) -> Result<Self, DataFusionError> {
        let state: usize = self
            .groups
            .iter()
            .map(|(key, buffer)| {
                byte_key_bytes(&key.0)
                    + TOPN_BOUND_BYTES
                    + buffer.iter().map(updatable_entry_bytes).sum::<usize>()
            })
            .sum();
        self.memory
            .attach("update-fast-top-n", budget_bytes, state)?;
        Ok(self)
    }

    pub(crate) fn snapshot_partitions(&self, max_parallelism: usize) -> BTreeMap<i32, Vec<u8>> {
        let Some(schema) = self.schema.as_ref() else {
            return BTreeMap::new();
        };
        let mut partitions: BTreeMap<i32, Vec<(&ByteKey, &UpdatableTopNPartition)>> =
            BTreeMap::new();
        for (key, buffer) in self.groups.iter() {
            if !buffer.has_state() {
                continue;
            }
            let group = flink_key_group(hash_bytes_by_words(&key.0), max_parallelism) as i32;
            partitions.entry(group).or_default().push((key, buffer));
        }
        partitions
            .into_iter()
            .map(|(group, entries)| {
                (
                    group,
                    write_raw_updatable_snapshot_partition(
                        entries.into_iter(),
                        schema,
                        self.ttl_ms > 0,
                    ),
                )
            })
            .collect()
    }

    /// `restored_at_ms` stamps rows from a snapshot carrying no TTL timestamps (a pre-TTL or
    /// TTL-off writer) — the enable-TTL migration.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn restore_partitions(
        partition_columns: Vec<usize>,
        key_timestamp_precisions: Vec<i32>,
        row_key_columns: Vec<usize>,
        row_key_timestamp_precisions: Vec<i32>,
        sort_columns: Vec<SortColumn>,
        limit: i64,
        output_rank_number: bool,
        generate_update_before: bool,
        snapshots: &[Vec<u8>],
        restored_at_ms: i64,
    ) -> Self {
        let mut ranker = UpdatableTopNRanker::new(
            partition_columns,
            key_timestamp_precisions,
            row_key_columns,
            row_key_timestamp_precisions,
            sort_columns,
            limit,
            output_rank_number,
            generate_update_before,
        );
        for bytes in snapshots {
            ranker.load_snapshot(bytes, restored_at_ms);
        }
        ranker
    }
}

/// Blob decode shared by the memory rebuild and the typed persistent import: every load goes
/// through the state seam only.
impl<S: KeyedStateStore<UpdatableTopNPartition>> UpdatableTopNRanker<S> {
    fn load_snapshot(&mut self, bytes: &[u8], restored_at_ms: i64) {
        for batch in read_ipc_if_present(bytes) {
            if self.schema.is_none() {
                let payload_schema = decode_schema_metadata(&batch)
                    .expect("raw update-fast snapshot payload schema");
                let empty = RecordBatch::new_empty(payload_schema.clone());
                self.converters = Some(TopNConverters::build(
                    &empty,
                    empty.num_columns(),
                    &self.partition_columns,
                    &self.sort_columns,
                ));
                self.schema = Some(payload_schema);
            }
            let conv = self.converters.as_ref().expect("converters set");
            let sort_parser = conv.sort.parser();
            let payload_parser = conv.payload.parser();
            let keys = column_binary(&batch, RAW_SNAPSHOT_KEY);
            let sorts = column_binary(&batch, RAW_SNAPSHOT_SORT);
            let row_keys = column_binary(&batch, RAW_SNAPSHOT_ROW_KEY);
            let rows = column_binary(&batch, RAW_SNAPSHOT_ROW);
            let stored_kinds = batch.column_by_name("$stored_kind$").map(|column| {
                column
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .expect("update row kind")
            });
            let inner_ranks = batch.column_by_name("$inner_rank$").map(|column| {
                column
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("update inner rank")
            });
            let write_timestamps = batch
                .column_by_name(TTL_TS_COLUMN)
                .is_some()
                .then(|| column_i64(&batch, TTL_TS_COLUMN));
            let bounds = batch
                .column_by_name(RAW_RANK_END)
                .map(|_| column_i64(&batch, RAW_RANK_END));
            let bound_timestamps = batch
                .column_by_name(RAW_RANK_END_TS)
                .map(|_| column_i64(&batch, RAW_RANK_END_TS));
            for row in 0..batch.num_rows() {
                let part = keys.value(row);
                let buffer = match self.groups.get_mut(part) {
                    Some(buffer) => buffer,
                    None => self
                        .groups
                        .insert(ByteKey::from(part), UpdatableTopNPartition::default()),
                };
                if let Some(bounds) = bounds.as_ref().filter(|bounds| !bounds.is_null(row)) {
                    buffer.first_rank_end = Some(FirstRankEnd {
                        value: bounds.value(row),
                        written_at: if write_timestamps.is_some() {
                            bound_timestamps
                                .as_ref()
                                .expect("rank bound clock")
                                .value(row)
                        } else {
                            restored_at_ms
                        },
                    });
                }
                if rows.is_null(row) {
                    continue;
                }
                buffer.push(UpdatableRow {
                    sort: sort_parser.parse(sorts.value(row)).owned(),
                    payload: Arc::new(payload_parser.parse(rows.value(row)).owned()),
                    row_key: ByteKey::from(row_keys.value(row)),
                    stored_kind: stored_kinds.map_or(0, |kinds| kinds.value(row)),
                    ts_ms: write_timestamps
                        .as_ref()
                        .map_or(restored_at_ms, |ts| ts.value(row)),
                    inner_rank: inner_ranks.map_or(0, |ranks| ranks.value(row)),
                    dirty: false,
                });
            }
        }
    }
}

/// The Top-N handle the JVM holds: append-only (insert-only input, bounded buffer), retracting
/// (changelog input, full buffer), or update-fast (unique-keyed changelog without retractions,
/// bounded buffer). All push a batch and return a changelog, snapshot, and restore.
pub(crate) enum TopNHandle {
    Append(TopNRanker),
    Retract(RetractableTopNRanker),
    UpdateFast(UpdatableTopNRanker),
}

impl TopNHandle {
    fn enable_non_time_row_number(&mut self) {
        match self {
            Self::Append(ranker) => ranker.enable_non_time_row_number(),
            _ => panic!("non-time ROW_NUMBER requires an insert-only ranker"),
        }
    }

    fn enable_first_bound(&mut self, generate_update_before: bool) {
        match self {
            Self::Append(ranker) => ranker.enable_first_bound(generate_update_before),
            Self::Retract(ranker) => ranker.enable_first_bound(generate_update_before),
            Self::UpdateFast(ranker) => ranker.enable_first_bound(generate_update_before),
        }
    }

    fn take_invalid_top_size(&mut self) -> u64 {
        match self {
            Self::Append(ranker) => std::mem::take(&mut ranker.invalid_top_size),
            Self::Retract(ranker) => std::mem::take(&mut ranker.invalid_top_size),
            Self::UpdateFast(ranker) => std::mem::take(&mut ranker.invalid_top_size),
        }
    }

    fn cache_size(&self) -> usize {
        match self {
            TopNHandle::Append(r) => r.groups.iter().map(|(_, rows)| rows.len()).sum(),
            TopNHandle::Retract(_) => 0,
            TopNHandle::UpdateFast(r) => r.groups.iter().map(|(_, rows)| rows.len()).sum(),
        }
    }

    fn push(&mut self, batch: &RecordBatch, now_ms: i64) -> Result<RecordBatch, DataFusionError> {
        match self {
            TopNHandle::Append(r) => r.push(batch, now_ms),
            TopNHandle::Retract(r) => r.push(batch, now_ms),
            TopNHandle::UpdateFast(r) => r.push(batch, now_ms),
        }
    }

    fn flush(&mut self) -> RecordBatch {
        match self {
            TopNHandle::Append(r) => r.flush_net_diff(),
            TopNHandle::Retract(r) => r.flush_net_diff(),
            // The update-fast ranker has no net-diff staging; every push emitted its diff already.
            TopNHandle::UpdateFast(_) => RecordBatch::new_empty(Arc::new(Schema::empty())),
        }
    }

    /// Bounds the ranker's buffers by the operator's task off-heap budget (negative = unaccounted).
    fn with_memory_budget(self, budget_bytes: i64) -> Result<Self, DataFusionError> {
        Ok(match self {
            TopNHandle::Append(r) => TopNHandle::Append(r.with_memory_budget(budget_bytes)?),
            TopNHandle::Retract(r) => TopNHandle::Retract(r.with_memory_budget(budget_bytes)?),
            TopNHandle::UpdateFast(r) => {
                TopNHandle::UpdateFast(r.with_memory_budget(budget_bytes)?)
            }
        })
    }

    fn snapshot_partitions(&self, max_parallelism: usize) -> BTreeMap<i32, Vec<u8>> {
        match self {
            TopNHandle::Append(r) => r.snapshot_partitions(max_parallelism),
            TopNHandle::Retract(r) => r.snapshot_partitions(max_parallelism),
            TopNHandle::UpdateFast(r) => r.snapshot_partitions(max_parallelism),
        }
    }

    fn capture_append_snapshot(&self, max_parallelism: usize) -> Option<AppendTopNSnapshot> {
        match self {
            TopNHandle::Append(ranker) => AppendTopNSnapshot::capture(ranker, max_parallelism),
            TopNHandle::Retract(_) | TopNHandle::UpdateFast(_) => None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn restore_partitions(
        partition_columns: Vec<usize>,
        key_timestamp_precisions: Vec<i32>,
        sort_columns: Vec<SortColumn>,
        offset: i64,
        limit: i64,
        output_rank_number: bool,
        retracting: bool,
        net_diff: bool,
        state_ttl_ms: i64,
        snapshots: &[Vec<u8>],
        restored_at_ms: i64,
    ) -> Self {
        if retracting {
            TopNHandle::Retract(
                RetractableTopNRanker::restore_partitions(
                    partition_columns,
                    key_timestamp_precisions,
                    sort_columns,
                    offset,
                    limit,
                    output_rank_number,
                    snapshots,
                    restored_at_ms,
                )
                .with_net_diff(net_diff)
                .with_state_ttl(state_ttl_ms),
            )
        } else {
            TopNHandle::Append(
                TopNRanker::restore_partitions(
                    partition_columns,
                    key_timestamp_precisions,
                    sort_columns,
                    limit,
                    output_rank_number,
                    net_diff,
                    snapshots,
                    restored_at_ms,
                )
                .with_state_ttl(state_ttl_ms),
            )
        }
    }
}

/// The persistent Top-N handle the JVM holds under the RocksDB backend: the three ranker variants
/// over their typed read-through stores (the [`TopNHandle`] analog). Each variant owns one
/// single-table store; a checkpoint commits that store, and canonical savepoints re-encode the
/// logical table in the memory snapshots' raw key-group format.
#[cfg(feature = "rocksdb-state")]
pub(crate) enum RocksTopNHandle {
    Append(TopNRanker<RocksTopNStore>),
    Retract(RetractableTopNRanker<RocksTopNStore>),
    UpdateFast(UpdatableTopNRanker<RocksUpdatableTopNStore>),
}

#[cfg(feature = "rocksdb-state")]
impl RocksTopNHandle {
    fn enable_non_time_row_number(&mut self) {
        match self {
            Self::Append(ranker) => ranker.enable_non_time_row_number(),
            _ => panic!("non-time ROW_NUMBER requires an insert-only ranker"),
        }
    }

    pub(crate) fn cache_stats(&self) -> [i64; 4] {
        match self {
            Self::Append(r) => r.groups.decoded_cache_stats(),
            Self::Retract(_) | Self::UpdateFast(_) => [0; 4],
        }
    }

    pub(crate) fn enable_first_bound(&mut self, generate_update_before: bool) {
        match self {
            Self::Append(ranker) => ranker.enable_first_bound(generate_update_before),
            Self::Retract(ranker) => ranker.enable_first_bound(generate_update_before),
            Self::UpdateFast(ranker) => ranker.enable_first_bound(generate_update_before),
        }
    }

    pub(crate) fn take_invalid_top_size(&mut self) -> u64 {
        match self {
            Self::Append(ranker) => std::mem::take(&mut ranker.invalid_top_size),
            Self::Retract(ranker) => std::mem::take(&mut ranker.invalid_top_size),
            Self::UpdateFast(ranker) => std::mem::take(&mut ranker.invalid_top_size),
        }
    }

    pub(crate) fn push(
        &mut self,
        batch: &RecordBatch,
        now_ms: i64,
    ) -> Result<RecordBatch, DataFusionError> {
        match self {
            RocksTopNHandle::Append(r) => {
                r.store_mut().set_clock(now_ms);
                r.push(batch, now_ms)
            }
            RocksTopNHandle::Retract(r) => {
                r.store_mut().set_clock(now_ms);
                r.push(batch, now_ms)
            }
            RocksTopNHandle::UpdateFast(r) => {
                r.store_mut().set_clock(now_ms);
                r.push(batch, now_ms)
            }
        }
    }

    pub(crate) fn flush(&mut self) -> RecordBatch {
        match self {
            RocksTopNHandle::Append(r) => r.flush_net_diff(),
            RocksTopNHandle::Retract(r) => r.flush_net_diff(),
            // The update-fast ranker has no net-diff staging; every push emitted its diff already.
            RocksTopNHandle::UpdateFast(_) => RecordBatch::new_empty(Arc::new(Schema::empty())),
        }
    }

    pub(crate) fn checkpoint(
        &mut self,
        snapshot_dir: &str,
    ) -> Result<crate::state::RocksCheckpointManifest, DataFusionError> {
        match self {
            RocksTopNHandle::Append(r) => r.store_mut().checkpoint(snapshot_dir),
            RocksTopNHandle::Retract(r) => r.store_mut().checkpoint(snapshot_dir),
            RocksTopNHandle::UpdateFast(r) => r.store_mut().checkpoint(snapshot_dir),
        }
    }

    pub(crate) fn canonical_partitions(
        &mut self,
    ) -> Result<BTreeMap<i32, Vec<u8>>, DataFusionError> {
        match self {
            RocksTopNHandle::Append(r) => r.canonical_partitions(),
            RocksTopNHandle::Retract(r) => r.canonical_partitions(),
            RocksTopNHandle::UpdateFast(r) => r.canonical_partitions(),
        }
    }

    /// Decodes restored blob key groups once at open and writes them through the typed store, so
    /// a canonical or raw restore continues on the direct persistent path.
    pub(crate) fn import_partitions(
        &mut self,
        snapshots: &[Vec<u8>],
        restored_at_ms: i64,
    ) -> Result<(), DataFusionError> {
        for bytes in snapshots {
            match self {
                RocksTopNHandle::Append(r) => {
                    r.load_snapshot(bytes, restored_at_ms);
                    r.store_mut().end_bundle()?;
                }
                RocksTopNHandle::Retract(r) => {
                    r.load_snapshot(bytes, restored_at_ms);
                    r.store_mut().end_bundle()?;
                }
                RocksTopNHandle::UpdateFast(r) => {
                    r.load_snapshot(bytes, restored_at_ms);
                    r.store_mut().end_bundle()?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn state_bytes(&self) -> usize {
        match self {
            RocksTopNHandle::Append(r) => r.memory.state_bytes(),
            RocksTopNHandle::Retract(r) => r.memory.state_bytes(),
            RocksTopNHandle::UpdateFast(r) => r.memory.state_bytes(),
        }
    }

    pub(crate) fn staging_bytes(&self) -> usize {
        match self {
            RocksTopNHandle::Append(r) => r.staging_bytes(),
            RocksTopNHandle::Retract(r) => r.staging_bytes(),
            RocksTopNHandle::UpdateFast(_) => 0,
        }
    }

    pub(crate) fn staged_partitions(&self) -> usize {
        match self {
            RocksTopNHandle::Append(r) => r.staged_partitions(),
            RocksTopNHandle::Retract(r) => r.staged_partitions(),
            RocksTopNHandle::UpdateFast(_) => 0,
        }
    }
}

/// Window Top-N / window deduplication over a windowing-TVF input (Flink's `WindowRank` /
/// `WindowDeduplicate`): within each window (the attached `window_start`/`window_end` columns) and
/// partition key, rank rows by the sort key and keep the top N, emitting them once the watermark
/// closes the window. Append-only — a closed window's rows are emitted exactly once. Window
/// deduplication is the `limit = 1` case (keep-first = sort by rowtime ascending, keep-last =
/// descending). Late rows (whose window already closed) are dropped, matching the host.
pub(crate) struct WindowRanker {
    calendar: Option<crate::window_calendar::WindowCalendar>,
    next_timer_deadline: i64,
    window_start_col: usize,
    window_end_col: usize,
    partition_columns: Vec<usize>,
    sort_columns: Vec<SortColumn>,
    limit: i64,
    output_rank_number: bool,
    keep_last_on_tie: bool,
    pub(crate) current_watermark: i64,
    pub(crate) late_drops: u64,
    /// Bounded, sorted top-N buffer per (window_end, window_start, partition key).
    groups: HashMap<(i64, i64, GroupKey), Vec<JoinRow>>,
    schema: Option<SchemaRef>,
    pub(crate) memory: OperatorMemory,
    /// Persistent-state mode: committed (window, key) buffers live in the persistent store; the
    /// resident `groups` map holds only the current bundle's touched groups (hydrated on first
    /// touch, written through at the bundle boundary, then dropped).
    #[cfg(feature = "rocksdb-state")]
    store: Option<crate::state::RocksWindowRankStore>,
    /// The bundle's touched (window, key) groups and their store keys — exactly the resident set,
    /// so the write-through drains it and the routing needs no second hash pass.
    #[cfg(feature = "rocksdb-state")]
    store_groups: HashMap<(i64, i64, GroupKey), Vec<u8>>,
    #[cfg(feature = "rocksdb-state")]
    store_key_converter: Option<RowConverter>,
    #[cfg(feature = "rocksdb-state")]
    key_timestamp_precisions: Vec<i32>,
}

impl WindowRanker {
    pub(crate) fn set_calendar(&mut self, callback: jni::objects::GlobalRef) {
        self.calendar = Some(crate::window_calendar::WindowCalendar::new(callback));
    }
    pub(crate) fn next_timer_deadline(&self) -> i64 {
        self.next_timer_deadline
    }

    pub(crate) fn set_keep_last_on_tie(&mut self, enabled: bool) {
        assert!(!enabled || self.limit == 1);
        self.keep_last_on_tie = enabled;
    }

    pub(crate) fn new(
        window_start_col: usize,
        window_end_col: usize,
        partition_columns: Vec<usize>,
        sort_columns: Vec<SortColumn>,
        limit: i64,
        output_rank_number: bool,
    ) -> Self {
        WindowRanker {
            calendar: None,
            next_timer_deadline: i64::MIN,
            window_start_col,
            window_end_col,
            partition_columns,
            sort_columns,
            limit,
            output_rank_number,
            keep_last_on_tie: false,
            current_watermark: i64::MIN,
            late_drops: 0,
            groups: HashMap::default(),
            schema: None,
            memory: OperatorMemory::unaccounted(),
            #[cfg(feature = "rocksdb-state")]
            store: None,
            #[cfg(feature = "rocksdb-state")]
            store_groups: HashMap::default(),
            #[cfg(feature = "rocksdb-state")]
            store_key_converter: None,
            #[cfg(feature = "rocksdb-state")]
            key_timestamp_precisions: Vec::new(),
        }
    }

    /// Attaches the persistent (window, key) store, seeding the row schema (a firing may need to
    /// emit before any batch arrives), the partition-key codec, and the late-data watermark from
    /// the checkpoint the store restored.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn with_store(
        mut self,
        store: crate::state::RocksWindowRankStore,
        schema: SchemaRef,
    ) -> Self {
        self.current_watermark = store.watermark();
        let key_types: Vec<DataType> = self
            .partition_columns
            .iter()
            .map(|&column| schema.field(column).data_type().clone())
            .collect();
        self.store_key_converter = Some(key_row_converter_from_types(&key_types));
        self.schema = Some(schema);
        self.store = Some(store);
        self
    }

    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn with_key_timestamp_precisions(
        mut self,
        key_timestamp_precisions: Vec<i32>,
    ) -> Self {
        self.key_timestamp_precisions = key_timestamp_precisions;
        self
    }

    /// Persists the late-data watermark and takes the store's native checkpoint.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn checkpoint_store(
        &mut self,
        timer_deadline: i64,
        snapshot_dir: &str,
    ) -> Result<crate::state::RocksCheckpointManifest, DataFusionError> {
        let watermark = self.current_watermark;
        self.store
            .as_mut()
            .expect("window-rank rocksdb store")
            .checkpoint(watermark, timer_deadline, snapshot_dir)
    }

    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn store_timer_deadline(&self) -> i64 {
        self.store
            .as_ref()
            .expect("window-rank rocksdb store")
            .timer_deadline()
    }

    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn migrate_legacy_snapshot_store(&mut self) -> Result<(), DataFusionError> {
        let reader = self.store.as_ref().unwrap().legacy_snapshot_reader()?;
        if let Some(reader) = reader {
            reader.migrate(|partitions, timer| self.import_partitions(partitions, timer))?;
        }
        Ok(())
    }

    /// Decodes restored blob key groups once at open and replays them through the store-backed
    /// push, so a canonical or raw restore continues on the direct persistent path. The blob rows
    /// re-rank stably in blob order (the memory restore's own replay), the leading watermark rides
    /// every key group, and the processing-time deadline arrives from the host's restored timer
    /// frame.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn import_partitions(
        &mut self,
        snapshots: &[Vec<u8>],
        timer_deadline: i64,
    ) -> Result<(), DataFusionError> {
        let mut watermark = self.current_watermark;
        for bytes in snapshots {
            if bytes.len() >= 8 {
                watermark = watermark.max(i64::from_le_bytes(
                    bytes[0..8].try_into().expect("watermark"),
                ));
            }
        }
        // Durable rows were already admitted in their configured time domain. The calendar
        // callback is installed after handle restoration, so replay must not test local ends
        // against the saved epoch watermark.
        self.current_watermark = i64::MIN;
        for bytes in snapshots {
            if bytes.len() < 8 {
                continue;
            }
            for batch in read_ipc_if_present(&bytes[8..]) {
                self.push(&batch)?;
            }
        }
        self.current_watermark = watermark;
        self.store
            .as_mut()
            .expect("window-rank rocksdb store")
            .adopt_restored(watermark, timer_deadline);
        Ok(())
    }

    /// Bounds the per-window buffers by the operator's task off-heap budget (negative =
    /// unaccounted), accounting any restored buffers immediately.
    pub(crate) fn with_memory_budget(mut self, budget_bytes: i64) -> Result<Self, DataFusionError> {
        let state: usize = self
            .groups
            .iter()
            .map(|((_, _, key), buffer)| {
                group_key_bytes(key)
                    + buffer
                        .iter()
                        .map(|r| scalar_row_bytes(r) + GROUP_ENTRY_OVERHEAD)
                        .sum::<usize>()
            })
            .sum();
        self.memory.attach("window-rank", budget_bytes, state)?;
        Ok(self)
    }

    pub(crate) fn push(&mut self, batch: &RecordBatch) -> Result<(), DataFusionError> {
        let arity = data_arity(batch);
        self.schema = Some(data_schema(batch));
        let ws = rt_to_millis(batch.column(self.window_start_col));
        let we = rt_to_millis(batch.column(self.window_end_col));
        let deadlines = self
            .calendar
            .as_ref()
            .map(|calendar| calendar.end_thresholds(we.values().iter().copied()));
        let partition_arrays: Vec<&ArrayRef> = self
            .partition_columns
            .iter()
            .map(|&i| batch.column(i))
            .collect();
        #[cfg(feature = "rocksdb-state")]
        self.hydrate_store_groups(batch, &ws, &we, &partition_arrays, deadlines.as_ref())?;
        let data_arrays: Vec<&ArrayRef> = (0..arity).map(|i| batch.column(i)).collect();
        let timestamps = data_arrays
            .iter()
            .map(|array| {
                streamfusion_bridge::timestamp::is_component_timestamp(array.data_type()).then(
                    || {
                        streamfusion_bridge::timestamp::TimestampColumn::try_new(array.as_ref())
                            .expect("window rank timestamp")
                    },
                )
            })
            .collect::<Vec<_>>();
        let track = self.memory.tracking();
        let mut delta = 0isize;
        for row in 0..batch.num_rows() {
            let window_end = we.value(row);
            if deadlines
                .as_ref()
                .map_or(window_end, |values| values[&window_end])
                <= self.current_watermark
            {
                self.late_drops += 1;
                continue; // late: the window already closed and emitted
            }
            let window_start = ws.value(row);
            let key = read_key(&partition_arrays, row);
            let full: JoinRow = data_arrays
                .iter()
                .zip(&timestamps)
                .map(|(array, timestamp)| match timestamp {
                    Some(column) => compact_timestamp_scalar(column, row),
                    None => {
                        ScalarValue::try_from_array(array, row).expect("window-rank row scalar")
                    }
                })
                .collect();
            if track {
                delta += (scalar_row_bytes(&full) + GROUP_ENTRY_OVERHEAD) as isize;
            }
            let key_bytes = if track { group_key_bytes(&key) } else { 0 };
            let buffer = self
                .groups
                .entry((window_end, window_start, key))
                .or_default();
            // An empty buffer means the (window, key) entry was just created (never emptied by push).
            if track && buffer.is_empty() {
                delta += key_bytes as isize;
            }
            // General Top-N preserves arrival order; window dedup keep-last replaces equal times.
            let pos = buffer.partition_point(|r| {
                let order = compare_rows(r, &full, &self.sort_columns);
                order == std::cmp::Ordering::Less
                    || (!self.keep_last_on_tie && order == std::cmp::Ordering::Equal)
            });
            buffer.insert(pos, full);
            if buffer.len() as i64 > self.limit {
                if track {
                    delta -= buffer[self.limit as usize..]
                        .iter()
                        .map(|r| scalar_row_bytes(r) + GROUP_ENTRY_OVERHEAD)
                        .sum::<usize>() as isize;
                }
                buffer.truncate(self.limit as usize);
            }
        }
        self.memory.record(delta);
        self.memory.account()?;
        #[cfg(feature = "rocksdb-state")]
        self.write_through_store()?;
        Ok(())
    }

    /// Persistent-state hydration: point-reads every touched (window, key) group not yet resident
    /// this bundle — one multi-get, one columnar decode — so the ranking and the write-through see
    /// the committed buffer (committed rows precede this batch's rows, preserving the ROW_NUMBER
    /// arrival tie-break). Every touched group's key-group routing (the blob path's BinaryRow
    /// hash) is recorded for the write-through.
    #[cfg(feature = "rocksdb-state")]
    fn hydrate_store_groups(
        &mut self,
        batch: &RecordBatch,
        ws: &Int64Array,
        we: &Int64Array,
        partition_arrays: &[&ArrayRef],
        deadlines: Option<&BTreeMap<i64, i64>>,
    ) -> Result<(), DataFusionError> {
        if self.store.is_none() {
            return Ok(());
        }
        let key_columns: Vec<ArrayRef> = partition_arrays.iter().map(|&a| a.clone()).collect();
        let key_rows = if key_columns.is_empty() {
            None
        } else {
            Some(
                self.store_key_converter
                    .as_ref()
                    .expect("window-rank store key converter")
                    .convert_columns(&key_columns)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?,
            )
        };
        let mut encoder = BinaryRowBatchEncoder::new(
            batch,
            &self.partition_columns,
            &self.key_timestamp_precisions,
        );
        let mut probes: Vec<(i64, i64, GroupKey)> = Vec::new();
        let mut db_keys: Vec<Vec<u8>> = Vec::new();
        for row in 0..batch.num_rows() {
            let window_end = we.value(row);
            if deadlines.map_or(window_end, |values| values[&window_end]) <= self.current_watermark
            {
                continue;
            }
            let group = (window_end, ws.value(row), read_key(partition_arrays, row));
            if self.store_groups.contains_key(&group) {
                continue;
            }
            let store = self.store.as_ref().expect("window-rank rocksdb store");
            let key_group = store.key_group(encoder.hash(row));
            let key_bytes = key_rows
                .as_ref()
                .map(|rows| rows.row(row).data())
                .unwrap_or(&[]);
            let db_key = store.db_key(key_group, group.0, group.1, key_bytes);
            db_keys.push(db_key.clone());
            self.store_groups.insert(group.clone(), db_key);
            probes.push(group);
        }
        if probes.is_empty() {
            return Ok(());
        }
        let fetched = self
            .store
            .as_ref()
            .expect("window-rank rocksdb store")
            .get(&db_keys)?;
        let track = self.memory.tracking();
        for ((end, start, key), stored) in probes.into_iter().zip(fetched) {
            let Some(rows) = stored else {
                continue;
            };
            if track {
                self.memory.record(
                    (group_key_bytes(&key)
                        + rows
                            .iter()
                            .map(|r| scalar_row_bytes(r) + GROUP_ENTRY_OVERHEAD)
                            .sum::<usize>()) as isize,
                );
            }
            self.groups.insert((end, start, key), rows);
        }
        self.memory.account()
    }

    /// Persistent-state bundle boundary: writes every touched (window, key) group's ranked buffer
    /// through in one columnar encode, then drops the resident entries — the map stays empty
    /// between bundles and RocksDB owns durability and memory.
    #[cfg(feature = "rocksdb-state")]
    fn write_through_store(&mut self) -> Result<(), DataFusionError> {
        if self.store.is_none() {
            return Ok(());
        }
        let track = self.memory.tracking();
        let store_groups = std::mem::take(&mut self.store_groups);
        let mut entries: Vec<(Vec<u8>, Vec<JoinRow>)> = Vec::with_capacity(store_groups.len());
        let mut freed = 0usize;
        for ((end, start, key), db_key) in store_groups {
            if track {
                freed += group_key_bytes(&key);
            }
            let buffer = self
                .groups
                .remove(&(end, start, key))
                .expect("touched group resident");
            if track {
                freed += buffer
                    .iter()
                    .map(|r| scalar_row_bytes(r) + GROUP_ENTRY_OVERHEAD)
                    .sum::<usize>();
            }
            entries.push((db_key, buffer));
        }
        self.store
            .as_mut()
            .expect("window-rank rocksdb store")
            .put(entries)?;
        self.memory.forget(freed);
        self.memory.account_shrink();
        Ok(())
    }

    /// Compatibility collector. Production hands each bounded batch to the receiver directly.
    pub(crate) fn flush(&mut self, watermark: i64) -> Result<RecordBatch, DataFusionError> {
        let mut batches = Vec::new();
        self.flush_to(watermark, &mut |batch| {
            batches.push(batch);
            Ok(())
        })?;
        if batches.is_empty() {
            return Ok(self.emit(Vec::new(), Vec::new()));
        }
        Ok(concat_batches(&batches[0].schema(), batches.iter())?)
    }

    /// Transfers closed rows in row- and byte-bounded batches. Rank numbering belongs to the
    /// retained group, so a large top-N buffer may span many batches without restarting at one.
    pub(crate) fn flush_to(
        &mut self,
        watermark: i64,
        consume: &mut dyn FnMut(RecordBatch) -> Result<(), DataFusionError>,
    ) -> Result<(), DataFusionError> {
        self.current_watermark = watermark;
        #[cfg(feature = "rocksdb-state")]
        if self.store.is_some() {
            return self.flush_store_to(watermark, consume);
        }
        let mut metadata = self.memory.temporary_reservation();
        let mut ends = std::collections::BTreeSet::new();
        for (end, _, _) in self.groups.keys() {
            if !ends.contains(end) {
                if let Some(work) = &mut metadata {
                    work.try_resize((ends.len() + 1).saturating_mul(192))?;
                }
                ends.insert(*end);
            }
        }
        let deadlines = self
            .calendar
            .as_ref()
            .map(|calendar| calendar.end_thresholds(ends));
        self.next_timer_deadline = deadlines
            .as_ref()
            .and_then(|values| values.values().filter(|&&end| end > watermark).min())
            .map_or(i64::MIN, |end| end.saturating_sub(1));
        let due = |end: i64| deadlines.as_ref().map_or(end, |values| values[&end]) <= watermark;
        let count = self.groups.keys().filter(|(end, _, _)| due(*end)).count();
        if let Some(work) = &mut metadata {
            // Only ownership records are sorted: partition keys and retained rows are moved,
            // never cloned. Account the sort vector before allocating it.
            work.try_resize(work.size().saturating_add(count.saturating_mul(128)))?;
        }
        let mut ready = Vec::with_capacity(count);
        ready.extend(self.groups.extract_if(|(end, _, _), _| due(*end)));
        ready.sort_unstable_by_key(|((end, start, _), _)| {
            (
                deadlines.as_ref().map_or(*end, |values| values[end]),
                *end,
                *start,
            )
        });
        let mut output = window_output::RankOutput::new(self);
        for ((_, _, key), buffer) in ready {
            if self.memory.tracking() {
                self.memory.forget(group_key_bytes(&key));
            }
            drop(key);
            for (rank, row) in buffer.into_iter().enumerate() {
                if self.memory.tracking() {
                    self.memory
                        .forget(scalar_row_bytes(&row) + GROUP_ENTRY_OVERHEAD);
                }
                self.memory.account_shrink();
                output.push(self, row, rank as i64 + 1, consume)?;
            }
        }
        output.emit(self, consume)
    }

    #[cfg(feature = "rocksdb-state")]
    fn flush_store_to(
        &mut self,
        watermark: i64,
        consume: &mut dyn FnMut(RecordBatch) -> Result<(), DataFusionError>,
    ) -> Result<(), DataFusionError> {
        let schema = self.schema.clone().expect("window-rank schema");
        let output_rank_number = self.output_rank_number;
        let store = self.store.as_mut().expect("window-rank rocksdb store");
        store.visit_closed_batches(
            watermark,
            self.calendar.as_ref(),
            self.memory.temporary_reservation(),
            window_output::OUTPUT_ROWS,
            window_output::OUTPUT_BYTES,
            &mut |columns, ranks| {
                consume(window_output::ranked_batch(
                    &schema,
                    columns,
                    ranks,
                    output_rank_number,
                )?)
            },
        )?;
        if self.calendar.is_some() {
            self.next_timer_deadline = store
                .next_exclusive_end()
                .map_or(i64::MIN, |end| end.saturating_sub(1));
        }
        Ok(())
    }

    fn emit(&self, rows: Vec<JoinRow>, ranks: Vec<i64>) -> RecordBatch {
        let schema = match &self.schema {
            Some(schema) => schema.clone(),
            None => return RecordBatch::new_empty(Arc::new(Schema::empty())),
        };
        let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        let mut columns: Vec<ArrayRef> = (0..fields.len())
            .map(|j| {
                scalars_to_array(
                    rows.iter().map(|r| r[j].clone()).collect(),
                    fields[j].data_type(),
                )
            })
            .collect();
        if self.output_rank_number {
            fields.push(Field::new("w0$o0", DataType::Int64, false));
            columns.push(Arc::new(Int64Array::from(ranks)));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .expect("window-rank output batch")
    }

    fn snapshot_parts(&self, batch: Option<RecordBatch>) -> Vec<u8> {
        let mut out = self.current_watermark.to_le_bytes().to_vec();
        let Some(batch) = batch else { return out };
        out.extend_from_slice(&write_ipc(&batch));
        out
    }

    fn snapshot_batch(&self) -> Option<RecordBatch> {
        if self.schema.is_none() {
            return None;
        }
        let rows: Vec<&JoinRow> = self.groups.values().flatten().collect();
        if rows.is_empty() {
            return None;
        }
        Some(self.rows_batch(&rows))
    }

    fn rows_batch(&self, rows: &[&JoinRow]) -> RecordBatch {
        let schema = self.schema.as_ref().expect("window-rank schema");
        let fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        let columns: Vec<ArrayRef> = (0..fields.len())
            .map(|j| {
                scalars_to_array(
                    rows.iter().map(|r| r[j].clone()).collect(),
                    fields[j].data_type(),
                )
            })
            .collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("window-rank snapshot")
    }

    /// Canonical savepoint from the persistent store: every committed buffer re-partitioned by its
    /// stored key group under the memory path's raw keyed encoding (watermark plus one IPC batch
    /// per key group), so backend transitions stay byte-compatible.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn canonical_partitions(&self) -> Result<BTreeMap<i32, Vec<u8>>, DataFusionError> {
        let stored = self
            .store
            .as_ref()
            .expect("window-rank rocksdb store")
            .scan_all()?;
        let mut rows_by_group: BTreeMap<i32, Vec<JoinRow>> = BTreeMap::new();
        for group in stored {
            rows_by_group
                .entry(group.key_group)
                .or_default()
                .extend(group.rows);
        }
        let mut snapshots = BTreeMap::new();
        for (key_group, rows) in rows_by_group {
            let rows: Vec<&JoinRow> = rows.iter().collect();
            snapshots.insert(key_group, self.snapshot_parts(Some(self.rows_batch(&rows))));
        }
        Ok(snapshots)
    }

    fn snapshot_partitions(
        &self,
        max_parallelism: usize,
        timestamp_precisions: &[i32],
    ) -> BTreeMap<i32, Vec<u8>> {
        self.raw_snapshot_partitions(max_parallelism, timestamp_precisions)
    }

    fn raw_snapshot_partitions(
        &self,
        max_parallelism: usize,
        timestamp_precisions: &[i32],
    ) -> BTreeMap<i32, Vec<u8>> {
        let mut snapshots = BTreeMap::new();
        let Some(batch) = self.snapshot_batch() else {
            return snapshots;
        };
        let mut rows_by_group: BTreeMap<i32, Vec<u32>> = BTreeMap::new();
        for row in 0..batch.num_rows() {
            let key_group = flink_key_group(
                binary_row_hash(&batch, &self.partition_columns, row, timestamp_precisions),
                max_parallelism,
            ) as i32;
            rows_by_group.entry(key_group).or_default().push(row as u32);
        }
        for (key_group, rows) in rows_by_group {
            let indices = UInt32Array::from(rows);
            let columns = batch
                .columns()
                .iter()
                .map(|column| take(column, &indices, None).expect("partition window-rank snapshot"))
                .collect();
            let partition = RecordBatch::try_new(batch.schema(), columns)
                .expect("partitioned window-rank snapshot");
            snapshots.insert(key_group, self.snapshot_parts(Some(partition)));
        }
        snapshots
    }

    fn restore(
        window_start_col: usize,
        window_end_col: usize,
        partition_columns: Vec<usize>,
        sort_columns: Vec<SortColumn>,
        limit: i64,
        output_rank_number: bool,
        bytes: &[u8],
    ) -> Self {
        let mut ranker = WindowRanker::new(
            window_start_col,
            window_end_col,
            partition_columns,
            sort_columns,
            limit,
            output_rank_number,
        );
        if bytes.len() < 8 {
            return ranker;
        }
        let watermark = i64::from_le_bytes(bytes[0..8].try_into().expect("watermark"));
        // Rebuild durable buffers before applying the saved watermark: regional bounds are local,
        // and their calendar callback is reapplied by the operator after restoration.
        for batch in read_ipc_if_present(&bytes[8..]) {
            ranker.push(&batch);
        }
        ranker.current_watermark = watermark;
        ranker
    }

    pub(crate) fn restore_partitions(
        window_start_col: usize,
        window_end_col: usize,
        partition_columns: Vec<usize>,
        sort_columns: Vec<SortColumn>,
        limit: i64,
        output_rank_number: bool,
        snapshots: &[Vec<u8>],
    ) -> Self {
        let mut watermark = i64::MIN;
        let mut batches = Vec::new();
        for bytes in snapshots {
            if bytes.len() >= 8 {
                watermark = watermark.max(i64::from_le_bytes(
                    bytes[0..8].try_into().expect("window-rank watermark"),
                ));
                batches.extend(read_ipc_if_present(&bytes[8..]));
            }
        }
        if batches.is_empty() {
            let mut empty = WindowRanker::new(
                window_start_col,
                window_end_col,
                partition_columns,
                sort_columns,
                limit,
                output_rank_number,
            );
            empty.current_watermark = watermark;
            return empty;
        }
        // See TopNHandle::restore_partitions: `GroupKey` owns Arrow row bytes and must be made by
        // one RowConverter.  Concatenating raw key-group payloads before restore preserves that.
        let combined = concat_batches(&batches[0].schema(), batches.iter())
            .expect("merge window-rank raw partitions");
        let mut bytes = watermark.to_le_bytes().to_vec();
        bytes.extend_from_slice(&write_ipc(&combined));
        WindowRanker::restore(
            window_start_col,
            window_end_col,
            partition_columns,
            sort_columns,
            limit,
            output_rank_number,
            &bytes,
        )
    }
}

state_bytes_getter!(
    Java_tech_streamfusion_Native_windowRankerStateBytes,
    WindowRanker
);

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_windowRankerLateDrops<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |_env| {
        let ranker = unsafe { &*(handle as *const WindowRanker) };
        ranker.late_drops as jlong
    })
}

/// [`state_bytes_getter`] for the Top-N handle, which wraps its two ranker variants in an enum.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_topNRankerStateBytes<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |_env| {
        let ranker = unsafe { &*(handle as *const TopNHandle) };
        (match ranker {
            TopNHandle::Append(r) => r.memory.state_bytes(),
            TopNHandle::Retract(r) => r.memory.state_bytes(),
            TopNHandle::UpdateFast(r) => r.memory.state_bytes(),
        }) as jlong
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_topNRankerCacheSize<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |_env| {
        let ranker = unsafe { &*(handle as *const TopNHandle) };
        ranker.cache_size() as jlong
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_topNRankerStagingBytes<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |_env| {
        let ranker = unsafe { &*(handle as *const TopNHandle) };
        match ranker {
            TopNHandle::Append(r) => r.staging_bytes() as jlong,
            TopNHandle::Retract(r) => r.staging_bytes() as jlong,
            TopNHandle::UpdateFast(_) => 0, // no net-diff staging
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_topNRankerStagedPartitions<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |_env| {
        let ranker = unsafe { &*(handle as *const TopNHandle) };
        match ranker {
            TopNHandle::Append(r) => r.staged_partitions() as jlong,
            TopNHandle::Retract(r) => r.staged_partitions() as jlong,
            TopNHandle::UpdateFast(_) => 0, // no net-diff staging
        }
    })
}

/// Creates a window-rank ranker (window Top-N / window deduplication) over the attached
/// window_start/window_end columns and returns an opaque handle.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_createWindowRanker<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    window_start_col: jint,
    window_end_col: jint,
    partition_columns: JIntArray<'local>,
    sort_indices: JIntArray<'local>,
    sort_ascending: JIntArray<'local>,
    sort_nulls_first: JIntArray<'local>,
    limit: jlong,
    output_rank_number: jboolean,
    memory_budget_bytes: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let partitions = read_columns(&env, &partition_columns);
        let sort = read_sort_columns(&env, &sort_indices, &sort_ascending, &sort_nulls_first);
        let ranker = WindowRanker::new(
            window_start_col as usize,
            window_end_col as usize,
            partitions,
            sort,
            limit,
            output_rank_number != 0,
        )
        .with_memory_budget(memory_budget_bytes);
        boxed_or_throw(&mut env, ranker)
    })
}

/// Applies the plan's window-dedup tie rule after creation or state restoration.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_setWindowRankerKeepLastOnTie<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    keep_last_on_tie: jboolean,
) {
    crate::bridge::jni_guard(env, move |_env| {
        let ranker = unsafe { &mut *(handle as *mut WindowRanker) };
        ranker.set_keep_last_on_tie(keep_last_on_tie != 0);
    })
}

/// Buffers an input batch (no output); each window's top-N rows are emitted when the watermark
/// closes the window.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_pushWindowRanker<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    in_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let ranker = unsafe { &mut *(handle as *mut WindowRanker) };
        // See updateTumblingAggregator: the batch's JVM release upcall must precede any throw.
        let result = {
            let batch = import_record_batch(in_array_address, in_schema_address);
            ranker.push(&batch)
        };
        if let Err(e) = result {
            throw_memory_limit(&mut env, &e.to_string());
        }
    })
}

/// Exports the top-N rows of every window the watermark has closed (with the rank number appended
/// when the host projects it).
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_flushWindowRanker<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    watermark_millis: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let ranker = unsafe { &mut *(handle as *mut WindowRanker) };
        match ranker.flush(watermark_millis) {
            Ok(result) => export_record_batch(result, out_array_address, out_schema_address),
            Err(e) => throw_memory_limit(&mut env, &e.to_string()),
        }
    })
}

/// Production handoff for either memory or persistent window-rank handles.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_flushWindowRankerBatches<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    watermark_millis: jlong,
    receiver: jni::objects::JObject<'local>,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let ranker = unsafe { &mut *(handle as *mut WindowRanker) };
        if let Err(error) = ranker.flush_to(watermark_millis, &mut |batch| {
            crate::bridge::emit_record_batch(&mut env, &receiver, batch)
        }) {
            throw_memory_limit(&mut env, &error.to_string());
        }
    })
}

/// Releases the window-rank ranker and its per-window state.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_closeWindowRanker<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| unsafe {
        drop(from_handle::<WindowRanker>(handle));
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_snapshotWindowRankerPartitions<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    max_parallelism: jint,
    timestamp_precisions: JIntArray<'local>,
) -> jni::sys::jobjectArray {
    crate::bridge::jni_guard(env, move |mut env| {
        let ranker = unsafe { &*(handle as *const WindowRanker) };
        let precisions = read_i32_array(&env, &timestamp_precisions);
        keyed_state_partition_array(
            &mut env,
            ranker.snapshot_partitions(max_parallelism as usize, &precisions),
            "window-rank",
        )
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_restoreWindowRankerPartitions<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    window_start_col: jint,
    window_end_col: jint,
    partition_columns: JIntArray<'local>,
    sort_indices: JIntArray<'local>,
    sort_ascending: JIntArray<'local>,
    sort_nulls_first: JIntArray<'local>,
    limit: jlong,
    output_rank_number: jboolean,
    snapshots: JObjectArray<'local>,
    memory_budget_bytes: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let partitions = read_columns(&env, &partition_columns);
        let sort = read_sort_columns(&env, &sort_indices, &sort_ascending, &sort_nulls_first);
        let count = env
            .get_array_length(&snapshots)
            .expect("read window-rank raw partition count");
        let mut restored = Vec::with_capacity(count as usize);
        for index in 0..count {
            let bytes = JByteArray::from(
                env.get_object_array_element(&snapshots, index)
                    .expect("read window-rank raw partition"),
            );
            restored.push(
                env.convert_byte_array(&bytes)
                    .expect("read window-rank raw partition bytes"),
            );
        }
        let ranker = WindowRanker::restore_partitions(
            window_start_col as usize,
            window_end_col as usize,
            partitions,
            sort,
            limit,
            output_rank_number != 0,
            &restored,
        )
        .with_memory_budget(memory_budget_bytes);
        boxed_or_throw(&mut env, ranker)
    })
}

/// Builds the sort-column comparator config from three parallel arrays (column index, ascending,
/// nulls-first), as the JVM passes the resolved ORDER BY spec.
pub(crate) fn read_sort_columns(
    env: &JNIEnv,
    indices: &JIntArray,
    ascending: &JIntArray,
    nulls_first: &JIntArray,
) -> Vec<SortColumn> {
    let indices = read_columns(env, indices);
    let ascending = read_int_array(env, ascending);
    let nulls_first = read_int_array(env, nulls_first);
    indices
        .into_iter()
        .enumerate()
        .map(|(i, index)| SortColumn {
            index,
            ascending: ascending[i] != 0,
            nulls_first: nulls_first[i] != 0,
        })
        .collect()
}

/// Creates an append-only streaming Top-N ranker (`ROW_NUMBER ... <= limit`, no rank-number output)
/// and returns an opaque handle. The JVM owns it and must release it with the matching close.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_createTopNRanker<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    partition_columns: JIntArray<'local>,
    key_timestamp_precisions: JIntArray<'local>,
    sort_indices: JIntArray<'local>,
    sort_ascending: JIntArray<'local>,
    sort_nulls_first: JIntArray<'local>,
    offset: jlong,
    limit: jlong,
    rank_end_column: jint,
    output_rank_number: jboolean,
    retracting: jboolean,
    generate_update_before: jboolean,
    net_diff: jboolean,
    state_ttl_millis: jlong,
    memory_budget_bytes: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let partitions = read_columns(&env, &partition_columns);
        let timestamp_precisions = read_i32_array(&env, &key_timestamp_precisions);
        let sort = read_sort_columns(&env, &sort_indices, &sort_ascending, &sort_nulls_first);
        let handle = if retracting != 0 {
            TopNHandle::Retract(
                RetractableTopNRanker::new(
                    partitions,
                    sort,
                    offset,
                    limit,
                    output_rank_number != 0,
                )
                .with_key_timestamp_precisions(timestamp_precisions)
                .with_rank_end_column(rank_end_column)
                .with_generate_update_before(generate_update_before != 0)
                .with_net_diff(net_diff != 0)
                .with_state_ttl(state_ttl_millis),
            )
        } else {
            // The append-only ranker is the no-OFFSET path (offset always 0).
            TopNHandle::Append(
                TopNRanker::new(
                    partitions,
                    sort,
                    limit,
                    output_rank_number != 0,
                    net_diff != 0,
                )
                .with_key_timestamp_precisions(timestamp_precisions)
                .with_rank_end_column(rank_end_column)
                .with_generate_update_before(generate_update_before != 0)
                .with_state_ttl(state_ttl_millis),
            )
        };
        boxed_or_throw(&mut env, handle.with_memory_budget(memory_budget_bytes))
    })
}

/// Enables independent first-bound state at operator initialization, before the first batch.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_enableNonTimeRowNumber<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    persistent: jboolean,
) {
    crate::bridge::jni_guard(env, move |_env| {
        if persistent != 0 {
            #[cfg(feature = "rocksdb-state")]
            unsafe { &mut *(handle as *mut RocksTopNHandle) }.enable_non_time_row_number();
            #[cfg(not(feature = "rocksdb-state"))]
            panic!("native RocksDB support is unavailable");
        } else {
            unsafe { &mut *(handle as *mut TopNHandle) }.enable_non_time_row_number();
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_enableTopNFirstBound<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    persistent: jboolean,
    generate_update_before: jboolean,
) {
    crate::bridge::jni_guard(env, move |_env| {
        if persistent != 0 {
            #[cfg(feature = "rocksdb-state")]
            unsafe { &mut *(handle as *mut RocksTopNHandle) }
                .enable_first_bound(generate_update_before != 0);
            #[cfg(not(feature = "rocksdb-state"))]
            panic!("native RocksDB support is unavailable");
        } else {
            unsafe { &mut *(handle as *mut TopNHandle) }
                .enable_first_bound(generate_update_before != 0);
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_enableTopNTtlCache<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    persistent: jboolean,
    cache: jni::objects::JObject<'local>,
) {
    crate::bridge::jni_guard(env, move |env| {
        let order = env
            .call_method(
                &cache,
                "rowKeyOrder",
                "()Ltech/streamfusion/operator/RankRowKeyOrder;",
                &[],
            )
            .expect("read Flink heap row-key state")
            .l()
            .expect("heap row-key state");
        let heap_order = (!order.is_null()).then(|| {
            env.new_global_ref(order)
                .expect("retain Flink heap row-key state")
        });
        let cache = env
            .new_global_ref(cache)
            .expect("retain Flink partition cache");
        if persistent != 0 {
            #[cfg(feature = "rocksdb-state")]
            if let RocksTopNHandle::UpdateFast(ranker) =
                unsafe { &mut *(handle as *mut RocksTopNHandle) }
            {
                ranker.enable_stock_ttl_cache(cache, true, None);
                return;
            }
        } else if let TopNHandle::UpdateFast(ranker) = unsafe { &mut *(handle as *mut TopNHandle) }
        {
            ranker.enable_stock_ttl_cache(cache, false, heap_order);
            return;
        }
        panic!("Flink partition TTL cache requires an update-fast Top-N");
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_flushTopNTtlCache<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    persistent: jboolean,
    now_ms: jlong,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let result = if persistent != 0 {
            #[cfg(feature = "rocksdb-state")]
            {
                match unsafe { &mut *(handle as *mut RocksTopNHandle) } {
                    RocksTopNHandle::UpdateFast(ranker) => {
                        ranker.store_mut().set_clock(now_ms);
                        ranker.flush_stock_ttl_cache(now_ms)
                    }
                    _ => unreachable!("expected update-fast RocksDB Top-N"),
                }
            }
            #[cfg(not(feature = "rocksdb-state"))]
            panic!("native RocksDB support is unavailable");
        } else {
            match unsafe { &mut *(handle as *mut TopNHandle) } {
                TopNHandle::UpdateFast(ranker) => ranker.flush_stock_ttl_cache(now_ms),
                _ => unreachable!("expected update-fast Top-N"),
            }
        };
        if let Err(error) = result {
            throw_memory_limit(&mut env, &error.to_string());
        }
    })
}

/// Selects independent released retracting maps before canonical state import or new input.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_enableStockRetractingTopNState<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    persistent: jboolean,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let result = if persistent != 0 {
            #[cfg(feature = "rocksdb-state")]
            {
                match unsafe { &mut *(handle as *mut RocksTopNHandle) } {
                    RocksTopNHandle::Retract(ranker) => ranker.enable_stock_state(),
                    _ => Err(DataFusionError::Execution(
                        "stock retracting state requires a retracting ranker".into(),
                    )),
                }
            }
            #[cfg(not(feature = "rocksdb-state"))]
            Err(DataFusionError::Execution(
                "native RocksDB support is unavailable".into(),
            ))
        } else {
            match unsafe { &mut *(handle as *mut TopNHandle) } {
                TopNHandle::Retract(ranker) => ranker.enable_stock_state(),
                _ => Err(DataFusionError::Execution(
                    "stock retracting state requires a retracting ranker".into(),
                )),
            }
        };
        if let Err(error) = result {
            let _ = env.throw_new("tech/streamfusion/NativeException", error.to_string());
        }
    })
}

/// Folds an input batch into the per-partition top-N and exports the changelog it produces (the
/// input columns plus `$row_kind$`). `now_millis` is the host's processing-time reading — the
/// state-TTL clock.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_pushTopNRanker<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    in_schema_address: jlong,
    now_millis: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let ranker = unsafe { &mut *(handle as *mut TopNHandle) };
        // See updateTumblingAggregator: the batch's JVM release upcall must precede any throw.
        let result = {
            let batch = import_record_batch(in_array_address, in_schema_address);
            ranker.push(&batch, now_millis)
        };
        match result {
            Ok(out) => export_record_batch(out, out_array_address, out_schema_address),
            Err(e) => throw_memory_limit(&mut env, &e.to_string()),
        }
        ranker.take_invalid_top_size() as jlong
    })
}

/// Emits the append-only ranker's net changes at a Flink logical mini-batch boundary.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_flushTopNRanker<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| {
        let ranker = unsafe { &mut *(handle as *mut TopNHandle) };
        export_record_batch(ranker.flush(), out_array_address, out_schema_address);
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_snapshotTopNRankerPartitions<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    max_parallelism: jint,
    _timestamp_precisions: JIntArray<'local>,
) -> jni::sys::jobjectArray {
    crate::bridge::jni_guard(env, move |mut env| {
        let ranker = unsafe { &*(handle as *const TopNHandle) };
        keyed_state_partition_array(
            &mut env,
            ranker.snapshot_partitions(max_parallelism as usize),
            "top-n",
        )
    })
}

/// Captures an immutable append-only Top-N checkpoint view. A zero return asks Java to use the
/// synchronous compatibility path (empty/uninitialized state or a non-append ranker).
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_captureTopNRankerSnapshot<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    max_parallelism: jint,
) -> jlong {
    crate::bridge::jni_guard(env, move |_env| {
        let ranker = unsafe { &*(handle as *const TopNHandle) };
        ranker
            .capture_append_snapshot(max_parallelism as usize)
            .map_or(0, |snapshot| Box::into_raw(Box::new(snapshot)) as jlong)
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_topNRankerSnapshotKeyGroups<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    snapshot_handle: jlong,
) -> jni::sys::jintArray {
    crate::bridge::jni_guard(env, move |env| {
        let snapshot = unsafe { &*(snapshot_handle as *const AppendTopNSnapshot) };
        let groups: Vec<jint> = snapshot.partitions.keys().copied().collect();
        let output = env
            .new_int_array(groups.len() as i32)
            .expect("allocate top-n snapshot key groups");
        env.set_int_array_region(&output, 0, &groups)
            .expect("write top-n snapshot key groups");
        output.into_raw()
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_encodeTopNRankerSnapshotPartition<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    snapshot_handle: jlong,
    key_group: jint,
) -> jbyteArray {
    crate::bridge::jni_guard(env, move |env| {
        let snapshot = unsafe { &*(snapshot_handle as *const AppendTopNSnapshot) };
        let payload = snapshot
            .encode(key_group)
            .unwrap_or_else(|| panic!("top-n snapshot has no key group {key_group}"));
        env.byte_array_from_slice(&payload)
            .expect("allocate encoded top-n snapshot partition")
            .into_raw()
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_closeTopNRankerSnapshot<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    snapshot_handle: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| unsafe {
        drop(from_handle::<AppendTopNSnapshot>(snapshot_handle));
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_restoreTopNRankerPartitions<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    partition_columns: JIntArray<'local>,
    key_timestamp_precisions: JIntArray<'local>,
    sort_indices: JIntArray<'local>,
    sort_ascending: JIntArray<'local>,
    sort_nulls_first: JIntArray<'local>,
    offset: jlong,
    limit: jlong,
    rank_end_column: jint,
    output_rank_number: jboolean,
    retracting: jboolean,
    generate_update_before: jboolean,
    net_diff: jboolean,
    state_ttl_millis: jlong,
    now_millis: jlong,
    snapshots: JObjectArray<'local>,
    memory_budget_bytes: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let partitions = read_columns(&env, &partition_columns);
        let timestamp_precisions = read_i32_array(&env, &key_timestamp_precisions);
        let sort = read_sort_columns(&env, &sort_indices, &sort_ascending, &sort_nulls_first);
        let count = env
            .get_array_length(&snapshots)
            .expect("read top-n raw partition count");
        let mut restored = Vec::with_capacity(count as usize);
        for index in 0..count {
            let bytes = JByteArray::from(
                env.get_object_array_element(&snapshots, index)
                    .expect("read top-n raw partition"),
            );
            restored.push(
                env.convert_byte_array(&bytes)
                    .expect("read top-n raw partition bytes"),
            );
        }
        let mut ranker = TopNHandle::restore_partitions(
            partitions,
            timestamp_precisions,
            sort,
            offset,
            limit,
            output_rank_number != 0,
            retracting != 0,
            net_diff != 0,
            state_ttl_millis,
            &restored,
            now_millis,
        );
        if let TopNHandle::Retract(retract) = &mut ranker {
            retract.generate_update_before = generate_update_before != 0;
            retract.rank_end_column = (rank_end_column >= 0).then_some(rank_end_column as usize);
        }
        if let TopNHandle::Append(append) = &mut ranker {
            append.generate_update_before = generate_update_before != 0;
            append.rank_end_column = (rank_end_column >= 0).then_some(rank_end_column as usize);
        }
        boxed_or_throw(&mut env, ranker.with_memory_budget(memory_budget_bytes))
    })
}

/// Creates an update-fast streaming Top-N ranker (Flink's `UpdatableTopNFunction` /
/// `FastTop1Function` shape: unique-keyed changelog without retractions, monotonic sort key) and
/// returns an opaque handle served by the shared Top-N push/flush/snapshot/close entry points.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_createUpdateFastTopNRanker<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    partition_columns: JIntArray<'local>,
    key_timestamp_precisions: JIntArray<'local>,
    row_key_columns: JIntArray<'local>,
    row_key_timestamp_precisions: JIntArray<'local>,
    sort_indices: JIntArray<'local>,
    sort_ascending: JIntArray<'local>,
    sort_nulls_first: JIntArray<'local>,
    offset: jlong,
    limit: jlong,
    rank_end_column: jint,
    output_rank_number: jboolean,
    generate_update_before: jboolean,
    state_ttl_millis: jlong,
    memory_budget_bytes: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let partitions = read_columns(&env, &partition_columns);
        let partition_precisions = read_i32_array(&env, &key_timestamp_precisions);
        let row_keys = read_columns(&env, &row_key_columns);
        let row_key_precisions = read_i32_array(&env, &row_key_timestamp_precisions);
        let sort = read_sort_columns(&env, &sort_indices, &sort_ascending, &sort_nulls_first);
        let handle = TopNHandle::UpdateFast(
            UpdatableTopNRanker::new(
                partitions,
                partition_precisions,
                row_keys,
                row_key_precisions,
                sort,
                limit,
                output_rank_number != 0,
                generate_update_before != 0,
            )
            .with_offset(offset)
            .with_rank_end_column(rank_end_column)
            .with_state_ttl(state_ttl_millis),
        );
        boxed_or_throw(&mut env, handle.with_memory_budget(memory_budget_bytes))
    })
}

/// Rebuilds an update-fast Top-N ranker from raw keyed-state partition blobs.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_restoreUpdateFastTopNRankerPartitions<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    partition_columns: JIntArray<'local>,
    key_timestamp_precisions: JIntArray<'local>,
    row_key_columns: JIntArray<'local>,
    row_key_timestamp_precisions: JIntArray<'local>,
    sort_indices: JIntArray<'local>,
    sort_ascending: JIntArray<'local>,
    sort_nulls_first: JIntArray<'local>,
    offset: jlong,
    limit: jlong,
    rank_end_column: jint,
    output_rank_number: jboolean,
    generate_update_before: jboolean,
    state_ttl_millis: jlong,
    now_millis: jlong,
    snapshots: JObjectArray<'local>,
    memory_budget_bytes: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let partitions = read_columns(&env, &partition_columns);
        let partition_precisions = read_i32_array(&env, &key_timestamp_precisions);
        let row_keys = read_columns(&env, &row_key_columns);
        let row_key_precisions = read_i32_array(&env, &row_key_timestamp_precisions);
        let sort = read_sort_columns(&env, &sort_indices, &sort_ascending, &sort_nulls_first);
        let count = env
            .get_array_length(&snapshots)
            .expect("read update-fast top-n raw partition count");
        let mut restored = Vec::with_capacity(count as usize);
        for index in 0..count {
            let bytes = JByteArray::from(
                env.get_object_array_element(&snapshots, index)
                    .expect("read update-fast top-n raw partition"),
            );
            restored.push(
                env.convert_byte_array(&bytes)
                    .expect("read update-fast top-n raw partition bytes"),
            );
        }
        let ranker = TopNHandle::UpdateFast(
            UpdatableTopNRanker::restore_partitions(
                partitions,
                partition_precisions,
                row_keys,
                row_key_precisions,
                sort,
                limit,
                output_rank_number != 0,
                generate_update_before != 0,
                &restored,
                now_millis,
            )
            .with_offset(offset)
            .with_rank_end_column(rank_end_column)
            .with_state_ttl(state_ttl_millis),
        )
        .with_memory_budget(memory_budget_bytes);
        boxed_or_throw(&mut env, ranker)
    })
}

/// Releases a Top-N ranker handle.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_closeTopNRanker<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| unsafe {
        drop(from_handle::<TopNHandle>(handle));
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn nullable_rank_end_uses_zero_without_reading_arrow_null_payload() {
        use super::*;
        let ends = Int64Array::new(
            vec![5, -99, 7].into(),
            Some(arrow::buffer::NullBuffer::from(vec![true, false, true])),
        );
        assert_eq!(rank_end_at(&ends, 0), 5);
        assert_eq!(rank_end_at(&ends, 1), 0);
        assert_eq!(rank_end_at(&ends, 2), 7);
    }

    #[test]
    fn variable_update_fast_improvement_trims_overflow_tie_keys() {
        use super::*;
        let batch = |ids: Vec<i64>, values: Vec<i64>| {
            let bounds = vec![2; ids.len()];
            RecordBatch::try_from_iter(vec![
                ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
                ("value", Arc::new(Int64Array::from(values)) as ArrayRef),
                ("bound", Arc::new(Int64Array::from(bounds)) as ArrayRef),
            ])
            .unwrap()
        };
        let mut ranker = UpdatableTopNRanker::new(
            vec![],
            vec![],
            vec![0],
            vec![-1],
            vec![SortColumn {
                index: 1,
                ascending: true,
                nulls_first: false,
            }],
            i64::MAX,
            true,
            true,
        )
        .with_rank_end_column(2);
        // The first overflow sort group is retained in full, until admission reaches 100 rows.
        let mut values = vec![10, 20];
        values.extend(vec![30; 100]);
        ranker.push(&batch((1..=102).collect(), values), 0).unwrap();
        assert_eq!(
            ranker
                .groups
                .iter()
                .map(|(_, rows)| rows.len())
                .sum::<usize>(),
            100
        );
        let updated = ranker.push(&batch(vec![3], vec![1]), 0).unwrap();
        assert_eq!(row_kind_column(&updated).unwrap().values(), &[1, 2, 1, 2]);
        assert_eq!(
            updated
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
            &[1, 3, 2, 1]
        );
        // Moving a retained overflow key to rank 1 shifts the retained boundary to sort key 20.
        // The other 97 keys at sort key 30 must be evicted, including from checkpoint state.
        assert_eq!(
            ranker
                .groups
                .iter()
                .map(|(_, rows)| rows.len())
                .sum::<usize>(),
            3
        );
    }

    #[test]
    fn update_fast_offset_preserves_output_schema_and_positional_updates() {
        use super::*;
        let batch = |ids: Vec<i64>, values: Vec<i64>| {
            RecordBatch::try_from_iter(vec![
                ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
                ("value", Arc::new(Int64Array::from(values)) as ArrayRef),
            ])
            .unwrap()
        };
        for output_rank in [false, true] {
            let mut ranker = UpdatableTopNRanker::new(
                vec![],
                vec![],
                vec![0],
                vec![-1],
                vec![SortColumn {
                    index: 1,
                    ascending: true,
                    nulls_first: false,
                }],
                3,
                output_rank,
                true,
            )
            .with_offset(1);
            let initial = ranker
                .push(&batch(vec![1, 2, 3], vec![10, 20, 30]), 0)
                .unwrap();
            let updated = ranker.push(&batch(vec![3], vec![5]), 0).unwrap();
            for out in [&initial, &updated] {
                let expected = if output_rank {
                    vec!["id", "value", "w0$o0", ROW_KIND_COLUMN]
                } else {
                    vec!["id", "value", ROW_KIND_COLUMN]
                };
                assert_eq!(
                    out.schema()
                        .fields()
                        .iter()
                        .map(|f| f.name().as_str())
                        .collect::<Vec<_>>(),
                    expected
                );
            }
            assert_eq!(
                updated
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values(),
                &[30, 20, 10, 20]
            );
            assert_eq!(row_kind_column(&updated).unwrap().values(), &[1, 1, 2, 2]);
            if output_rank {
                assert_eq!(
                    updated
                        .column(2)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values(),
                    &[3, 2, 2, 3]
                );
            }
        }
    }

    #[test]
    fn window_rank_string_sort_and_secondary_ties_survive_restore() {
        use super::*;
        use arrow::array::StringArray;
        let values = [
            None,
            Some("z"),
            Some("a"),
            Some("a"),
            Some("a"),
            None,
            Some("a"),
        ];
        let secondary = [1, 9, 2, 2, 1, 0, 2];
        let batch = RecordBatch::try_from_iter(vec![
            (
                "sort",
                Arc::new(StringArray::from(values.to_vec())) as ArrayRef,
            ),
            (
                "secondary",
                Arc::new(Int64Array::from(secondary.to_vec())) as ArrayRef,
            ),
            (
                "id",
                Arc::new(Int64Array::from_iter_values(0..7)) as ArrayRef,
            ),
            (
                "payload",
                Arc::new(StringArray::from_iter_values(
                    (0..7).map(|id| format!("{id}/中\0")),
                )) as ArrayRef,
            ),
            ("start", Arc::new(Int64Array::from(vec![0; 7])) as ArrayRef),
            ("end", Arc::new(Int64Array::from(vec![100; 7])) as ArrayRef),
        ])
        .unwrap();
        for ascending in [false, true] {
            for nulls_first in [false, true] {
                for keep_last in [false, true] {
                    for limit in [1, 3] {
                        if keep_last && limit != 1 {
                            continue;
                        }
                        let sort = vec![
                            SortColumn {
                                index: 0,
                                ascending,
                                nulls_first,
                            },
                            SortColumn {
                                index: 1,
                                ascending: true,
                                nulls_first: false,
                            },
                        ];
                        let mut ranker = WindowRanker::new(4, 5, vec![], sort.clone(), limit, true);
                        ranker.set_keep_last_on_tie(keep_last);
                        ranker.push(&batch.slice(0, 3)).unwrap();
                        let snapshots = ranker
                            .raw_snapshot_partitions(128, &[])
                            .into_values()
                            .collect::<Vec<_>>();
                        let mut restored = WindowRanker::restore_partitions(
                            4,
                            5,
                            vec![],
                            sort,
                            limit,
                            true,
                            &snapshots,
                        );
                        restored.set_keep_last_on_tie(keep_last);
                        restored.push(&batch.slice(3, 4)).unwrap();
                        let mut expected: Vec<usize> = (0..7).collect();
                        expected.sort_by(|&left, &right| {
                            let order = match (values[left], values[right]) {
                                (None, None) => std::cmp::Ordering::Equal,
                                (None, Some(_)) => {
                                    if nulls_first {
                                        std::cmp::Ordering::Less
                                    } else {
                                        std::cmp::Ordering::Greater
                                    }
                                }
                                (Some(_), None) => {
                                    if nulls_first {
                                        std::cmp::Ordering::Greater
                                    } else {
                                        std::cmp::Ordering::Less
                                    }
                                }
                                (Some(left), Some(right)) => {
                                    if ascending {
                                        left.cmp(right)
                                    } else {
                                        right.cmp(left)
                                    }
                                }
                            };
                            order
                                .then_with(|| secondary[left].cmp(&secondary[right]))
                                .then_with(|| {
                                    if keep_last {
                                        right.cmp(&left)
                                    } else {
                                        left.cmp(&right)
                                    }
                                })
                        });
                        expected.truncate(limit as usize);
                        let output = restored.flush(100).unwrap();
                        assert_eq!(output.num_rows(), expected.len());
                        for (rank, row) in expected.into_iter().enumerate() {
                            for column in 0..batch.num_columns() {
                                assert_eq!(
                                    ScalarValue::try_from_array(output.column(column), rank)
                                        .unwrap(),
                                    ScalarValue::try_from_array(batch.column(column), row).unwrap()
                                );
                            }
                            assert_eq!(
                                ScalarValue::try_from_array(output.column(6), rank).unwrap(),
                                ScalarValue::Int64(Some(rank as i64 + 1))
                            );
                        }
                        assert_eq!(restored.flush(100).unwrap().num_rows(), 0);
                    }
                }
            }
        }
    }

    #[test]
    fn window_dedup_ties_across_batches_and_raw_restore() {
        use super::*;
        let batch = |ids: Vec<i64>| {
            let len = ids.len();
            RecordBatch::try_from_iter(vec![
                ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
                (
                    "start",
                    Arc::new(Int64Array::from(vec![0; len])) as ArrayRef,
                ),
                (
                    "end",
                    Arc::new(Int64Array::from(vec![100; len])) as ArrayRef,
                ),
            ])
            .unwrap()
        };
        for keep_last in [false, true] {
            let sort = vec![SortColumn {
                index: 2,
                ascending: !keep_last,
                nulls_first: false,
            }];
            let mut ranker = WindowRanker::new(1, 2, vec![], sort.clone(), 1, false);
            ranker.set_keep_last_on_tie(keep_last);
            ranker.push(&batch(vec![1, 2])).unwrap();
            ranker.push(&batch(vec![3])).unwrap();
            let snapshots = ranker
                .raw_snapshot_partitions(128, &[])
                .into_values()
                .collect::<Vec<_>>();
            let mut restored =
                WindowRanker::restore_partitions(1, 2, vec![], sort, 1, false, &snapshots);
            restored.set_keep_last_on_tie(keep_last);
            restored.push(&batch(vec![4])).unwrap();
            let out = restored.flush(100).unwrap();
            assert_eq!(out.num_rows(), 1);
            assert_eq!(
                ScalarValue::try_from_array(out.column(0), 0).unwrap(),
                ScalarValue::Int64(Some(if keep_last { 4 } else { 1 }))
            );
            restored.push(&batch(vec![5])).unwrap();
            assert_eq!(restored.late_drops, 1);
        }
    }

    #[test]
    fn window_rank_component_timestamps_keep_full_digits_after_restore() {
        use super::*;
        use streamfusion_bridge::timestamp::{timestamp_array, TimestampColumn, TimestampValue};
        let times = [
            Some(TimestampValue::new(-1, 999_999).unwrap()),
            Some(TimestampValue::new(253_402_300_799_999, 999_999).unwrap()),
            Some(TimestampValue::new(253_402_300_799_999, 999_998).unwrap()),
            None,
        ];
        let batch = RecordBatch::try_from_iter(vec![
            ("value", Arc::new(timestamp_array(times)) as ArrayRef),
            ("start", Arc::new(Int64Array::from(vec![0; 4])) as ArrayRef),
            ("end", Arc::new(Int64Array::from(vec![100; 4])) as ArrayRef),
            (
                "id",
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as ArrayRef,
            ),
        ])
        .unwrap();
        for ascending in [false, true] {
            let sort = vec![SortColumn {
                index: 0,
                ascending,
                nulls_first: false,
            }];
            let mut ranker = WindowRanker::new(1, 2, vec![], sort.clone(), 4, true);
            ranker.push(&batch.slice(0, 2)).unwrap();
            let snapshots = ranker
                .raw_snapshot_partitions(128, &[])
                .into_values()
                .collect::<Vec<_>>();
            let mut restored =
                WindowRanker::restore_partitions(1, 2, vec![], sort, 4, true, &snapshots);
            restored.push(&batch.slice(2, 2)).unwrap();
            let output = restored.flush(100).unwrap();
            let ids = output
                .column(3)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let expected = if ascending {
                vec![1, 3, 2, 4]
            } else {
                vec![2, 3, 1, 4]
            };
            assert_eq!(ids.values().as_ref(), expected.as_slice());
            let digits = TimestampColumn::try_new(output.column(0).as_ref()).unwrap();
            for (row, id) in expected.iter().enumerate() {
                let value = times[*id as usize - 1];
                assert_eq!(digits.is_null(row), value.is_none());
                if let Some(value) = value {
                    assert_eq!(digits.value(row).unwrap(), value);
                }
            }
            assert_eq!(output.schema().field(0), batch.schema().field(0));
        }
    }

    #[test]
    fn window_rank_restore_does_not_recheck_local_bounds_in_epoch_domain() {
        use super::*;
        let batch = RecordBatch::try_from_iter(vec![
            ("id", Arc::new(Int64Array::from(vec![7])) as ArrayRef),
            ("start", Arc::new(Int64Array::from(vec![0])) as ArrayRef),
            ("end", Arc::new(Int64Array::from(vec![100])) as ArrayRef),
        ])
        .unwrap();
        let mut ranker = WindowRanker::new(1, 2, vec![], vec![], 1, false);
        ranker.push(&batch).unwrap();
        // A negative zone offset leaves local bounds behind the epoch clock while pending.
        ranker.current_watermark = 200;
        let snapshots = ranker
            .raw_snapshot_partitions(128, &[])
            .into_values()
            .collect::<Vec<_>>();
        let restored = WindowRanker::restore_partitions(1, 2, vec![], vec![], 1, false, &snapshots);
        assert_eq!(restored.current_watermark, 200);
        assert_eq!(restored.groups.values().flatten().count(), 1);
        assert_eq!(restored.late_drops, 0);
    }

    #[test]
    fn restored_signed_zero_keys_use_secondary_order_without_changing_payload() {
        use super::*;
        use arrow::array::Float64Array;
        let batch = RecordBatch::try_from_iter(vec![
            (
                "value",
                Arc::new(Float64Array::from(vec![-0.0, 0.0])) as ArrayRef,
            ),
            ("id", Arc::new(Int64Array::from(vec![2, 1])) as ArrayRef),
        ])
        .unwrap();
        let conv = TopNConverters::build(
            &batch,
            2,
            &[],
            &[
                SortColumn {
                    index: 0,
                    ascending: true,
                    nulls_first: true,
                },
                SortColumn {
                    index: 1,
                    ascending: true,
                    nulls_first: true,
                },
            ],
        );
        // An old snapshot contains unnormalized Arrow sort keys in their old order.
        let keys = conv.sort.convert_columns(batch.columns()).unwrap();
        let payload = conv.payload.convert_columns(batch.columns()).unwrap();
        let mut buffer: Vec<_> = (0..2)
            .map(|i| TopNRow {
                stored_kind: 0,
                sort_count: None,
                sort: keys.row(i).owned(),
                payload: Arc::new(payload.row(i).owned()),
                ts_ms: 0,
            })
            .collect();
        normalize_restored_sort_keys(&mut buffer, &conv.sort);
        let rows = conv
            .payload
            .convert_rows(buffer.iter().map(|r| r.payload.row()))
            .unwrap();
        assert_eq!(
            rows[1]
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
            &[1, 2]
        );
        assert_eq!(
            rows[0]
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(1)
                .to_bits(),
            (-0.0f64).to_bits()
        );
    }
    use super::*;

    fn changelog(values: &[i64], kinds: &[i8]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("v", DataType::Int64, false),
                Field::new(ROW_KIND_COLUMN, DataType::Int8, false),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1; values.len()])),
                Arc::new(Int64Array::from(values.to_vec())),
                Arc::new(Int8Array::from(kinds.to_vec())),
            ],
        )
        .unwrap()
    }

    #[test]
    fn retracting_top_n_emits_one_final_diff_per_logical_bundle() {
        let mut ranker = RetractableTopNRanker::new(
            vec![0],
            vec![SortColumn {
                index: 1,
                ascending: true,
                nulls_first: false,
            }],
            0,
            2,
            false,
        )
        .with_net_diff(true);

        assert_eq!(
            ranker
                .push(&changelog(&[10, 20, 30], &[0, 0, 0]), 0)
                .unwrap()
                .num_rows(),
            0
        );
        assert_eq!(ranker.flush_net_diff().num_rows(), 2);

        assert_eq!(
            ranker.push(&changelog(&[10], &[3]), 0).unwrap().num_rows(),
            0
        );
        assert_eq!(
            ranker.push(&changelog(&[5], &[0]), 0).unwrap().num_rows(),
            0
        );
        assert_eq!(ranker.staged_partitions(), 1);
        let out = ranker.flush_net_diff();
        let values = out.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        let kinds = out.column(2).as_any().downcast_ref::<Int8Array>().unwrap();
        assert_eq!(values.values(), &[10, 5]);
        assert_eq!(kinds.values(), &[3, 0]);
        assert_eq!(ranker.staged_partitions(), 0);
    }
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_setWindowRankerCalendar<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    callback: jni::objects::JObject<'local>,
) {
    crate::bridge::jni_guard(env, move |env| {
        let operator = unsafe { &mut *(handle as *mut WindowRanker) };
        operator.set_calendar(
            env.new_global_ref(callback)
                .expect("window calendar reference"),
        );
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_nextWindowRankerTimerDeadline<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |_| {
        unsafe { &*(handle as *const WindowRanker) }.next_timer_deadline()
    })
}
