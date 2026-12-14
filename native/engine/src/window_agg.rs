use crate::window_calendar::WindowCalendar;
use crate::*;
use arrow::array::UInt8Array;
use streamfusion_bridge::timestamp::{timestamp_array, TimestampColumn, TimestampValue};

mod canonical;
mod count_panes;
mod output;
mod partial_buffer;
mod partial_output;
mod shared;
#[cfg(test)]
pub(crate) mod tests;

enum WindowResultColumn {
    Scalars(Vec<ScalarValue>),
    Timestamps(Vec<Option<TimestampValue>>),
}

enum ExactPaneValue {
    Extreme {
        minimum: bool,
        value: Option<TimestampValue>,
    },
    ScalarExtreme {
        minimum: bool,
        value: Option<i32>,
    },
    Count(i64),
}

impl WindowResultColumn {
    fn new(aggregate: &WindowAggregate) -> Self {
        match aggregate {
            WindowAggregate::TimestampExtreme { .. } => Self::Timestamps(Vec::new()),
            _ => Self::Scalars(Vec::new()),
        }
    }

    fn push(&mut self, accumulator: &mut dyn Accumulator) -> Result<(), DataFusionError> {
        let accumulator = crate::aggregates::raw_accumulator(accumulator)?;
        match self {
            Self::Scalars(values) => values.push(accumulator.evaluate()?),
            Self::Timestamps(values) => values.push(
                (accumulator as &dyn std::any::Any)
                    .downcast_ref::<crate::aggregates::TimestampExtremeAccumulator>()
                    .expect("timestamp extrema factory")
                    .value(),
            ),
        }
        Ok(())
    }

    fn into_array(self, data_type: &DataType) -> ArrayRef {
        match self {
            Self::Scalars(values) => scalars_to_array(values, data_type),
            Self::Timestamps(values) => Arc::new(timestamp_array(values)),
        }
    }
}

/// Every aligned window a timestamp (millis) belongs to, as (start, end) millis pairs, appended to
/// `windows` (cleared first) so the caller can reuse one buffer. Tumbling yields one window; hopping
/// yields the `size / slide` overlapping windows; cumulative yields the nested windows
/// `[base, base + k*step)` whose end is past the timestamp, all sharing the bucket start. Shared by
/// the window aggregate and the windowing TVF so their assignment is byte-for-byte identical.
pub(crate) fn windows_for(
    timestamp: i64,
    window_millis: i64,
    slide_millis: i64,
    cumulative: bool,
    windows: &mut Vec<(i64, i64)>,
) {
    windows.clear();
    if cumulative {
        let base = timestamp - timestamp.rem_euclid(window_millis);
        let mut end = base + slide_millis;
        while end <= base + window_millis {
            if end > timestamp {
                windows.push((base, end));
            }
            end += slide_millis;
        }
    } else {
        let mut start = timestamp - timestamp.rem_euclid(slide_millis);
        while start + window_millis > timestamp {
            windows.push((start, start + window_millis));
            start -= slide_millis;
        }
    }
}

/// Replaces the time column with a constant clock value (epoch millis) for every row, rendered in the
/// joiner's declared column type. Used by the proctime interval join to time each row by the
/// operator's processing-time clock instead of a rowtime column. The incoming batch carries the
/// proctime attribute with the lossless timestamp layout. Stamping in the target schema keeps
/// buffered batches concat-compatible, including legacy primitive timestamp callers.
pub(crate) fn stamp_time_column(
    batch: &RecordBatch,
    col: usize,
    now_millis: i64,
    target: &DataType,
) -> RecordBatch {
    let base: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![
        now_millis;
        batch.num_rows()
    ]));
    let array = if streamfusion_bridge::timestamp::is_component_timestamp(target) {
        streamfusion_bridge::timestamp::to_components(&base).expect("timestamp clock components")
    } else {
        arrow::compute::cast(&base, target).expect("cast stamped interval time to target type")
    };
    let mut fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    fields[col] = Field::new(
        fields[col].name(),
        target.clone(),
        fields[col].is_nullable(),
    );
    let mut columns = batch.columns().to_vec();
    columns[col] = array;
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .expect("stamp interval time column")
}

/// Stateless window assignment: compute bounds in milliseconds, fan out the original payload, and
/// append start/end/time (end - 1ms) in the caller's declared physical timestamp type. The changelog
/// tag remains last. The downstream join or aggregate owns buffering and watermark-driven firing.
pub(crate) fn assign_windows(
    input: &RecordBatch,
    time_col: usize,
    window_millis: i64,
    slide_millis: i64,
    cumulative: bool,
    proctime_now_millis: Option<i64>,
    window_type: &DataType,
    boundary_offset_millis: i64,
) -> Result<RecordBatch, DataFusionError> {
    assign_windows_with_calendar(
        input,
        time_col,
        window_millis,
        slide_millis,
        cumulative,
        proctime_now_millis,
        window_type,
        boundary_offset_millis,
        0,
        None,
    )
}

pub(crate) fn assign_windows_with_calendar(
    input: &RecordBatch,
    time_col: usize,
    window_millis: i64,
    slide_millis: i64,
    cumulative: bool,
    proctime_now_millis: Option<i64>,
    window_type: &DataType,
    boundary_offset_millis: i64,
    grid_offset_millis: i64,
    calendar: Option<&WindowCalendar>,
) -> Result<RecordBatch, DataFusionError> {
    let schema = input.schema();
    let row_kind_idx = schema
        .fields()
        .iter()
        .position(|f| f.name() == ROW_KIND_COLUMN);
    let data_end = row_kind_idx.unwrap_or_else(|| schema.fields().len());

    // Event-time assigns each row by its rowtime column; proctime assigns every row to the window(s)
    // covering the operator's processing-time clock (passed in), ignoring the time column.
    let times = proctime_now_millis
        .is_none()
        .then(|| TimestampColumn::try_new(input.column(time_col).as_ref())?.to_millis())
        .transpose()?;

    let local_times = calendar.map(|calendar| match proctime_now_millis {
        Some(now) => calendar.local_millis(&[now]),
        None => calendar.local_millis(
            &(0..input.num_rows())
                .map(|row| {
                    let values = times.as_ref().unwrap();
                    if values.is_null(row) {
                        0
                    } else {
                        values.value(row)
                    }
                })
                .collect::<Vec<_>>(),
        ),
    });

    // One take index per output row, plus that row's window bounds in milliseconds.
    let mut take_indices: Vec<u32> = Vec::with_capacity(input.num_rows());
    let mut starts: Vec<i64> = Vec::new();
    let mut ends: Vec<i64> = Vec::new();
    let mut windows: Vec<(i64, i64)> = Vec::new();
    for row in 0..input.num_rows() {
        if times.as_ref().is_some_and(|values| values.is_null(row)) {
            // AlignedWindowTableFunctionOperator drops null rowtime records and increments
            // numNullRowTimeRecordsDropped on the JVM side.
            continue;
        }
        let time_millis = if let Some(local) = &local_times {
            local[if proctime_now_millis.is_some() {
                0
            } else {
                row
            }]
        } else {
            match proctime_now_millis {
                Some(now) => now,
                None => times.as_ref().unwrap().value(row),
            }
        };
        windows_for(
            time_millis
                .checked_add(boundary_offset_millis)
                .and_then(|local| local.checked_sub(grid_offset_millis))
                .ok_or_else(|| {
                    DataFusionError::Execution("Window local timestamp overflow".into())
                })?,
            window_millis,
            slide_millis,
            cumulative,
            &mut windows,
        );
        for &(start, end) in &windows {
            take_indices.push(row as u32);
            starts.push(
                start
                    .checked_add(grid_offset_millis)
                    .ok_or_else(|| DataFusionError::Execution("Window start overflow".into()))?,
            );
            ends.push(
                end.checked_add(grid_offset_millis)
                    .ok_or_else(|| DataFusionError::Execution("Window end overflow".into()))?,
            );
        }
    }
    let indices = UInt32Array::from(take_indices);

    let mut fields: Vec<Field> = Vec::with_capacity(data_end + 4);
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(data_end + 4);
    for i in 0..data_end {
        fields.push(schema.field(i).as_ref().clone());
        columns.push(take(input.column(i), &indices, None)?);
    }
    let window_time: Vec<i64> = ends
        .iter()
        .map(|end| end.wrapping_sub(boundary_offset_millis).wrapping_sub(1))
        .collect();
    let window_time = match calendar {
        Some(calendar) => calendar.epoch_millis(&window_time),
        None => window_time,
    };
    for (name, values) in [
        ("window_start", starts),
        ("window_end", ends),
        ("window_time", window_time),
    ] {
        if streamfusion_bridge::timestamp::is_component_timestamp(window_type) {
            fields.push(Field::new(name, window_type.clone(), false));
            columns.push(Arc::new(
                streamfusion_bridge::timestamp::timestamps_from_millis(&Int64Array::from(values)),
            ));
            continue;
        }
        let millis = TimestampMillisecondArray::from(values);
        // Seconds cannot represent window_time's end-minus-one-millisecond value.
        if !matches!(window_type, DataType::Timestamp(unit, _) if *unit != arrow::datatypes::TimeUnit::Second)
        {
            return Err(DataFusionError::Plan(format!(
                "Invalid window timestamp output type: {window_type}"
            )));
        }
        let array = arrow::compute::cast_with_options(
            &millis,
            window_type,
            &arrow::compute::CastOptions {
                safe: false,
                ..Default::default()
            },
        )?;
        fields.push(Field::new(name, window_type.clone(), false));
        columns.push(array);
    }
    if let Some(idx) = row_kind_idx {
        fields.push(schema.field(idx).as_ref().clone());
        columns.push(take(input.column(idx), &indices, None)?);
    }
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
}

/// The positions of a batch's `key0..key{n-1}` columns — the columns the persistent store's
/// BinaryRow key-group routing hashes, wherever they sit in the batch's layout.
#[cfg(feature = "rocksdb-state")]
pub(crate) fn key_column_indices(batch: &RecordBatch) -> Vec<usize> {
    let schema = batch.schema();
    let mut indices = Vec::new();
    while let Some((index, _)) = schema.column_with_name(&format!("key{}", indices.len())) {
        indices.push(index);
    }
    indices
}

/// One open aligned window: its start, plus the per-key accumulators folding in matching rows. The
/// owning map keys windows by their *end*, which is unique even for cumulative windows that share a
/// start, so the start is carried here.
pub(crate) struct AlignedWindow {
    start: i64,
    keys: HashMap<OwnedRow, Vec<Box<dyn Accumulator>>>,
}

struct WindowSnapshotCache {
    max_parallelism: usize,
    timestamp_precisions: Vec<i32>,
    snapshots: BTreeMap<i32, Vec<u8>>,
}

/// Event-time aligned-window aggregation that holds open windows across batches: tumbling and
/// hopping (fixed-size windows at a slide interval) and cumulative (nested windows sharing a start,
/// growing by a step up to a max size). Fixed grids retain independent window accumulators.
/// Regional HOP/CUMULATE retain slice accumulators and keyed timers, mirroring Flink's shared
/// slice merge/expiration lifecycle even when epoch deadlines reorder local window ends.
pub(crate) struct TumblingAggregator {
    window_millis: i64,
    slide_millis: i64,
    cumulative: bool,
    assignment_offset_millis: i64,
    window_offset_millis: i64,
    final_windows: bool,
    stock_partial_buffer: Option<partial_buffer::PartialBuffer>,
    calendar: Option<WindowCalendar>,
    next_timer_deadline: i64,
    #[cfg(feature = "rocksdb-state")]
    next_slice_end: Option<i64>,
    #[cfg(feature = "rocksdb-state")]
    slice_deadline_known: bool,
    shared_slices: bool,
    legacy_slices: bool,
    timer_watermark_uninitialized: bool,
    slice_timers: BTreeMap<i64, BTreeMap<OwnedRow, i32>>,
    aggregates: Vec<WindowAggregate>,
    exact_panes: bool,
    count_panes: count_panes::CountPanes,
    live_count: Option<usize>,
    canonical_distinct: std::collections::BTreeSet<usize>,
    canonical_distinct_counts: HashMap<(i64, OwnedRow, usize), i64>,
    windows: BTreeMap<i64, AlignedWindow>,
    // Groups are keyed by the arrow-row memcomparable encoding of the key columns, not a
    // `Vec<ScalarValue>` — the same trade the non-windowed GROUP BY made: the scalar key's per-row
    // alloc/hash/drop dominates the keyed update loop, byte keys do not. `key_converter` encodes
    // the key columns once per batch and decodes stored keys back into output columns.
    key_converter: Option<RowConverter>,
    key_types: Vec<DataType>,
    // The highest watermark flushed so far; a row whose window ends at or before it is late (its
    // window already closed) and is dropped, matching the host's per-row late-data handling.
    current_watermark: i64,
    /// Cumulative input rows discarded because all of their assigned windows already fired.
    pub(crate) late_drops: u64,
    snapshot_cache: Option<WindowSnapshotCache>,
    // Managed-memory accounting: open-window footprint tracked per touched group (not by
    // rescanning all state) and resized against the reservation after every state change.
    pub(crate) memory: OperatorMemory,
    key_timestamp_precisions: Vec<i32>,
    /// Persistent-state mode: decoded COUNT updates may coalesce in a bounded bundle, which is
    /// drained before firing, canonical scans or checkpoints. Other aggregates write each batch.
    #[cfg(feature = "rocksdb-state")]
    store: Option<crate::state::RocksWindowAggStore>,
    /// The bundle's touched (window end, key) groups and their Flink key groups — exactly the
    /// resident set, so the write-through drains it and the routing needs no second hash pass.
    #[cfg(feature = "rocksdb-state")]
    store_groups: HashMap<(i64, OwnedRow), i32>,
    #[cfg(feature = "rocksdb-state")]
    store_state_types: Vec<DataType>,
    #[cfg(feature = "rocksdb-state")]
    store_field_counts: Vec<usize>,
}

impl TumblingAggregator {
    fn require_complete_canonical_import(&self) -> Result<(), DataFusionError> {
        #[cfg(feature = "rocksdb-state")]
        if let Some(store) = &self.store {
            use crate::state::rocks_store::window_memberships::WindowMembershipState;
            store.require_complete_membership_import()?;
        }
        Ok(())
    }

    pub(crate) fn new(
        window_millis: i64,
        slide_millis: i64,
        cumulative: bool,
        value_types: Vec<i64>,
        kinds: Vec<i64>,
    ) -> Self {
        let exact_panes = slide_millis > 0
            && window_millis > slide_millis
            && window_millis % slide_millis == 0
            && !kinds.is_empty()
            && kinds.iter().zip(&value_types).all(|(kind, value_type)| {
                *kind == 3
                    || (matches!(*kind, 1 | 2)
                        && (matches!(*value_type, 8..=10)
                            || streamfusion_bridge::timestamp::is_timestamp(&value_data_type(
                                *value_type,
                            ))))
            });
        let mut aggregates = build_aggregates(&kinds, &value_types);
        for (aggregate, kind) in aggregates.iter_mut().zip(&kinds) {
            if *kind == 3 {
                *aggregate = WindowAggregate::Count;
            }
        }
        TumblingAggregator {
            window_millis,
            slide_millis,
            cumulative,
            aggregates,
            exact_panes,
            count_panes: count_panes::CountPanes::default(),
            assignment_offset_millis: 0,
            window_offset_millis: 0,
            final_windows: false,
            stock_partial_buffer: None,
            calendar: None,
            next_timer_deadline: i64::MIN,
            #[cfg(feature = "rocksdb-state")]
            next_slice_end: None,
            #[cfg(feature = "rocksdb-state")]
            slice_deadline_known: false,
            shared_slices: false,
            legacy_slices: false,
            timer_watermark_uninitialized: false,
            slice_timers: BTreeMap::new(),
            live_count: kinds
                .iter()
                .position(|kind| matches!(*kind, LIVE_COUNT | HIDDEN_LIVE_COUNT)),
            canonical_distinct: Default::default(),
            canonical_distinct_counts: HashMap::default(),
            windows: BTreeMap::new(),
            key_converter: None,
            key_types: Vec::new(),
            current_watermark: i64::MIN,
            late_drops: 0,
            snapshot_cache: None,
            memory: OperatorMemory::unaccounted(),
            key_timestamp_precisions: Vec::new(),
            #[cfg(feature = "rocksdb-state")]
            store: None,
            #[cfg(feature = "rocksdb-state")]
            store_groups: HashMap::default(),
            #[cfg(feature = "rocksdb-state")]
            store_state_types: Vec::new(),
            #[cfg(feature = "rocksdb-state")]
            store_field_counts: Vec::new(),
        }
    }

    pub(crate) fn set_calendar(&mut self, callback: jni::objects::GlobalRef) {
        self.require_flushed_partial_buffer()
            .expect("window calendar binding");
        assert!(
            self.count_panes.is_empty(),
            "calendar binding requires empty COUNT panes"
        );
        assert_eq!(
            self.assignment_offset_millis, 0,
            "regional window assignment is local"
        );
        self.shared_slices =
            !self.final_windows && (self.cumulative || self.window_millis != self.slide_millis);
        #[cfg(feature = "rocksdb-state")]
        if let Some(store) = &mut self.store {
            store.set_shared_slices(self.shared_slices);
        }
        self.calendar = Some(WindowCalendar::new(callback));
    }

    pub(crate) fn set_assignment_offset(&mut self, offset: i64) {
        let grid = if self.cumulative {
            self.window_millis
        } else {
            self.slide_millis
        };
        let offset = offset.rem_euclid(grid);
        assert!(
            (self.windows.is_empty()
                && self.slice_timers.is_empty()
                && self.count_panes.is_empty()
                && self.require_flushed_partial_buffer().is_ok())
                || offset == self.assignment_offset_millis,
            "cannot change the assignment grid of retained window state"
        );
        self.assignment_offset_millis = offset;
        self.snapshot_cache = None;
    }

    pub(crate) fn set_window_offset(&mut self, offset: i64) {
        let grid = if self.cumulative {
            self.window_millis
        } else {
            self.slide_millis
        };
        let offset = offset.rem_euclid(grid);
        assert!(
            (self.windows.is_empty()
                && self.slice_timers.is_empty()
                && self.count_panes.is_empty()
                && self.require_flushed_partial_buffer().is_ok())
                || offset == self.window_offset_millis,
            "cannot change the SQL offset of retained window state"
        );
        self.window_offset_millis = offset;
        self.snapshot_cache = None;
    }

    pub(crate) fn set_final_windows(&mut self, enabled: bool) {
        assert!(
            (self.windows.is_empty()
                && self.slice_timers.is_empty()
                && self.count_panes.is_empty()
                && self.require_flushed_partial_buffer().is_ok())
                || enabled == self.final_windows,
            "cannot change the meaning of retained window namespaces"
        );
        if enabled {
            assert!(
                !self.shared_slices,
                "shared slices cannot be reinterpreted as final windows"
            );
            self.exact_panes = false;
        }
        self.final_windows = enabled;
        self.snapshot_cache = None;
    }

    fn final_window_start(&self, end: i64) -> Option<i64> {
        if !self.cumulative {
            return end.checked_sub(self.window_millis);
        }
        let shift = i128::from(self.effective_assignment_offset());
        let size = i128::from(self.window_millis);
        i64::try_from((i128::from(end) + shift - 1).div_euclid(size) * size - shift).ok()
    }

    fn effective_assignment_offset(&self) -> i64 {
        self.assignment_offset_millis - self.window_offset_millis
    }

    pub(crate) fn with_key_timestamp_precisions(
        mut self,
        key_timestamp_precisions: Vec<i32>,
    ) -> Self {
        self.key_timestamp_precisions = key_timestamp_precisions;
        self
    }

    /// Attaches the persistent (window, key) store, seeding the key codec from the declared key
    /// types (a firing may need to decode keys before any batch arrives) and the late-data
    /// watermark from the checkpoint the store restored.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn with_store(
        mut self,
        store: crate::state::RocksWindowAggStore,
        key_types: Vec<DataType>,
    ) -> Self {
        self.current_watermark = store.watermark();
        self.shared_slices = store.shared_slices();
        self.key_converter = Some(key_row_converter_from_types(&key_types));
        self.key_types = key_types;
        self.store_state_types = self
            .aggregates
            .iter()
            .flat_map(WindowAggregate::state_fields)
            .map(|field| field.data_type().clone())
            .collect();
        self.store_field_counts = self
            .aggregates
            .iter()
            .map(|aggregate| aggregate.state_fields().len())
            .collect();
        self.store = Some(store);
        self
    }

    /// Attaches the task off-heap budget for a backend that starts with nothing resident.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn with_read_through_budget(
        mut self,
        budget_bytes: i64,
    ) -> Result<Self, DataFusionError> {
        self.memory.attach("window-aggregate", budget_bytes, 0)?;
        Ok(self)
    }

    /// Persists the late-data watermark and takes the store's native checkpoint.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn checkpoint_store(
        &mut self,
        timer_deadline: i64,
        snapshot_dir: &str,
    ) -> Result<crate::state::RocksCheckpointManifest, DataFusionError> {
        self.require_complete_canonical_import()?;
        self.require_flushed_partial_buffer()?;
        self.materialize_count_panes()?;
        self.write_through_store_with_timers(self.shared_slices)?;
        let watermark = self.current_watermark;
        self.store
            .as_mut()
            .expect("window-aggregate rocksdb store")
            .checkpoint(watermark, timer_deadline, snapshot_dir)
    }

    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn store_timer_deadline(&self) -> i64 {
        self.store
            .as_ref()
            .expect("window-aggregate rocksdb store")
            .timer_deadline()
    }

    /// Bounds this aggregator's state by a task off-heap budget the host reserved for the operator
    /// (a negative budget means unaccounted). Registers a reservation against a pool of that size and
    /// accounts any state already present (the restore path), so a restored snapshot that no longer
    /// fits fails here rather than as a container OOM.
    pub(crate) fn with_memory_budget(mut self, budget_bytes: i64) -> Result<Self, DataFusionError> {
        self.memory.attach(
            "window-aggregate",
            budget_bytes,
            self.computed_state_bytes(),
        )?;
        Ok(self)
    }

    /// [`with_memory_budget`](Self::with_memory_budget) against a caller-owned pool (shared in tests
    /// to observe the pool's balance from outside).
    pub(crate) fn with_memory_pool(
        mut self,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Self, DataFusionError> {
        self.memory
            .attach_pool("window-aggregate", pool, self.computed_state_bytes())?;
        Ok(self)
    }

    /// The full-scan footprint of the open windows — the ground truth the incremental
    /// `state_bytes` tracks. Used once when a budget attaches to restored state (and by tests to
    /// assert the incremental tracking does not drift).
    pub(crate) fn computed_state_bytes(&self) -> usize {
        let bytes = self
            .stock_partial_buffer
            .as_ref()
            .map_or(0, |buffer| buffer.bytes)
            + self.count_panes.bytes()
            + self
                .windows
                .values()
                .map(|window| {
                    window
                        .keys
                        .iter()
                        .map(|(key, accumulators)| {
                            owned_row_bytes(key) + accumulators_bytes(accumulators)
                        })
                        .sum::<usize>()
                })
                .sum::<usize>()
            + self
                .slice_timers
                .values()
                .flat_map(|keys| keys.keys())
                .map(|key| owned_row_bytes(key) + std::mem::size_of::<(i64, i32)>())
                .sum::<usize>()
            + self
                .canonical_distinct_counts
                .keys()
                .map(|(_, key, _)| owned_row_bytes(key) + std::mem::size_of::<(i64, usize, i64)>())
                .sum::<usize>();
        #[cfg(feature = "rocksdb-state")]
        let bytes = bytes
            + self
                .store_groups
                .keys()
                .filter(|_| self.buffers_store_updates())
                .map(|(_, key)| owned_row_bytes(key) + std::mem::size_of::<(i64, i32)>())
                .sum::<usize>();
        bytes
    }

    /// Removes a dropped group's footprint from the tracked state size (a flush closing its window).
    fn forget_group_bytes(&mut self, key: &OwnedRow, accumulators: &[Box<dyn Accumulator>]) {
        if self.memory.tracking() {
            self.memory
                .forget(owned_row_bytes(key) + accumulators_bytes(accumulators));
        }
    }

    /// Every window a timestamp belongs to, as (start, end) pairs, appended to `windows` (cleared
    /// first) so the caller can reuse one buffer across rows. Tumbling yields one window; hopping
    /// yields the `size / slide` overlapping windows; cumulative yields the nested windows
    /// `[base, base + k*step)` whose end is past the timestamp, all sharing the bucket start.
    fn windows_for(&self, timestamp: i64, windows: &mut Vec<(i64, i64)>) {
        windows_for(
            timestamp
                .checked_add(self.effective_assignment_offset())
                .expect("shifted window timestamp"),
            self.window_millis,
            self.slide_millis,
            self.cumulative,
            windows,
        );
        if self.effective_assignment_offset() != 0 {
            for (start, end) in windows {
                *start = start
                    .checked_sub(self.effective_assignment_offset())
                    .expect("window start");
                *end = end
                    .checked_sub(self.effective_assignment_offset())
                    .expect("window end");
            }
        }
    }

    /// The N accumulators (one per aggregate) for a (window, key), created on first touch. Windows
    /// are keyed by end; the start is stored on first creation. The group key is a composite of the
    /// (zero or more) grouping columns.
    fn accumulators(
        &mut self,
        start: i64,
        end: i64,
        key: OwnedRow,
    ) -> &mut Vec<Box<dyn Accumulator>> {
        let aggregates = &self.aggregates;
        self.windows
            .entry(end)
            .or_insert_with(|| AlignedWindow {
                start,
                keys: HashMap::default(),
            })
            .keys
            .entry(key)
            .or_insert_with(|| {
                aggregates
                    .iter()
                    .map(WindowAggregate::create_accumulator)
                    .collect()
            })
    }

    /// The released local buffer flushes all slices when its lowest local end is fired.
    pub(crate) fn local_buffer_ready(&self, watermark: i64) -> bool {
        let Some((&end, _)) = self.windows.first_key_value() else {
            return false;
        };
        let threshold = self
            .calendar
            .as_ref()
            .map_or(end, |calendar| calendar.end_thresholds([end])[&end]);
        threshold <= watermark.saturating_add(1)
    }

    /// Window ends at or before the watermark, ordered by their firing deadline.
    fn closed_windows(&mut self, watermark: i64) -> Vec<i64> {
        if let Some(calendar) = &self.calendar {
            let deadlines = calendar.end_thresholds(self.windows.keys().copied());
            self.next_timer_deadline = deadlines
                .values()
                .filter(|&&end| end > watermark)
                .min()
                .map_or(i64::MIN, |end| end.saturating_sub(1));
            let mut closed = self
                .windows
                .keys()
                .copied()
                .filter(|end| deadlines[end] <= watermark)
                .collect::<Vec<_>>();
            closed.sort_by_key(|end| (deadlines[end], *end));
            return closed;
        }
        self.next_timer_deadline = self
            .windows
            .range((
                std::ops::Bound::Excluded(watermark),
                std::ops::Bound::Unbounded,
            ))
            .next()
            .map_or(i64::MIN, |(&end, _)| end.saturating_sub(1));
        self.windows
            .keys()
            .copied()
            .take_while(|end| *end <= watermark)
            .collect()
    }

    /// Persistent-state seeding: on a key's first touch this interval, its committed open
    /// windows read into the decoded map through the per-batch key probe, so folds and firings
    /// see state written before the last barrier. One probe per key per interval — the committed
    /// table is immutable between barriers.

    /// Reads committed (key, window) rows into the decoded map — the restore path's own
    /// merge_batch round trip — skipping entries the map already holds (in-memory state is
    /// authoritative for anything touched this interval).

    pub(crate) fn update(&mut self, batch: &RecordBatch) -> Result<(), DataFusionError> {
        self.update_window_batch(batch, true)
    }

    pub(crate) fn update_local(&mut self, batch: &RecordBatch) -> Result<(), DataFusionError> {
        // A closed slice can still contribute to an open HOP/CUMULATE window. Only the global
        // stage knows the final window bounds, including after restoring the local watermark.
        self.update_window_batch(batch, false)
    }

    fn update_window_batch(
        &mut self,
        batch: &RecordBatch,
        discard_closed_windows: bool,
    ) -> Result<(), DataFusionError> {
        self.require_complete_canonical_import()?;
        self.snapshot_cache = None;
        if self.shared_slices {
            return self.update_shared(batch, discard_closed_windows);
        }
        let ts = column_i64(batch, "ts");
        // One value column per aggregate (value0, value1, …), so aggregates can read different
        // columns. Selection preserves each accumulator's own column type.
        let values: Vec<&ArrayRef> = (0..self.aggregates.len())
            .map(|i| {
                batch
                    .column_by_name(&format!("value{i}"))
                    .expect("missing value column")
            })
            .collect();
        let key_arrays = key_arrays(batch);
        self.key_types = key_types(&key_arrays);
        let keys_encoded = encode_keys(&mut self.key_converter, &key_arrays, batch.num_rows());

        if self.exact_panes && discard_closed_windows {
            if self.calendar.is_none()
                && self.aggregates.len() == 1
                && matches!(self.aggregates[0], WindowAggregate::Count)
            {
                return self.accumulate_count_panes(batch, &keys_encoded, values[0]);
            }
            return self.update_exact_panes(batch, &keys_encoded, &values);
        }

        // Group the row positions for each (window, key); column selection preserves each
        // accumulator's own value type (int, double, ...). The
        // grouping key is a borrowed byte-row view into the batch's encoded keys — no per-row
        // allocation; a key is materialized once per touched group in `accumulate_grouped`.
        let mut grouped: ahash::HashMap<(i64, i64, Row<'_>), Vec<u32>> = ahash::HashMap::default();
        let deadlines = if discard_closed_windows {
            self.calendar.as_ref().map(|calendar| {
                let mut ends = Vec::new();
                let mut assigned = Vec::new();
                for row in 0..batch.num_rows() {
                    self.windows_for(ts.value(row), &mut assigned);
                    ends.extend(assigned.iter().map(|(_, end)| *end));
                }
                calendar.end_thresholds(ends)
            })
        } else {
            None
        };
        let mut windows = Vec::new();
        for row in 0..batch.num_rows() {
            let key = keys_encoded.row(row);
            self.windows_for(ts.value(row), &mut windows);
            // Drop windows already closed by the watermark — the row is late for them. The host's
            // per-row assigner drops such rows; the columnar assigner slices batches so a closing
            // watermark precedes any row it makes late, and this is where that row is discarded.
            if discard_closed_windows {
                windows.retain(|(_, end)| {
                    deadlines.as_ref().map_or(*end, |dates| dates[end]) > self.current_watermark
                });
            }
            if windows.is_empty() {
                self.late_drops += 1;
            }
            for &(start, end) in windows.iter() {
                grouped
                    .entry((start, end, key))
                    .or_default()
                    .push(row as u32);
            }
        }
        self.hydrate_and_accumulate(batch, grouped, &values)
    }

    // Timestamp extrema and counts have exact, order-independent partials. Fold each slice once
    // before the existing global merge fans it out to the still-open overlapping windows.
    fn update_exact_panes(
        &mut self,
        batch: &RecordBatch,
        keys: &Rows,
        values: &[&ArrayRef],
    ) -> Result<(), DataFusionError> {
        let times = column_i64(batch, "ts");
        let timestamps: Vec<_> = self
            .aggregates
            .iter()
            .zip(values)
            .map(|(aggregate, value)| aggregate.timestamp_column(value))
            .collect::<Result<_, _>>()?;
        let scalar_columns: Vec<_> = self
            .aggregates
            .iter()
            .zip(values)
            .map(|(aggregate, value)| aggregate.scalar_column(value))
            .collect();
        let mut positions = ahash::HashMap::default();
        let mut pane_keys = Vec::new();
        let mut slice_ends = Vec::new();
        let mut pane_rows = Vec::new();
        let mut panes: Vec<Vec<ExactPaneValue>> = Vec::new();
        for row in 0..batch.num_rows() {
            let shifted = times
                .value(row)
                .checked_add(self.effective_assignment_offset())
                .expect("shifted timestamp pane");
            let slice_end = (shifted.div_euclid(self.slide_millis) + 1) * self.slide_millis
                - self.effective_assignment_offset();
            let last_end = if self.cumulative {
                shifted - shifted.rem_euclid(self.window_millis) + self.window_millis
                    - self.effective_assignment_offset()
            } else {
                slice_end + self.window_millis - self.slide_millis
            };
            if last_end <= self.current_watermark {
                self.late_drops += 1;
                continue;
            }
            let key = keys.row(row);
            let position = *positions.entry((slice_end, key)).or_insert_with(|| {
                pane_keys.push(key);
                slice_ends.push(slice_end);
                pane_rows.push(row as u32);
                panes.push(
                    self.aggregates
                        .iter()
                        .map(|aggregate| match aggregate {
                            WindowAggregate::TimestampExtreme { minimum } => {
                                ExactPaneValue::Extreme {
                                    minimum: *minimum,
                                    value: None,
                                }
                            }
                            WindowAggregate::ScalarExtreme { minimum, .. } => {
                                ExactPaneValue::ScalarExtreme {
                                    minimum: *minimum,
                                    value: None,
                                }
                            }
                            _ => ExactPaneValue::Count(0),
                        })
                        .collect(),
                );
                panes.len() - 1
            });
            for (i, value) in panes[position].iter_mut().enumerate() {
                match value {
                    ExactPaneValue::ScalarExtreme { minimum, value } => {
                        if let Some(next) = scalar_columns[i]
                            .as_ref()
                            .expect("scalar pane column")
                            .value(row)
                        {
                            if value
                                .is_none_or(|old| if *minimum { next < old } else { next > old })
                            {
                                *value = Some(next);
                            }
                        }
                    }
                    ExactPaneValue::Count(count) => {
                        if !values[i].is_null(row) {
                            *count += 1;
                        }
                    }
                    ExactPaneValue::Extreme { minimum, value } => {
                        let column = timestamps[i].as_ref().expect("timestamp pane column");
                        if !column.is_null(row) {
                            let next = column.value(row)?;
                            if value
                                .is_none_or(|old| if *minimum { next < old } else { next > old })
                            {
                                *value = Some(next);
                            }
                        }
                    }
                }
            }
        }
        let pane_windows: Vec<_> = slice_ends
            .iter()
            .map(|end| self.partial_windows(*end))
            .collect();
        #[cfg(feature = "rocksdb-state")]
        if self.store.is_some() {
            let mut seen = ahash::HashSet::default();
            let mut touched = Vec::new();
            for (pane, windows) in pane_windows.iter().enumerate() {
                for &(start, end) in windows {
                    if seen.insert((end, pane_keys[pane])) {
                        touched.push((start, end, pane_keys[pane], pane_rows[pane]));
                    }
                }
            }
            self.hydrate_store_groups(batch, &touched)?;
        }
        let track = self.tracks_window_state();
        for ((pane, key), windows) in panes.iter().zip(pane_keys).zip(pane_windows) {
            let key = key.owned();
            for (start, end) in windows {
                let aggregates = &self.aggregates;
                let window = self.windows.entry(end).or_insert_with(|| AlignedWindow {
                    start,
                    keys: HashMap::default(),
                });
                if !window.keys.contains_key(&key) {
                    let accumulators = aggregates
                        .iter()
                        .map(WindowAggregate::create_accumulator)
                        .collect::<Vec<_>>();
                    // Scalar timestamp/count state cannot grow after this group is created.
                    if track {
                        self.memory.record(
                            (owned_row_bytes(&key) + accumulators_bytes(&accumulators)) as isize,
                        );
                    }
                    window.keys.insert(key.clone(), accumulators);
                }
                let accumulators = window.keys.get_mut(&key).expect("timestamp pane window");
                for (accumulator, value) in accumulators.iter_mut().zip(pane) {
                    match value {
                        ExactPaneValue::Extreme { value, .. } => {
                            (crate::aggregates::raw_accumulator(accumulator.as_mut())
                                .expect("captured accumulator")
                                as &mut dyn std::any::Any)
                                .downcast_mut::<crate::aggregates::TimestampExtremeAccumulator>()
                                .expect("timestamp extrema factory")
                                .merge_value(*value);
                        }
                        ExactPaneValue::ScalarExtreme { value, .. } => {
                            (crate::aggregates::raw_accumulator(accumulator.as_mut())
                                .expect("captured accumulator")
                                as &mut dyn std::any::Any)
                                .downcast_mut::<crate::aggregates::ScalarExtremeAccumulator>()
                                .expect("scalar pane factory")
                                .merge_value(*value);
                        }
                        ExactPaneValue::Count(count) => {
                            (crate::aggregates::raw_accumulator(accumulator.as_mut())
                                .expect("captured accumulator")
                                as &mut dyn std::any::Any)
                                .downcast_mut::<crate::aggregates::WindowCountAccumulator>()
                                .expect("timestamp pane COUNT factory")
                                .merge_count(*count);
                        }
                    }
                }
            }
        }
        if !self.buffers_store_updates() {
            self.memory.account()?;
        }
        #[cfg(feature = "rocksdb-state")]
        self.finish_store_bundle(false)?;
        Ok(())
    }

    /// Window-attached local half: each row already carries its window as `window_start`/`window_end`
    /// columns (epoch millis) — the output of an upstream window aggregate, re-aggregated per window
    /// (Nexmark q5's hot-items MAX over per-auction counts). Unlike `update`, there is no rowtime to
    /// slice: the row folds into exactly the one window it names (dropping rows whose window the
    /// watermark has already closed). `flush_partial` then emits the partials keyed by window end.
    pub(crate) fn update_attached(&mut self, batch: &RecordBatch) -> Result<(), DataFusionError> {
        self.update_attached_windows(batch, false)
    }

    pub(crate) fn update_attached_final(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<(), DataFusionError> {
        self.update_attached_windows(batch, true)
    }

    fn update_attached_windows(
        &mut self,
        batch: &RecordBatch,
        discard_closed: bool,
    ) -> Result<(), DataFusionError> {
        self.require_complete_canonical_import()?;
        self.snapshot_cache = None;
        let starts = column_i64(batch, "window_start");
        let ends = column_i64(batch, "window_end");
        let values: Vec<&ArrayRef> = (0..self.aggregates.len())
            .map(|i| {
                batch
                    .column_by_name(&format!("value{i}"))
                    .expect("missing value column")
            })
            .collect();
        let key_arrays = key_arrays(batch);
        self.key_types = key_types(&key_arrays);
        let keys_encoded = encode_keys(&mut self.key_converter, &key_arrays, batch.num_rows());

        // Local partials defer lateness to their global merge. A final attached consumer owns
        // its firing watermark, including after restore, and must not recreate closed windows.
        let deadlines = if discard_closed {
            self.calendar.as_ref().map(|calendar| {
                calendar.end_thresholds((0..batch.num_rows()).map(|row| ends.value(row)))
            })
        } else {
            None
        };
        let mut grouped: ahash::HashMap<(i64, i64, Row<'_>), Vec<u32>> = ahash::HashMap::default();
        for row in 0..batch.num_rows() {
            let end = ends.value(row);
            if discard_closed
                && deadlines.as_ref().map_or(end, |dates| dates[&end]) <= self.current_watermark
            {
                self.late_drops += 1;
                continue;
            }
            let key = keys_encoded.row(row);
            grouped
                .entry((starts.value(row), ends.value(row), key))
                .or_default()
                .push(row as u32);
        }
        self.hydrate_and_accumulate(batch, grouped, &values)
    }

    /// Folds the grouped rows through the persistent-store bundle protocol when a store is
    /// attached: hydrate the touched (window, key) groups, fold, write the touched groups back and
    /// drop them. On the memory path this is the plain fold.
    fn hydrate_and_accumulate(
        &mut self,
        batch: &RecordBatch,
        grouped: ahash::HashMap<(i64, i64, Row<'_>), Vec<u32>>,
        values: &[&ArrayRef],
    ) -> Result<(), DataFusionError> {
        #[cfg(feature = "rocksdb-state")]
        if self.store.is_some() {
            let touched: Vec<(i64, i64, Row<'_>, u32)> = grouped
                .iter()
                .map(|(&(start, end, key), rows)| (start, end, key, rows[0]))
                .collect();
            self.hydrate_store_groups(batch, &touched)?;
            self.accumulate_grouped(grouped, values, batch.column_by_name(ROW_KIND_COLUMN))?;
            return self.finish_store_bundle(self.shared_slices);
        }
        self.accumulate_grouped(grouped, values, batch.column_by_name(ROW_KIND_COLUMN))
    }

    /// Folds grouped rows into their (window, key) accumulators. Timestamp extrema read
    /// selected rows directly. String extrema select a single winner before updating the existing
    /// accumulator; other columns use Arrow slices or type-preserving `take`. When a memory
    /// budget is set, each touched group's footprint change is folded into the tracked state size —
    /// measuring only touched groups keeps accounting O(batch), not O(open state).
    fn accumulate_grouped(
        &mut self,
        grouped: ahash::HashMap<(i64, i64, Row<'_>), Vec<u32>>,
        values: &[&ArrayRef],
        changes: Option<&ArrayRef>,
    ) -> Result<(), DataFusionError> {
        if self.shared_slices
            && self.aggregates.len() == 1
            && matches!(self.aggregates[0], WindowAggregate::Count)
        {
            return self.accumulate_shared_count(grouped, values[0]);
        }
        let track = self.tracks_window_state();
        let timestamps: Vec<_> = self
            .aggregates
            .iter()
            .zip(values)
            .map(|(aggregate, values)| aggregate.timestamp_column(values))
            .collect::<Result<_, _>>()?;
        let scalar_columns: Vec<_> = self
            .aggregates
            .iter()
            .zip(values)
            .map(|(aggregate, value)| aggregate.scalar_column(value))
            .collect();
        let strings: Vec<_> = self
            .aggregates
            .iter()
            .zip(values)
            .map(|(aggregate, values)| {
                let minimum = match aggregate {
                    WindowAggregate::Builtin(a) if a.fun().name() == "min" => true,
                    WindowAggregate::Builtin(a) if a.fun().name() == "max" => false,
                    _ => return None,
                };
                values
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .map(|column| (column, minimum))
            })
            .collect();
        let counts = self
            .aggregates
            .iter()
            .map(|aggregate| matches!(aggregate, WindowAggregate::Count))
            .collect::<Vec<_>>();
        let count_nulls = values
            .iter()
            .zip(&counts)
            .map(|(value, count)| count.then(|| value.logical_nulls()).flatten())
            .collect::<Vec<_>>();
        let slice_values = values.iter().zip(&timestamps).all(|(array, timestamp)| {
            timestamp.is_some()
                || array.data_type().is_primitive()
                || *array.data_type() == DataType::Utf8
        });
        for ((start, end, key), mut rows) in grouped {
            let slice = rows
                .first()
                .copied()
                .filter(|first| {
                    slice_values && rows.last().copied() == Some(*first + rows.len() as u32 - 1)
                })
                .map(|start| (start as usize, rows.len()));
            let indices = slice
                .is_none()
                .then(|| UInt32Array::from(std::mem::take(&mut rows)));
            let selected_rows = indices
                .as_ref()
                .map(|array| array.values().as_ref())
                .unwrap_or(&rows);
            let columns: Vec<Option<ArrayRef>> = values
                .iter()
                .zip(&timestamps)
                .zip(&counts)
                .zip(&scalar_columns)
                .zip(&strings)
                .map(|((((value, timestamp), count), scalar), string)| {
                    if timestamp.is_some() || *count || scalar.is_some() {
                        Ok(None)
                    } else {
                        match slice {
                            Some((offset, length)) => Ok(Some(value.slice(offset, length))),
                            None => {
                                if let Some((column, minimum)) = string {
                                    let winner = selected_rows
                                        .iter()
                                        .copied()
                                        .filter(|&row| column.is_valid(row as usize))
                                        .reduce(|best, row| {
                                            let better = if *minimum {
                                                column.value(row as usize)
                                                    < column.value(best as usize)
                                            } else {
                                                column.value(row as usize)
                                                    > column.value(best as usize)
                                            };
                                            if better {
                                                row
                                            } else {
                                                best
                                            }
                                        });
                                    Ok(Some(value.slice(
                                        winner.unwrap_or(0) as usize,
                                        usize::from(winner.is_some()),
                                    )))
                                } else {
                                    take(value, indices.as_ref().expect("selection indices"), None)
                                        .map(Some)
                                }
                            }
                        }
                    }
                })
                .collect::<Result<_, _>>()?;
            let changes = if self.live_count.is_some() {
                changes
                    .map(|kinds| match slice {
                        Some((offset, length)) => Ok(kinds.slice(offset, length)),
                        None => take(kinds, indices.as_ref().expect("selection indices"), None),
                    })
                    .transpose()?
            } else {
                None
            };
            let key = key.owned();
            let mut delta = 0isize;
            if track {
                delta = match self.windows.get(&end).and_then(|w| w.keys.get(&key)) {
                    Some(accumulators) => -(accumulators_bytes(accumulators) as isize),
                    None => owned_row_bytes(&key) as isize,
                };
            }
            let accumulators = self.accumulators(start, end, key);
            for (i, accumulator) in accumulators.iter_mut().enumerate() {
                if counts[i] {
                    let count = selected_rows
                        .iter()
                        .filter(|&&row| {
                            count_nulls[i]
                                .as_ref()
                                .is_none_or(|nulls| nulls.is_valid(row as usize))
                        })
                        .count() as i64;
                    (crate::aggregates::raw_accumulator(accumulator.as_mut())
                        .expect("captured accumulator")
                        as &mut dyn std::any::Any)
                        .downcast_mut::<crate::aggregates::WindowCountAccumulator>()
                        .expect("window count factory")
                        .merge_count(count);
                    continue;
                }
                if let Some(column) = &scalar_columns[i] {
                    (crate::aggregates::raw_accumulator(accumulator.as_mut())
                        .expect("captured accumulator")
                        as &mut dyn std::any::Any)
                        .downcast_mut::<crate::aggregates::ScalarExtremeAccumulator>()
                        .expect("scalar extrema factory")
                        .update_rows(column, selected_rows);
                    continue;
                }
                if let Some(column) = &timestamps[i] {
                    (crate::aggregates::raw_accumulator(accumulator.as_mut())
                        .expect("captured accumulator")
                        as &mut dyn std::any::Any)
                        .downcast_mut::<crate::aggregates::TimestampExtremeAccumulator>()
                        .expect("timestamp extrema factory")
                        .update_rows(column, selected_rows)?;
                    continue;
                }
                let values = columns[i].as_ref().expect("selected aggregate values");
                match &changes {
                    Some(kinds) => accumulator.update_batch(&[values.clone(), kinds.clone()])?,
                    None => accumulator.update_batch(std::slice::from_ref(values))?,
                }
            }
            if track {
                delta += accumulators_bytes(accumulators) as isize;
                self.memory.record(delta);
            }
        }
        if self.buffers_store_updates() {
            Ok(())
        } else {
            self.memory.account()
        }
    }

    fn accumulate_shared_count(
        &mut self,
        grouped: ahash::HashMap<(i64, i64, Row<'_>), Vec<u32>>,
        values: &ArrayRef,
    ) -> Result<(), DataFusionError> {
        let track = self.tracks_window_state();
        let nulls = values.logical_nulls();
        for ((start, end, key), rows) in grouped {
            let count = nulls.as_ref().map_or(rows.len(), |nulls| {
                rows.iter()
                    .filter(|&&row| nulls.is_valid(row as usize))
                    .count()
            }) as i64;
            let key = key.owned();
            let bytes = track.then(|| owned_row_bytes(&key));
            let mut added = None;
            let accumulator = self
                .windows
                .entry(end)
                .or_insert_with(|| AlignedWindow {
                    start,
                    keys: HashMap::default(),
                })
                .keys
                .entry(key)
                .or_insert_with(|| {
                    let accumulators = vec![self.aggregates[0].create_accumulator()];
                    added = bytes.map(|bytes| bytes + accumulators_bytes(&accumulators));
                    accumulators
                });
            (crate::aggregates::raw_accumulator(accumulator[0].as_mut())
                .expect("captured accumulator") as &mut dyn std::any::Any)
                .downcast_mut::<crate::aggregates::WindowCountAccumulator>()
                .expect("window count factory")
                .merge_count(count);
            if let Some(added) = added {
                self.memory.record(added as isize);
            }
        }
        if !self.buffers_store_updates() {
            self.memory.account()?;
        }
        Ok(())
    }

    /// Compatibility helper for callers that require a single batch. Production emits bounded
    /// batches directly to the synchronous host receiver through `flush_to`.
    pub(crate) fn flush(&mut self, watermark: i64) -> Result<RecordBatch, DataFusionError> {
        let mut batches = Vec::new();
        self.flush_to(watermark, &mut |batch| {
            batches.push(batch);
            Ok(())
        })?;
        if let Some(first) = batches.first() {
            Ok(arrow::compute::concat_batches(
                &first.schema(),
                batches.iter(),
            )?)
        } else {
            Ok(self.final_batch(
                Vec::new(),
                Vec::new(),
                Vec::new(),
                self.aggregates
                    .iter()
                    .map(WindowResultColumn::new)
                    .collect(),
            ))
        }
    }

    pub(crate) fn flush_to(
        &mut self,
        watermark: i64,
        consume: &mut dyn FnMut(RecordBatch) -> Result<(), DataFusionError>,
    ) -> Result<(), DataFusionError> {
        self.require_complete_canonical_import()?;
        self.materialize_count_panes()?;
        self.snapshot_cache = None;
        self.current_watermark = self.current_watermark.max(watermark);
        self.timer_watermark_uninitialized = false;
        if self.shared_slices {
            return self.flush_shared_to(watermark, consume);
        }
        #[cfg(feature = "rocksdb-state")]
        if self.store.is_some() {
            return self.flush_store_to(watermark, consume);
        }
        let mut output = output::WindowOutput::new(self);
        for end in self.closed_windows(watermark) {
            let window = self.windows.remove(&end).expect("window present");
            let mut groups = window.keys.into_iter().collect::<Vec<_>>();
            groups.sort_by(|(left, _), (right, _)| left.cmp(right));
            for (key, mut accumulators) in groups {
                self.forget_group_bytes(&key, &accumulators);
                self.memory.account_shrink();
                if crate::aggregates::window_group_is_live(self.live_count, &mut accumulators)? {
                    output.push(self, key, window.start, end, &mut accumulators, consume)?;
                }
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
        if self.buffers_store_updates() {
            self.write_store_groups(false, Some(watermark))?;
        } else {
            self.write_through_store()?;
        }
        let mut store = self.store.take().expect("window-aggregate rocksdb store");
        let mut output = output::WindowOutput::new(self);
        let result = store.visit_closed_batches(
            watermark,
            self.calendar.as_ref(),
            self.memory.temporary_reservation(),
            output::OUTPUT_ROWS,
            output::OUTPUT_BYTES,
            &mut |groups| {
                if groups.is_empty() {
                    return output.emit(self, consume);
                }
                for group in groups {
                    let mut accumulators = self.accumulators_from_scalars(&group.state);
                    if !crate::aggregates::window_group_is_live(self.live_count, &mut accumulators)?
                    {
                        continue;
                    }
                    let key = self
                        .key_converter
                        .as_ref()
                        .expect("window store key converter")
                        .parser()
                        .parse(&group.key)
                        .owned();
                    output.push(
                        self,
                        key,
                        group.start,
                        group.end,
                        &mut accumulators,
                        consume,
                    )?;
                }
                Ok(())
            },
        );
        self.next_timer_deadline = store
            .next_exclusive_end()
            .into_iter()
            .chain(self.windows.keys().next().copied())
            .min()
            .map_or(i64::MIN, |end| end.saturating_sub(1));
        self.store = Some(store);
        result?;
        output.emit(self, consume)
    }

    /// The fired-window output batch `[key.., window_start, window_end, result0..]`.
    fn final_batch(
        &self,
        keys: Vec<OwnedRow>,
        starts: Vec<i64>,
        ends: Vec<i64>,
        results: Vec<WindowResultColumn>,
    ) -> RecordBatch {
        let mut fields = key_fields(&self.key_types);
        let mut columns = decode_keys(self.key_converter.as_ref(), &keys, &self.key_types);
        fields.push(Field::new("window_start", DataType::Int64, false));
        fields.push(Field::new("window_end", DataType::Int64, false));
        columns.push(Arc::new(Int64Array::from(starts)));
        columns.push(Arc::new(Int64Array::from(ends)));
        for (i, values) in results.into_iter().enumerate() {
            // Nullable: a SUM whose window saw only NULL values (or whose decimal sum overflowed)
            // evaluates to NULL, matching the host.
            fields.push(Field::new(
                format!("result{i}"),
                self.aggregates[i].result_type(),
                true,
            ));
            columns.push(values.into_array(&self.aggregates[i].result_type()));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .expect("failed to build result batch")
    }

    /// Local half of two-phase aggregation: emits each closed window's per-aggregate partial state
    /// as `[key, partial0.., slice_end]`, flattening every accumulator field (AVG: sum, count).
    pub(crate) fn flush_partial(&mut self, watermark: i64) -> RecordBatch {
        self.current_watermark = self.current_watermark.max(watermark);
        let ends = self.closed_windows(watermark);
        self.emit_partials(ends)
    }

    /// Barrier flush for the local half: emits every open window's partial state, watermark
    /// untouched — the local operator then crosses the checkpoint stateless (its pre-shuffle keys
    /// span all key groups, so its state cannot partition into one subtask's raw key-group range),
    /// and rows arriving after the barrier are not spuriously late. The global half merges the
    /// extra per-barrier partial like any other upstream partial.
    pub(crate) fn drain_partial(&mut self) -> RecordBatch {
        let ends: Vec<i64> = self.windows.keys().copied().collect();
        self.emit_partials(ends)
    }

    fn emit_partials(&mut self, ends: Vec<i64>) -> RecordBatch {
        let mut batches = Vec::new();
        self.emit_partials_to(ends, &mut |batch| {
            batches.push(batch);
            Ok(())
        })
        .expect("partial output");
        if batches.is_empty() {
            self.partial_batch(
                Vec::new(),
                Vec::new(),
                vec![Vec::new(); self.partial_fields().len()],
            )
        } else if batches.len() == 1 {
            batches.pop().unwrap()
        } else {
            arrow::compute::concat_batches(&batches[0].schema(), &batches).expect("partial output")
        }
    }

    pub(crate) fn drain_partial_to(
        &mut self,
        consume: &mut dyn FnMut(RecordBatch) -> Result<(), DataFusionError>,
    ) -> Result<(), DataFusionError> {
        let ends = self.windows.keys().copied().collect();
        self.emit_partials_to(ends, consume)
    }

    /// Global half of two-phase aggregation: merges incoming partials
    /// `[key, partial0..partialN-1, slice_end]` into the window each slice belongs to.
    pub(crate) fn update_partial(&mut self, batch: &RecordBatch) -> Result<(), DataFusionError> {
        self.require_complete_canonical_import()?;
        if self.stock_partial_buffer.is_some() {
            return self.buffer_stock_partial(batch);
        }
        self.merge_partial(batch)
    }

    fn merge_partial(&mut self, batch: &RecordBatch) -> Result<(), DataFusionError> {
        self.snapshot_cache = None;
        if self.shared_slices {
            return self.update_shared_partial(batch);
        }
        let key_arrays = key_arrays(batch);
        self.key_types = key_types(&key_arrays);
        let keys_encoded = encode_keys(&mut self.key_converter, &key_arrays, batch.num_rows());
        let slice_ends = column_i64(batch, "slice_end");
        // Partials are read as whole columns and merged a row-slice at a time, so any partial type
        // (int64 sum/count, float64 sum, …) flows through without per-type handling here.
        let mut field = 0;
        let partials: Vec<Vec<&ArrayRef>> = self
            .aggregates
            .iter()
            .map(|aggregate| {
                aggregate
                    .state_fields()
                    .iter()
                    .map(|_| {
                        let column = batch
                            .column_by_name(&format!("partial{field}"))
                            .expect("partial");
                        field += 1;
                        column
                    })
                    .collect()
            })
            .collect();

        let deadlines = self.calendar.as_ref().map(|calendar| {
            calendar.end_thresholds((0..batch.num_rows()).flat_map(|row| {
                self.partial_windows(slice_ends.value(row))
                    .into_iter()
                    .map(|(_, end)| end)
            }))
        });
        #[cfg(feature = "rocksdb-state")]
        if self.store.is_some() {
            let mut seen: ahash::HashSet<(i64, Row<'_>)> = ahash::HashSet::default();
            let mut touched: Vec<(i64, i64, Row<'_>, u32)> = Vec::new();
            for row in 0..batch.num_rows() {
                let key = keys_encoded.row(row);
                for (start, end) in self.partial_windows(slice_ends.value(row)) {
                    if deadlines
                        .as_ref()
                        .is_some_and(|ends| ends[&end] <= self.current_watermark)
                    {
                        continue;
                    }
                    if seen.insert((end, key)) {
                        touched.push((start, end, key, row as u32));
                    }
                }
            }
            self.hydrate_store_groups(batch, &touched)?;
        }

        let timestamps: Vec<_> = self
            .aggregates
            .iter()
            .zip(&partials)
            .map(|(aggregate, fields)| aggregate.timestamp_column(fields[0]))
            .collect::<Result<_, _>>()?;
        let scalar_columns: Vec<_> = self
            .aggregates
            .iter()
            .zip(&partials)
            .map(|(aggregate, fields)| aggregate.scalar_column(fields[0]))
            .collect();
        let track = self.tracks_window_state();
        for row in 0..batch.num_rows() {
            let slice_end = slice_ends.value(row);
            let key = keys_encoded.row(row).owned();
            for (start, end) in self.partial_windows(slice_end) {
                if deadlines
                    .as_ref()
                    .is_some_and(|ends| ends[&end] <= self.current_watermark)
                {
                    continue;
                }
                let mut delta = 0isize;
                if track {
                    delta = match self.windows.get(&end).and_then(|w| w.keys.get(&key)) {
                        Some(accumulators) => -(accumulators_bytes(accumulators) as isize),
                        None => owned_row_bytes(&key) as isize,
                    };
                }
                let accumulators = self.accumulators(start, end, key.clone());
                for (i, accumulator) in accumulators.iter_mut().enumerate() {
                    if let Some(column) = &scalar_columns[i] {
                        (crate::aggregates::raw_accumulator(accumulator.as_mut())
                            .expect("captured accumulator")
                            as &mut dyn std::any::Any)
                            .downcast_mut::<crate::aggregates::ScalarExtremeAccumulator>()
                            .expect("scalar extrema factory")
                            .merge_value(column.value(row));
                        continue;
                    }
                    if let Some(column) = &timestamps[i] {
                        (crate::aggregates::raw_accumulator(accumulator.as_mut())
                            .expect("captured accumulator")
                            as &mut dyn std::any::Any)
                            .downcast_mut::<crate::aggregates::TimestampExtremeAccumulator>()
                            .expect("timestamp extrema factory")
                            .update_row(column, row)?;
                        continue;
                    }
                    let state: Vec<ArrayRef> = partials[i]
                        .iter()
                        .map(|column| column.slice(row, 1))
                        .collect();
                    accumulator.merge_batch(&state)?;
                }
                if track {
                    delta += accumulators_bytes(accumulators) as isize;
                    self.memory.record(delta);
                }
            }
        }
        self.memory.account()?;
        #[cfg(feature = "rocksdb-state")]
        self.write_through_store()?;
        Ok(())
    }

    /// The `(start, end)` windows a slice ending at `slice_end` belongs to in the global merge.
    /// Tumbling/hopping: the `window_millis / slide_millis` fixed-size windows sharing this slice
    /// (one for tumbling, several for an overlapping hopping window). Cumulative: the nested windows
    /// of its bucket from this slice's end up to the bucket's max-size end, all sharing the bucket
    /// start — the slice (rows in `(slice_end - step, slice_end]`) contributes to every cumulative
    /// window that ends at or after it.
    fn partial_windows(&self, slice_end: i64) -> Vec<(i64, i64)> {
        if self.final_windows {
            return if self.calendar.is_some() || slice_end > self.current_watermark {
                vec![(
                    self.final_window_start(slice_end)
                        .expect("final window start"),
                    slice_end,
                )]
            } else {
                Vec::new()
            };
        }
        if self.cumulative {
            let local_end = slice_end
                .checked_add(self.effective_assignment_offset())
                .expect("partial slice end");
            let base = (local_end - 1).div_euclid(self.window_millis) * self.window_millis
                - self.effective_assignment_offset();
            let mut windows = Vec::new();
            let mut end = slice_end;
            while end <= base + self.window_millis {
                if self.calendar.is_some() || end > self.current_watermark {
                    windows.push((base, end));
                }
                end += self.slide_millis;
            }
            windows
        } else {
            let num_windows = self.window_millis / self.slide_millis;
            (0..num_windows)
                .map(|j| {
                    let end = slice_end + j * self.slide_millis;
                    (end - self.window_millis, end)
                })
                .filter(|(_, end)| self.calendar.is_some() || *end > self.current_watermark)
                .collect()
        }
    }

    /// Persistent-state hydration: point-reads every touched (window end, key) group not yet
    /// resident this bundle — one multi-get, one columnar decode — and rebuilds its accumulators
    /// from the stored state scalars, so the fold and the write-through see committed state. Every
    /// touched group's key-group routing (the blob path's BinaryRow hash) is recorded for the
    /// write-through.
    #[cfg(feature = "rocksdb-state")]
    fn hydrate_store_groups(
        &mut self,
        batch: &RecordBatch,
        touched: &[(i64, i64, Row<'_>, u32)],
    ) -> Result<(), DataFusionError> {
        if touched.is_empty() {
            return Ok(());
        }
        let track = self.tracks_window_state();
        let key_columns = key_column_indices(batch);
        let mut encoder =
            BinaryRowBatchEncoder::new(batch, &key_columns, &self.key_timestamp_precisions);
        let mut probes: Vec<(i64, OwnedRow)> = Vec::new();
        let mut db_keys: Vec<Vec<u8>> = Vec::new();
        for &(_, end, key, row) in touched {
            let group = (end, key.owned());
            if self.store_groups.contains_key(&group) {
                continue;
            }
            let store = self.store.as_ref().expect("window-aggregate rocksdb store");
            let key_group = store.key_group(encoder.hash(row as usize));
            db_keys.push(store.db_key(key_group, end, key.data()));
            self.store_groups.insert(group.clone(), key_group);
            if self.buffers_store_updates() {
                self.memory.record(
                    (owned_row_bytes(&group.1) + std::mem::size_of::<(i64, i32)>()) as isize,
                );
            }
            probes.push(group);
        }
        if probes.is_empty() {
            return Ok(());
        }
        self.load_store_groups(probes, db_keys, track)
    }

    #[cfg(feature = "rocksdb-state")]
    fn load_store_groups(
        &mut self,
        probes: Vec<(i64, OwnedRow)>,
        db_keys: Vec<Vec<u8>>,
        track: bool,
    ) -> Result<(), DataFusionError> {
        if probes.is_empty() {
            return Ok(());
        }
        let fetched = self
            .store
            .as_ref()
            .expect("window-aggregate rocksdb store")
            .get(&db_keys)?;
        for ((end, key), stored) in probes.into_iter().zip(fetched) {
            let Some((start, state)) = stored else {
                continue;
            };
            let accumulators = self.accumulators_from_scalars(&state);
            if track {
                self.memory
                    .record((owned_row_bytes(&key) + accumulators_bytes(&accumulators)) as isize);
            }
            self.windows
                .entry(end)
                .or_insert_with(|| AlignedWindow {
                    start,
                    keys: HashMap::default(),
                })
                .keys
                .insert(key, accumulators);
        }
        if self.buffers_store_updates() {
            Ok(())
        } else {
            self.memory.account()
        }
    }

    fn buffers_store_updates(&self) -> bool {
        #[cfg(feature = "rocksdb-state")]
        return self.store.is_some()
            && (!self.shared_slices || !self.cumulative)
            && self.calendar.is_none()
            && !self.aggregates.is_empty()
            && self
                .aggregates
                .iter()
                .all(|aggregate| matches!(aggregate, WindowAggregate::Count));
        #[cfg(not(feature = "rocksdb-state"))]
        false
    }

    fn tracks_window_state(&self) -> bool {
        self.memory.tracking() || self.buffers_store_updates()
    }

    #[cfg(feature = "rocksdb-state")]
    fn finish_store_bundle(&mut self, persist_timers: bool) -> Result<(), DataFusionError> {
        const MAX_PENDING_BYTES: usize = 8 * 1024 * 1024;
        if self.buffers_store_updates()
            && self.memory.state_bytes <= MAX_PENDING_BYTES
            && self.memory.account().is_ok()
        {
            return Ok(());
        }
        self.write_through_store_with_timers(persist_timers)
    }

    #[cfg(feature = "rocksdb-state")]
    fn has_pending_store_groups(&self) -> bool {
        self.buffers_store_updates() && !self.store_groups.is_empty()
    }

    /// Writes and evicts all pending groups at a checkpoint or when the decoded buffer fills.
    #[cfg(feature = "rocksdb-state")]
    fn write_through_store(&mut self) -> Result<(), DataFusionError> {
        self.write_through_store_with_timers(false)
    }

    #[cfg(feature = "rocksdb-state")]
    fn write_through_store_with_timers(
        &mut self,
        persist_timers: bool,
    ) -> Result<(), DataFusionError> {
        self.write_store_groups(persist_timers, None)
    }

    #[cfg(feature = "rocksdb-state")]
    fn write_store_groups(
        &mut self,
        persist_timers: bool,
        through_watermark: Option<i64>,
    ) -> Result<(), DataFusionError> {
        if self.store.is_none() {
            return Ok(());
        }
        if self.store_groups.is_empty() && (!persist_timers || self.slice_timers.is_empty()) {
            return Ok(());
        }
        let track = self.tracks_window_state();
        let store_groups: Vec<_> = match through_watermark {
            Some(watermark) => self
                .store_groups
                .extract_if(|(end, _), _| *end <= watermark)
                .collect(),
            None => std::mem::take(&mut self.store_groups).into_iter().collect(),
        };
        let mut entries: Vec<(Vec<u8>, i64)> = Vec::with_capacity(store_groups.len());
        let mut state_columns: Vec<Vec<ScalarValue>> =
            vec![Vec::with_capacity(store_groups.len()); self.store_state_types.len()];
        for ((end, key), key_group) in store_groups {
            if self.buffers_store_updates() {
                self.memory
                    .forget(owned_row_bytes(&key) + std::mem::size_of::<(i64, i32)>());
            }
            let window = self.windows.get_mut(&end).expect("touched window resident");
            let start = window.start;
            let mut accumulators = window.keys.remove(&key).expect("touched group resident");
            let released = track.then(|| owned_row_bytes(&key) + accumulators_bytes(&accumulators));
            let mut column = 0;
            for accumulator in accumulators.iter_mut() {
                for scalar in accumulator.state().expect("state") {
                    state_columns[column].push(scalar);
                    column += 1;
                }
            }
            entries.push((
                self.store
                    .as_ref()
                    .expect("window-aggregate rocksdb store")
                    .db_key(key_group, end, key.row().data()),
                start,
            ));
            if let Some(released) = released {
                self.memory.forget(released);
            }
        }
        self.windows.retain(|_, window| !window.keys.is_empty());
        let arrays: Vec<ArrayRef> = state_columns
            .into_iter()
            .zip(&self.store_state_types)
            .map(|(scalars, data_type)| scalars_to_array(scalars, data_type))
            .collect();
        self.store
            .as_mut()
            .expect("window-aggregate rocksdb store")
            .put_with_slice_timers(
                &entries,
                &arrays,
                self.slice_timers
                    .iter()
                    .filter(|_| persist_timers)
                    .flat_map(|(&end, keys)| {
                        keys.iter()
                            .map(move |(key, &group)| (group, end, key.row().data()))
                    }),
            )?;
        self.memory.account_shrink();
        Ok(())
    }

    /// Rebuilds one group's accumulators from its stored state scalars — the restore path's own
    /// state → merge_batch round trip, one field slice per aggregate.
    #[cfg(feature = "rocksdb-state")]
    fn accumulators_from_scalars(&self, scalars: &[ScalarValue]) -> Vec<Box<dyn Accumulator>> {
        let mut column = 0;
        self.aggregates
            .iter()
            .zip(&self.store_field_counts)
            .map(|(aggregate, &count)| {
                let mut accumulator = aggregate.create_accumulator();
                if matches!(aggregate, WindowAggregate::Count) {
                    let ScalarValue::Int64(count) = scalars[column] else {
                        panic!("COUNT partial state");
                    };
                    (crate::aggregates::raw_accumulator(accumulator.as_mut())
                        .expect("captured accumulator")
                        as &mut dyn std::any::Any)
                        .downcast_mut::<crate::aggregates::WindowCountAccumulator>()
                        .expect("window count factory")
                        .merge_count(count.unwrap_or(0));
                    column += 1;
                    return accumulator;
                }
                let state: Vec<ArrayRef> = scalars[column..column + count]
                    .iter()
                    .map(|scalar| scalar.to_array().expect("state array"))
                    .collect();
                restore_accumulator_state(&mut accumulator, &state)
                    .expect("failed to restore window group");
                column += count;
                accumulator
            })
            .collect()
    }

    /// Canonical savepoint from the persistent store: hydrates every committed (window, key)
    /// group into the decoded map, reuses the memory path's raw keyed-snapshot encoding (so
    /// backend transitions stay byte-compatible), then drops the map.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn canonical_partitions(
        &mut self,
        max_parallelism: usize,
        timestamp_precisions: &[i32],
    ) -> Result<BTreeMap<i32, Vec<u8>>, DataFusionError> {
        if self.shared_slices {
            return self.shared_canonical_partitions(max_parallelism, timestamp_precisions);
        }
        self.materialize_count_panes()?;
        self.write_through_store()?;
        let stored = self
            .store
            .as_ref()
            .expect("window-aggregate rocksdb store")
            .scan_all()?;
        let hydrated: Vec<(i64, i64, OwnedRow, Vec<Box<dyn Accumulator>>)> = {
            let converter = self
                .key_converter
                .as_ref()
                .expect("window store key converter");
            let parser = converter.parser();
            stored
                .into_iter()
                .map(|group| {
                    (
                        group.end,
                        group.start,
                        parser.parse(&group.key).owned(),
                        self.accumulators_from_scalars(&group.state),
                    )
                })
                .collect()
        };
        for (end, start, key, accumulators) in hydrated {
            self.windows
                .entry(end)
                .or_insert_with(|| AlignedWindow {
                    start,
                    keys: HashMap::default(),
                })
                .keys
                .insert(key, accumulators);
        }
        let partitions = self.snapshot_partitions(max_parallelism, timestamp_precisions);
        self.windows.clear();
        Ok(partitions)
    }

    /// Decodes restored blob key groups once at open and writes them through the typed store, so
    /// a canonical or raw restore continues on the direct persistent path. The blob carries the
    /// late-data watermark in schema metadata; the processing-time deadline arrives from the
    /// host's restored timer frame.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn migrate_legacy_snapshot_store(&mut self) -> Result<(), DataFusionError> {
        use crate::state::rocks_store::window_memberships::WindowMembershipState;
        if let Some(reader) = self.store.as_ref().unwrap().legacy_snapshot_reader()? {
            reader.migrate(|partitions, timer| self.import_partitions(partitions, timer))?;
        }
        Ok(())
    }

    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn import_partitions(
        &mut self,
        snapshots: &[Vec<u8>],
        timer_deadline: i64,
    ) -> Result<(), DataFusionError> {
        if snapshots
            .iter()
            .flat_map(|bytes| read_ipc_if_present(bytes))
            .any(|batch| batch.column_by_name("window_record_kind").is_some())
        {
            return self.import_shared_partitions(snapshots, timer_deadline);
        }
        let state_field_total: usize = self.store_field_counts.iter().sum();
        let mut watermark = self.current_watermark;
        for bytes in snapshots {
            for batch in read_ipc_if_present(bytes) {
                if let Some(current) = batch.schema().metadata().get("current_watermark") {
                    watermark = watermark.max(current.parse().expect("watermark"));
                }
                let arity = batch.num_columns() - 2 - state_field_total;
                let ends = column_i64(&batch, "window_end");
                let starts = column_i64(&batch, "window_start");
                let key_columns: Vec<usize> = (2..2 + arity).collect();
                let key_arrays: Vec<&ArrayRef> = (0..arity).map(|j| batch.column(2 + j)).collect();
                let keys_encoded =
                    encode_keys(&mut self.key_converter, &key_arrays, batch.num_rows());
                let store = self.store.as_mut().expect("window-aggregate rocksdb store");
                let mut entries = Vec::with_capacity(batch.num_rows());
                for row in 0..batch.num_rows() {
                    let key_group = store.key_group(binary_row_hash(
                        &batch,
                        &key_columns,
                        row,
                        &self.key_timestamp_precisions,
                    ));
                    entries.push((
                        store.db_key(key_group, ends.value(row), keys_encoded.row(row).data()),
                        starts.value(row),
                    ));
                }
                let state_columns: Vec<ArrayRef> = (2 + arity..batch.num_columns())
                    .map(|column| batch.column(column).clone())
                    .collect();
                store.put(&entries, &state_columns)?;
            }
        }
        self.current_watermark = watermark;
        self.store
            .as_mut()
            .expect("window-aggregate rocksdb store")
            .adopt_restored(watermark, timer_deadline);
        Ok(())
    }

    /// Serializes every open window's accumulator state as an Arrow batch (one row per (window,
    /// key): window end, window start, key, then every accumulator's state fields in order), encoded
    /// with Arrow IPC. Carries arbitrary multi-aggregate, multi-field state through one path.
    pub(crate) fn snapshot(&mut self) -> Vec<u8> {
        write_ipc(&self.snapshot_batch())
    }

    fn snapshot_batch(&mut self) -> RecordBatch {
        self.require_flushed_partial_buffer()
            .expect("window snapshot barrier");
        self.materialize_count_panes()
            .expect("window COUNT snapshot");
        let state_fields: Vec<Field> = self
            .aggregates
            .iter()
            .flat_map(WindowAggregate::state_fields)
            .collect();

        let mut records = Vec::<u8>::new();
        let mut ends: Vec<i64> = Vec::new();
        let mut starts: Vec<i64> = Vec::new();
        let mut keys: Vec<OwnedRow> = Vec::new();
        let mut state_columns: Vec<Vec<ScalarValue>> = vec![Vec::new(); state_fields.len()];
        for (end, window) in self.windows.iter_mut() {
            for (key, accumulators) in window.keys.iter_mut() {
                records.push(0);
                ends.push(*end);
                starts.push(window.start);
                keys.push(key.clone());
                let mut column = 0;
                for (aggregate, accumulator) in self.aggregates.iter().zip(accumulators.iter_mut())
                {
                    for scalar in
                        snapshot_accumulator_state(accumulator, || aggregate.create_accumulator())
                    {
                        state_columns[column].push(scalar);
                        column += 1;
                    }
                }
            }
        }

        if self.shared_slices {
            let timer_state = self
                .aggregates
                .iter()
                .flat_map(|aggregate| {
                    aggregate
                        .create_accumulator()
                        .state()
                        .expect("empty timer state")
                })
                .collect::<Vec<_>>();
            for (end, timers) in &self.slice_timers {
                for key in timers.keys() {
                    records.push(1);
                    ends.push(*end);
                    starts.push(*end);
                    keys.push(key.clone());
                    for (column, scalar) in state_columns.iter_mut().zip(&timer_state) {
                        column.push(scalar.clone());
                    }
                }
            }
        }
        let mut fields = vec![
            Field::new("window_end", DataType::Int64, false),
            Field::new("window_start", DataType::Int64, false),
        ];
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(ends)),
            Arc::new(Int64Array::from(starts)),
        ];
        fields.extend(key_fields(&self.key_types));
        columns.extend(decode_keys(
            self.key_converter.as_ref(),
            &keys,
            &self.key_types,
        ));
        if self.shared_slices {
            fields.push(Field::new("window_record_kind", DataType::UInt8, false));
            columns.push(Arc::new(UInt8Array::from(records)));
        }
        fields.extend(state_fields.iter().cloned());
        for (index, scalars) in state_columns.into_iter().enumerate() {
            columns.push(if scalars.is_empty() {
                new_empty_array(state_fields[index].data_type())
            } else {
                ScalarValue::iter_to_array(scalars).expect("state array")
            });
        }

        // Carry the watermark in schema metadata so late-data dropping survives a restore.
        let mut metadata = std::collections::HashMap::from([(
            "current_watermark".to_string(),
            self.current_watermark.to_string(),
        )]);
        if self.assignment_offset_millis != 0 {
            metadata.insert(
                "assignment_offset_millis".into(),
                self.assignment_offset_millis.to_string(),
            );
        }
        if self.final_windows {
            metadata.insert("final_windows".into(), "true".into());
        }
        if self.window_offset_millis != 0 {
            metadata.insert(
                "window_offset_millis".into(),
                self.window_offset_millis.to_string(),
            );
        }
        RecordBatch::try_new(
            Arc::new(Schema::new(fields).with_metadata(metadata)),
            columns,
        )
        .expect("failed to build snapshot batch")
    }

    pub(crate) fn snapshot_partitions(
        &mut self,
        max_parallelism: usize,
        timestamp_precisions: &[i32],
    ) -> BTreeMap<i32, Vec<u8>> {
        self.materialize_raw_keyed_snapshots(max_parallelism, timestamp_precisions);
        self.snapshot_cache
            .take()
            .expect("window raw snapshot cache")
            .snapshots
    }

    fn materialize_raw_keyed_snapshots(
        &mut self,
        max_parallelism: usize,
        timestamp_precisions: &[i32],
    ) {
        if self.snapshot_cache.as_ref().is_some_and(|cache| {
            cache.max_parallelism == max_parallelism
                && cache.timestamp_precisions.as_slice() == timestamp_precisions
        }) {
            return;
        }
        let state_field_count: usize = self
            .aggregates
            .iter()
            .map(|aggregate| aggregate.state_fields().len())
            .sum();
        let batch = self.snapshot_batch();
        let key_count =
            batch.num_columns() - 2 - state_field_count - usize::from(self.shared_slices);
        let key_columns: Vec<usize> = (2..2 + key_count).collect();
        let mut rows_by_group: BTreeMap<i32, Vec<u32>> = BTreeMap::new();
        for row in 0..batch.num_rows() {
            let key_group = flink_key_group(
                binary_row_hash(&batch, &key_columns, row, timestamp_precisions),
                max_parallelism,
            ) as i32;
            rows_by_group.entry(key_group).or_default().push(row as u32);
        }
        let mut snapshots = BTreeMap::new();
        for (key_group, rows) in rows_by_group {
            let indices = UInt32Array::from(rows);
            let columns = batch
                .columns()
                .iter()
                .map(|column| take(column, &indices, None).expect("partition window snapshot"))
                .collect();
            let partition =
                RecordBatch::try_new(batch.schema(), columns).expect("partitioned window snapshot");
            snapshots.insert(key_group, write_ipc(&partition));
        }
        self.snapshot_cache = Some(WindowSnapshotCache {
            max_parallelism,
            timestamp_precisions: timestamp_precisions.to_vec(),
            snapshots,
        });
    }

    pub(crate) fn restore(
        window_millis: i64,
        slide_millis: i64,
        cumulative: bool,
        value_types: Vec<i64>,
        kinds: Vec<i64>,
        bytes: &[u8],
    ) -> Self {
        let mut aggregator =
            TumblingAggregator::new(window_millis, slide_millis, cumulative, value_types, kinds);
        let field_counts: Vec<usize> = aggregator
            .aggregates
            .iter()
            .map(|a| a.state_fields().len())
            .collect();
        let state_field_total: usize = field_counts.iter().sum();
        let reader = arrow::ipc::reader::StreamReader::try_new(bytes, None)
            .expect("failed to open snapshot reader");
        for batch in reader {
            let batch = batch.expect("failed to read snapshot");
            if let Some(watermark) = batch.schema().metadata().get("current_watermark") {
                aggregator.current_watermark = watermark.parse().expect("watermark");
            }
            if let Some(offset) = batch.schema().metadata().get("assignment_offset_millis") {
                aggregator.set_assignment_offset(offset.parse().expect("window assignment offset"));
            }
            aggregator.set_window_offset(
                batch
                    .schema()
                    .metadata()
                    .get("window_offset_millis")
                    .map(|offset| offset.parse().expect("SQL window offset"))
                    .unwrap_or(0),
            );
            aggregator.set_final_windows(
                batch
                    .schema()
                    .metadata()
                    .get("final_windows")
                    .is_some_and(|value| value == "true"),
            );
            // Columns are [window_end, window_start, key0..key{arity-1}, state fields...].
            let record_kinds = batch.column_by_name("window_record_kind").map(|column| {
                column
                    .as_any()
                    .downcast_ref::<UInt8Array>()
                    .expect("window record kind")
            });
            aggregator.shared_slices = record_kinds.is_some();
            let arity =
                batch.num_columns() - 2 - state_field_total - usize::from(record_kinds.is_some());
            let ends = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("window_end int64");
            let starts = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("window_start int64");
            let key_arrays: Vec<&ArrayRef> = (0..arity).map(|j| batch.column(2 + j)).collect();
            aggregator.key_types = key_types(&key_arrays);
            let keys_encoded =
                encode_keys(&mut aggregator.key_converter, &key_arrays, batch.num_rows());
            for row in 0..batch.num_rows() {
                let key = keys_encoded.row(row).owned();
                if record_kinds.is_some_and(|kinds| kinds.value(row) == 1) {
                    aggregator
                        .slice_timers
                        .entry(ends.value(row))
                        .or_default()
                        .insert(key, -1);
                    continue;
                }
                let mut column = 2 + arity + usize::from(record_kinds.is_some());
                for (i, accumulator) in aggregator
                    .accumulators(starts.value(row), ends.value(row), key)
                    .iter_mut()
                    .enumerate()
                {
                    let count = field_counts[i];
                    let state: Vec<ArrayRef> = (column..column + count)
                        .map(|c| batch.column(c).slice(row, 1))
                        .collect();
                    restore_accumulator_state(accumulator, &state)
                        .expect("failed to restore window");
                    column += count;
                }
            }
        }
        aggregator
    }

    pub(crate) fn restore_partitions(
        window_millis: i64,
        slide_millis: i64,
        cumulative: bool,
        value_types: Vec<i64>,
        kinds: Vec<i64>,
        snapshots: &[Vec<u8>],
    ) -> Self {
        let mut batches = Vec::new();
        let mut watermark = i64::MIN;
        for bytes in snapshots {
            for batch in read_ipc_if_present(bytes) {
                if let Some(current) = batch.schema().metadata().get("current_watermark") {
                    watermark = watermark.max(current.parse().expect("watermark"));
                }
                batches.push(batch);
            }
        }
        if batches.is_empty() {
            return TumblingAggregator::new(
                window_millis,
                slide_millis,
                cumulative,
                value_types,
                kinds,
            );
        }
        let schema = batches[0].schema();
        let offset = schema.metadata().get("assignment_offset_millis");
        let window_offset = schema.metadata().get("window_offset_millis");
        let final_windows = schema.metadata().get("final_windows");
        assert!(
            batches.iter().all(
                |batch| batch.schema().metadata().get("assignment_offset_millis") == offset
                    && batch.schema().metadata().get("window_offset_millis") == window_offset
                    && batch.schema().metadata().get("final_windows") == final_windows
            ),
            "window snapshot assignment grids differ"
        );
        let combined =
            concat_batches(&schema, batches.iter()).expect("merge window raw partitions");
        let mut restored = TumblingAggregator::restore(
            window_millis,
            slide_millis,
            cumulative,
            value_types,
            kinds,
            &write_ipc(&combined),
        );
        restored.current_watermark = watermark;
        restored
    }
}

state_bytes_getter!(
    Java_tech_streamfusion_Native_tumblingAggregatorStateBytes,
    TumblingAggregator
);

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_tumblingAggregatorLateDrops<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |_env| {
        let aggregator = unsafe { &*(handle as *const TumblingAggregator) };
        aggregator.late_drops as jlong
    })
}

/// Runs a batch through the stateless windowing table function, exporting the fanned-out batch with
/// window_start/window_end/window_time appended. Stateless, so there is no handle to create or close.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_assignWindows<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    in_array_address: jlong,
    in_schema_address: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
    time_col: jint,
    window_millis: jlong,
    slide_millis: jlong,
    cumulative: jboolean,
    proctime: jboolean,
    proctime_now_millis: jlong,
    boundary_offset_millis: jlong,
    grid_offset_millis: jlong,
) {
    crate::bridge::jni_guard(env, move |env| {
        // Release the imported JVM buffers before installing a pending Java exception.
        let result = {
            let batch = import_record_batch(in_array_address, in_schema_address);
            assign_windows_with_calendar(
                &batch,
                time_col as usize,
                window_millis,
                slide_millis,
                cumulative != 0,
                (proctime != 0).then_some(proctime_now_millis),
                &streamfusion_bridge::timestamp::timestamp_type(),
                boundary_offset_millis,
                grid_offset_millis,
                None,
            )
        };
        match result {
            Ok(result) => export_record_batch(result, out_array_address, out_schema_address),
            Err(error) => {
                let _ = env.throw_new("tech/streamfusion/NativeException", error.to_string());
            }
        }
    })
}

/// Regional TVF assignment preserves payload instants while appending local bounds.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_assignCalendarWindows<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    in_array_address: jlong,
    in_schema_address: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
    time_col: jint,
    window_millis: jlong,
    slide_millis: jlong,
    cumulative: jboolean,
    proctime: jboolean,
    proctime_now_millis: jlong,
    grid_offset_millis: jlong,
    callback: jni::objects::JObject<'local>,
) {
    crate::bridge::jni_guard(env, move |env| {
        let calendar = WindowCalendar::new(
            env.new_global_ref(callback)
                .expect("TVF calendar reference"),
        );
        let result = {
            let batch = import_record_batch(in_array_address, in_schema_address);
            assign_windows_with_calendar(
                &batch,
                time_col as usize,
                window_millis,
                slide_millis,
                cumulative != 0,
                (proctime != 0).then_some(proctime_now_millis),
                &streamfusion_bridge::timestamp::timestamp_type(),
                0,
                grid_offset_millis,
                Some(&calendar),
            )
        };
        match result {
            Ok(batch) => export_record_batch(batch, out_array_address, out_schema_address),
            Err(error) => {
                let _ = env.throw_new("tech/streamfusion/NativeException", error.to_string());
            }
        }
    })
}

/// Runs an event-time tumbling-window sum over a batch from the JVM: rows are bucketed by the start
/// of the `window_millis`-wide window their `ts` falls in, and `value` is summed per bucket. This
/// is the first aggregating operator and the core of the initial target envelope.
///
/// The window assignment and grouped aggregation run as a DataFusion plan on the shared runtime,
/// and the per-window result batch is exported back. Aggregation across batch boundaries, where the
/// operator must hold partial windows until a watermark closes them, is a later step.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_tumblingSum<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    in_array_address: jlong,
    in_schema_address: jlong,
    window_millis: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| {
        let ffi_array = unsafe {
            std::ptr::replace(
                in_array_address as *mut FFI_ArrowArray,
                FFI_ArrowArray::empty(),
            )
        };
        let ffi_schema = unsafe {
            std::ptr::replace(
                in_schema_address as *mut FFI_ArrowSchema,
                FFI_ArrowSchema::empty(),
            )
        };

        let data = unsafe { import_array_data(ffi_array, &ffi_schema) }
            .expect("failed to import Arrow batch");
        let batch = RecordBatch::from(StructArray::from(data));

        let window = format!("ts - (ts % {window_millis})");
        let query = format!(
            "SELECT {window} AS window_start, SUM(value) AS total \
             FROM events GROUP BY {window} ORDER BY window_start"
        );

        let result = runtime().block_on(async move {
            let ctx = SessionContext::new();
            ctx.register_batch("events", batch)
                .expect("failed to register batch");
            let frame = ctx.sql(&query).await.expect("failed to plan aggregation");
            let mut stream = frame
                .execute_stream()
                .await
                .expect("failed to execute plan");
            let schema = stream.schema();
            let mut batches = Vec::new();
            while let Some(batch) = stream.next().await {
                batches.push(batch.expect("failed to pull batch"));
            }
            concat_batches(&schema, &batches).expect("failed to assemble result")
        });

        let out_data = StructArray::from(result).to_data();
        let out_array = FFI_ArrowArray::new(&out_data);
        let out_schema =
            FFI_ArrowSchema::try_from(out_data.data_type()).expect("failed to export Arrow schema");
        unsafe {
            std::ptr::write(out_array_address as *mut FFI_ArrowArray, out_array);
            std::ptr::write(out_schema_address as *mut FFI_ArrowSchema, out_schema);
        }
    })
}

/// Creates a stateful tumbling-window aggregator and returns an opaque handle to it. The handle
/// owns native state that lives across calls; the JVM must release it with the matching close.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_createTumblingAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    window_millis: jlong,
    slide_millis: jlong,
    value_types: JIntArray<'local>,
    aggregate_kinds: JIntArray<'local>,
    memory_budget_bytes: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let kinds = read_int_array(&env, &aggregate_kinds);
        let value_types = read_int_array(&env, &value_types);
        let aggregator =
            TumblingAggregator::new(window_millis, slide_millis, false, value_types, kinds)
                .with_memory_budget(memory_budget_bytes);
        boxed_or_throw(&mut env, aggregator)
    })
}

/// Creates a stateful cumulative-window aggregator (nested windows of `step` up to `max_size`) and
/// returns an opaque handle. It shares the aligned-window engine and every other call (update,
/// flush, snapshot, close) with the tumbling handle; only the window assignment differs.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_createCumulativeAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    max_size_millis: jlong,
    step_millis: jlong,
    value_types: JIntArray<'local>,
    aggregate_kinds: JIntArray<'local>,
    memory_budget_bytes: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let kinds = read_int_array(&env, &aggregate_kinds);
        let value_types = read_int_array(&env, &value_types);
        let aggregator =
            TumblingAggregator::new(max_size_millis, step_millis, true, value_types, kinds)
                .with_memory_budget(memory_budget_bytes);
        boxed_or_throw(&mut env, aggregator)
    })
}

/// Folds a batch from the JVM into the aggregator's open windows. Produces no output; results are
/// emitted later when a watermark closes windows.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_updateTumblingAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    in_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut TumblingAggregator) };
        // The batch must drop before a throw: its release callback upcalls into the JVM (the C Data
        // producer side), which cannot run with this thread's exception pending.
        let result = {
            let batch = import_record_batch(in_array_address, in_schema_address);
            aggregator.update(&batch)
        };
        if let Err(e) = result {
            throw_memory_limit(&mut env, &e.to_string());
        }
    })
}

/// Local slice accumulation defers late-data admission to the final window merge.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_updateLocalTumblingAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    in_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut TumblingAggregator) };
        // Release imported Arrow buffers before raising a JVM exception, as in the final update.
        let result = {
            let batch = import_record_batch(in_array_address, in_schema_address);
            aggregator.update_local(&batch)
        };
        if let Err(e) = result {
            throw_memory_limit(&mut env, &e.to_string());
        }
    })
}

/// Window-attached local half: folds a batch whose rows carry explicit `window_start`/`window_end`
/// columns (an upstream window aggregate's output being re-aggregated per window — Nexmark q5).
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_updateAttachedTumblingAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    in_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut TumblingAggregator) };
        // See updateTumblingAggregator: the batch's JVM release upcall must precede any throw.
        let result = {
            let batch = import_record_batch(in_array_address, in_schema_address);
            aggregator.update_attached(&batch)
        };
        if let Err(e) = result {
            throw_memory_limit(&mut env, &e.to_string());
        }
    })
}

/// Final attached-bound aggregation preserves the owning operator's late-data cutoff.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_updateAttachedFinalWindowAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    in_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut TumblingAggregator) };
        let result = {
            let batch = import_record_batch(in_array_address, in_schema_address);
            aggregator.update_attached_final(&batch)
        };
        if let Err(e) = result {
            throw_memory_limit(&mut env, &e.to_string());
        }
    })
}

/// Emits the windows the given watermark has closed as a batch and drops them from state.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_setFixedWindowCalendar<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    callback: jni::objects::JObject<'local>,
) {
    crate::bridge::jni_guard(env, move |env| {
        let aggregator = unsafe { &mut *(handle as *mut TumblingAggregator) };
        aggregator.set_calendar(
            env.new_global_ref(callback)
                .expect("fixed calendar reference"),
        );
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_fixedWindowNextTimerDeadline<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |_env| unsafe {
        (*(handle as *mut TumblingAggregator)).next_timer_deadline
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_flushTumblingAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    watermark_millis: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut TumblingAggregator) };
        // Fallible in persistent-state mode (the firing reads the committed table).
        match aggregator.flush(watermark_millis) {
            Ok(result) => export_record_batch(result, out_array_address, out_schema_address),
            Err(e) => throw_memory_limit(&mut env, &e.to_string()),
        }
    })
}

/// Local two-phase half: merges a batch of partials `[key, partial, slice_end]` into the windows.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_updatePartialTumblingAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    in_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut TumblingAggregator) };
        // See updateTumblingAggregator: the batch's JVM release upcall must precede any throw.
        let result = {
            let batch = import_record_batch(in_array_address, in_schema_address);
            aggregator.update_partial(&batch)
        };
        if let Err(e) = result {
            throw_memory_limit(&mut env, &e.to_string());
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_localWindowBufferReady<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    watermark: jlong,
) -> jboolean {
    crate::bridge::jni_guard(env, move |_env| {
        let aggregator = unsafe { &*(handle as *const TumblingAggregator) };
        jboolean::from(aggregator.local_buffer_ready(watermark))
    })
}

/// Local two-phase half: emits the partial state of the windows the watermark has closed.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_flushPartialTumblingAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    watermark_millis: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| {
        let aggregator = unsafe { &mut *(handle as *mut TumblingAggregator) };
        let result = aggregator.flush_partial(watermark_millis);
        export_record_batch(result, out_array_address, out_schema_address);
    })
}

/// Local two-phase half: emits every open window's partial state at a barrier, watermark untouched.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_drainPartialTumblingAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| {
        let aggregator = unsafe { &mut *(handle as *mut TumblingAggregator) };
        let result = aggregator.drain_partial();
        export_record_batch(result, out_array_address, out_schema_address);
    })
}

/// Releases the aggregator and its native state.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_closeTumblingAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| unsafe {
        drop(from_handle::<TumblingAggregator>(handle));
    })
}

/// Serializes the aggregator's open windows so the JVM can store them in a checkpoint.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_snapshotTumblingAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jbyteArray {
    crate::bridge::jni_guard(env, move |env| {
        let aggregator = unsafe { &mut *(handle as *mut TumblingAggregator) };
        env.byte_array_from_slice(&aggregator.snapshot())
            .expect("failed to allocate snapshot array")
            .into_raw()
    })
}

/// Rebuilds an aggregator from a snapshot taken by a prior run and returns a fresh handle.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_restoreTumblingAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    window_millis: jlong,
    slide_millis: jlong,
    value_types: JIntArray<'local>,
    aggregate_kinds: JIntArray<'local>,
    snapshot: JByteArray<'local>,
    memory_budget_bytes: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let kinds = read_int_array(&env, &aggregate_kinds);
        let value_types = read_int_array(&env, &value_types);
        let bytes = env
            .convert_byte_array(&snapshot)
            .expect("failed to read snapshot");
        let aggregator = TumblingAggregator::restore(
            window_millis,
            slide_millis,
            false,
            value_types,
            kinds,
            &bytes,
        )
        .with_memory_budget(memory_budget_bytes);
        boxed_or_throw(&mut env, aggregator)
    })
}

/// Rebuilds a cumulative-window aggregator from a snapshot taken by a prior run.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_restoreCumulativeAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    max_size_millis: jlong,
    step_millis: jlong,
    value_types: JIntArray<'local>,
    aggregate_kinds: JIntArray<'local>,
    snapshot: JByteArray<'local>,
    memory_budget_bytes: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let kinds = read_int_array(&env, &aggregate_kinds);
        let value_types = read_int_array(&env, &value_types);
        let bytes = env
            .convert_byte_array(&snapshot)
            .expect("failed to read snapshot");
        let aggregator = TumblingAggregator::restore(
            max_size_millis,
            step_millis,
            true,
            value_types,
            kinds,
            &bytes,
        )
        .with_memory_budget(memory_budget_bytes);
        boxed_or_throw(&mut env, aggregator)
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_snapshotTumblingAggregatorPartitions<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    max_parallelism: jint,
    timestamp_precisions: JIntArray<'local>,
) -> jni::sys::jobjectArray {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut TumblingAggregator) };
        let precisions = read_i32_array(&env, &timestamp_precisions);
        keyed_state_partition_array(
            &mut env,
            aggregator.snapshot_partitions(max_parallelism as usize, &precisions),
            "fixed-window",
        )
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_restoreTumblingAggregatorPartitions<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    window_millis: jlong,
    slide_millis: jlong,
    cumulative: jboolean,
    value_types: JIntArray<'local>,
    aggregate_kinds: JIntArray<'local>,
    snapshots: JObjectArray<'local>,
    memory_budget_bytes: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let kinds = read_int_array(&env, &aggregate_kinds);
        let value_types = read_int_array(&env, &value_types);
        let count = env
            .get_array_length(&snapshots)
            .expect("read window raw partition count");
        let mut restored = Vec::with_capacity(count as usize);
        for index in 0..count {
            let bytes = JByteArray::from(
                env.get_object_array_element(&snapshots, index)
                    .expect("read window raw partition"),
            );
            restored.push(
                env.convert_byte_array(&bytes)
                    .expect("read window raw partition bytes"),
            );
        }
        let aggregator = TumblingAggregator::restore_partitions(
            window_millis,
            slide_millis,
            cumulative != 0,
            value_types,
            kinds,
            &restored,
        )
        .with_memory_budget(memory_budget_bytes);
        boxed_or_throw(&mut env, aggregator)
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_setFixedWindowAssignmentOffset<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    offset_millis: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| {
        let aggregator = unsafe { &mut *(handle as *mut TumblingAggregator) };
        aggregator.set_assignment_offset(offset_millis);
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_setFixedWindowOffset<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    offset_millis: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| {
        let aggregator = unsafe { &mut *(handle as *mut TumblingAggregator) };
        aggregator.set_window_offset(offset_millis);
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_setFixedWindowFinalWindows<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    enabled: jboolean,
) {
    crate::bridge::jni_guard(env, move |_env| {
        let aggregator = unsafe { &mut *(handle as *mut TumblingAggregator) };
        aggregator.set_final_windows(enabled != 0);
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_flushTumblingAggregatorBatches<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    watermark: jlong,
    receiver: jni::objects::JObject<'local>,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut TumblingAggregator) };
        if let Err(error) = aggregator.flush_to(watermark, &mut |batch| {
            emit_record_batch(&mut env, &receiver, batch)
        }) {
            throw_memory_limit(&mut env, &error.to_string());
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_drainPartialTumblingAggregatorBatches<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    receiver: jni::objects::JObject<'local>,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut TumblingAggregator) };
        if let Err(error) =
            aggregator.drain_partial_to(&mut |batch| emit_record_batch(&mut env, &receiver, batch))
        {
            throw_memory_limit(&mut env, &error.to_string());
        }
    })
}
