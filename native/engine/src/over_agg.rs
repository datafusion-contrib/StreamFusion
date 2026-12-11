use crate::aggregates::LagValue;
use crate::*;

/// The original negative codes encode a bounded offset and optional default column.
const EXTENDED_LAG_END: i64 = -(1 << 30);
const LAG_COLUMN_LIMIT: i64 = 1 << 15;

pub(crate) struct LagArguments {
    pub(crate) offset: Option<usize>,
    offset_column: Option<usize>,
    pub(crate) default_column: Option<usize>,
}

pub(crate) fn lag_arguments(kind: i64) -> Option<LagArguments> {
    (kind < 0).then(|| {
        if kind < EXTENDED_LAG_END {
            let encoded = kind - i64::from(i32::MIN);
            LagArguments {
                offset: None,
                offset_column: Some((encoded / LAG_COLUMN_LIMIT) as usize),
                default_column: usize::try_from(encoded % LAG_COLUMN_LIMIT - 1).ok(),
            }
        } else {
            let encoded = -1 - kind;
            LagArguments {
                offset: Some((encoded % 65) as usize),
                offset_column: None,
                default_column: usize::try_from(encoded / 65 - 1).ok(),
            }
        }
    })
}

mod canonical;
mod cleanup;
mod event_cleanup;
mod event_polling;
#[cfg(feature = "rocksdb-state")]
mod metadata_updates;
use event_cleanup::EVENT_CLEANUP_ARMED;
mod proc_rows;
mod range_flush;
mod range_timers;
use proc_rows::{ProcRowsState, PROC_ROW_CLOCK};
use range_timers::RangeTimers;
mod distinct_ttl;
mod frame_inputs;
pub(crate) use frame_inputs::FrameInput;
use frame_inputs::FRAME_INPUT_COLUMN;
mod pending;

mod range_order;
mod string_first_last;
use range_order::HeapRangeOrder;
mod string_extreme;
mod string_views;
use string_views::StringView;

#[cfg(test)]
mod bounded_arithmetic_tests;
#[cfg(test)]
mod event_rows_tests;
#[cfg(test)]
mod tests;

#[cfg(test)]
fn legacy_frame_fixture(name: &str) -> Vec<u8> {
    use base64::Engine;
    let fixtures: serde_json::Value =
        serde_json::from_str(include_str!("over_agg/legacy_frame_fixtures.json")).unwrap();
    assert_eq!(
        fixtures["writer_commit"],
        "0dd7e98bf246cd2c1e31dfdd438b085111b57473"
    );
    base64::engine::general_purpose::STANDARD
        .decode(
            fixtures["fixtures"][name]
                .as_str()
                .expect("historical OVER fixture"),
        )
        .unwrap()
}

struct HeapSnapshotProbe {
    object: jni::objects::GlobalRef,
    max_parallelism: usize,
}

impl HeapSnapshotProbe {
    fn call(&self, key_group: i32, key: &[u8], clear: bool, values: bool) -> bool {
        use jni::objects::JValue;
        use streamfusion_bridge::bridge::{JavaException, JVM};
        let mut env = JVM
            .get()
            .expect("OVER heap probe JVM")
            .attach_current_thread()
            .expect("OVER heap probe thread");
        let result = env
            .with_local_frame(
                4,
                |env| -> jni::errors::Result<Result<bool, JavaException>> {
                    let bytes = env.byte_array_from_slice(key)?;
                    let args = [JValue::Int(key_group), JValue::Object(&bytes)];
                    let called = env.call_method(
                        self.object.as_obj(),
                        if clear {
                            "clear"
                        } else if values {
                            "touchValues"
                        } else {
                            "touch"
                        },
                        if clear { "(I[B)V" } else { "(I[B)Z" },
                        &args,
                    );
                    if matches!(called, Err(jni::errors::Error::JavaException)) {
                        let throwable = env.exception_occurred()?;
                        env.exception_clear()?;
                        return Ok(Err(JavaException(env.new_global_ref(throwable)?)));
                    }
                    Ok(Ok(if clear {
                        called?;
                        false
                    } else {
                        called?.z()?
                    }))
                },
            )
            .expect("OVER heap copy probe");
        result.unwrap_or_else(|error| std::panic::resume_unwind(Box::new(error)))
    }
}

enum OverResultColumn {
    Scalars(Vec<ScalarValue>),
    Strings {
        values: Vec<Option<Arc<str>>>,
        caches: Vec<Option<Arc<[u16]>>>,
    },
    Timestamps(Vec<Option<streamfusion_bridge::timestamp::TimestampValue>>),
}

impl OverResultColumn {
    fn new(ty: &DataType, rows: usize) -> Self {
        if streamfusion_bridge::timestamp::is_timestamp(ty) {
            Self::Timestamps(vec![None; rows])
        } else if *ty == DataType::Utf8 {
            Self::Strings {
                values: vec![None; rows],
                caches: vec![None; rows],
            }
        } else {
            Self::Scalars(vec![ScalarValue::Null; rows])
        }
    }

    fn set(&mut self, row: usize, state: &OverAggState) {
        match self {
            Self::Scalars(values) => values[row] = state.emit(),
            Self::Strings { values, caches } => {
                (values[row], caches[row]) = match &state.agg {
                    RunningAgg::OverStringValue {
                        value, java_utf16, ..
                    } => (value.clone(), java_utf16.clone()),
                    RunningAgg::OverLag(lag) => lag.text(),
                    _ => unreachable!("string OVER result accumulator"),
                };
            }
            Self::Timestamps(values) => {
                values[row] = match &state.agg {
                    RunningAgg::OverTimestampValue { value, .. } => *value,
                    RunningAgg::OverLag(lag) => lag.timestamp(),
                    _ => unreachable!("timestamp OVER result accumulator"),
                };
            }
        }
    }

    fn set_string_view(&mut self, row: usize, state: &StringView) {
        let Self::Strings { values, caches } = self else {
            unreachable!("STRING view output")
        };
        values[row] = state.selected().map(|value| value.text.clone());
        caches[row] = state.selected().and_then(|value| value.cache.clone());
    }

    fn cache_array(&self, enabled: bool) -> Option<ArrayRef> {
        match self {
            Self::Strings { caches, .. } if enabled || caches.iter().any(Option::is_some) => Some(
                string_cache_array(caches.iter().map(|value| value.as_deref())),
            ),
            _ => None,
        }
    }

    fn finish(self, ty: &DataType) -> ArrayRef {
        match self {
            Self::Scalars(values) => scalars_to_array(values, ty),
            Self::Strings { values, .. } => {
                Arc::new(StringArray::from_iter(values.iter().map(|v| v.as_deref())))
            }
            Self::Timestamps(values) => {
                Arc::new(streamfusion_bridge::timestamp::timestamp_array(values))
            }
        }
    }
}

enum OverValueColumn<'a> {
    Primitive(ValueColumn<'a>),
    Text(&'a StringArray, Option<JavaStringCacheColumn<'a>>),
}

impl OverValueColumn<'_> {
    fn at(&self, row: usize) -> Option<Num> {
        match self {
            Self::Primitive(column) => column.at(row),
            Self::Text(..) => None,
        }
    }

    fn text(&self, row: usize) -> Option<&str> {
        match self {
            Self::Text(column, _) => (!column.is_null(row)).then(|| column.value(row)),
            Self::Primitive(_) => None,
        }
    }

    fn java_cache(&self, row: usize) -> Option<&[u16]> {
        match self {
            Self::Text(_, Some(cache)) => cache.value(row),
            _ => None,
        }
    }

    fn lag_value(&self, row: usize) -> Option<LagValue> {
        match self {
            Self::Primitive(column) => column.at(row).map(LagValue::Number),
            Self::Text(..) => self.text(row).map(|text| LagValue::Text {
                text: Arc::from(text),
                cache: self.java_cache(row).map(Arc::from),
            }),
        }
    }

    fn fold(
        &self,
        row: usize,
        state: &mut OverAggState,
        default: Option<&OverValueColumn<'_>>,
        offset: Option<&Int32Array>,
    ) {
        if let RunningAgg::OverLag(lag) = &mut state.agg {
            let input = self.lag_value(row);
            let default = || default.and_then(|column| column.lag_value(row));
            if let Some(offset) = offset {
                lag.advance_variable(input, lag_offset(offset, row), default);
            } else {
                lag.advance(input, default);
            }
        } else if let Some(text) = self.text(row) {
            let cache = match self {
                Self::Text(_, Some(cache)) => cache.value(row),
                _ => None,
            };
            if cache.is_some() {
                state.fold_cached_text(text, cache);
            } else {
                state.fold_text(text);
            }
        } else if let Some(value) = self.at(row) {
            state.fold(value);
        }
    }
}

fn lag_offset(column: &Int32Array, row: usize) -> usize {
    use streamfusion_bridge::FlinkException;
    if column.is_null(row) {
        std::panic::resume_unwind(Box::new(FlinkException::null_pointer(
            "LAG offset is NULL".into(),
        )));
    }
    let offset = column.value(row);
    if offset < 0 {
        std::panic::resume_unwind(Box::new(FlinkException::table(format!(
            "Offset({offset}) should be positive."
        ))));
    }
    if offset == i32::MAX {
        std::panic::resume_unwind(Box::new(FlinkException::no_such_element()));
    }
    offset as usize
}

/// Downcasts a projected OVER value column (`value{a}`) to its typed per-row reader.
fn over_value_column<'a>(
    column: &'a ArrayRef,
    value_type: &DataType,
    kind: i64,
) -> OverValueColumn<'a> {
    if kind == 3 {
        return OverValueColumn::Primitive(ValueColumn::NullOnly(column));
    }
    // Constant NULL arguments retain their declared Arrow type, including non-numeric types.
    if matches!(column.data_type(), DataType::Null) || column.null_count() == column.len() {
        return OverValueColumn::Primitive(ValueColumn::NullOnly(column));
    }
    if *value_type == DataType::Utf8 {
        return OverValueColumn::Text(
            column.as_any().downcast_ref().expect("string OVER value"),
            None,
        );
    }
    OverValueColumn::Primitive(match value_type {
        DataType::Int64 => ValueColumn::I64(column.as_any().downcast_ref().expect("int64 value")),
        DataType::Int32 => ValueColumn::I32(column.as_any().downcast_ref().expect("int32 value")),
        DataType::Int16 => ValueColumn::I16(column.as_any().downcast_ref().expect("int16 value")),
        DataType::Int8 => ValueColumn::I8(column.as_any().downcast_ref().expect("int8 value")),
        DataType::Date32 => {
            ValueColumn::Date(column.as_any().downcast_ref().expect("date OVER value"))
        }
        DataType::Time32(arrow::datatypes::TimeUnit::Millisecond) => {
            ValueColumn::Time(column.as_any().downcast_ref().expect("time OVER value"))
        }
        DataType::Boolean => {
            ValueColumn::Boolean(column.as_any().downcast_ref().expect("boolean OVER value"))
        }
        DataType::Float64 => {
            ValueColumn::F64(column.as_any().downcast_ref().expect("float64 value"))
        }
        DataType::Float32 => {
            ValueColumn::F32(column.as_any().downcast_ref().expect("float32 value"))
        }
        DataType::Decimal128(_, _) => {
            ValueColumn::Decimal128(column.as_any().downcast_ref().expect("decimal value"))
        }
        ty if streamfusion_bridge::timestamp::is_timestamp(ty) => ValueColumn::Timestamp(
            streamfusion_bridge::timestamp::TimestampColumn::try_new(column.as_ref())
                .expect("OVER timestamp column"),
        ),
        other => panic!("unsupported OVER value type: {other:?}"),
    })
}

fn over_buffer_scalar(value_type: &DataType, kind: i64, value: Option<Num>) -> ScalarValue {
    if value.is_none() {
        return null_scalar(value_type);
    }
    if kind == 3 {
        // COUNT retains membership, not the original value. Keep the declared frame-column
        // type so memory snapshots and persistent frame rows share their existing codec.
        return ScalarValue::new_default(value_type).expect("COUNT frame membership");
    }
    num_to_scalar(value_type, value)
}

fn over_buffer_value(kind: i64, scalar: &ScalarValue) -> Option<Num> {
    if scalar.is_null() {
        None
    } else if kind == 3 {
        Some(Num::I64(0))
    } else {
        num_from_scalar(scalar)
    }
}

#[derive(Clone)]
pub(crate) struct OverAggState {
    agg: RunningAgg,
    retracting_sum: bool,
    non_null: i64,
    distinct: Option<DistinctSet>,
    distinct_null: bool,
    distinct_payload_bytes: usize,
    value_type: DataType,
}

impl OverAggState {
    pub(crate) fn new(kind: i64, value_type: &DataType) -> Self {
        let distinct = kind >= 100;
        Self {
            agg: RunningAgg::new_over(if distinct { kind - 100 } else { kind }, value_type),
            retracting_sum: false,
            non_null: 0,
            distinct: distinct.then(|| DistinctSet::new(value_type)),
            distinct_null: false,
            distinct_payload_bytes: 0,
            value_type: value_type.clone(),
        }
    }

    fn bounded(kind: i64, value_type: &DataType) -> Self {
        let mut state = Self::new(kind, value_type);
        if kind % 100 == 0 && matches!(value_type, DataType::Decimal128(_, _)) {
            state.agg = RunningAgg::new(crate::aggregates::RETRACTING_DECIMAL_SUM, value_type);
        }
        state.retracting_sum = matches!(
            state.agg,
            RunningAgg::SumI8(_)
                | RunningAgg::SumI16(_)
                | RunningAgg::SumI32(_)
                | RunningAgg::SumI64(_)
                | RunningAgg::SumF32(_)
                | RunningAgg::SumF64(_)
        );
        state
    }

    fn fold(&mut self, value: Num) {
        if let Some(seen) = &mut self.distinct {
            let fresh = match value {
                Num::Timestamp(value) => seen.add_timestamp(value),
                value => seen.add_scalar(num_to_scalar(&self.value_type, Some(value))),
            };
            if !fresh {
                return;
            }
        }
        self.agg.fold(value);
        if self.has_count_state() {
            self.non_null = self.non_null.wrapping_add(1);
        }
    }

    fn fold_text(&mut self, candidate: &str) {
        self.fold_cached_text(candidate, None);
    }

    pub(crate) fn fold_cached_text(&mut self, candidate: &str, cache: Option<&[u16]>) {
        self.fold_text_with(candidate, cache, || {
            (Arc::from(candidate), cache.map(Arc::from))
        });
    }

    fn fold_shared_text(&mut self, candidate: &Arc<str>) {
        self.fold_shared_cached_text(candidate, None);
    }

    fn fold_shared_cached_text(&mut self, candidate: &Arc<str>, cache: Option<&Arc<[u16]>>) {
        self.fold_text_with(candidate, cache.map(|units| units.as_ref()), || {
            (candidate.clone(), cache.cloned())
        });
    }

    fn fold_text_with(
        &mut self,
        candidate: &str,
        cache: Option<&[u16]>,
        retain: impl FnOnce() -> (Arc<str>, Option<Arc<[u16]>>),
    ) {
        if let Some(seen) = &mut self.distinct {
            assert!(
                matches!(self.agg, RunningAgg::Count(_)),
                "text DISTINCT OVER count"
            );
            if seen.change_string(candidate, false, 1) {
                self.distinct_payload_bytes += candidate.len();
                self.agg.fold(Num::I64(0));
            }
            return;
        }
        let RunningAgg::OverStringValue {
            value,
            java_utf16,
            kind,
        } = &mut self.agg
        else {
            unreachable!("string OVER accumulator");
        };
        assert!(self.distinct.is_none(), "string DISTINCT OVER admission");
        if value.as_deref().is_none_or(|current| match *kind {
            1 | 2 => {
                let order = match (cache, java_utf16.as_deref()) {
                    (Some(candidate), Some(current)) => candidate.cmp(current),
                    _ => candidate.cmp(current),
                };
                if *kind == 1 {
                    order.is_lt()
                } else {
                    order.is_gt()
                }
            }
            5 => false,
            6 => true,
            _ => unreachable!("string value aggregate kind"),
        }) {
            let (text, units) = retain();
            *value = Some(text);
            *java_utf16 = units;
        }
    }

    fn text_bytes(&self) -> usize {
        match &self.agg {
            RunningAgg::OverStringValue {
                value: Some(value),
                java_utf16,
                ..
            } => {
                value.len()
                    + 2 * std::mem::size_of::<usize>()
                    + java_utf16.as_ref().map_or(0, |units| {
                        units.len() * std::mem::size_of::<u16>() + 2 * std::mem::size_of::<usize>()
                    })
            }
            _ => 0,
        }
    }

    fn heap_bytes(&self) -> usize {
        let lag = match &self.agg {
            RunningAgg::OverLag(lag) => lag.heap_bytes(),
            _ => 0,
        };
        lag + self.text_bytes()
            + self
                .distinct
                .as_ref()
                .map_or(0, DistinctSet::capacity_bytes)
            + self.distinct_payload_bytes
    }

    fn remember_distinct(&mut self, value: ScalarValue) {
        if value.is_null() {
            self.distinct_null = true;
            return;
        }
        let payload = match &value {
            ScalarValue::Utf8(Some(text)) => text.len(),
            _ => 0,
        };
        if self
            .distinct
            .as_mut()
            .expect("distinct state")
            .add_scalar(value)
        {
            self.distinct_payload_bytes += payload;
        }
    }

    fn retract(&mut self, value: Num) {
        if let Some(seen) = &mut self.distinct {
            if !seen.remove_scalar(&num_to_scalar(&self.value_type, Some(value))) {
                return;
            }
        }
        self.agg.retract(value);
        if self.has_count_state() {
            self.non_null = self.non_null.wrapping_sub(1);
        }
    }

    pub(crate) fn emit(&self) -> ScalarValue {
        if self.has_count_state() {
            emit_running(&self.agg, self.non_null, &self.result_type())
        } else {
            self.agg.emit()
        }
    }

    fn result_type(&self) -> DataType {
        self.agg.result_type()
    }

    fn has_count_state(&self) -> bool {
        self.retracting_sum
            || matches!(
                self.agg,
                RunningAgg::AvgInt { .. }
                    | RunningAgg::AvgFloat { .. }
                    | RunningAgg::AvgDecimal { .. }
                    | RunningAgg::SumDecimal { .. }
            )
    }

    fn state_types(&self) -> Vec<DataType> {
        if let RunningAgg::OverLag(lag) = &self.agg {
            return lag.state_types();
        }
        let mut types = vec![self.agg.state_type()];
        if self.has_count_state() {
            types.push(DataType::Int64);
        }
        types
    }

    fn state(&self) -> Vec<ScalarValue> {
        if let RunningAgg::OverLag(lag) = &self.agg {
            return lag.snapshot();
        }
        let mut values = vec![self.agg.emit()];
        if self.has_count_state() {
            values.push(ScalarValue::Int64(Some(self.non_null)));
        }
        values
    }

    fn restore_state(&mut self, scalars: &[ScalarValue]) {
        if let RunningAgg::OverLag(lag) = &mut self.agg {
            lag.restore(scalars);
            return;
        }
        self.agg.restore_value(&scalars[0]);
        if self.has_count_state() {
            let ScalarValue::Int64(Some(count)) = scalars[1] else {
                panic!("OVER non-null count state");
            };
            self.non_null = count;
        }
    }

    fn distinct_values(&self) -> Vec<ScalarValue> {
        let mut values: Vec<ScalarValue> = self
            .distinct
            .as_ref()
            .map(|seen| {
                seen.scalar_entries()
                    .into_iter()
                    .map(|(value, _)| value)
                    .collect()
            })
            .unwrap_or_default();
        if self.distinct_null {
            values.push(ScalarValue::try_from(&self.value_type).expect("typed DISTINCT NULL"));
        }
        values
    }
}

pub(crate) struct OverAggregator {
    rows_frame: bool,
    kinds: Vec<i64>,
    /// One value type per aggregate (aggregates may read different value columns of different types).
    value_types: Vec<DataType>,
    // Keyed by arrow-row bytes, probed borrowed (see the group aggregate): a row whose partition
    // already exists — the steady state — allocates nothing; the key is copied on first touch only.
    keys: HashMap<ByteKey, Vec<OverAggState>>,
    key_converter: Option<RowConverter>,
    key_types: Vec<DataType>,
    // Managed-memory accounting includes each owned string winner beside fixed per-key state.
    track: bool,
    bytes: usize,
}

impl OverAggregator {
    fn state_types(&self) -> Vec<DataType> {
        self.kinds
            .iter()
            .zip(&self.value_types)
            .flat_map(|(&kind, value_type)| OverAggState::new(kind, value_type).state_types())
            .collect()
    }

    pub(crate) fn new(value_types: Vec<i64>, kinds: Vec<i64>) -> Self {
        OverAggregator {
            rows_frame: false,
            value_types: value_types
                .iter()
                .map(|&code| value_data_type(code))
                .collect(),
            kinds,
            keys: HashMap::default(),
            key_converter: None,
            key_types: Vec::new(),
            track: false,
            bytes: 0,
        }
    }

    fn with_rows_frame(mut self, rows_frame: bool) -> Self {
        self.rows_frame = rows_frame;
        self
    }

    /// One key's state footprint, including selected values and DISTINCT membership.
    fn key_state_bytes(&self, key: &[u8]) -> usize {
        byte_key_bytes(key)
            + self.kinds.len() * std::mem::size_of::<OverAggState>()
            + self.keys.get(key).map_or(0, |states| {
                states.iter().map(OverAggState::heap_bytes).sum::<usize>()
            })
    }

    fn recompute_bytes(&mut self) {
        self.bytes = self
            .keys
            .keys()
            .map(|key| self.key_state_bytes(&key.0))
            .sum();
    }

    /// The running aggregate state for a key, created (copying the key bytes) on first touch.
    fn states(&mut self, key: &[u8]) -> &mut Vec<OverAggState> {
        if !self.keys.contains_key(key) {
            let fresh: Vec<OverAggState> = self
                .kinds
                .iter()
                .zip(&self.value_types)
                .map(|(&kind, vt)| OverAggState::new(kind, vt))
                .collect();
            self.keys.insert(ByteKey::from(key), fresh);
        }
        self.keys.get_mut(key).expect("state just ensured")
    }

    /// Folds the batch (`rt` i64, `value0..`, optional `key0..`) into the per-key running state in
    /// rowtime order and returns `[result0..resultN-1]` per input row, in input order. Each aggregate
    /// reads its own `value{a}` column.
    pub(crate) fn update(&mut self, batch: &RecordBatch) -> RecordBatch {
        self.update_with_serialized_strings(batch, false)
    }

    fn update_with_serialized_strings(
        &mut self,
        batch: &RecordBatch,
        serialized_strings: bool,
    ) -> RecordBatch {
        let rt = column_i64(batch, "rt");
        let num_agg = self.kinds.len();
        let value_columns: Vec<OverValueColumn> = (0..num_agg)
            .map(|a| {
                let column = batch
                    .column_by_name(&format!("value{a}"))
                    .expect("missing value column");
                let reader = over_value_column(column, &self.value_types[a], self.kinds[a]);
                match reader {
                    OverValueColumn::Text(values, _) => OverValueColumn::Text(
                        values,
                        string_cache_column(batch, a + 1).map(JavaStringCacheColumn::new),
                    ),
                    other => other,
                }
            })
            .collect();
        let has_lag = self.kinds.iter().any(|&kind| kind < 0);
        let lag_arguments = if has_lag {
            self.kinds
                .iter()
                .enumerate()
                .map(|(a, &kind)| {
                    let arguments = lag_arguments(kind)?;
                    let default = arguments.default_column.map(|_| {
                        let column = batch
                            .column_by_name(&format!("lag_default{a}"))
                            .expect("lag default");
                        match over_value_column(column, &self.value_types[a], kind) {
                            OverValueColumn::Text(values, _) => OverValueColumn::Text(
                                values,
                                string_cache_column(batch, a + 1 + num_agg)
                                    .map(JavaStringCacheColumn::new),
                            ),
                            other => other,
                        }
                    });
                    let offset = arguments.offset_column.map(|_| {
                        batch
                            .column_by_name(&format!("lag_offset{a}"))
                            .expect("lag offset")
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .expect("INT lag offset")
                    });
                    Some((default, offset))
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let key_arrays = key_arrays(batch);
        self.key_types = key_types(&key_arrays);
        let n = batch.num_rows();
        let keys_encoded = encode_keys(&mut self.key_converter, &key_arrays, n);

        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by_key(|&row| rt.value(row));
        let mut results = self
            .kinds
            .iter()
            .zip(&self.value_types)
            .map(|(&kind, ty)| OverResultColumn::new(&OverAggState::new(kind, ty).result_type(), n))
            .collect::<Vec<_>>();
        let dynamic_state = self.value_types.contains(&DataType::Utf8)
            || self.kinds.iter().any(|&kind| !(0..100).contains(&kind));
        let mut start = 0;
        while start < n {
            let mut end = start + 1;
            while !self.rows_frame && end < n && rt.value(order[end]) == rt.value(order[start]) {
                end += 1;
            }
            // RANGE peers share the post-fold result; ROWS folds one input at a time.
            for &row in &order[start..end] {
                let key = keys_encoded.row(row).data();
                let keys_before = self.keys.len();
                let track = self.track;
                let states = self.states(key);
                let before = if track && dynamic_state {
                    states.iter().map(OverAggState::heap_bytes).sum::<usize>()
                } else {
                    0
                };
                for (a, state) in states.iter_mut().enumerate() {
                    let arguments = lag_arguments.get(a).and_then(Option::as_ref);
                    value_columns[a].fold(
                        row,
                        state,
                        arguments.and_then(|(default, _)| default.as_ref()),
                        arguments.and_then(|(_, offset)| *offset),
                    );
                }
                let after = if track && dynamic_state {
                    states.iter().map(OverAggState::heap_bytes).sum::<usize>()
                } else {
                    0
                };
                if track {
                    if self.keys.len() > keys_before {
                        self.bytes += byte_key_bytes(key)
                            + self.kinds.len() * std::mem::size_of::<OverAggState>()
                            + after;
                    } else if dynamic_state {
                        self.bytes = self.bytes - before + after;
                    }
                }
            }
            for &row in &order[start..end] {
                let states = self
                    .keys
                    .get(keys_encoded.row(row).data())
                    .expect("key present");
                for (a, state) in states.iter().enumerate() {
                    results[a].set(row, state);
                }
            }
            if serialized_strings {
                for &row in &order[start..end] {
                    let key = keys_encoded.row(row).data();
                    let before = self.track.then(|| self.key_state_bytes(key));
                    for state in self.keys.get_mut(key).expect("serialized string key") {
                        if let RunningAgg::OverStringValue { java_utf16, .. } = &mut state.agg {
                            *java_utf16 = None;
                        }
                    }
                    if let Some(before) = before {
                        self.bytes = self.bytes - before + self.key_state_bytes(key);
                    }
                }
            }
            start = end;
        }

        let cache_transport = batch
            .schema()
            .fields()
            .iter()
            .any(|field| is_string_cache_field(field));
        let mut cache_columns = Vec::new();
        let mut fields = Vec::with_capacity(num_agg);
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(num_agg);
        for (a, result) in results.into_iter().enumerate() {
            let result_type = OverAggState::new(self.kinds[a], &self.value_types[a]).result_type();
            fields.push(Field::new(format!("result{a}"), result_type.clone(), true));
            if let Some(cache) = result.cache_array(cache_transport) {
                cache_columns.push((a, cache));
            }
            columns.push(result.finish(&result_type));
        }
        for (field, cache) in cache_columns {
            fields.push(string_cache_field(field, cache.data_type().clone()));
            columns.push(cache);
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .expect("failed to build over result batch")
    }

    /// Serializes one raw accumulator row per key. AVG and decimal SUM carry their non-null
    /// count beside the sum; legacy aggregates retain their single-scalar layout.
    fn snapshot(&mut self, retention: RetentionStamps) -> Vec<u8> {
        let result_types = self.state_types();
        let mut keys: Vec<&[u8]> = Vec::new();
        let mut state_columns: Vec<Vec<ScalarValue>> = vec![Vec::new(); result_types.len()];
        let mut distinct_columns: Vec<Option<(Vec<i32>, Vec<ScalarValue>)>> = self
            .kinds
            .iter()
            .map(|kind| (kind >= &100).then(|| (vec![0], Vec::new())))
            .collect();
        // A NULL clock retains a DISTINCT view without inventing an accumulator row.
        let independent = retention.is_some_and(|(name, _)| name == TTL_TS_COLUMN)
            && self.kinds.iter().any(|&kind| kind >= 100);
        let mut stamps: Vec<Option<i64>> = Vec::new();
        for (key, states) in self.keys.iter() {
            keys.push(&key.0);
            let mut column = 0;
            for (i, state) in states.iter().enumerate() {
                for value in state.state() {
                    state_columns[column].push(value);
                    column += 1;
                }
                if let Some((offsets, values)) = &mut distinct_columns[i] {
                    values.extend(state.distinct_values());
                    offsets.push(values.len() as i32);
                }
            }
            if let Some((_, per_key)) = retention {
                let stamp = per_key.get(key).copied();
                assert!(independent || stamp.is_some(), "over retention stamp");
                stamps.push(stamp);
            }
        }
        let mut fields = key_fields(&self.key_types);
        let mut columns = decode_byte_keys(self.key_converter.as_ref(), &keys, &self.key_types);
        for (index, result_type) in result_types.iter().enumerate() {
            fields.push(Field::new(
                format!("state{index}"),
                result_type.clone(),
                true,
            ));
        }
        for (index, scalars) in state_columns.into_iter().enumerate() {
            columns.push(scalars_to_array(scalars, &result_types[index]));
        }
        for (index, distinct) in distinct_columns.into_iter().enumerate() {
            if let Some((offsets, values)) = distinct {
                let item = Arc::new(Field::new("item", self.value_types[index].clone(), true));
                fields.push(Field::new(
                    format!("distinct{index}"),
                    DataType::List(item.clone()),
                    false,
                ));
                columns.push(Arc::new(ListArray::new(
                    item,
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    scalars_to_array(values, &self.value_types[index]),
                    None,
                )));
            }
        }
        if let Some((name, _)) = retention {
            fields.push(Field::new(name, DataType::Int64, independent));
            columns.push(Arc::new(Int64Array::from(stamps)));
        }
        write_ipc(
            &RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
                .expect("failed to build over snapshot batch"),
        )
    }

    fn restore(
        value_types: Vec<i64>,
        kinds: Vec<i64>,
        bytes: &[u8],
        stamps: &mut HashMap<ByteKey, i64>,
    ) -> Self {
        let mut aggregator = OverAggregator::new(value_types, kinds);
        let num_agg = aggregator.kinds.len();
        let state_count = aggregator.state_types().len();
        let distinct_count = aggregator.kinds.iter().filter(|&&kind| kind >= 100).count();
        for batch in read_ipc(bytes) {
            let retention = retention_stamps(&batch);
            let arity =
                batch.num_columns() - state_count - distinct_count - retention.is_some() as usize;
            let key_arrays: Vec<&ArrayRef> = (0..arity).map(|j| batch.column(j)).collect();
            aggregator.key_types = key_types(&key_arrays);
            let keys_encoded =
                encode_keys(&mut aggregator.key_converter, &key_arrays, batch.num_rows());
            for row in 0..batch.num_rows() {
                let key = keys_encoded.row(row).data();
                let mut column = arity;
                for state in aggregator.states(key).iter_mut() {
                    let scalars = (0..state.state_types().len())
                        .map(|offset| {
                            ScalarValue::try_from_array(batch.column(column + offset), row)
                                .expect("over state scalar")
                        })
                        .collect::<Vec<_>>();
                    state.restore_state(&scalars);
                    column += scalars.len();
                }
                let mut distinct_column = arity + state_count;
                for i in 0..num_agg {
                    if aggregator.kinds[i] < 100 {
                        continue;
                    }
                    let list = batch
                        .column(distinct_column)
                        .as_any()
                        .downcast_ref::<ListArray>()
                        .expect("over distinct list");
                    let values = list.value(row);
                    let state = &mut aggregator.states(key)[i];
                    for value in 0..values.len() {
                        state.remember_distinct(
                            ScalarValue::try_from_array(&values, value)
                                .expect("over distinct scalar"),
                        );
                    }
                    distinct_column += 1;
                }
                if let Some(column) = retention.filter(|column| column.is_valid(row)) {
                    stamps.insert(ByteKey::from(key), column.value(row));
                }
            }
        }
        aggregator
    }
}

/// One buffered row of a bounded-frame OVER partition: its rowtime and the OVER value per aggregate
/// (None = null, which the aggregates skip). Held until it can no longer fall inside a future frame.
#[derive(Clone)]
pub(crate) struct BufferedRow {
    rt: i64,
    values: Vec<Option<Num>>,
    extra: Option<Box<BufferedExtra>>,
}

#[derive(Clone, Default)]
struct BufferedExtra {
    input: Option<FrameInput>,
    clock: Option<i64>,
    texts: Option<Box<[Option<Arc<str>>]>>,
    caches: Option<Box<[Option<Arc<[u16]>>]>>,
    string_views: Option<Box<[StringView]>>,
    fold_state: Option<Vec<ScalarValue>>,
}

impl BufferedRow {
    fn fold_state(&self) -> Option<&[ScalarValue]> {
        self.extra.as_ref()?.fold_state.as_deref()
    }

    fn set_fold_state(&mut self, state: Option<Vec<ScalarValue>>) {
        if let Some(state) = state {
            self.extra.get_or_insert_with(Default::default).fold_state = Some(state);
        } else if let Some(extra) = &mut self.extra {
            extra.fold_state = None;
            if extra.texts.is_none()
                && extra.string_views.is_none()
                && extra.caches.is_none()
                && extra.input.is_none()
                && extra.clock.is_none()
            {
                self.extra = None;
            }
        }
    }

    fn text_value(&self, slot: usize) -> Option<&Arc<str>> {
        self.extra.as_ref()?.texts.as_ref()?[slot].as_ref()
    }

    fn java_cache(&self, slot: usize) -> Option<&Arc<[u16]>> {
        self.extra.as_ref()?.caches.as_ref()?[slot].as_ref()
    }

    fn cache_bytes(&self) -> usize {
        self.extra
            .as_ref()
            .and_then(|extra| extra.caches.as_ref())
            .map_or(0, |caches| {
                caches.len() * std::mem::size_of::<Option<Arc<[u16]>>>()
                    + caches
                        .iter()
                        .flatten()
                        .map(|units| {
                            units.len() * std::mem::size_of::<u16>()
                                + 2 * std::mem::size_of::<usize>()
                        })
                        .sum::<usize>()
            })
    }

    fn clear_java_caches(&mut self) {
        if let Some(extra) = &mut self.extra {
            extra.caches = None;
        }
    }

    fn text(&self, slot: usize) -> Option<&str> {
        self.text_value(slot).map(|text| text.as_ref())
    }

    fn text_bytes(&self) -> usize {
        self.views_bytes()
            + self.input().map_or(0, |input| {
                input.bytes() + std::mem::size_of::<BufferedExtra>()
            })
            + self.cache_bytes()
            + self
                .extra
                .as_ref()
                .and_then(|extra| extra.texts.as_ref())
                .map_or(0, |texts| {
                    std::mem::size_of::<BufferedExtra>()
                        + texts.len() * std::mem::size_of::<Option<Arc<str>>>()
                        + texts
                            .iter()
                            .flatten()
                            .map(|text| text.len() + 2 * std::mem::size_of::<usize>())
                            .sum::<usize>()
                })
    }

    fn views_bytes(&self) -> usize {
        self.extra
            .as_ref()
            .and_then(|extra| extra.string_views.as_ref())
            .map_or(0, |views| {
                views.iter().map(StringView::bytes).sum::<usize>()
                    + if self.extra.as_ref().unwrap().texts.is_none() {
                        std::mem::size_of::<BufferedExtra>()
                    } else {
                        0
                    }
            })
    }

    fn take_string_views(&mut self) -> Option<Box<[StringView]>> {
        let views = self.extra.as_mut()?.string_views.take();
        self.prune_extra();
        views
    }

    fn prune_extra(&mut self) {
        if self.extra.as_ref().is_some_and(|extra| {
            extra.texts.is_none()
                && extra.caches.is_none()
                && extra.string_views.is_none()
                && extra.fold_state.is_none()
                && extra.input.is_none()
                && extra.clock.is_none()
        }) {
            self.extra = None;
        }
    }

    fn set_string_views(&mut self, views: Option<Box<[StringView]>>) {
        if let Some(views) = views {
            self.extra.get_or_insert_with(Default::default).string_views = Some(views);
        } else if let Some(extra) = &mut self.extra {
            extra.string_views = None;
            self.prune_extra();
        }
    }

    fn input(&self) -> Option<&FrameInput> {
        self.extra.as_ref()?.input.as_ref()
    }

    fn processing_clock(&self) -> Option<i64> {
        self.extra
            .as_ref()
            .and_then(|extra| extra.clock)
            .or_else(|| self.input().map(|input| input.clock))
    }

    fn set_processing_clock(&mut self, clock: Option<i64>) {
        if let Some(clock) = clock {
            self.extra.get_or_insert_with(Default::default).clock = Some(clock);
        }
    }

    fn set_input(&mut self, input: Option<FrameInput>) {
        if let Some(input) = input {
            self.extra.get_or_insert_with(Default::default).input = Some(input);
        }
    }

    fn restore_string_views(&mut self, arithmetic_width: usize, kinds: &[i64]) {
        let Some(extra) = &mut self.extra else {
            return;
        };
        let Some(fold) = &mut extra.fold_state else {
            return;
        };
        let encoded = fold.split_off(arithmetic_width);
        if encoded.iter().any(|value| !value.is_null()) {
            extra.string_views = Some(
                encoded
                    .iter()
                    .zip(kinds)
                    .map(|(value, &kind)| match value {
                        ScalarValue::Binary(Some(bytes)) => StringView::restore(kind, bytes),
                        _ => StringView::new(kind),
                    })
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            );
        }
        if arithmetic_width == 0 {
            extra.fold_state = None;
        }
    }

    fn fold_scalar(&self, column: usize, arithmetic_width: usize, ty: &DataType) -> ScalarValue {
        if column < arithmetic_width {
            self.fold_state()
                .map_or_else(|| null_scalar(ty), |state| state[column].clone())
        } else {
            self.extra
                .as_ref()
                .and_then(|extra| extra.string_views.as_ref())
                .map_or_else(
                    || null_scalar(ty),
                    |views| ScalarValue::Binary(Some(views[column - arithmetic_width].snapshot())),
                )
        }
    }

    fn scalar(&self, ty: &DataType, kind: i64, slot: usize) -> ScalarValue {
        if *ty == DataType::Utf8 && kind != 3 {
            ScalarValue::Utf8(self.text(slot).map(str::to_owned))
        } else {
            over_buffer_scalar(ty, kind, self.values[slot])
        }
    }

    fn from_scalars(
        rt: i64,
        scalars: &[ScalarValue],
        kinds: &[i64],
        fold: Option<Vec<ScalarValue>>,
    ) -> Self {
        let text_slots = scalars
            .iter()
            .zip(kinds)
            .any(|(value, &kind)| kind != 3 && value.data_type() == DataType::Utf8);
        let values = scalars
            .iter()
            .zip(kinds)
            .map(|(value, &kind)| {
                if kind != 3 && value.data_type() == DataType::Utf8 {
                    None
                } else {
                    over_buffer_value(kind, value)
                }
            })
            .collect();
        let texts = text_slots.then(|| {
            scalars
                .iter()
                .zip(kinds)
                .map(|(value, &kind)| match value {
                    ScalarValue::Utf8(value) if kind != 3 => value.as_deref().map(Arc::from),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .into_boxed_slice()
        });
        Self {
            rt,
            values,
            extra: (texts.is_some() || fold.is_some()).then(|| {
                Box::new(BufferedExtra {
                    input: None,
                    clock: None,
                    texts,
                    caches: None,
                    string_views: None,
                    fold_state: fold,
                })
            }),
        }
    }
}

/// Bounded-frame event-time OVER (`ROWS BETWEEN n PRECEDING AND CURRENT ROW`, or `RANGE BETWEEN
/// INTERVAL x PRECEDING AND CURRENT ROW`). Unlike the unbounded {@link OverAggregator}, which folds a
/// single persistent accumulator per key, a bounded frame drops rows off its trailing edge — so the
/// arithmetic fold retracts expired values while selections need their retained membership.
/// Numeric SUM/SUM0/AVG and COUNT keep raw state beside the final frame row, preserving count,
/// overflow and rounding history. Numeric selections recompute their reachable slice; string
/// selections keep retractable views. See divergences/11 for the state and backend-order model.
pub(crate) struct BoundedOverAggregator {
    capture_inputs: bool,
    kinds: Vec<i64>,
    /// One value type per aggregate (aggregates may read different value columns of different types).
    value_types: Vec<DataType>,
    arithmetic_slots: Vec<usize>,
    string_view_slots: Vec<usize>,
    arithmetic_width: usize,
    range_order: Option<HashMap<ByteKey, HeapRangeOrder>>,
    fold_types: Vec<DataType>,
    /// true = ROWS (count of rows), false = RANGE (rowtime interval).
    rows_frame: bool,
    /// n preceding rows (ROWS) or the preceding interval in millis (RANGE).
    offset: i64,
    /// Per key (arrow-row bytes, probed borrowed), the buffered rows sorted ascending by rowtime
    /// (stable for ties).
    keys: HashMap<ByteKey, Vec<BufferedRow>>,
    key_converter: Option<RowConverter>,
    key_types: Vec<DataType>,
    // Managed-memory accounting includes string frame payloads on append and eviction.
    track: bool,
    bytes: usize,
}

impl BoundedOverAggregator {
    fn new(value_types: Vec<i64>, kinds: Vec<i64>, rows_frame: bool, offset: i64) -> Self {
        let value_types = value_types
            .iter()
            .map(|&code| value_data_type(code))
            .collect::<Vec<_>>();
        let arithmetic_slots = kinds
            .iter()
            .enumerate()
            .filter_map(|(slot, kind)| {
                (matches!(kind % 100, 0 | 4 | 22)
                    || *kind == 3
                    || (*kind == 103
                        && matches!(
                            value_types[slot],
                            DataType::Int8
                                | DataType::Int16
                                | DataType::Int32
                                | DataType::Int64
                                | DataType::Float32
                                | DataType::Float64
                                | DataType::Decimal128(_, _)
                        )))
                .then_some(slot)
            })
            .collect::<Vec<_>>();
        let mut fold_types: Vec<DataType> = arithmetic_slots
            .iter()
            .flat_map(|&slot| OverAggState::bounded(kinds[slot], &value_types[slot]).state_types())
            .collect();
        let arithmetic_width = fold_types.len();
        let string_view_slots = kinds
            .iter()
            .zip(&value_types)
            .enumerate()
            .filter_map(|(slot, (&kind, ty))| {
                (matches!(kind, 1 | 2 | 5 | 6) && *ty == DataType::Utf8).then_some(slot)
            })
            .collect::<Vec<_>>();
        fold_types.extend(string_view_slots.iter().map(|_| DataType::Binary));
        BoundedOverAggregator {
            capture_inputs: false,
            value_types,
            range_order: (!rows_frame
                && (!arithmetic_slots.is_empty() || !string_view_slots.is_empty()))
            .then(HashMap::default),
            arithmetic_slots,
            string_view_slots,
            arithmetic_width,
            fold_types,
            kinds,
            rows_frame,
            offset,
            keys: HashMap::default(),
            key_converter: None,
            key_types: Vec::new(),
            track: false,
            bytes: 0,
        }
    }

    fn arithmetic_slots(kinds: &[i64], types: &[DataType], legacy: bool) -> Vec<usize> {
        let kind = |kind: i64, ty: &DataType| {
            if legacy && kind % 100 == 22 && !matches!(ty, DataType::Decimal128(_, _)) {
                kind - 22
            } else {
                kind
            }
        };
        let history = kinds.iter().zip(types).any(|(&k, ty)| {
            let k = kind(k, ty);
            (matches!(k % 100, 0 | 4 | 22) && matches!(ty, DataType::Decimal128(_, _)))
                || (!legacy && k % 100 == 22 && matches!(ty, DataType::Float32 | DataType::Float64))
        });
        kinds
            .iter()
            .zip(types)
            .enumerate()
            .filter_map(|(slot, (&k, ty))| {
                let k = kind(k, ty);
                (history
                    && (matches!(k, 100 | 104 | 122) && matches!(ty, DataType::Decimal128(_, _))
                        || matches!(k, 3 | 4 | 22)
                        || (k == 122 && matches!(ty, DataType::Float32 | DataType::Float64))
                        || (k == 0 && matches!(ty, DataType::Decimal128(_, _)))))
                .then_some(slot)
            })
            .collect()
    }

    /// Old primitive SUM0 plans used SUM and did not persist a floating-point fold.
    /// Map those fields by aggregate slot, keeping any trailing string views aligned.
    fn legacy_fold_layout(&self, before_float_zero: bool) -> (Vec<DataType>, Vec<Option<usize>>) {
        let slots = Self::arithmetic_slots(&self.kinds, &self.value_types, before_float_zero);
        let mut legacy_types = Vec::new();
        let mut offsets = HashMap::default();
        for slot in slots {
            offsets.insert(slot, legacy_types.len());
            legacy_types
                .extend(OverAggState::new(self.kinds[slot], &self.value_types[slot]).state_types());
        }
        let string_offset = legacy_types.len();
        let mut mapping = Vec::new();
        for &slot in &self.arithmetic_slots {
            let width = OverAggState::bounded(self.kinds[slot], &self.value_types[slot])
                .state_types()
                .len();
            mapping
                .extend((0..width).map(|column| offsets.get(&slot).map(|offset| offset + column)));
        }
        legacy_types.extend(self.string_view_slots.iter().map(|_| DataType::Binary));
        mapping
            .extend((0..self.string_view_slots.len()).map(|column| Some(string_offset + column)));
        (legacy_types, mapping)
    }

    fn register_time(&mut self, key: &[u8], time: i64) {
        let Some(maps) = &mut self.range_order else {
            return;
        };
        let old = maps
            .get(key)
            .map_or(0, |map| byte_key_bytes(key) + map.bytes());
        let map = match maps.get_mut(key) {
            Some(map) => map,
            None => maps.entry(ByteKey::from(key)).or_default(),
        };
        map.insert(time);
        if self.track {
            self.bytes = self.bytes - old + byte_key_bytes(key) + map.bytes();
        }
    }

    fn range_order_bytes(&self) -> usize {
        self.range_order.as_ref().map_or(0, |maps| {
            maps.iter()
                .map(|(key, map)| byte_key_bytes(&key.0) + map.bytes())
                .sum()
        })
    }

    /// One buffered row's fixed footprint (its rowtime and per-aggregate values).
    fn row_bytes(&self) -> usize {
        std::mem::size_of::<BufferedRow>() + self.kinds.len() * std::mem::size_of::<Option<Num>>()
    }

    fn fold_bytes(&self) -> usize {
        if self.arithmetic_width == 0 {
            0
        } else {
            std::mem::size_of::<BufferedExtra>()
                + self.arithmetic_width * std::mem::size_of::<ScalarValue>()
        }
    }

    fn recompute_bytes(&mut self) {
        let row = self.row_bytes();
        self.bytes = self
            .keys
            .iter()
            .map(|(key, buffer)| {
                byte_key_bytes(&key.0)
                    + buffer.len() * row
                    + self.fold_bytes()
                    + buffer.iter().map(BufferedRow::text_bytes).sum::<usize>()
            })
            .sum::<usize>()
            + self.range_order_bytes();
    }

    /// Folds the batch (`rt` i64, `value0..`, optional `key0..`) into the per-key buffer and returns
    /// `[result0..]` per input row, retracting arithmetic and updating each selection's frame.
    /// Each aggregate reads its own `value{a}` column.
    fn update(&mut self, batch: &RecordBatch) -> RecordBatch {
        self.update_with_serialized_strings(batch, false, false)
    }

    fn update_with_serialized_strings(
        &mut self,
        batch: &RecordBatch,
        serialized_strings: bool,
        persistent_strings: bool,
    ) -> RecordBatch {
        self.update_with_proc_rows(batch, serialized_strings, persistent_strings, None)
    }

    fn update_with_proc_rows(
        &mut self,
        batch: &RecordBatch,
        serialized_strings: bool,
        persistent_strings: bool,
        mut proc_rows: Option<(&mut HashMap<ByteKey, ProcRowsState>, i64)>,
    ) -> RecordBatch {
        let rt = column_i64(batch, "rt");
        let num_agg = self.kinds.len();
        let value_columns: Vec<OverValueColumn> = (0..num_agg)
            .map(|a| {
                let column = batch
                    .column_by_name(&format!("value{a}"))
                    .expect("missing value column");
                let reader = over_value_column(column, &self.value_types[a], self.kinds[a]);
                match reader {
                    OverValueColumn::Text(values, _) => OverValueColumn::Text(
                        values,
                        string_cache_column(batch, a + 1).map(JavaStringCacheColumn::new),
                    ),
                    other => other,
                }
            })
            .collect();
        let key_arrays = key_arrays(batch);
        self.key_types = key_types(&key_arrays);
        let n = batch.num_rows();
        let keys_encoded = encode_keys(&mut self.key_converter, &key_arrays, n);

        if self.range_order.is_some() {
            for row in 0..n {
                self.register_time(keys_encoded.row(row).data(), rt.value(row));
            }
        }

        // Append the new rows to their per-key buffers in rowtime order (stable for ties). Every new
        // row's rowtime is past its key's last trigger, hence at or after all already-buffered rows, so
        // appending in this order keeps each buffer sorted. Record where each input row landed.
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by_key(|&row| rt.value(row));
        let mut buffer_index = vec![0usize; n];
        for &row in &order {
            let row_rt = rt.value(row);
            let values: Vec<Option<Num>> = value_columns.iter().map(|c| c.at(row)).collect();
            let key = keys_encoded.row(row).data();
            let (row_bytes, fold_bytes, track) = (self.row_bytes(), self.fold_bytes(), self.track);
            let buffer = match self.keys.get_mut(key) {
                Some(buffer) => buffer,
                None => {
                    if track {
                        self.bytes += byte_key_bytes(key) + fold_bytes;
                    }
                    self.keys.entry(ByteKey::from(key)).or_default()
                }
            };
            buffer.push(BufferedRow {
                rt: row_rt,
                values,
                extra: value_columns
                    .iter()
                    .any(|column| matches!(column, OverValueColumn::Text(..)))
                    .then(|| {
                        Box::new(BufferedExtra {
                            input: None,
                            clock: None,
                            texts: Some(
                                value_columns
                                    .iter()
                                    .map(|column| column.text(row).map(Arc::from))
                                    .collect::<Vec<_>>()
                                    .into_boxed_slice(),
                            ),
                            caches: value_columns
                                .iter()
                                .any(|column| column.java_cache(row).is_some())
                                .then(|| {
                                    value_columns
                                        .iter()
                                        .map(|column| column.java_cache(row).map(Arc::from))
                                        .collect::<Vec<_>>()
                                        .into_boxed_slice()
                                }),
                            string_views: None,
                            fold_state: None,
                        })
                    }),
            });
            if self.capture_inputs {
                buffer
                    .last_mut()
                    .unwrap()
                    .set_input(FrameInput::from_projected(batch, row));
            }
            if let Some((_, clock)) = &proc_rows {
                buffer
                    .last_mut()
                    .unwrap()
                    .set_processing_clock(Some(*clock));
            }
            buffer_index[row] = buffer.len() - 1;
            if track {
                self.bytes += row_bytes + buffer.last().expect("appended frame row").text_bytes();
            }
        }

        let mut results = self
            .kinds
            .iter()
            .zip(&self.value_types)
            .map(|(&kind, ty)| OverResultColumn::new(&OverAggState::new(kind, ty).result_type(), n))
            .collect::<Vec<_>>();
        let mut running: HashMap<ByteKey, (usize, usize, Vec<OverAggState>)> = HashMap::default();
        let mut string_running: HashMap<ByteKey, (usize, usize, Vec<StringView>)> =
            HashMap::default();
        let mut old_view_bytes = 0;
        let mut proc_live: HashMap<ByteKey, Vec<usize>> = HashMap::default();
        for &row in &order {
            let key = keys_encoded.row(row).data();
            let i = buffer_index[row];
            if !self.string_view_slots.is_empty() && !string_running.contains_key(key) {
                let views = (i > 0)
                    .then(|| {
                        let previous = &mut self.keys.get_mut(key).unwrap()[i - 1];
                        old_view_bytes += previous.views_bytes();
                        previous.take_string_views()
                    })
                    .flatten()
                    .map(|views| views.into_vec())
                    .unwrap_or_else(|| {
                        self.string_view_slots
                            .iter()
                            .map(|&slot| StringView::new(self.kinds[slot]))
                            .collect()
                    });
                string_running.insert(ByteKey::from(key), (0, i, views));
            }
            if serialized_strings && i > 0 {
                let prior = &mut self
                    .keys
                    .get_mut(key)
                    .expect("bounded serialized string key")[i - 1];
                let freed = prior.cache_bytes();
                prior.clear_java_caches();
                if self.track {
                    self.bytes -= freed;
                }
            }
            let buffer = &self.keys[key];
            let cur_rt = buffer[i].rt;
            // ROWS counts physical rows up to and including this one; RANGE covers all rows within the
            // rowtime interval and shares one frame across rows of equal rowtime (ending at the last).
            let proc_expired = proc_rows.as_mut().map(|(states, clock)| {
                let width = self
                    .offset
                    .checked_add(1)
                    .expect("positive processing ROWS width");
                let active = proc_live
                    .entry(ByteKey::from(key))
                    .or_insert_with(|| (0..i).collect());
                states
                    .entry(ByteKey::from(key))
                    .or_insert_with(|| ProcRowsState::legacy(&buffer[..i], width, *clock))
                    .advance(buffer, active, i, width)
            });
            let (lower, upper) = if proc_rows.is_some() {
                (0, i)
            } else if self.rows_frame {
                let mut lower = i.saturating_sub(self.offset as usize);
                if cur_rt == i64::MAX {
                    // Stock's bucket search starts at MAX and uses a strict comparison. Once
                    // only the MAX bucket remains it accumulates peers without retracting them.
                    lower = lower.min(buffer.partition_point(|row| row.rt < i64::MAX));
                }
                (lower, i)
            } else {
                let lo = buffer.partition_point(|r| r.rt < cur_rt - self.offset);
                let hi = buffer.partition_point(|r| r.rt <= cur_rt) - 1;
                (lo, hi)
            };
            let mut expired_rows: Vec<usize> = if let Some(expired) = proc_expired {
                expired.into_iter().collect()
            } else if !self.arithmetic_slots.is_empty() || !self.string_view_slots.is_empty() {
                let old_lower = running
                    .get(key)
                    .map(|cursor| cursor.0)
                    .or_else(|| string_running.get(key).map(|cursor| cursor.0))
                    .unwrap_or(0);
                (old_lower..lower).collect()
            } else {
                Vec::new()
            };
            if !expired_rows.is_empty() {
                if let Some(maps) = &mut self.range_order {
                    let map = maps.get_mut(key).expect("RANGE timestamp map");
                    let old_bytes = map.bytes();
                    expired_rows.sort_by_cached_key(|&index| map.rank(buffer[index].rt));
                    let mut previous = None;
                    for &index in &expired_rows {
                        let time = buffer[index].rt;
                        if previous != Some(time) {
                            map.remove(time);
                            previous = Some(time);
                        }
                    }
                    if self.track {
                        self.bytes = self.bytes - old_bytes + map.bytes();
                    }
                }
            }
            if !self.arithmetic_slots.is_empty() {
                let (old_lower, folded_end, states) = running
                    .entry(ByteKey::from(keys_encoded.row(row).data()))
                    .or_insert_with(|| {
                        let mut states = self
                            .arithmetic_slots
                            .iter()
                            .map(|&slot| {
                                OverAggState::bounded(self.kinds[slot], &self.value_types[slot])
                            })
                            .collect::<Vec<_>>();
                        if i > 0 {
                            let saved = buffer[i - 1]
                                .fold_state()
                                .expect("bounded arithmetic fold state");
                            let mut column = 0;
                            for (&slot, state) in
                                self.arithmetic_slots.iter().zip(states.iter_mut())
                            {
                                let width = state.state_types().len();
                                let stored = &saved[column..column + width];
                                let missing = stored.iter().all(ScalarValue::is_null)
                                    && (self.kinds[slot] % 100 == 3
                                        || !matches!(
                                            self.value_types[slot],
                                            DataType::Decimal128(_, _)
                                        ));
                                if missing {
                                    for previous in &buffer[..i] {
                                        if let Some(value) = previous.values[slot] {
                                            state.fold(value);
                                        }
                                    }
                                } else {
                                    state.restore_state(stored);
                                }
                                column += width;
                                if !missing && state.distinct.is_some() {
                                    // Fold state preserves arithmetic history; retained rows rebuild
                                    // multiplicities without applying that arithmetic a second time.
                                    for previous in &buffer[..i] {
                                        if let Some(value) = previous.values[slot] {
                                            state.remember_distinct(num_to_scalar(
                                                &state.value_type,
                                                Some(value),
                                            ));
                                        }
                                    }
                                }
                            }
                        }
                        (0, i, states)
                    });
                for &index in &expired_rows {
                    for (&slot, state) in self.arithmetic_slots.iter().zip(states.iter_mut()) {
                        if let Some(value) = buffer[index].values[slot] {
                            state.retract(value);
                        }
                    }
                }
                for added in &buffer[*folded_end..=upper] {
                    for (&slot, state) in self.arithmetic_slots.iter().zip(states.iter_mut()) {
                        if let Some(value) = added.values[slot] {
                            state.fold(value);
                        }
                    }
                }
                *old_lower = lower;
                *folded_end = upper + 1;
                for (&slot, state) in self.arithmetic_slots.iter().zip(states.iter()) {
                    results[slot].set(row, state);
                }
            }
            if let Some((old_lower, folded_end, views)) = string_running.get_mut(key) {
                for view in views.iter_mut() {
                    view.set_persistent(persistent_strings);
                }
                for &index in &expired_rows {
                    let expired = &buffer[index];
                    for (&slot, view) in self.string_view_slots.iter().zip(views.iter_mut()) {
                        if let Some(text) = expired.text_value(slot) {
                            view.retract(text, expired.java_cache(slot));
                        }
                    }
                }
                for added in &buffer[*folded_end..=upper] {
                    for (&slot, view) in self.string_view_slots.iter().zip(views.iter_mut()) {
                        if let Some(text) = added.text_value(slot) {
                            view.add(text, added.java_cache(slot));
                        }
                    }
                }
                *old_lower = lower;
                *folded_end = upper + 1;
                for (&slot, view) in self.string_view_slots.iter().zip(views.iter()) {
                    results[slot].set_string_view(row, view);
                }
                if serialized_strings {
                    for view in views {
                        view.cold();
                    }
                }
            }
            let mut aggs: Vec<(usize, OverAggState)> = self
                .kinds
                .iter()
                .zip(&self.value_types)
                .enumerate()
                .filter(|(slot, _)| {
                    !self.arithmetic_slots.contains(slot) && !self.string_view_slots.contains(slot)
                })
                .map(|(slot, (&kind, ty))| (slot, OverAggState::new(kind, ty)))
                .collect();
            if !aggs.is_empty() {
                for (index, r) in buffer.iter().enumerate().take(upper + 1).skip(lower) {
                    if proc_rows.is_some() && proc_live[key].binary_search(&index).is_err() {
                        continue;
                    }
                    for (slot, agg) in &mut aggs {
                        if let Some(text) = r.text_value(*slot) {
                            if let Some(cache) = r.java_cache(*slot) {
                                agg.fold_shared_cached_text(text, Some(cache));
                            } else {
                                agg.fold_shared_text(text);
                            }
                        } else if let Some(v) = r.values[*slot] {
                            agg.fold(v);
                        }
                    }
                }
            }
            for (slot, agg) in &aggs {
                results[*slot].set(row, agg);
            }
        }

        for (key, (_, _, states)) in running {
            let buffer = self.keys.get_mut(&*key.0).expect("bounded arithmetic key");
            for row in buffer.iter_mut() {
                row.set_fold_state(None);
            }
            buffer
                .last_mut()
                .expect("bounded arithmetic row")
                .set_fold_state(Some(states.iter().flat_map(OverAggState::state).collect()));
        }

        let mut new_view_bytes = 0;
        for (key, (_, _, views)) in string_running {
            let row = self.keys.get_mut(&*key.0).unwrap().last_mut().unwrap();
            row.set_string_views(Some(views.into_boxed_slice()));
            new_view_bytes += row.views_bytes();
        }
        if self.track {
            self.bytes = self.bytes - old_view_bytes + new_view_bytes;
        }
        if proc_rows.is_some() {
            for (key, active) in proc_live {
                let buffer = self.keys.get_mut(&key).unwrap();
                let mut index = 0;
                buffer.retain(|_| {
                    let keep = active.binary_search(&index).is_ok();
                    index += 1;
                    keep
                });
            }
            if self.track {
                self.recompute_bytes();
            }
        } else {
            self.evict();
        }

        let cache_transport = has_string_caches(batch);
        let mut cache_columns = Vec::new();
        let mut fields = Vec::with_capacity(num_agg);
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(num_agg);
        for (a, result) in results.into_iter().enumerate() {
            let result_type = OverAggState::new(self.kinds[a], &self.value_types[a]).result_type();
            fields.push(Field::new(format!("result{a}"), result_type.clone(), true));
            if let Some(cache) = result.cache_array(cache_transport) {
                cache_columns.push((a, cache));
            }
            columns.push(result.finish(&result_type));
        }
        for (index, cache) in cache_columns {
            fields.push(string_cache_field(index, cache.data_type().clone()));
            columns.push(cache);
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .expect("failed to build bounded over result batch")
    }

    /// Eviction is per key: bounded frames can admit rows behind the global watermark.
    /// Retain at least the last row as the last-trigger marker, including a zero-width frame.
    /// Existing frame snapshots and persistent rows therefore preserve late admission too.
    fn evict(&mut self) {
        let (rows_frame, offset) = (self.rows_frame, self.offset);
        let (track, row_bytes, fold_bytes) = (self.track, self.row_bytes(), self.fold_bytes());
        let incremental = !self.arithmetic_slots.is_empty() || !self.string_view_slots.is_empty();
        let mut freed = 0usize;
        self.keys.retain(|key, buffer| {
            let dropped = if rows_frame {
                let keep = if incremental || self.capture_inputs {
                    (offset as usize).saturating_add(1)
                } else {
                    (offset as usize).max(1)
                };
                let mut dropped = buffer.len().saturating_sub(keep);
                if buffer.last().is_some_and(|row| row.rt == i64::MAX) {
                    dropped = dropped.min(buffer.partition_point(|row| row.rt < i64::MAX));
                }
                if dropped > 0 {
                    if track {
                        freed += buffer[..dropped]
                            .iter()
                            .map(BufferedRow::text_bytes)
                            .sum::<usize>();
                    }
                    buffer.drain(0..dropped);
                }
                dropped
            } else {
                let bound = buffer
                    .last()
                    .map_or(i64::MIN, |row| row.rt.saturating_sub(offset));
                let cut = buffer.partition_point(|r| r.rt < bound);
                if cut > 0 {
                    if track {
                        freed += buffer[..cut]
                            .iter()
                            .map(BufferedRow::text_bytes)
                            .sum::<usize>();
                    }
                    buffer.drain(0..cut);
                }
                cut
            };
            if track {
                freed += dropped * row_bytes;
                if buffer.is_empty() {
                    freed += byte_key_bytes(&key.0) + fold_bytes;
                }
            }
            !buffer.is_empty()
        });
        self.bytes = self.bytes.saturating_sub(freed);
    }

    /// Serializes the per-key buffer (`[key0.., rt, value0..]`, one row per buffered row, one value
    /// column per aggregate), the optional retention stamp repeated per row of its key.
    fn snapshot(&mut self, retention: RetentionStamps) -> Vec<u8> {
        let num_agg = self.kinds.len();
        let mut keys: Vec<&[u8]> = Vec::new();
        let mut rts: Vec<ScalarValue> = Vec::new();
        let mut value_columns: Vec<Vec<ScalarValue>> = vec![Vec::new(); num_agg];
        let mut fold_columns: Vec<Vec<ScalarValue>> = vec![Vec::new(); self.fold_types.len()];
        let mut stamps: Vec<i64> = Vec::new();
        let mut inputs: Vec<Option<Vec<u8>>> = Vec::new();
        let mut clocks = Vec::new();
        for (key, buffer) in self.keys.iter() {
            for row in buffer {
                clocks.push(row.processing_clock());
                if self.capture_inputs {
                    inputs.push(row.input().map(FrameInput::encode));
                }
                keys.push(&key.0);
                rts.push(ScalarValue::Int64(Some(row.rt)));
                for a in 0..num_agg {
                    value_columns[a].push(row.scalar(&self.value_types[a], self.kinds[a], a));
                }
                for (column, ty) in self.fold_types.iter().enumerate() {
                    fold_columns[column].push(row.fold_scalar(column, self.arithmetic_width, ty));
                }
                if let Some((_, per_key)) = retention {
                    stamps.push(
                        per_key
                            .get(key)
                            .copied()
                            .expect("bounded over retention stamp"),
                    );
                }
            }
        }
        let mut fields = key_fields(&self.key_types);
        let mut columns = decode_byte_keys(self.key_converter.as_ref(), &keys, &self.key_types);
        fields.push(Field::new("rt", DataType::Int64, false));
        columns.push(scalars_to_array(rts, &DataType::Int64));
        for (a, scalars) in value_columns.into_iter().enumerate() {
            fields.push(Field::new(
                format!("value{a}"),
                self.value_types[a].clone(),
                true,
            ));
            columns.push(scalars_to_array(scalars, &self.value_types[a]));
        }
        for (column, scalars) in fold_columns.into_iter().enumerate() {
            fields.push(Field::new(
                format!("fold{column}"),
                self.fold_types[column].clone(),
                true,
            ));
            columns.push(scalars_to_array(scalars, &self.fold_types[column]));
        }
        if clocks.iter().any(Option::is_some) {
            fields.push(Field::new(PROC_ROW_CLOCK, DataType::Int64, true));
            columns.push(Arc::new(Int64Array::from(clocks)));
        }
        if self.capture_inputs {
            fields.push(Field::new(FRAME_INPUT_COLUMN, DataType::Binary, true));
            columns.push(Arc::new(BinaryArray::from_iter(
                inputs.iter().map(|value| value.as_deref()),
            )));
        }
        if let Some((name, _)) = retention {
            fields.push(Field::new(name, DataType::Int64, false));
            columns.push(Arc::new(Int64Array::from(stamps)));
        }
        write_ipc(
            &RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
                .expect("failed to build bounded over snapshot batch"),
        )
    }

    fn restore(
        value_types: Vec<i64>,
        kinds: Vec<i64>,
        rows_frame: bool,
        offset: i64,
        bytes: &[u8],
        stamps: &mut HashMap<ByteKey, i64>,
    ) -> Self {
        let mut aggregator = BoundedOverAggregator::new(value_types, kinds, rows_frame, offset);
        let num_agg = aggregator.kinds.len();
        for batch in read_ipc(bytes) {
            let retention = retention_stamps(&batch);
            let clocks = batch.column_by_name(PROC_ROW_CLOCK).map(|column| {
                column
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("OVER processing clocks")
            });
            let inputs = batch.column_by_name(FRAME_INPUT_COLUMN).map(|column| {
                column
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .expect("OVER original frame input")
            });
            aggregator.capture_inputs |= inputs.is_some();
            let fold_count = batch
                .schema()
                .fields()
                .iter()
                .filter(|field| {
                    field
                        .name()
                        .strip_prefix("fold")
                        .is_some_and(|suffix| suffix.parse::<usize>().is_ok())
                })
                .count();
            let mapping = if fold_count == aggregator.fold_types.len() {
                (0..fold_count).map(Some).collect::<Vec<_>>()
            } else {
                [false, true]
                    .into_iter()
                    .map(|old| aggregator.legacy_fold_layout(old))
                    .find(|(types, _)| types.len() == fold_count)
                    .expect("bounded OVER checkpoint fold layout")
                    .1
            };
            // Trailing rt + one value column per agg (+ the optional retention stamp).
            let arity = batch.num_columns()
                - 1
                - num_agg
                - fold_count
                - retention.is_some() as usize
                - clocks.is_some() as usize
                - inputs.is_some() as usize;
            let key_arrays: Vec<&ArrayRef> = (0..arity).map(|j| batch.column(j)).collect();
            aggregator.key_types = key_types(&key_arrays);
            let keys_encoded =
                encode_keys(&mut aggregator.key_converter, &key_arrays, batch.num_rows());
            let rt = column_i64(&batch, "rt");
            for row in 0..batch.num_rows() {
                let key = ByteKey::from(keys_encoded.row(row).data());
                let scalars = (0..num_agg)
                    .map(|a| {
                        ScalarValue::try_from_array(
                            batch
                                .column_by_name(&format!("value{a}"))
                                .expect("value column"),
                            row,
                        )
                        .expect("over value")
                    })
                    .collect::<Vec<_>>();
                if let Some(column) = retention {
                    stamps.insert(key.clone(), column.value(row));
                }
                let buffer = aggregator.keys.entry(key).or_default();
                if let Some(previous) = buffer.last_mut() {
                    previous.set_fold_state(None);
                    previous.set_string_views(None);
                }
                let fold = (!aggregator.fold_types.is_empty()).then(|| {
                    mapping
                        .iter()
                        .zip(&aggregator.fold_types)
                        .map(|(column, ty)| {
                            column.map_or_else(
                                || null_scalar(ty),
                                |column| {
                                    ScalarValue::try_from_array(
                                        batch.column(arity + 1 + num_agg + column),
                                        row,
                                    )
                                    .expect("bounded arithmetic state")
                                },
                            )
                        })
                        .collect()
                });
                buffer.push(BufferedRow::from_scalars(
                    rt.value(row),
                    &scalars,
                    &aggregator.kinds,
                    fold,
                ));
                buffer.last_mut().unwrap().set_processing_clock(
                    clocks.and_then(|clocks| clocks.is_valid(row).then(|| clocks.value(row))),
                );
                if let Some(inputs) = inputs {
                    assert!(inputs.is_valid(row), "missing original OVER frame input");
                    buffer.last_mut().unwrap().set_input(Some(
                        FrameInput::decode(inputs.value(row)).expect("restore OVER frame input"),
                    ));
                }
                buffer.last_mut().unwrap().restore_string_views(
                    aggregator.arithmetic_width,
                    &aggregator
                        .string_view_slots
                        .iter()
                        .map(|&slot| aggregator.kinds[slot])
                        .collect::<Vec<_>>(),
                );
            }
        }
        assert!(
            !aggregator.capture_inputs
                || aggregator
                    .keys
                    .values()
                    .flatten()
                    .all(|row| row.input().is_some()),
            "mixed legacy and retained OVER frame inputs"
        );
        if let Some(maps) = &mut aggregator.range_order {
            for (key, rows) in &aggregator.keys {
                let mut times: Vec<i64> = rows.iter().map(|row| row.rt).collect();
                times.dedup();
                maps.insert(key.clone(), HeapRangeOrder::restored(&times));
            }
        }
        aggregator
    }
}

/// Window-function code: a SQL `OVER` analytic function that is *not* a mergeable aggregate.
pub(crate) fn is_window_function_kind(kind: i64) -> bool {
    (10..=12).contains(&kind)
}

/// Per-key running state for one OVER window function. Unlike the aggregate path these are not
/// DataFusion accumulators (DataFusion's window evaluators expose no serializable state); we own the
/// small running state so it checkpoints, computing it incrementally in rowtime order like Flink's
/// own `OverAggregate` (see divergences/11).
#[derive(Clone)]
pub(crate) enum WindowFnState {
    /// `ROW_NUMBER()` over `ROWS UNBOUNDED PRECEDING` — a per-partition counter (1-based).
    RowNumber(i64),
    /// `RANK()` — `count` rows seen, `rank` of the current order-value group, `last` order value.
    /// Tied order values share a rank; the next value's rank jumps to its row position (gaps).
    Rank {
        count: i64,
        rank: i64,
        last: Option<i64>,
    },
    /// `DENSE_RANK()` — increments only when the order value changes, so ranks are gap-free.
    DenseRank { dense: i64, last: Option<i64> },
}

impl WindowFnState {
    fn new(kind: i64) -> Self {
        match kind {
            10 => WindowFnState::RowNumber(0),
            11 => WindowFnState::Rank {
                count: 0,
                rank: 0,
                last: None,
            },
            12 => WindowFnState::DenseRank {
                dense: 0,
                last: None,
            },
            other => panic!("unsupported window function kind: {other}"),
        }
    }

    /// Advances the state for the current row (whose ORDER BY value is `rt`) and returns its value.
    /// Rows are fed in ascending order, so tied order values arrive consecutively.
    fn next(&mut self, rt: i64) -> ScalarValue {
        match self {
            WindowFnState::RowNumber(n) => {
                *n += 1;
                ScalarValue::Int64(Some(*n))
            }
            WindowFnState::Rank { count, rank, last } => {
                *count += 1;
                if *last != Some(rt) {
                    *rank = *count;
                    *last = Some(rt);
                }
                ScalarValue::Int64(Some(*rank))
            }
            WindowFnState::DenseRank { dense, last } => {
                if *last != Some(rt) {
                    *dense += 1;
                    *last = Some(rt);
                }
                ScalarValue::Int64(Some(*dense))
            }
        }
    }

    fn result_type(&self) -> DataType {
        DataType::Int64
    }

    /// The checkpointable running state, as scalars (one or more per function).
    fn state(&self) -> Vec<ScalarValue> {
        let i = |v: i64| ScalarValue::Int64(Some(v));
        match self {
            WindowFnState::RowNumber(n) => vec![i(*n)],
            WindowFnState::Rank { count, rank, last } => {
                vec![i(*count), i(*rank), ScalarValue::Int64(*last)]
            }
            WindowFnState::DenseRank { dense, last } => vec![i(*dense), ScalarValue::Int64(*last)],
        }
    }

    fn state_types(&self) -> Vec<DataType> {
        match self {
            WindowFnState::RowNumber(_) => vec![DataType::Int64],
            WindowFnState::Rank { .. } => vec![DataType::Int64; 3],
            WindowFnState::DenseRank { .. } => vec![DataType::Int64; 2],
        }
    }

    fn restore_state(&mut self, state: &[ScalarValue]) {
        let int = |scalar: &ScalarValue| match scalar {
            ScalarValue::Int64(value) => *value,
            _ => None,
        };
        match self {
            WindowFnState::RowNumber(n) => *n = int(&state[0]).unwrap_or(0),
            WindowFnState::Rank { count, rank, last } => {
                *count = int(&state[0]).unwrap_or(0);
                *rank = int(&state[1]).unwrap_or(0);
                *last = int(&state[2]);
            }
            WindowFnState::DenseRank { dense, last } => {
                *dense = int(&state[0]).unwrap_or(0);
                *last = int(&state[1]);
            }
        }
    }
}

/// OVER window functions (ROW_NUMBER today; RANK/DENSE_RANK/FIRST_VALUE/LAST_VALUE to follow),
/// computed incrementally per partition key in rowtime order. The sibling of {@link OverAggregator}
/// for the non-aggregate `OVER` functions: same `[rt, key0..]` sub-batch in, one result column per
/// function out, but driven by per-key {@link WindowFnState} rather than DataFusion accumulators.
pub(crate) struct WindowFunctionOver {
    kinds: Vec<i64>,
    // Keyed by arrow-row bytes, probed borrowed (see OverAggregator).
    keys: HashMap<ByteKey, Vec<WindowFnState>>,
    key_converter: Option<RowConverter>,
    key_types: Vec<DataType>,
    // Managed-memory accounting (see OverAggregator): fixed per-key state, tracked on key creation.
    track: bool,
    bytes: usize,
}

impl WindowFunctionOver {
    pub(crate) fn new(kinds: Vec<i64>) -> Self {
        WindowFunctionOver {
            kinds,
            keys: HashMap::default(),
            key_converter: None,
            key_types: Vec::new(),
            track: false,
            bytes: 0,
        }
    }

    /// One key's fixed state footprint (the window-function states plus the map entry).
    fn key_state_bytes(&self, key: &[u8]) -> usize {
        byte_key_bytes(key) + self.kinds.len() * std::mem::size_of::<WindowFnState>()
    }

    fn recompute_bytes(&mut self) {
        self.bytes = self
            .keys
            .keys()
            .map(|key| self.key_state_bytes(&key.0))
            .sum();
    }

    fn states(&mut self, key: &[u8]) -> &mut Vec<WindowFnState> {
        if !self.keys.contains_key(key) {
            let fresh: Vec<WindowFnState> =
                self.kinds.iter().map(|&k| WindowFnState::new(k)).collect();
            self.keys.insert(ByteKey::from(key), fresh);
        }
        self.keys.get_mut(key).expect("state just ensured")
    }

    /// Advances each function per row in rowtime order and returns `[result0..]` in input order.
    pub(crate) fn update(&mut self, batch: &RecordBatch) -> RecordBatch {
        let rt = column_i64(batch, "rt");
        let key_arrays = key_arrays(batch);
        self.key_types = key_types(&key_arrays);
        let n = batch.num_rows();
        let num = self.kinds.len();
        let keys_encoded = encode_keys(&mut self.key_converter, &key_arrays, n);
        // Stable sort by rowtime: rows of equal rowtime keep input (arrival) order, matching Flink's
        // ROWS-frame tie order.
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by_key(|&row| rt.value(row));
        let mut results: Vec<Vec<ScalarValue>> = vec![vec![ScalarValue::Null; n]; num];
        for &row in &order {
            let key = keys_encoded.row(row).data();
            let keys_before = self.keys.len();
            for (i, state) in self.states(key).iter_mut().enumerate() {
                results[i][row] = state.next(rt.value(row));
            }
            if self.track && self.keys.len() > keys_before {
                self.bytes += self.key_state_bytes(key);
            }
        }
        let mut fields = Vec::with_capacity(num);
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(num);
        for (i, &kind) in self.kinds.iter().enumerate() {
            let result_type = WindowFnState::new(kind).result_type();
            fields.push(Field::new(format!("result{i}"), result_type.clone(), true));
            columns.push(scalars_to_array(
                std::mem::take(&mut results[i]),
                &result_type,
            ));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .expect("failed to build window-function result batch")
    }

    /// Serializes the per-key running state (`[key0.., state…]`, one row per key), the optional
    /// retention stamp riding as a trailing per-key column.
    fn snapshot(&mut self, retention: RetentionStamps) -> Vec<u8> {
        let state_types: Vec<DataType> = self
            .kinds
            .iter()
            .flat_map(|&k| WindowFnState::new(k).state_types())
            .collect();
        let mut keys: Vec<&[u8]> = Vec::new();
        let mut state_columns: Vec<Vec<ScalarValue>> = vec![Vec::new(); state_types.len()];
        let mut stamps: Vec<i64> = Vec::new();
        for (key, states) in self.keys.iter() {
            keys.push(&key.0);
            let mut column = 0;
            for state in states {
                for scalar in state.state() {
                    state_columns[column].push(scalar);
                    column += 1;
                }
            }
            if let Some((_, per_key)) = retention {
                stamps.push(
                    per_key
                        .get(key)
                        .copied()
                        .expect("window-function retention stamp"),
                );
            }
        }
        let mut fields = key_fields(&self.key_types);
        let mut columns = decode_byte_keys(self.key_converter.as_ref(), &keys, &self.key_types);
        for (index, state_type) in state_types.iter().enumerate() {
            fields.push(Field::new(
                format!("state{index}"),
                state_type.clone(),
                true,
            ));
        }
        for (index, scalars) in state_columns.into_iter().enumerate() {
            columns.push(scalars_to_array(scalars, &state_types[index]));
        }
        if let Some((name, _)) = retention {
            fields.push(Field::new(name, DataType::Int64, false));
            columns.push(Arc::new(Int64Array::from(stamps)));
        }
        write_ipc(
            &RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
                .expect("failed to build window-function snapshot batch"),
        )
    }

    fn restore(kinds: Vec<i64>, bytes: &[u8], stamps: &mut HashMap<ByteKey, i64>) -> Self {
        let mut over = WindowFunctionOver::new(kinds);
        let state_counts: Vec<usize> = over
            .kinds
            .iter()
            .map(|&k| WindowFnState::new(k).state_types().len())
            .collect();
        let state_total: usize = state_counts.iter().sum();
        for batch in read_ipc(bytes) {
            let retention = retention_stamps(&batch);
            let arity = batch.num_columns() - state_total - retention.is_some() as usize;
            let key_arrays: Vec<&ArrayRef> = (0..arity).map(|j| batch.column(j)).collect();
            over.key_types = key_types(&key_arrays);
            let keys_encoded = encode_keys(&mut over.key_converter, &key_arrays, batch.num_rows());
            for row in 0..batch.num_rows() {
                let key = keys_encoded.row(row).data();
                let mut column = arity;
                for (i, state) in over.states(key).iter_mut().enumerate() {
                    let count = state_counts[i];
                    let scalars: Vec<ScalarValue> = (column..column + count)
                        .map(|c| {
                            ScalarValue::try_from_array(batch.column(c), row).expect("state scalar")
                        })
                        .collect();
                    state.restore_state(&scalars);
                    column += count;
                }
                if let Some(stamp_column) = retention {
                    stamps.insert(ByteKey::from(key), stamp_column.value(row));
                }
            }
        }
        over
    }
}

/// The optional per-key retention column a snapshot carries — the column name
/// ([`CLEANUP_AT_COLUMN`] for the deadline schemes, [`TTL_TS_COLUMN`] for the proctime per-value
/// TTL) with the stamp per key. `None` while retention is off, keeping those snapshots
/// byte-identical to the pre-retention format.
type RetentionStamps<'a> = Option<(&'static str, &'a HashMap<ByteKey, i64>)>;

/// How idle-state retention bounds an OVER shape — Flink runs three schemes, by shape (see
/// {@link OverWindowAggregator::retention_scheme}).
#[derive(PartialEq)]
enum RetentionScheme {
    /// One per-key processing-time cleanup deadline at 1.5x the retention, clearing the key's
    /// whole state when it fires (rowtime shapes and the proctime bounded-ROWS frame).
    Deadline,
    /// Per-value `StateTtlConfig` on the running accumulator (the proctime unbounded fold).
    ValueTtl,
    /// No retention at all (the bounded-RANGE rowtime frame — Flink's function takes none).
    None,
}

/// The trailing retention column of a snapshot batch, if it carries one — read by name so a
/// snapshot restores across a retention flip in either direction (adopt or shed).
pub(crate) fn retention_stamps(batch: &RecordBatch) -> Option<&Int64Array> {
    [CLEANUP_AT_COLUMN, TTL_TS_COLUMN]
        .iter()
        .find_map(|name| batch.column_by_name(name))
        .map(|column| {
            column
                .as_any()
                .downcast_ref()
                .expect("retention stamp column")
        })
}

/// The inner per-key computation of a columnar OVER: mergeable aggregates (DataFusion accumulators)
/// or non-aggregate window functions ({@link WindowFunctionOver}). Both take a `[rt, value?, key0..]`
/// sub-batch and return one result column per output, in input row order.
pub(crate) enum OverInner {
    Aggregates(OverAggregator),
    Bounded(BoundedOverAggregator),
    WindowFunctions(WindowFunctionOver),
}

impl OverInner {
    fn new(value_types: Vec<i64>, kinds: Vec<i64>, frame_kind: i64, frame_offset: i64) -> Self {
        if kinds.iter().all(|&k| is_window_function_kind(k)) {
            OverInner::WindowFunctions(WindowFunctionOver::new(kinds))
        } else if matches!(frame_kind, 0 | 3) {
            OverInner::Aggregates(
                OverAggregator::new(value_types, kinds).with_rows_frame(frame_kind == 3),
            )
        } else {
            // frame_kind 1 = bounded ROWS, 2 = bounded RANGE.
            OverInner::Bounded(BoundedOverAggregator::new(
                value_types,
                kinds,
                frame_kind == 1,
                frame_offset,
            ))
        }
    }

    fn update(&mut self, batch: &RecordBatch) -> RecordBatch {
        match self {
            OverInner::Aggregates(inner) => inner.update(batch),
            OverInner::Bounded(inner) => inner.update(batch),
            OverInner::WindowFunctions(inner) => inner.update(batch),
        }
    }

    fn snapshot(&mut self, retention: RetentionStamps) -> Vec<u8> {
        match self {
            OverInner::Aggregates(inner) => inner.snapshot(retention),
            OverInner::Bounded(inner) => inner.snapshot(retention),
            OverInner::WindowFunctions(inner) => inner.snapshot(retention),
        }
    }

    /// Drops one key's fold/frame state (Flink's `cleanupState`), settling the tracked bytes.
    fn clear_key(&mut self, key: &[u8]) {
        match self {
            OverInner::Aggregates(inner) => {
                if let Some(states) = inner.keys.remove(key) {
                    if inner.track {
                        inner.bytes -= byte_key_bytes(key)
                            + states.len() * std::mem::size_of::<OverAggState>()
                            + states.iter().map(OverAggState::heap_bytes).sum::<usize>();
                    }
                }
            }
            OverInner::Bounded(inner) => {
                if let Some(map) = inner.range_order.as_mut().and_then(|maps| maps.remove(key)) {
                    if inner.track {
                        inner.bytes -= byte_key_bytes(key) + map.bytes();
                    }
                }
                if let Some(buffer) = inner.keys.remove(key) {
                    if inner.track {
                        inner.bytes -= byte_key_bytes(key)
                            + buffer.len() * inner.row_bytes()
                            + inner.fold_bytes()
                            + buffer.iter().map(BufferedRow::text_bytes).sum::<usize>();
                    }
                }
            }
            OverInner::WindowFunctions(inner) => {
                if inner.keys.remove(key).is_some() && inner.track {
                    inner.bytes -= inner.key_state_bytes(key);
                }
            }
        }
    }

    /// The keys currently holding fold/frame state (for retention-migration stamping at restore).
    fn state_keys(&self) -> Vec<ByteKey> {
        match self {
            OverInner::Aggregates(inner) => inner.keys.keys().cloned().collect(),
            OverInner::Bounded(inner) => inner.keys.keys().cloned().collect(),
            OverInner::WindowFunctions(inner) => inner.keys.keys().cloned().collect(),
        }
    }

    /// Turns on state tracking and computes the current footprint (the restore path scans once).
    fn start_tracking(&mut self) {
        match self {
            OverInner::Aggregates(inner) => {
                inner.track = true;
                inner.recompute_bytes();
            }
            OverInner::Bounded(inner) => {
                inner.track = true;
                inner.recompute_bytes();
            }
            OverInner::WindowFunctions(inner) => {
                inner.track = true;
                inner.recompute_bytes();
            }
        }
    }

    /// The tracked per-key state footprint (zero until tracking starts).
    fn state_bytes(&self) -> usize {
        match self {
            OverInner::Aggregates(inner) => inner.bytes,
            OverInner::Bounded(inner) => inner.bytes,
            OverInner::WindowFunctions(inner) => inner.bytes,
        }
    }

    fn restore(
        value_types: Vec<i64>,
        kinds: Vec<i64>,
        frame_kind: i64,
        frame_offset: i64,
        bytes: &[u8],
        stamps: &mut HashMap<ByteKey, i64>,
    ) -> Self {
        if kinds.iter().all(|&k| is_window_function_kind(k)) {
            OverInner::WindowFunctions(WindowFunctionOver::restore(kinds, bytes, stamps))
        } else if matches!(frame_kind, 0 | 3) {
            OverInner::Aggregates(
                OverAggregator::restore(value_types, kinds, bytes, stamps)
                    .with_rows_frame(frame_kind == 3),
            )
        } else {
            OverInner::Bounded(BoundedOverAggregator::restore(
                value_types,
                kinds,
                frame_kind == 1,
                frame_offset,
                bytes,
                stamps,
            ))
        }
    }

    /// Number of trailing snapshot columns that are state rather than the partition key.
    fn snapshot_state_columns(&self) -> usize {
        match self {
            OverInner::Aggregates(inner) => {
                inner.state_types().len() + inner.kinds.iter().filter(|&&kind| kind >= 100).count()
            }
            OverInner::Bounded(inner) => {
                1 + inner.kinds.len()
                    + inner.fold_types.len()
                    + inner.capture_inputs as usize
                    + inner
                        .keys
                        .values()
                        .flatten()
                        .any(|row| row.processing_clock().is_some()) as usize
            }
            OverInner::WindowFunctions(inner) => inner
                .kinds
                .iter()
                .map(|&kind| WindowFnState::new(kind).state_types().len())
                .sum(),
        }
    }

    /// Seeds the key codec from declared key types, so persisted fold keys decode before any
    /// batch arrives.
    fn seed_key_codec(&mut self, key_types: &[DataType]) {
        match self {
            OverInner::Aggregates(inner) => {
                inner.key_converter = Some(key_row_converter_from_types(key_types));
                inner.key_types = key_types.to_vec();
            }
            OverInner::WindowFunctions(inner) => {
                inner.key_converter = Some(key_row_converter_from_types(key_types));
                inner.key_types = key_types.to_vec();
            }
            OverInner::Bounded(inner) => {
                inner.key_converter = Some(key_row_converter_from_types(key_types));
                inner.key_types = key_types.to_vec();
            }
        }
    }

    /// The fold-state column types the persistent store round-trips per key — the same scalars
    /// the raw snapshot rides.
    #[cfg(feature = "rocksdb-state")]
    fn store_state_types(&self) -> Vec<DataType> {
        match self {
            OverInner::Aggregates(inner) => inner
                .kinds
                .iter()
                .zip(&inner.value_types)
                .flat_map(|(&kind, vt)| OverAggState::new(kind, vt).state_types())
                .collect(),
            OverInner::WindowFunctions(inner) => inner
                .kinds
                .iter()
                .flat_map(|&kind| WindowFnState::new(kind).state_types())
                .collect(),
            OverInner::Bounded(_) => Vec::new(), // per-key state is the frames table, not a fold row
        }
    }

    /// Rebuilds one key's running state from persisted scalars — the same emit()/restore round
    /// trip the raw snapshot uses.
    #[cfg(feature = "rocksdb-state")]
    fn seed_key(&mut self, key: &[u8], scalars: &[ScalarValue]) {
        match self {
            OverInner::Aggregates(inner) => {
                let mut column = 0;
                for state in inner.states(key).iter_mut() {
                    let count = state.state_types().len();
                    state.restore_state(&scalars[column..column + count]);
                    column += count;
                }
            }
            OverInner::WindowFunctions(inner) => {
                let counts: Vec<usize> = inner
                    .kinds
                    .iter()
                    .map(|&kind| WindowFnState::new(kind).state_types().len())
                    .collect();
                let mut column = 0;
                for (i, state) in inner.states(key).iter_mut().enumerate() {
                    state.restore_state(&scalars[column..column + counts[i]]);
                    column += counts[i];
                }
            }
            OverInner::Bounded(_) => unreachable!("bounded OVER frames keep no fold row"),
        }
    }

    /// One folded key's updated state scalars, for the write-through.
    #[cfg(feature = "rocksdb-state")]
    fn export_key(&self, key: &[u8]) -> Vec<ScalarValue> {
        match self {
            OverInner::Aggregates(inner) => inner
                .keys
                .get(key)
                .expect("fired key folded")
                .iter()
                .flat_map(OverAggState::state)
                .collect(),
            OverInner::WindowFunctions(inner) => inner
                .keys
                .get(key)
                .expect("fired key folded")
                .iter()
                .flat_map(WindowFnState::state)
                .collect(),
            OverInner::Bounded(_) => unreachable!("bounded OVER frames keep no fold row"),
        }
    }

    /// Drops the resident fold map — in store mode RocksDB owns the state between bundles.
    #[cfg(feature = "rocksdb-state")]
    fn clear_resident(&mut self) {
        match self {
            OverInner::Aggregates(inner) => inner.keys.clear(),
            OverInner::Bounded(inner) => inner.keys.clear(),
            OverInner::WindowFunctions(inner) => inner.keys.clear(),
        }
    }
}

/// The fold-state column types the persistent OVER store carries per key, or `None` when the
/// shape cannot run on it: a mix of window functions and aggregates (which the planner never
/// builds — this is defensive). A bounded frame keeps no fold row (its per-key state is the
/// frames table), so it declares an empty fold layout; the proctime shapes share the rowtime
/// layouts (their ordering key is the arrival sequence).
#[cfg(feature = "rocksdb-state")]
pub(crate) fn rocks_over_state_types(
    value_types: &[i64],
    kinds: &[i64],
    frame_kind: i64,
    _proctime: bool,
) -> Option<Vec<DataType>> {
    if !matches!(frame_kind, 0 | 3) {
        return Some(Vec::new());
    }
    if kinds.iter().all(|&kind| is_window_function_kind(kind)) {
        return Some(
            kinds
                .iter()
                .flat_map(|&kind| WindowFnState::new(kind).state_types())
                .collect(),
        );
    }
    if kinds.iter().any(|&kind| is_window_function_kind(kind)) {
        return None;
    }
    Some(
        kinds
            .iter()
            .zip(value_types)
            .flat_map(|(&kind, &vt)| OverAggState::new(kind, &value_data_type(vt)).state_types())
            .collect(),
    )
}

/// The bounded shapes' input values plus raw arithmetic state (empty for unbounded shapes).
#[cfg(feature = "rocksdb-state")]
pub(crate) fn rocks_over_frame_value_types(
    value_types: &[i64],
    kinds: &[i64],
    frame_kind: i64,
) -> Vec<DataType> {
    if matches!(frame_kind, 0 | 3) {
        return Vec::new();
    }
    let mut types = value_types
        .iter()
        .map(|&code| value_data_type(code))
        .collect::<Vec<_>>();
    types.extend(
        BoundedOverAggregator::new(value_types.to_vec(), kinds.to_vec(), frame_kind == 1, 0)
            .fold_types,
    );
    types
}

/// The unbounded fold's DISTINCT seen-set element types, in store slot order (empty when no
/// aggregate is DISTINCT or the frame is bounded — a bounded frame recomputes DISTINCT from its
/// buffered rows and keeps no set).
#[cfg(feature = "rocksdb-state")]
pub(crate) fn rocks_over_distinct_element_types(
    value_types: &[i64],
    kinds: &[i64],
    frame_kind: i64,
) -> Vec<DataType> {
    if !matches!(frame_kind, 0 | 3) {
        return Vec::new();
    }
    kinds
        .iter()
        .zip(value_types)
        .filter(|(&kind, _)| kind >= 100)
        .map(|(_, &vt)| value_data_type(vt))
        .collect()
}

/// Columnar OVER: buffers whole input batches, and on a watermark emits the rows it has completed
/// (rowtime <= watermark) with the running aggregate / window-function column(s) appended — the input
/// columns pass straight through, so the data stays Arrow end to end. The {@link OverInner} does the
/// per-key running fold; this layer adds the buffering, the complete/pending split, the rowtime→millis
/// conversion the inner expects, and the passthrough.
pub(crate) struct OverWindowAggregator {
    inner: OverInner,
    heap_snapshot_probe: Option<HeapSnapshotProbe>,
    rt_column: usize,
    /// One input value-column index per aggregate (each aggregate reads its own), or empty for
    /// functions with no argument (e.g. ROW_NUMBER).
    value_columns: Vec<usize>,
    key_columns: Vec<usize>,
    buffered: Vec<RecordBatch>,
    input_schema: Option<SchemaRef>,
    /// Proctime OVER: order by arrival rather than a rowtime, emitting each batch's rows eagerly (no
    /// watermark). The ordering key is a monotonic arrival sequence the operator assigns, so the
    /// existing rowtime fold/frames apply unchanged; `next_seq` is the running counter.
    proctime: bool,
    next_seq: i64,
    watermark: i64,
    /// Cumulative rowtime records rejected because their timestamp is behind the watermark.
    pub(crate) late_drops: u64,
    /// Idle-state min retention millis (`table.exec.state.ttl`). Flink retention-bounds OVER
    /// three ways by shape ({@link RetentionScheme}); the deadline schemes enable iff this is
    /// `> 1` (Flink's literal `minRetentionTime > 1`), the per-value TTL iff `> 0`.
    min_retention_ms: i64,
    /// The planner-derived max deadline horizon, `min * 3 / 2` (Flink `TableConfigUtils`), saturating.
    max_retention_ms: i64,
    /// Per-key cleanup deadline (Flink's cleanup-time ValueState plus its registered timer),
    /// enforced by event-time watermarks for bounded RANGE, otherwise processing-time touches
    /// and sweeps (divergences/28). Keyed like the inner fold state.
    cleanup_state: HashMap<ByteKey, i64>,
    range_timers: HashMap<ByteKey, RangeTimers>,
    proc_rows: HashMap<ByteKey, ProcRowsState>,
    processing_rows_external_timers: bool,
    event_cleanup_external_timers: bool,
    event_polling: bool,
    polling_bound: bool,
    event_cleanup_unarmed: ahash::HashSet<ByteKey>,
    /// Per-key last-write wall clock for the proctime unbounded shape's per-value TTL
    /// (`StateTtlConfig`, OnCreateAndWrite / NeverReturnExpired — stamped on every processed row).
    last_write_ms: HashMap<ByteKey, i64>,
    /// Rowtime deferral counts: buffered rows per key the watermark has not folded yet. Flink's
    /// fired cleanup timer leaves such a key intact and re-registers. Maintained only while the
    /// deadline scheme is cleaning (keying pushed batches costs nothing otherwise); entries exist
    /// only while the count is positive, and re-derive from the buffer at restore.
    pending_rows: HashMap<ByteKey, u32>,
    /// When the last full sweep ran; it reclaims keys never touched again, at most once per
    /// min-retention period.
    last_sweep_ms: i64,
    /// Tracked footprint of the retention maps (their keys move only on entry create/remove).
    retention_bytes: usize,
    /// Keys pushed batches by the PARTITION BY columns for the retention bookkeeping; encodes
    /// byte-identically to the inner's converter (same columns, same codec).
    key_converter: Option<RowConverter>,
    pub(crate) memory: OperatorMemory,
    /// Persistent-state mode: pending rows, per-key fold state, bounded-frame buffers, and
    /// distinct seen-sets live in RocksDB; the in-memory `buffered` batches and the inner's key
    /// map stay empty between bundles.
    #[cfg(feature = "rocksdb-state")]
    store: Option<crate::state::RocksOverAggStore>,
    #[cfg(feature = "rocksdb-state")]
    metadata_updates: metadata_updates::MetadataUpdates,
    /// Point deletes a cleanup staged this call (an expired key clearing its fold or stamp row
    /// silently), written with the call's other store writes so a restore cannot resurrect the
    /// cleared state.
    #[cfg(feature = "rocksdb-state")]
    store_tombstones: Vec<Vec<u8>>,
    /// Prefix ranges a cleanup staged this call (a cleared key's frame buffer or seen-sets).
    #[cfg(feature = "rocksdb-state")]
    store_range_deletes: Vec<Vec<u8>>,
    #[cfg(feature = "rocksdb-state")]
    store_state_types: Vec<DataType>,
    #[cfg(feature = "rocksdb-state")]
    store_key_types: Vec<DataType>,
    /// The DISTINCT aggregate positions of the unbounded fold, in store slot order.
    #[cfg(feature = "rocksdb-state")]
    distinct_slots: Vec<usize>,
    key_timestamp_precisions: Vec<i32>,
    canonical_distinct: ahash::HashSet<usize>,
    canonical_distinct_loading: bool,
    canonical_frame_import: Option<canonical::FrameImport>,
    canonical_callbacks_import: Option<canonical::CallbackImport>,
    frame_clock: i64,
}

impl OverWindowAggregator {
    pub(crate) fn new(
        value_types: Vec<i64>,
        kinds: Vec<i64>,
        rt_column: usize,
        value_columns: Vec<usize>,
        key_columns: Vec<usize>,
        frame_kind: i64,
        frame_offset: i64,
        proctime: bool,
    ) -> Self {
        let key_arity = key_columns.len();
        OverWindowAggregator {
            inner: OverInner::new(value_types, kinds, frame_kind, frame_offset),
            heap_snapshot_probe: None,
            rt_column,
            value_columns,
            key_columns,
            buffered: Vec::new(),
            input_schema: None,
            proctime,
            next_seq: 0,
            watermark: i64::MIN,
            late_drops: 0,
            min_retention_ms: 0,
            max_retention_ms: 0,
            cleanup_state: HashMap::default(),
            range_timers: HashMap::default(),
            proc_rows: HashMap::default(),
            processing_rows_external_timers: false,
            event_cleanup_external_timers: false,
            event_polling: false,
            polling_bound: false,
            event_cleanup_unarmed: ahash::HashSet::default(),
            last_write_ms: HashMap::default(),
            pending_rows: HashMap::default(),
            last_sweep_ms: 0,
            retention_bytes: 0,
            key_converter: None,
            memory: OperatorMemory::unaccounted(),
            #[cfg(feature = "rocksdb-state")]
            store: None,
            #[cfg(feature = "rocksdb-state")]
            metadata_updates: metadata_updates::MetadataUpdates::default(),
            #[cfg(feature = "rocksdb-state")]
            store_tombstones: Vec::new(),
            #[cfg(feature = "rocksdb-state")]
            store_range_deletes: Vec::new(),
            #[cfg(feature = "rocksdb-state")]
            store_state_types: Vec::new(),
            #[cfg(feature = "rocksdb-state")]
            store_key_types: Vec::new(),
            #[cfg(feature = "rocksdb-state")]
            distinct_slots: Vec::new(),
            key_timestamp_precisions: vec![-1; key_arity],
            canonical_distinct: ahash::HashSet::default(),
            canonical_distinct_loading: false,
            canonical_frame_import: None,
            canonical_callbacks_import: None,
            frame_clock: i64::MIN,
        }
    }

    pub(crate) fn with_heap_snapshot_probe(
        &mut self,
        object: jni::objects::GlobalRef,
        max_parallelism: usize,
    ) {
        assert!(
            matches!(&self.inner, OverInner::Bounded(inner)
                if inner.range_order.is_some() || !inner.string_view_slots.is_empty()),
            "heap incremental OVER copy probe shape"
        );
        self.heap_snapshot_probe = Some(HeapSnapshotProbe {
            object,
            max_parallelism,
        });
    }

    pub(crate) fn with_key_timestamp_precisions(
        mut self,
        key_timestamp_precisions: Vec<i32>,
    ) -> Self {
        self.key_timestamp_precisions = key_timestamp_precisions;
        self
    }

    /// Sets the idle-state retention (`table.exec.state.ttl`) in millis. The max deadline horizon
    /// Processing ROWS preserves the planner's signed wrapping `minRetentionTime * 3 / 2`.
    /// Other existing shapes retain their previous saturating migration horizon.
    pub(crate) fn with_state_retention(mut self, min_retention_ms: i64) -> Self {
        self.min_retention_ms = min_retention_ms.max(0);
        self.max_retention_ms = if self.processing_rows() {
            self.min_retention_ms.wrapping_mul(3) / 2
        } else {
            self.min_retention_ms.saturating_mul(3) / 2
        };
        self
    }

    /// Which of Flink's three retention schemes this OVER shape runs. The rowtime shapes and the
    /// proctime bounded-ROWS frame keep one per-key processing-time cleanup deadline
    /// (`KeyedProcessFunctionWithCleanupState`); the proctime unbounded fold puts a per-value
    /// `StateTtlConfig` on its accumulator; and the bounded-RANGE rowtime function takes no
    /// retention at all — its event-time frame eviction already bounds state, so
    /// `table.exec.state.ttl` changes nothing there, exactly as in Flink.
    fn retention_scheme(&self) -> RetentionScheme {
        match (&self.inner, self.proctime) {
            (OverInner::Bounded(inner), _) if !inner.rows_frame => RetentionScheme::None,
            (OverInner::Bounded(_), true) => RetentionScheme::Deadline,
            (_, true) => RetentionScheme::ValueTtl,
            (_, false) => RetentionScheme::Deadline,
        }
    }

    /// Whether the deadline scheme is cleaning — Flink's exact enablement quirk: strictly greater
    /// than ONE millisecond, not zero.
    fn deadline_cleaning(&self) -> bool {
        self.retention_scheme() == RetentionScheme::Deadline && self.min_retention_ms > 1
    }

    /// Whether the proctime-unbounded per-value TTL is on (enabled iff the retention is positive —
    /// the `StateTtlConfig` threshold, not the deadline schemes' `> 1`).
    fn value_ttl_on(&self) -> bool {
        self.retention_scheme() == RetentionScheme::ValueTtl && self.min_retention_ms > 0
    }

    /// The per-value TTL ruleset for a proctime-unbounded touch.
    fn value_ttl(&self, now_ms: i64) -> StateTtl {
        match self.retention_scheme() {
            RetentionScheme::ValueTtl => StateTtl::new(self.min_retention_ms, now_ms),
            _ => StateTtl::disabled(),
        }
    }

    /// Flink's `registerProcessingCleanupTimer`: the deadline moves to `now + maxRetention` only
    /// when the key has none, or the current one would land within a min-retention of now.
    fn register_cleanup(&mut self, key: &[u8], now_ms: i64) {
        let (armed, minimum) = if self.processing_rows() || self.event_cleanup_external_timers {
            (
                now_ms.wrapping_add(self.max_retention_ms),
                now_ms.wrapping_add(self.min_retention_ms),
            )
        } else {
            (
                now_ms.saturating_add(self.max_retention_ms),
                now_ms.saturating_add(self.min_retention_ms),
            )
        };
        match self.cleanup_state.get_mut(key) {
            Some(deadline) => {
                if minimum > *deadline {
                    *deadline = armed;
                    #[cfg(feature = "rocksdb-state")]
                    if self.store.is_some() {
                        self.metadata_updates.mark(key);
                    }
                    if self.event_cleanup_unarmed.remove(key) {
                        self.retention_bytes -= byte_key_bytes(key);
                    }
                }
            }
            None => {
                self.retention_bytes += byte_key_bytes(key);
                self.cleanup_state.insert(ByteKey::from(key), armed);
                self.mark_store_metadata(key);
                if self.event_cleanup_unarmed.remove(key) {
                    self.retention_bytes -= byte_key_bytes(key);
                }
            }
        }
    }

    #[cfg(not(feature = "rocksdb-state"))]
    fn mark_store_metadata(&mut self, _key: &[u8]) {}

    /// Flink's `cleanupState`: drops the key's fold/frame state and its retention stamp, silently
    /// (emitting nothing). On the persistent store the fold row tombstones with the call's other
    /// writes, so a restore cannot resurrect the cleared fold.
    fn clear_key(&mut self, key: &[u8]) {
        if let Some(probe) = &self.heap_snapshot_probe {
            let OverInner::Bounded(inner) = &self.inner else {
                unreachable!();
            };
            let columns = decode_byte_keys(inner.key_converter.as_ref(), &[key], &inner.key_types);
            let batch = RecordBatch::try_new_with_options(
                Arc::new(Schema::new(key_fields(&inner.key_types))),
                columns,
                &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)),
            )
            .expect("OVER heap probe key");
            let indices: Vec<usize> = (0..inner.key_types.len()).collect();
            let group = flink_key_group(
                binary_row_hash(&batch, &indices, 0, &self.key_timestamp_precisions),
                probe.max_parallelism,
            ) as i32;
            probe.call(group, key, true, false);
        }
        self.inner.clear_key(key);
        #[cfg(feature = "rocksdb-state")]
        self.stage_fold_tombstone(key);
        if self.cleanup_state.remove(key).is_some() {
            self.retention_bytes -= byte_key_bytes(key);
        }
        if self.event_cleanup_unarmed.remove(key) {
            self.retention_bytes -= byte_key_bytes(key);
        }
        if !self.event_polling {
            self.remove_event_ledger(key);
        }
        if self.proc_rows.remove(key).is_some() {
            self.retention_bytes -= byte_key_bytes(key) + std::mem::size_of::<ProcRowsState>();
        }
        if self.last_write_ms.remove(key).is_some() {
            self.retention_bytes -= byte_key_bytes(key);
        }
        self.mark_store_metadata(key);
    }

    /// Lazy stand-in for the fired cleanup timer at a key touch (divergences/28): a timer
    /// registered at T fires once processing time reaches T, so cleared state is observable at
    /// `now >= T`. The rowtime shapes defer while the key still has buffered rows the watermark
    /// has not folded — Flink's fired timer leaves such a key intact; the proctime bounded-ROWS
    /// shape has no deferral and clears its frame unconditionally (the frame restarts short,
    /// exactly as in Flink).
    fn expire_if_due(&mut self, key: &[u8], now_ms: i64) {
        if self.event_cleanup_external_timers {
            return;
        }
        match self.cleanup_state.get(key) {
            Some(&deadline) if now_ms >= deadline && !self.pending_rows.contains_key(key) => {
                self.clear_key(key);
            }
            _ => {}
        }
    }

    /// Reclaims every key idle past its horizon with no further touch — the lazy check never sees
    /// such a key again. Silent, at most once per min-retention period. A deferred key (buffered
    /// rows pending a watermark) re-arms to `now + maxRetention` instead — Flink's fired timer
    /// re-registering.
    fn maybe_sweep(&mut self, now_ms: i64) {
        if self.processing_rows_external_timers
            || self.event_cleanup_external_timers
            || self.independent_distinct_ttl()
        {
            return;
        }
        if now_ms < self.last_sweep_ms.saturating_add(self.min_retention_ms) {
            return;
        }
        self.last_sweep_ms = now_ms;
        if self.deadline_cleaning() {
            let due: Vec<ByteKey> = self
                .cleanup_state
                .iter()
                .filter(|(_, &deadline)| now_ms >= deadline)
                .map(|(key, _)| key.clone())
                .collect();
            for key in due {
                if self.pending_rows.contains_key(&key) {
                    let armed = now_ms.saturating_add(self.max_retention_ms);
                    self.mark_store_metadata(&key.0);
                    self.cleanup_state.insert(key, armed);
                } else {
                    self.clear_key(&key.0);
                }
            }
        } else {
            let ttl = self.value_ttl(now_ms);
            let idle: Vec<ByteKey> = self
                .last_write_ms
                .iter()
                .filter(|(_, &ts)| ttl.expired(ts))
                .map(|(key, _)| key.clone())
                .collect();
            for key in idle {
                self.clear_key(&key.0);
            }
        }
    }

    /// Rowtime arrival under the deadline scheme. Flink registers the cleanup timer on EVERY
    /// element before anything else: an idle key past its deadline is cleared first (its timer
    /// fired before this element arrived, so the next fold restarts fresh), then re-armed under
    /// the hysteresis, and the buffered row joins the deferral count.
    fn register_batch(&mut self, batch: &RecordBatch, now_ms: i64) {
        let key_arrays: Vec<&ArrayRef> =
            self.key_columns.iter().map(|&i| batch.column(i)).collect();
        let keys_encoded = encode_keys(&mut self.key_converter, &key_arrays, batch.num_rows());
        for row in 0..batch.num_rows() {
            let key = keys_encoded.row(row).data();
            self.expire_if_due(key, now_ms);
            if self.deadline_cleaning() {
                self.register_cleanup(key, now_ms);
            }
            match self.pending_rows.get_mut(key) {
                Some(count) => *count += 1,
                None => {
                    self.retention_bytes += byte_key_bytes(key);
                    self.pending_rows.insert(ByteKey::from(key), 1);
                }
            }
        }
    }

    /// Flink's post-fire re-registration: after an event-time fire folds a key's completed rows,
    /// they leave the deferral count and the cleanup deadline re-arms under the same hysteresis.
    fn settle_fired(&mut self, complete: &RecordBatch, now_ms: i64) {
        let key_arrays: Vec<&ArrayRef> = self
            .key_columns
            .iter()
            .map(|&i| complete.column(i))
            .collect();
        let keys_encoded = encode_keys(&mut self.key_converter, &key_arrays, complete.num_rows());
        for row in 0..complete.num_rows() {
            let key = keys_encoded.row(row).data();
            if let Some(count) = self.pending_rows.get_mut(key) {
                *count -= 1;
                if *count == 0 {
                    self.pending_rows.remove(key);
                    self.retention_bytes -= byte_key_bytes(key);
                }
            }
            if self.deadline_cleaning() {
                self.register_cleanup(key, now_ms);
            }
        }
    }

    /// Proctime enforcement at each arrival. Under the per-value TTL an expired accumulator reads
    /// as absent — the fold (and any window-function numbering) restarts from zero, visibly, as
    /// Flink's `NeverReturnExpired` does — and every processed row stamps a fresh last-write.
    /// Under the bounded-ROWS deadline the frame clears unconditionally at the deadline and the
    /// touch re-arms it.
    fn expire_and_stamp(&mut self, batch: &RecordBatch, now_ms: i64, ttl: StateTtl) {
        let key_arrays: Vec<&ArrayRef> =
            self.key_columns.iter().map(|&i| batch.column(i)).collect();
        let keys_encoded = encode_keys(&mut self.key_converter, &key_arrays, batch.num_rows());
        for row in 0..batch.num_rows() {
            let key = keys_encoded.row(row).data();
            if ttl.enabled() {
                if self
                    .last_write_ms
                    .get(key)
                    .is_some_and(|&ts| ttl.expired(ts))
                {
                    self.expire_value_fold(key);
                }
                if self
                    .last_write_ms
                    .insert(ByteKey::from(key), now_ms)
                    .is_none()
                {
                    self.retention_bytes += byte_key_bytes(key);
                }
            } else {
                if !self.processing_rows_external_timers {
                    self.expire_if_due(key, now_ms);
                }
                self.register_cleanup(key, now_ms);
            }
        }
    }

    /// Attaches the persistent store, seeding the key codecs from the declared key types (a
    /// firing may need to decode fold keys before any batch arrives) and the late-data watermark
    /// from the checkpoint the store restored.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn with_store(
        mut self,
        mut store: crate::state::RocksOverAggStore,
        key_types: Vec<DataType>,
    ) -> Self {
        self.watermark = store.watermark();
        self.next_seq = store.next_seq() as i64;
        self.key_converter = Some(key_row_converter_from_types(&key_types));
        self.inner.seed_key_codec(&key_types);
        if let OverInner::Bounded(inner) = &mut self.inner {
            inner.capture_inputs |= store
                .frame_inputs_enabled()
                .expect("OVER frame input marker");
            let count = inner.kinds.len();
            let layouts = [(0, true), (1, false)]
                .into_iter()
                .map(|(version, old)| {
                    let (fold_types, fold_mapping) = inner.legacy_fold_layout(old);
                    let mut types = inner.value_types.clone();
                    types.extend(fold_types);
                    let mut mapping: Vec<_> = (0..count).map(Some).collect();
                    mapping.extend(
                        fold_mapping
                            .into_iter()
                            .map(|column| column.map(|column| column + count)),
                    );
                    (version, types, mapping)
                })
                .collect();
            store = store.with_frame_compatibility(layouts);
            inner.range_order = None;
        }
        self.store_state_types = self.inner.store_state_types();
        self.store_key_types = key_types;
        self.distinct_slots = match &self.inner {
            OverInner::Aggregates(inner) => inner
                .kinds
                .iter()
                .enumerate()
                .filter(|(_, &kind)| kind >= 100)
                .map(|(index, _)| index)
                .collect(),
            _ => Vec::new(),
        };
        self.store = Some(store);
        self
    }

    /// Attaches the task off-heap budget for a backend whose only resident state is the
    /// retention bookkeeping.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn with_read_through_budget(
        mut self,
        budget_bytes: i64,
    ) -> Result<Self, DataFusionError> {
        self.memory
            .attach("over-aggregate", budget_bytes, self.retention_bytes)?;
        Ok(self)
    }

    /// Restore-time hydration of the persistent retention state — the store path's
    /// `adopt_restored_stamps`: fold stamps read from the value prefixes (a pre-retention writer's
    /// `i64::MIN` stamped `restored_at + max`, the enable-flip migration), and the deferral counts
    /// re-derived from the pending table's payload (the pending key is the arrival sequence, so
    /// only the payload's PARTITION BY columns identify the key). Separate deadline rows preserve
    /// pending-only and late-only keys, overriding older fold-prefix deadlines when present.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn adopt_store_retention(
        &mut self,
        restored_at_ms: i64,
    ) -> Result<(), DataFusionError> {
        self.hydrate_store_retention(restored_at_ms)?;
        self.reconcile_store_metadata()
    }

    #[cfg(feature = "rocksdb-state")]
    fn hydrate_store_retention(&mut self, restored_at_ms: i64) -> Result<(), DataFusionError> {
        if self.event_polling {
            self.polling_bound = false;
            self.cleanup_state.clear();
            self.event_cleanup_unarmed.clear();
            self.range_timers.clear();
            self.retention_bytes = 0;
        }
        if self.processing_rows() {
            let before = self.proc_rows_bytes();
            for (key, bytes) in self.store.as_ref().unwrap().scan_proc_rows()? {
                self.proc_rows
                    .insert(ByteKey(key), ProcRowsState::decode(&bytes)?);
            }
            self.retention_bytes = self.retention_bytes - before + self.proc_rows_bytes();
        }
        if self.value_ttl_on() {
            // The proctime unbounded fold: the fold stamps are last-write clocks. A pre-TTL
            // writer's i64::MIN adopts the restore clock as a fresh last write, Flink's
            // enable-TTL migration.
            let store = self.store.as_ref().expect("over rocksdb store");
            for fold in store.scan_folds()? {
                let stamp = if fold.stamp == i64::MIN {
                    restored_at_ms
                } else {
                    fold.stamp
                };
                self.retention_bytes += byte_key_bytes(&fold.key);
                self.last_write_ms.insert(ByteKey(fold.key), stamp);
            }
            return Ok(());
        }
        if self.range_offset().is_some() {
            let store = self.store.as_ref().expect("over rocksdb store");
            let stamps = store.scan_stamps()?;
            let frames = store.scan_frames()?;
            let pending = store.scan_pending(&store.payload_schema())?;
            for (key, bytes) in store.scan_range_timers()? {
                self.range_timers
                    .insert(ByteKey(key), RangeTimers::decode(&bytes)?);
            }
            for (key, stamp) in stamps {
                self.retention_bytes += byte_key_bytes(&key);
                self.cleanup_state.insert(ByteKey(key), stamp);
            }
            for (key, rows) in frames {
                let legacy_timers = !self.range_timers.contains_key(&*key);
                if !self.cleanup_state.contains_key(&*key) {
                    for row in &rows {
                        self.register_range_cleanup(&key, row.rt);
                    }
                }
                if legacy_timers {
                    self.range_timers.insert(
                        ByteKey(key.clone()),
                        RangeTimers {
                            last: rows.last().map(|row| row.rt),
                            armed: self.cleanup_state.get(&*key).copied().into_iter().collect(),
                        },
                    );
                }
            }
            if let Some(pending) = pending {
                self.register_range_batch(&pending);
                self.persist_range_stamps(&pending)?;
            }
            self.retention_bytes = self
                .cleanup_state
                .keys()
                .map(|key| byte_key_bytes(&key.0))
                .sum::<usize>()
                + self
                    .range_timers
                    .iter()
                    .map(|(key, timers)| byte_key_bytes(&key.0) + timers.bytes())
                    .sum::<usize>();
            return Ok(());
        }
        if !self.deadline_cleaning() {
            return Ok(());
        }
        let migrated = restored_at_ms.saturating_add(self.max_retention_ms);
        if matches!(self.inner, OverInner::Bounded(_)) {
            // The bounded shapes: per-key stamp rows carry the deadlines; a frame-holding key
            // without one (a pre-retention writer) is stamped from the restore clock. Only the
            // rowtime frame buffers pending rows, and its deferral counts re-derive below.
            let store = self.store.as_ref().expect("over rocksdb store");
            for (key, stamp) in store.scan_stamps()? {
                self.retention_bytes += byte_key_bytes(&key);
                self.cleanup_state.insert(ByteKey(key), stamp);
            }
            for (key, _) in store.scan_frames()? {
                if !self.cleanup_state.contains_key(&*key) {
                    self.retention_bytes += byte_key_bytes(&key);
                    self.cleanup_state.insert(ByteKey(key), migrated);
                }
            }
        } else {
            let store = self.store.as_ref().expect("over rocksdb store");
            for fold in store.scan_folds()? {
                let stamp = if fold.stamp == i64::MIN {
                    migrated
                } else {
                    fold.stamp
                };
                self.retention_bytes += byte_key_bytes(&fold.key);
                self.cleanup_state.insert(ByteKey(fold.key), stamp);
            }
        }
        // New checkpoints carry every armed deadline, including pending-only and late-only keys.
        // The fold prefix remains the fallback for checkpoints written before that metadata existed.
        let stamps = self
            .store
            .as_ref()
            .expect("over rocksdb store")
            .scan_cleanup_stamps()?;
        for (key, stamp, armed) in stamps {
            let key = ByteKey(key);
            if !armed && self.event_cleanup_unarmed.insert(key.clone()) {
                self.retention_bytes += byte_key_bytes(&key.0);
            }
            if !self.cleanup_state.contains_key(&key) {
                self.retention_bytes += byte_key_bytes(&key.0);
            }
            self.cleanup_state.insert(key, stamp);
        }
        if self.proctime {
            return Ok(()); // proctime buffers nothing pending — no deferral counts
        }
        let store = self.store.as_ref().expect("over rocksdb store");
        let Some(pending) = store.scan_pending(&store.payload_schema())? else {
            return Ok(());
        };
        let key_arrays: Vec<&ArrayRef> = self
            .key_columns
            .iter()
            .map(|&i| pending.column(i))
            .collect();
        let keys_encoded = encode_keys(&mut self.key_converter, &key_arrays, pending.num_rows());
        for row in 0..pending.num_rows() {
            let key = keys_encoded.row(row).data();
            match self.pending_rows.get_mut(key) {
                Some(count) => *count += 1,
                None => {
                    self.retention_bytes += byte_key_bytes(key);
                    self.pending_rows.insert(ByteKey::from(key), 1);
                }
            }
        }
        Ok(())
    }

    /// Decodes restored blob key groups once at open and writes them through the typed store, so
    /// a canonical or raw restore continues on the direct persistent path. Fold rows land in the
    /// folds table with their restored retention stamps (their seen-sets fanning out to the
    /// distinct tables); a bounded shape's buffer rows land in the frames table under fresh
    /// arrival sequences in blob order, with per-key stamp rows; buffered pending rows append to
    /// the pending table in blob order, reproducing the memory restore's arrival order; and the
    /// blob's arrival counter floors the store's, so proctime ordering keys stay monotone.
    /// `adopt_store_retention` then hydrates the resident retention bookkeeping from what was
    /// written.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn import_partitions(
        &mut self,
        snapshots: &[Vec<u8>],
    ) -> Result<(), DataFusionError> {
        let state_count = self.store_state_types.len();
        let bounded = matches!(self.inner, OverInner::Bounded(_));
        for bytes in snapshots {
            let (bytes, cleanup) = Self::split_cleanup(bytes);
            for batch in read_ipc_if_present(cleanup) {
                if self.deadline_cleaning()
                    || self.range_offset().is_some()
                    || self.processing_rows()
                    || batch
                        .column_by_name(event_polling::POLLING_TIMERS)
                        .is_some()
                {
                    self.write_store_cleanup(&batch)?;
                }
            }
            let (bytes, _) = Self::split_range_order(bytes);
            if bytes.len() < 12 {
                continue;
            }
            let next_seq = i64::from_le_bytes(bytes[0..8].try_into().expect("next_seq"));
            self.store
                .as_mut()
                .expect("over rocksdb store")
                .adopt_next_seq(next_seq.max(0) as u64);
            let accumulators_len =
                u32::from_le_bytes(bytes[8..12].try_into().expect("accumulators len")) as usize;
            assert!(
                12 + accumulators_len <= bytes.len(),
                "truncated over-aggregate raw key-group snapshot"
            );
            for batch in read_ipc_if_present(&bytes[12..12 + accumulators_len]) {
                if bounded {
                    self.import_frame_batch(&batch)?;
                } else {
                    self.import_fold_batch(&batch, state_count)?;
                }
            }
            for batch in read_ipc_if_present(&bytes[12 + accumulators_len..]) {
                let batch = Self::normalize_interval_columns(&batch);
                let rowtimes = rt_to_millis(batch.column(self.rt_column));
                self.store
                    .as_mut()
                    .expect("over rocksdb store")
                    .push_pending(
                        &batch,
                        &self.key_columns,
                        &self.key_timestamp_precisions,
                        &rowtimes,
                    )?;
            }
        }
        self.next_seq = self.store.as_ref().expect("over rocksdb store").next_seq() as i64;
        Ok(())
    }

    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn migrate_legacy_snapshot_store(&mut self) -> Result<(), DataFusionError> {
        if let Some(reader) = self.store.as_ref().unwrap().legacy_snapshot_reader()? {
            reader.migrate(|partitions, _timer| self.import_partitions(partitions))?;
        }
        Ok(())
    }

    /// One restored unbounded-fold batch (`[key0.., state0.., distinct lists.., stamp?]`) into
    /// the folds and distinct tables.
    #[cfg(feature = "rocksdb-state")]
    fn import_fold_batch(
        &mut self,
        batch: &RecordBatch,
        state_count: usize,
    ) -> Result<(), DataFusionError> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let stamps = retention_stamps(batch);
        let arity = batch.num_columns()
            - state_count
            - self.distinct_slots.len()
            - stamps.is_some() as usize;
        let key_columns: Vec<usize> = (0..arity).collect();
        let key_arrays: Vec<&ArrayRef> = (0..arity).map(|j| batch.column(j)).collect();
        let keys_encoded = encode_keys(&mut self.key_converter, &key_arrays, batch.num_rows());
        let store = self.store.as_mut().expect("over rocksdb store");
        let mut entries = Vec::with_capacity(batch.num_rows());
        let mut present = Vec::with_capacity(batch.num_rows());
        let mut key_groups = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let key_group = store.key_group(binary_row_hash(
                batch,
                &key_columns,
                row,
                &self.key_timestamp_precisions,
            ));
            key_groups.push(key_group);
            if stamps.is_some_and(|stamps| stamps.is_null(row)) {
                continue;
            }
            present.push(row as u32);
            entries.push((
                store.fold_key(key_group, keys_encoded.row(row).data()),
                stamps.map_or(i64::MIN, |stamps| stamps.value(row)),
            ));
        }
        let indices = UInt32Array::from(present);
        let state_columns: Vec<ArrayRef> = (arity..arity + state_count)
            .map(|column| take(batch.column(column), &indices, None))
            .collect::<Result<_, _>>()?;
        store.write_folds(&entries, &state_columns)?;
        for slot in 0..self.distinct_slots.len() {
            let list = batch
                .column(arity + state_count + slot)
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("over distinct list");
            let store = self.store.as_ref().expect("over rocksdb store");
            let element_rows = store.encode_distinct_elements(slot, &list.values().clone())?;
            let offsets = list.offsets();
            let mut db_keys: Vec<Vec<u8>> = Vec::new();
            for row in 0..batch.num_rows() {
                let prefix =
                    store.distinct_prefix(slot, key_groups[row], keys_encoded.row(row).data());
                for index in offsets[row] as usize..offsets[row + 1] as usize {
                    let mut db_key = prefix.clone();
                    db_key.extend_from_slice(&element_rows[index]);
                    db_keys.push(db_key);
                }
            }
            self.store
                .as_mut()
                .expect("over rocksdb store")
                .write_distinct(&db_keys)?;
        }
        Ok(())
    }

    /// One restored bounded-frame batch (`[key0.., rt, value0.., stamp?]`, one row per buffered
    /// row) into the frames table. Proctime preserves its ordering counter; event-time peers
    /// receive fresh tie sequences in blob order. Each key also retains its cleanup stamp.
    #[cfg(feature = "rocksdb-state")]
    fn import_frame_batch(&mut self, batch: &RecordBatch) -> Result<(), DataFusionError> {
        let stamps = retention_stamps(batch);
        let clocks = batch.column_by_name(PROC_ROW_CLOCK).map(|column| {
            column
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("OVER processing clocks")
        });
        let inputs = batch
            .column_by_name(FRAME_INPUT_COLUMN)
            .map(|column| {
                column
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .ok_or_else(|| {
                        DataFusionError::Execution("OVER frame inputs must be binary".into())
                    })
            })
            .transpose()?;
        let original = inputs
            .map(|inputs| {
                (0..batch.num_rows())
                    .map(|row| {
                        if inputs.is_null(row) {
                            return Err(DataFusionError::Execution(
                                "missing original OVER frame input".into(),
                            ));
                        }
                        FrameInput::decode(inputs.value(row))
                    })
                    .collect::<Result<Vec<_>, _>>()
            })
            .transpose()?;
        let value_count = match &self.inner {
            OverInner::Bounded(inner) => inner.kinds.len() + inner.fold_types.len(),
            _ => unreachable!("bounded frame import"),
        };
        let arity = batch.num_columns()
            - 1
            - value_count
            - stamps.is_some() as usize
            - clocks.is_some() as usize
            - inputs.is_some() as usize;
        let key_columns: Vec<usize> = (0..arity).collect();
        let key_arrays: Vec<&ArrayRef> = (0..arity).map(|j| batch.column(j)).collect();
        let keys_encoded = encode_keys(&mut self.key_converter, &key_arrays, batch.num_rows());
        let rt = column_i64(batch, "rt");
        let store = self.store.as_mut().expect("over rocksdb store");
        let seq_start = if self.proctime {
            if rt.iter().any(|time| time.is_none_or(|time| time < 0)) {
                return Err(DataFusionError::Execution(
                    "invalid proctime OVER arrival sequence".into(),
                ));
            }
            if let Some(maximum) = rt.values().iter().max() {
                store.adopt_next_seq(*maximum as u64 + 1);
            }
            0
        } else {
            store.allocate_seqs(batch.num_rows())
        };
        let store = self.store.as_ref().expect("over rocksdb store");
        let mut writes: Vec<(Vec<u8>, i64, u64)> = Vec::with_capacity(batch.num_rows());
        let mut stamp_entries: Vec<(Vec<u8>, Option<i64>)> = Vec::new();
        let mut stamped: ahash::HashSet<ByteKey> = ahash::HashSet::default();
        for row in 0..batch.num_rows() {
            let key = keys_encoded.row(row).data();
            let key_group = store.key_group(binary_row_hash(
                batch,
                &key_columns,
                row,
                &self.key_timestamp_precisions,
            ));
            writes.push((
                store.frame_prefix(key_group, key),
                rt.value(row),
                if self.proctime {
                    rt.value(row) as u64
                } else {
                    seq_start + row as u64
                },
            ));
            if let Some(stamps) = stamps {
                if stamped.insert(ByteKey::from(key)) {
                    stamp_entries.push((store.stamp_key(key_group, key), Some(stamps.value(row))));
                }
            }
        }
        let value_columns: Vec<ArrayRef> = (arity + 1..arity + 1 + value_count)
            .map(|column| batch.column(column).clone())
            .collect();
        let store = self.store.as_mut().expect("over rocksdb store");
        if let Some(original) = &original {
            store.enable_frame_inputs()?;
            store.write_frame_inputs(&writes, original)?;
            if let OverInner::Bounded(inner) = &mut self.inner {
                inner.capture_inputs = true;
            }
        }
        store.write_frames(&writes, &value_columns)?;
        if let Some(clocks) = clocks {
            store.write_frame_clocks(
                &writes,
                &(0..batch.num_rows())
                    .map(|row| clocks.is_valid(row).then(|| clocks.value(row)))
                    .collect::<Vec<_>>(),
            )?;
        }
        store.write_stamps(&stamp_entries)
    }

    /// Persists the late-data watermark and the arrival sequence, then takes the store's native
    /// checkpoint.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn checkpoint_store(
        &mut self,
        snapshot_dir: &str,
    ) -> Result<crate::state::RocksCheckpointManifest, DataFusionError> {
        self.ensure_canonical_ready()?;
        let watermark = self.watermark;
        self.sync_store_cleanup()?;
        self.store
            .as_mut()
            .expect("over rocksdb store")
            .checkpoint(watermark, snapshot_dir)
    }

    /// Stages one cleared key's persistent deletes (no-op on memory state) — the fold row and
    /// seen-set ranges of the unbounded shapes, the frame range and stamp row of the bounded
    /// ones. The key group re-derives from the arrow-row key — decode the key columns, re-hash
    /// their BinaryRow — because a sweep clears keys outside any batch context; clears are rare
    /// (idle-key expiry only).
    #[cfg(feature = "rocksdb-state")]
    fn stage_fold_tombstone(&mut self, key: &[u8]) {
        if self.store.is_none() {
            return;
        }
        let key_group = self.store_fold_key_group(key);
        let store = self.store.as_ref().expect("over rocksdb store");
        if matches!(self.inner, OverInner::Bounded(_)) {
            self.store_range_deletes
                .push(store.frame_prefix(key_group, key));
            self.store_range_deletes
                .push(store.frame_input_prefix(key_group, key));
            self.store_range_deletes
                .push(store.frame_clock_prefix(key_group, key));
            self.store_tombstones.push(store.stamp_key(key_group, key));
        } else {
            self.store_tombstones.push(store.fold_key(key_group, key));
            self.store_tombstones.push(store.stamp_key(key_group, key));
            for slot in 0..self.distinct_slots.len() {
                self.store_range_deletes
                    .push(store.distinct_prefix(slot, key_group, key));
            }
        }
    }

    #[cfg(feature = "rocksdb-state")]
    fn store_fold_key_group(&self, key: &[u8]) -> i32 {
        let columns = decode_byte_keys(self.key_converter.as_ref(), &[key], &self.store_key_types);
        let batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(key_fields(&self.store_key_types))),
            columns,
            &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)),
        )
        .expect("over fold key batch");
        let key_columns: Vec<usize> = (0..self.store_key_types.len()).collect();
        self.store
            .as_ref()
            .expect("over rocksdb store")
            .key_group(binary_row_hash(
                &batch,
                &key_columns,
                0,
                &self.key_timestamp_precisions,
            ))
    }

    /// Writes the tombstones and range deletes staged by this call's cleanups through to the
    /// store — before any hydration in the same call, so a cleared key reads back absent.
    #[cfg(feature = "rocksdb-state")]
    fn flush_tombstones(&mut self) -> Result<(), DataFusionError> {
        if !self.store_tombstones.is_empty() {
            let tombstones = std::mem::take(&mut self.store_tombstones);
            self.store
                .as_mut()
                .expect("over rocksdb store")
                .delete_folds(&tombstones)?;
        }
        if !self.store_range_deletes.is_empty() {
            let ranges = std::mem::take(&mut self.store_range_deletes);
            self.store
                .as_mut()
                .expect("over rocksdb store")
                .delete_prefix_range(&ranges)?;
        }
        Ok(())
    }

    /// Bounds this operator's state (buffered batches plus the inner per-key fold state) by the
    /// operator's task off-heap budget (negative = unaccounted), accounting restored state
    /// immediately.
    pub(crate) fn with_memory_budget(mut self, budget_bytes: i64) -> Result<Self, DataFusionError> {
        if budget_bytes < 0 {
            return Ok(self);
        }
        self.inner.start_tracking();
        let state = buffered_batches_bytes(&self.buffered)
            + self.inner.state_bytes()
            + self.retention_bytes;
        self.memory.attach("over-aggregate", budget_bytes, state)?;
        Ok(self)
    }

    fn retained_state_bytes(&self) -> usize {
        buffered_batches_bytes(&self.buffered) + self.inner.state_bytes() + self.retention_bytes
    }

    /// Re-accounts after a state change: the buffered batches are recounted (cheap, per batch not
    /// per row) and the inner fold state and retention maps report their tracked bytes.
    fn account(&mut self) -> Result<(), DataFusionError> {
        #[cfg(feature = "rocksdb-state")]
        self.flush_metadata_updates()?;
        if self.memory.tracking() {
            self.memory.set(self.retained_state_bytes());
            self.memory.account()?;
        }
        Ok(())
    }

    /// Buffers a rowtime batch (no output until a watermark). `now_ms` is the host's
    /// processing-time reading — the cleanup-deadline clock. On the persistent store the batch's
    /// rows append to the pending table under fresh arrival sequences instead of buffering
    /// resident — nothing folds here; emission and the per-key fold are watermark-driven
    /// (`flush`) — while the deadline bookkeeping runs exactly as on memory state.
    pub(crate) fn push(&mut self, batch: RecordBatch, now_ms: i64) -> Result<(), DataFusionError> {
        self.ensure_canonical_ready()?;
        #[cfg(feature = "rocksdb-state")]
        let batch = if self.store.is_some() {
            strip_string_caches(&Self::normalize_interval_columns(&batch))
        } else {
            batch
        };
        self.align_pending_schema(&batch)?;
        self.input_schema = Some(batch.schema());
        let on_time = self.admission_mask(&batch, now_ms)?;
        let input_rows = batch.num_rows();
        let batch = filter_record_batch(&batch, &on_time)?;
        self.late_drops += (input_rows - batch.num_rows()) as u64;
        if self.deadline_cleaning() || self.event_polling {
            self.register_batch(&batch, now_ms);
        }
        self.observe_heap_snapshot(&batch, false);
        self.register_range_batch(&batch);
        self.register_polling_batch(&batch);
        #[cfg(feature = "rocksdb-state")]
        if self.store.is_some() {
            self.persist_range_stamps(&batch)?;
            if batch.num_rows() > 0 {
                let rowtimes = rt_to_millis(batch.column(self.rt_column));
                self.store
                    .as_mut()
                    .expect("over rocksdb store")
                    .push_pending(
                        &batch,
                        &self.key_columns,
                        &self.key_timestamp_precisions,
                        &rowtimes,
                    )?;
            }
            self.flush_tombstones()?;
            return self.account();
        }
        self.buffered.push(batch);
        self.account()
    }

    fn range_offset(&self) -> Option<i64> {
        match &self.inner {
            OverInner::Bounded(inner) if !inner.rows_frame && !self.proctime => Some(inner.offset),
            _ => None,
        }
    }

    fn observe_heap_snapshot(&mut self, batch: &RecordBatch, values: bool) {
        let OverInner::Bounded(inner) = &self.inner else {
            return;
        };
        if (values && inner.string_view_slots.is_empty())
            || (!values && inner.range_order.is_none())
        {
            return;
        }
        let Some(probe) = &self.heap_snapshot_probe else {
            return;
        };
        let arrays: Vec<&ArrayRef> = self
            .key_columns
            .iter()
            .map(|&col| batch.column(col))
            .collect();
        let keys = encode_keys(&mut self.key_converter, &arrays, batch.num_rows());
        let mut encoder =
            BinaryRowBatchEncoder::new(batch, &self.key_columns, &self.key_timestamp_precisions);
        let mut seen: ahash::HashSet<&[u8]> = ahash::HashSet::default();
        for row in 0..batch.num_rows() {
            let key = keys.row(row).data();
            if !seen.insert(key) {
                continue;
            }
            let group = flink_key_group(encoder.hash(row), probe.max_parallelism) as i32;
            if !probe.call(group, key, false, values) {
                continue;
            }
            let OverInner::Bounded(inner) = &mut self.inner else {
                unreachable!();
            };
            if let Some(map) = (!values)
                .then_some(&mut inner.range_order)
                .and_then(|order| order.as_mut())
                .and_then(|maps| maps.get_mut(key))
            {
                let old_bytes = map.bytes();
                *map = HeapRangeOrder::restored(&map.keys());
                if inner.track {
                    inner.bytes = inner.bytes - old_bytes + map.bytes();
                }
            }
            if let Some(views) = values
                .then_some(&mut inner.keys)
                .and_then(|keys| keys.get_mut(key))
                .and_then(|rows| rows.last_mut())
                .and_then(|row| row.extra.as_mut())
                .and_then(|extra| extra.string_views.as_mut())
            {
                let before = views.iter().map(StringView::bytes).sum::<usize>();
                for view in views.iter_mut() {
                    view.copy_heap();
                }
                if inner.track {
                    inner.bytes =
                        inner.bytes - before + views.iter().map(StringView::bytes).sum::<usize>();
                }
            }
        }
    }

    fn register_range_cleanup(&mut self, key: &[u8], rt: i64) {
        let Some(offset) = self.range_offset() else {
            return;
        };
        let minimum = rt.wrapping_add(offset).wrapping_add(1);
        let maximum = rt
            .wrapping_add((offset as f64 * 1.5) as i64)
            .wrapping_add(1);
        let registered = match self.cleanup_state.get_mut(key) {
            Some(deadline) => {
                if *deadline < minimum {
                    *deadline = maximum;
                    true
                } else {
                    false
                }
            }
            None => {
                self.retention_bytes += byte_key_bytes(key);
                self.cleanup_state.insert(ByteKey::from(key), maximum);
                true
            }
        };
        if registered {
            self.mark_store_metadata(key);
            self.register_range_timer(key, maximum);
        }
    }

    fn register_range_batch(&mut self, batch: &RecordBatch) {
        if self.range_offset().is_none() {
            return;
        }
        let arrays: Vec<&ArrayRef> = self.key_columns.iter().map(|&i| batch.column(i)).collect();
        let keys = encode_keys(&mut self.key_converter, &arrays, batch.num_rows());
        let rt = rt_to_millis(batch.column(self.rt_column));
        for row in 0..batch.num_rows() {
            self.register_range_timer(keys.row(row).data(), rt.value(row));
            self.register_range_cleanup(keys.row(row).data(), rt.value(row));
        }
        if let OverInner::Bounded(inner) = &mut self.inner {
            if inner.range_order.is_some() {
                inner.key_types = key_types(&arrays);
                if inner.key_converter.is_none() {
                    inner.key_converter = Some(key_row_converter_from_types(&inner.key_types));
                }
                for row in 0..batch.num_rows() {
                    inner.register_time(keys.row(row).data(), rt.value(row));
                }
            }
        }
    }

    fn migrate_range_frames(&mut self) {
        let OverInner::Bounded(inner) = &self.inner else {
            return;
        };
        let missing: Vec<(ByteKey, Vec<i64>)> = inner
            .keys
            .iter()
            .filter(|(key, _)| !self.cleanup_state.contains_key(*key))
            .map(|(key, rows)| (key.clone(), rows.iter().map(|row| row.rt).collect()))
            .collect();
        for (key, times) in missing {
            for rt in times {
                self.register_range_cleanup(&key.0, rt);
            }
        }
    }

    fn expire_range(&mut self, watermark: i64) {
        if self.range_offset().is_none() {
            return;
        }
        self.fire_range_timers(watermark);
        let due: Vec<ByteKey> = self
            .cleanup_state
            .iter()
            .filter(|(_, deadline)| **deadline <= watermark)
            .map(|(key, _)| key.clone())
            .collect();
        for key in due {
            self.clear_key(&key.0);
        }
    }

    #[cfg(feature = "rocksdb-state")]
    fn persist_range_stamps(&mut self, batch: &RecordBatch) -> Result<(), DataFusionError> {
        if self.range_offset().is_none() {
            return Ok(());
        }
        let (keys, _) = self.touched_keys(batch);
        let store = self.store.as_ref().expect("over rocksdb store");
        let entries: Vec<_> = keys
            .iter()
            .map(|key| {
                (
                    store.stamp_key(self.store_fold_key_group(&key.0), &key.0),
                    self.cleanup_state
                        .get(key)
                        .map(|&stamp| (stamp, !self.event_cleanup_unarmed.contains(key))),
                )
            })
            .collect();
        self.store
            .as_mut()
            .expect("over rocksdb store")
            .write_cleanup_stamps(&entries)
    }

    fn admission_mask(
        &mut self,
        batch: &RecordBatch,
        now_ms: i64,
    ) -> Result<BooleanArray, DataFusionError> {
        let arrays: Vec<&ArrayRef> = self.key_columns.iter().map(|&i| batch.column(i)).collect();
        let keys = encode_keys(&mut self.key_converter, &arrays, batch.num_rows());
        if self.deadline_cleaning() {
            self.maybe_sweep(now_ms);
            for row in 0..batch.num_rows() {
                let key = keys.row(row).data();
                self.expire_if_due(key, now_ms);
                self.register_cleanup(key, now_ms);
            }
        }
        #[cfg(feature = "rocksdb-state")]
        self.flush_tombstones()?;
        let times = rt_to_millis(batch.column(self.rt_column));
        let OverInner::Bounded(inner) = &self.inner else {
            return Ok(times
                .iter()
                .map(|rt| Some(rt.is_some_and(|rt| rt > self.watermark)))
                .collect());
        };
        if self.range_offset().is_some() {
            return Ok(times
                .iter()
                .enumerate()
                .map(|(row, rt)| {
                    let last = self
                        .range_timers
                        .get(keys.row(row).data())
                        .and_then(|timers| timers.last)
                        .unwrap_or(0);
                    Some(rt.is_some_and(|rt| rt > last))
                })
                .collect());
        }
        #[cfg(feature = "rocksdb-state")]
        if let Some(store) = &self.store {
            let mut encoder = BinaryRowBatchEncoder::new(
                batch,
                &self.key_columns,
                &self.key_timestamp_precisions,
            );
            let mut indexed: HashMap<ByteKey, usize> = HashMap::default();
            let mut prefixes = Vec::new();
            let owners: Vec<usize> = (0..batch.num_rows())
                .map(|row| {
                    let key = ByteKey::from(keys.row(row).data());
                    *indexed.entry(key.clone()).or_insert_with(|| {
                        prefixes
                            .push(store.frame_prefix(store.key_group(encoder.hash(row)), &key.0));
                        prefixes.len() - 1
                    })
                })
                .collect();
            let last = store.last_frame_times(&prefixes)?;
            return Ok(times
                .iter()
                .zip(owners)
                .map(|(rt, owner)| Some(rt.is_some_and(|rt| rt > last[owner])))
                .collect());
        }
        Ok(times
            .iter()
            .enumerate()
            .map(|(row, rt)| {
                let last = inner
                    .keys
                    .get(keys.row(row).data())
                    .and_then(|rows| rows.last())
                    .map_or(0, |row| row.rt);
                Some(rt.is_some_and(|rt| rt > last))
            })
            .collect())
    }

    /// One key's persisted retention stamp for a fold write-back: the cleanup deadline (rowtime
    /// shapes), the last-write clock (the proctime per-value TTL), or `i64::MIN` while retention
    /// is off.
    fn fold_stamp(&self, key: &[u8]) -> i64 {
        if self.deadline_cleaning() {
            self.cleanup_state.get(key).copied().unwrap_or(i64::MIN)
        } else if self.value_ttl_on() {
            self.last_write_ms.get(key).copied().unwrap_or(i64::MIN)
        } else {
            i64::MIN
        }
    }

    /// The host declares day-time INTERVAL columns as their BIGINT millis form and year-month
    /// ones as INT months (Flink's internal representations, the payload codec's contract), but a
    /// native Calc materializes an interval literal as an Arrow interval column — normalize such
    /// columns to the declared form before they enter the store codecs. The emitted rows carry
    /// the normalized form too; downstream consumers never read the column (it exists only as the
    /// OVER frame's hoisted constant).
    #[cfg(feature = "rocksdb-state")]
    fn normalize_interval_columns(batch: &RecordBatch) -> RecordBatch {
        use arrow::datatypes::IntervalUnit;
        if !batch
            .schema()
            .fields()
            .iter()
            .any(|field| matches!(field.data_type(), DataType::Interval(_)))
        {
            return batch.clone();
        }
        let mut fields: Vec<Field> = Vec::with_capacity(batch.num_columns());
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
        for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
            match field.data_type() {
                DataType::Interval(IntervalUnit::DayTime) => {
                    let array: &IntervalDayTimeArray =
                        column.as_any().downcast_ref().expect("day-time interval");
                    let millis: Int64Array = array
                        .iter()
                        .map(|value| {
                            value.map(|value| {
                                value.days as i64 * 86_400_000 + value.milliseconds as i64
                            })
                        })
                        .collect();
                    fields.push(Field::new(
                        field.name(),
                        DataType::Int64,
                        field.is_nullable(),
                    ));
                    columns.push(Arc::new(millis));
                }
                DataType::Interval(IntervalUnit::YearMonth) => {
                    let array = column
                        .as_any()
                        .downcast_ref::<arrow::array::IntervalYearMonthArray>()
                        .expect("year-month interval");
                    let months: Int32Array = array.iter().collect();
                    fields.push(Field::new(
                        field.name(),
                        DataType::Int32,
                        field.is_nullable(),
                    ));
                    columns.push(Arc::new(months));
                }
                _ => {
                    fields.push(field.as_ref().clone());
                    columns.push(column.clone());
                }
            }
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .expect("failed to normalize over interval columns")
    }

    /// The batch's distinct touched keys, each with its fold-row DB key.
    #[cfg(feature = "rocksdb-state")]
    fn touched_keys(&mut self, batch: &RecordBatch) -> (Vec<ByteKey>, Vec<Vec<u8>>) {
        let key_arrays: Vec<&ArrayRef> =
            self.key_columns.iter().map(|&i| batch.column(i)).collect();
        let keys_encoded = encode_keys(&mut self.key_converter, &key_arrays, batch.num_rows());
        let mut encoder =
            BinaryRowBatchEncoder::new(batch, &self.key_columns, &self.key_timestamp_precisions);
        let store = self.store.as_ref().expect("over rocksdb store");
        let mut seen: ahash::HashSet<ByteKey> = ahash::HashSet::default();
        let mut touched: Vec<ByteKey> = Vec::new();
        let mut db_keys: Vec<Vec<u8>> = Vec::new();
        for row in 0..batch.num_rows() {
            let key = ByteKey::from(keys_encoded.row(row).data());
            if seen.insert(key.clone()) {
                db_keys.push(store.fold_key(store.key_group(encoder.hash(row)), &key.0));
                touched.push(key);
            }
        }
        (touched, db_keys)
    }

    /// Store-mode fold for the unbounded shapes, shared by the rowtime firing and the proctime
    /// eager push: the per-key running state hydrates from the folds table for exactly the
    /// touched keys (one multi-get), any DISTINCT seen-set entries the batch names point-probe in
    /// (one multi-get across slots), the fold runs on the memory path's own code, and the touched
    /// folds plus the newly seen elements write back in one columnar pass with the post-fold
    /// retention stamp riding each value.
    #[cfg(feature = "rocksdb-state")]
    fn fold_unbounded_on_store(
        &mut self,
        batch: &RecordBatch,
        rt: ArrayRef,
        settle_now_ms: Option<i64>,
    ) -> Result<RecordBatch, DataFusionError> {
        let (touched, db_keys) = self.touched_keys(batch);
        let store = self.store.as_ref().expect("over rocksdb store");
        for (key, stored) in touched.iter().zip(store.get_folds(&db_keys)?) {
            if let Some((_, scalars)) = stored {
                self.inner.seed_key(&key.0, &scalars);
            }
        }
        let additions = self.probe_store_distinct(batch)?;

        let projected = self.keyed_subbatch(batch, rt);
        let serialize_strings = self.proctime
            && projected
                .schema()
                .fields()
                .iter()
                .any(|field| is_string_cache_field(field));
        let aggregates = match &mut self.inner {
            OverInner::Aggregates(inner) if serialize_strings => {
                inner.update_with_serialized_strings(&projected, true)
            }
            _ => self.inner.update(&projected),
        };
        if let Some(now_ms) = settle_now_ms {
            self.settle_fired(batch, now_ms);
        }

        let mut entries: Vec<(Vec<u8>, i64)> = Vec::with_capacity(touched.len());
        let mut state_columns: Vec<Vec<ScalarValue>> =
            vec![Vec::with_capacity(touched.len()); self.store_state_types.len()];
        for (key, db_key) in touched.iter().zip(db_keys) {
            let stamp = self.fold_stamp(&key.0);
            for (column, scalar) in state_columns.iter_mut().zip(self.inner.export_key(&key.0)) {
                column.push(scalar);
            }
            entries.push((db_key, stamp));
        }
        self.inner.clear_resident();
        let arrays: Vec<ArrayRef> = state_columns
            .into_iter()
            .zip(&self.store_state_types)
            .map(|(scalars, data_type)| scalars_to_array(scalars, data_type))
            .collect();
        let store = self.store.as_mut().expect("over rocksdb store");
        store.write_folds(&entries, &arrays)?;
        store.write_distinct(&additions)?;
        Ok(aggregates)
    }

    /// Point-hydrates the DISTINCT seen-set entries this batch's rows name into the touched keys'
    /// resident sets (probe hits), and returns the misses — exactly the companion rows the fold
    /// is about to add, for the write-back. OVER input is insert-only, so a probed-absent element
    /// with a non-null occurrence always becomes present.
    #[cfg(feature = "rocksdb-state")]
    fn probe_store_distinct(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<Vec<Vec<u8>>, DataFusionError> {
        if self.distinct_slots.is_empty() {
            return Ok(Vec::new());
        }
        let (value_types, kinds) = match &self.inner {
            OverInner::Aggregates(inner) => (inner.value_types.clone(), inner.kinds.clone()),
            _ => return Ok(Vec::new()),
        };
        let key_arrays: Vec<&ArrayRef> =
            self.key_columns.iter().map(|&i| batch.column(i)).collect();
        let keys_encoded = encode_keys(&mut self.key_converter, &key_arrays, batch.num_rows());
        let mut encoder =
            BinaryRowBatchEncoder::new(batch, &self.key_columns, &self.key_timestamp_precisions);
        let store = self.store.as_ref().expect("over rocksdb store");
        let mut probe_keys: Vec<Vec<u8>> = Vec::new();
        let mut probe_meta: Vec<(usize, ByteKey, ScalarValue)> = Vec::new();
        let mut deduped: ahash::HashSet<Vec<u8>> = ahash::HashSet::default();
        for (slot, &agg) in self.distinct_slots.clone().iter().enumerate() {
            let column = batch.column(self.value_columns[agg]);
            let reader = over_value_column(column, &value_types[agg], kinds[agg]);
            let mut scalars: Vec<ScalarValue> = Vec::new();
            let mut rows: Vec<usize> = Vec::new();
            for row in 0..batch.num_rows() {
                let scalar = reader
                    .at(row)
                    .map(|value| num_to_scalar(&value_types[agg], Some(value)))
                    .or_else(|| {
                        reader
                            .text(row)
                            .map(|text| ScalarValue::Utf8(Some(text.to_owned())))
                    });
                if let Some(scalar) = scalar {
                    scalars.push(scalar);
                    rows.push(row);
                }
            }
            if scalars.is_empty() {
                continue;
            }
            let elements = scalars_to_array(scalars.clone(), &value_types[agg]);
            let element_rows = store.encode_distinct_elements(slot, &elements)?;
            for ((row, element_row), scalar) in rows.iter().zip(element_rows).zip(scalars) {
                let key = keys_encoded.row(*row).data();
                let key_group = store.key_group(encoder.hash(*row));
                let mut db_key = store.distinct_prefix(slot, key_group, key);
                db_key.extend_from_slice(&element_row);
                if deduped.insert(db_key.clone()) {
                    probe_keys.push(db_key);
                    probe_meta.push((agg, ByteKey::from(key), scalar));
                }
            }
        }
        let present = store.probe_distinct(&probe_keys)?;
        let OverInner::Aggregates(inner) = &mut self.inner else {
            unreachable!("distinct slots imply the unbounded aggregate shape");
        };
        let mut additions: Vec<Vec<u8>> = Vec::new();
        for ((db_key, (agg, key, scalar)), hit) in
            probe_keys.into_iter().zip(probe_meta).zip(present)
        {
            if hit {
                let state = &mut inner.states(&key.0)[agg];
                state.remember_distinct(scalar);
            } else {
                additions.push(db_key);
            }
        }
        if inner.track {
            inner.recompute_bytes();
        }
        Ok(additions)
    }

    /// Store-mode fold for the bounded shapes, shared by the rowtime firing and the proctime
    /// eager push: exactly the touched keys' frame buffers hydrate from the frames table (one
    /// prefix scan each), the append/recompute/evict runs on the memory path's own code, and the
    /// diff writes back — appended rows that survived eviction insert under fresh arrival
    /// sequences, evicted rows delete by exact position. Returns the aggregate columns and the
    /// touched keys with their stamp-row DB keys and post-fold buffer sizes, for the caller's
    /// retention-stamp writes.
    #[cfg(feature = "rocksdb-state")]
    #[allow(clippy::type_complexity)]
    fn fold_bounded_on_store(
        &mut self,
        batch: &RecordBatch,
        rt: &Int64Array,
    ) -> Result<(RecordBatch, Vec<(ByteKey, Vec<u8>, usize)>), DataFusionError> {
        let key_arrays: Vec<&ArrayRef> =
            self.key_columns.iter().map(|&i| batch.column(i)).collect();
        let keys_encoded = encode_keys(&mut self.key_converter, &key_arrays, batch.num_rows());
        let mut encoder =
            BinaryRowBatchEncoder::new(batch, &self.key_columns, &self.key_timestamp_precisions);
        let store = self.store.as_ref().expect("over rocksdb store");
        let mut indexed: ahash::HashMap<ByteKey, usize> = ahash::HashMap::default();
        let mut touched: Vec<(ByteKey, i32)> = Vec::new();
        let mut prefixes: Vec<Vec<u8>> = Vec::new();
        let mut row_owner: Vec<usize> = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let key = ByteKey::from(keys_encoded.row(row).data());
            let owner = *indexed.entry(key.clone()).or_insert_with(|| {
                let key_group = store.key_group(encoder.hash(row));
                prefixes.push(store.frame_prefix(key_group, &key.0));
                touched.push((key, key_group));
                touched.len() - 1
            });
            row_owner.push(owner);
        }

        let loaded = store.load_frames(&prefixes)?;
        let (value_types, loaded_meta): (Vec<DataType>, Vec<Vec<(i64, u64)>>) = {
            let OverInner::Bounded(inner) = &mut self.inner else {
                unreachable!("bounded store fold on a non-bounded shape");
            };
            let mut loaded_meta: Vec<Vec<(i64, u64)>> = Vec::with_capacity(loaded.len());
            for ((key, _), rows) in touched.iter().zip(loaded) {
                let mut meta = Vec::with_capacity(rows.len());
                let row_count = rows.len();
                let buffer: Vec<BufferedRow> = rows
                    .into_iter()
                    .enumerate()
                    .map(|(index, row)| {
                        meta.push((row.rt, row.seq));
                        let mut frame = BufferedRow::from_scalars(
                            row.rt,
                            &row.values[..inner.kinds.len()],
                            &inner.kinds,
                            (index + 1 == row_count && !inner.fold_types.is_empty())
                                .then(|| row.values[inner.kinds.len()..].to_vec()),
                        );
                        frame.set_input(row.input);
                        frame.set_processing_clock(row.clock);
                        frame.restore_string_views(
                            inner.arithmetic_width,
                            &inner
                                .string_view_slots
                                .iter()
                                .map(|&slot| inner.kinds[slot])
                                .collect::<Vec<_>>(),
                        );
                        frame
                    })
                    .collect();
                if !buffer.is_empty() {
                    inner.keys.insert(key.clone(), buffer);
                }
                loaded_meta.push(meta);
            }
            (inner.value_types.clone(), loaded_meta)
        };

        // Replicate update()'s append order (rowtime ascending, stable), assigning each appended
        // row a fresh arrival sequence so byte order equals buffer order.
        let n = batch.num_rows();
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by_key(|&row| rt.value(row));
        let seq_start = self
            .store
            .as_mut()
            .expect("over rocksdb store")
            .allocate_seqs(n);
        self.next_seq = self.store.as_ref().expect("over rocksdb store").next_seq() as i64;
        let mut appended_meta: Vec<Vec<(i64, u64, usize)>> =
            (0..touched.len()).map(|_| Vec::new()).collect();
        for (position, &row) in order.iter().enumerate() {
            appended_meta[row_owner[row]].push((rt.value(row), seq_start + position as u64, row));
        }

        let projected = self.keyed_subbatch(batch, Arc::new(rt.clone()));
        let serialized_strings = self.proctime && has_string_caches(&projected);
        let proc_enabled = self.processing_rows();
        let proc_bytes = self.proc_rows_bytes();
        let aggregates = match &mut self.inner {
            OverInner::Bounded(inner) => inner.update_with_proc_rows(
                &projected,
                serialized_strings,
                true,
                proc_enabled.then_some((&mut self.proc_rows, self.frame_clock)),
            ),
            _ => self.inner.update(&projected),
        };
        self.retention_bytes = self.retention_bytes - proc_bytes + self.proc_rows_bytes();
        if proc_enabled {
            for (key, _) in &touched {
                self.mark_store_metadata(&key.0);
            }
        }

        let OverInner::Bounded(inner) = &self.inner else {
            unreachable!("bounded store fold on a non-bounded shape");
        };
        let mut writes: Vec<(Vec<u8>, i64, u64)> = Vec::new();
        let mut write_rows: Vec<usize> = Vec::new();
        let mut deletes: Vec<(Vec<u8>, i64, u64)> = Vec::new();
        let mut touched_out: Vec<(ByteKey, Vec<u8>, usize)> = Vec::with_capacity(touched.len());
        for (owner, (key, key_group)) in touched.iter().enumerate() {
            let kept = inner.keys.get(&*key.0).map_or(0, Vec::len);
            let live = proc_enabled.then(|| {
                inner.keys[&*key.0]
                    .iter()
                    .map(|row| row.rt)
                    .collect::<ahash::HashSet<_>>()
            });
            let full = loaded_meta[owner].len() + appended_meta[owner].len();
            let cut = full - kept;
            for (index, &(row_rt, seq)) in loaded_meta[owner].iter().enumerate() {
                if live
                    .as_ref()
                    .map_or(index < cut, |live| !live.contains(&row_rt))
                {
                    deletes.push((prefixes[owner].clone(), row_rt, seq));
                }
            }
            let appended_cut = cut.saturating_sub(loaded_meta[owner].len());
            for (index, &(row_rt, seq, row)) in appended_meta[owner].iter().enumerate() {
                if live
                    .as_ref()
                    .map_or(index >= appended_cut, |live| live.contains(&row_rt))
                {
                    writes.push((prefixes[owner].clone(), row_rt, seq));
                    write_rows.push(row);
                }
            }
            let stamp_key = self
                .store
                .as_ref()
                .expect("over rocksdb store")
                .stamp_key(*key_group, &key.0);
            touched_out.push((key.clone(), stamp_key, kept));
        }

        let mut value_columns: Vec<ArrayRef> = Vec::with_capacity(self.value_columns.len());
        for (a, &value_column) in self.value_columns.iter().enumerate() {
            let raw_membership =
                inner.kinds[a] == 3 && batch.column(value_column).data_type() == &value_types[a];
            if raw_membership || (inner.kinds[a] != 3 && value_types[a] == DataType::Utf8) {
                let indices = arrow::array::UInt32Array::from_iter_values(
                    write_rows.iter().map(|&row| row as u32),
                );
                value_columns.push(take(batch.column(value_column), &indices, None)?);
                continue;
            }
            let reader =
                over_value_column(batch.column(value_column), &value_types[a], inner.kinds[a]);
            let scalars: Vec<ScalarValue> = write_rows
                .iter()
                .map(|&row| over_buffer_scalar(&value_types[a], inner.kinds[a], reader.at(row)))
                .collect();
            value_columns.push(scalars_to_array(scalars, &value_types[a]));
        }
        for (column, ty) in inner.fold_types.iter().enumerate() {
            let scalars = write_rows
                .iter()
                .map(|&row| {
                    let owner = row_owner[row];
                    if appended_meta[owner].last().expect("appended frame row").2 != row {
                        return null_scalar(ty);
                    }
                    inner
                        .keys
                        .get(&*touched[owner].0 .0)
                        .expect("bounded frame key")
                        .last()
                        .expect("bounded frame row")
                        .fold_scalar(column, inner.arithmetic_width, ty)
                })
                .collect::<Vec<_>>();
            value_columns.push(scalars_to_array(scalars, ty));
        }
        let store = self.store.as_mut().expect("over rocksdb store");
        if inner.capture_inputs {
            let original = write_rows
                .iter()
                .map(|&row| {
                    FrameInput::from_projected(&projected, row).expect("bound OVER frame input")
                })
                .collect::<Vec<_>>();
            store.write_frame_inputs(&writes, &original)?;
        }
        store.write_frames(&writes, &value_columns)?;
        if proc_enabled {
            store.write_frame_clocks(&writes, &vec![Some(self.frame_clock); writes.len()])?;
        }
        store.delete_frames(&deletes)?;
        Ok((aggregates, touched_out))
    }

    /// Writes the bounded shapes' touched-key retention stamps: the key's current cleanup
    /// deadline while its buffer holds rows, a delete once it emptied (the raw snapshots likewise
    /// drop a bufferless key's stamp, so restores stay byte-compatible with memory state).
    #[cfg(feature = "rocksdb-state")]
    fn write_bounded_stamps(
        &mut self,
        touched: &[(ByteKey, Vec<u8>, usize)],
    ) -> Result<(), DataFusionError> {
        if !self.deadline_cleaning() && self.range_offset().is_none() {
            return Ok(());
        }
        let entries: Vec<(Vec<u8>, Option<i64>)> = touched
            .iter()
            .map(|(key, stamp_key, kept)| {
                let stamp = (*kept > 0)
                    .then(|| self.cleanup_state.get(&*key.0).copied().unwrap_or(i64::MIN));
                (stamp_key.clone(), stamp)
            })
            .collect();
        self.store
            .as_mut()
            .expect("over rocksdb store")
            .write_stamps(&entries)
    }

    /// The emitted batch: the completed input columns with the aggregate column(s) appended.
    fn append_aggregates(complete: &RecordBatch, aggregates: &RecordBatch) -> RecordBatch {
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        let input_arity = data_arity(complete);
        for batch in [complete, aggregates] {
            for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
                if !is_string_cache_field(field) && field.name() != ROW_KIND_COLUMN {
                    fields.push(field.as_ref().clone());
                    columns.push(array.clone());
                }
            }
        }
        if let Some(kinds) = complete.column_by_name(ROW_KIND_COLUMN) {
            fields.push(Field::new(
                ROW_KIND_COLUMN,
                kinds.data_type().clone(),
                false,
            ));
            columns.push(kinds.clone());
        }
        for (offset, batch) in [(0, complete), (input_arity, aggregates)] {
            for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
                if is_string_cache_field(field) {
                    let index = string_cache_index(field.name()).expect("Java string cache index");
                    fields.push(string_cache_field(
                        offset + index,
                        array.data_type().clone(),
                    ));
                    columns.push(array.clone());
                }
            }
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .expect("failed to build over output batch")
    }

    /// Persistent-state firing path: the store removes and returns every pending row the
    /// watermark completed, in arrival order, then the shape's store fold runs over exactly the
    /// fired keys and writes back at the bundle boundary. A fired key past its deadline folds
    /// anyway — its pending rows deferred the cleanup, exactly as memory mode — and re-arms
    /// through the post-fire settle.
    #[cfg(feature = "rocksdb-state")]
    fn flush_store(
        &mut self,
        watermark: i64,
        now_ms: i64,
        due: Option<&ahash::HashSet<ByteKey>>,
    ) -> Result<RecordBatch, DataFusionError> {
        // A sweep may have cleared idle keys this call; their deletes must land before hydration.
        self.flush_tombstones()?;
        let schema = self.input_schema.clone().unwrap_or_else(|| {
            self.store
                .as_ref()
                .expect("over rocksdb store")
                .payload_schema()
        });
        let complete = if let Some(due) = due {
            let mut converter = Some(key_row_converter_from_types(&self.store_key_types));
            let key_columns = &self.key_columns;
            self.store
                .as_mut()
                .expect("over rocksdb store")
                .take_complete_matching(watermark, &schema, |batch| {
                    let arrays = key_columns
                        .iter()
                        .map(|&column| batch.column(column))
                        .collect::<Vec<_>>();
                    let keys = encode_keys(&mut converter, &arrays, batch.num_rows());
                    (0..batch.num_rows())
                        .map(|row| due.contains(keys.row(row).data()))
                        .collect()
                })?
        } else {
            self.store
                .as_mut()
                .expect("over rocksdb store")
                .take_complete(watermark, &schema)?
        };
        let Some(complete) = complete else {
            self.expire_range(watermark);
            self.flush_tombstones()?;
            self.account()?;
            return Ok(RecordBatch::new_empty(Arc::new(Schema::empty())));
        };

        let rt = rt_to_millis(complete.column(self.rt_column));
        let output = if matches!(self.inner, OverInner::Bounded(_)) {
            let (aggregates, touched) = self.fold_bounded_on_store(&complete, &rt)?;
            if self.deadline_cleaning() {
                self.settle_fired(&complete, now_ms);
            }
            self.write_bounded_stamps(&touched)?;
            Self::append_aggregates(&complete, &aggregates)
        } else {
            let settle = (self.deadline_cleaning() || self.event_polling).then_some(now_ms);
            let aggregates = self.fold_unbounded_on_store(&complete, Arc::new(rt), settle)?;
            Self::append_aggregates(&complete, &aggregates)
        };
        self.inner.clear_resident();
        self.expire_range(watermark);
        self.flush_tombstones()?;
        self.account()?;
        Ok(output)
    }

    /// Proctime OVER: fold the whole batch in arrival order and emit every row immediately (proctime
    /// has no watermark to wait on). Each row is tagged with an increasing arrival sequence used as the
    /// ordering key, so the per-key fold and any frame behave exactly as in the rowtime path — the
    /// sequence is distinct and increasing, hence rows fold one at a time in arrival order. The
    /// proctime order column's (non-deterministic) value is never read.
    /// `now_ms` is the host's processing-time reading — the retention clock for both proctime
    /// schemes (the unbounded fold's per-value TTL and the bounded-ROWS frame's deadline).
    pub(crate) fn push_proctime(
        &mut self,
        batch: RecordBatch,
        now_ms: i64,
    ) -> Result<RecordBatch, DataFusionError> {
        self.ensure_canonical_ready()?;
        let batch = crate::flink_key::canonical_stock_row_key_batch(
            batch,
            &self.key_columns,
            &self.key_timestamp_precisions,
        )?;
        self.frame_clock = now_ms;
        #[cfg(feature = "rocksdb-state")]
        let batch = if self.store.is_some() {
            Self::normalize_interval_columns(&batch)
        } else {
            batch
        };
        self.input_schema = Some(batch.schema());
        let ttl = self.value_ttl(now_ms);
        if ttl.enabled() || self.deadline_cleaning() {
            self.maybe_sweep(now_ms);
            self.expire_and_stamp(&batch, now_ms, ttl);
        }
        #[cfg(feature = "rocksdb-state")]
        if self.store.is_some() {
            return self.push_proctime_store(batch);
        }
        self.observe_heap_snapshot(&batch, true);
        let n = batch.num_rows();
        let seq: Int64Array = (0..n as i64).map(|i| self.next_seq + i).collect();
        self.next_seq += n as i64;
        let projected = self.keyed_subbatch(&batch, Arc::new(seq));
        let aggregates = if self.processing_rows() {
            let before = self.proc_rows_bytes();
            let OverInner::Bounded(inner) = &mut self.inner else {
                unreachable!()
            };
            let out = inner.update_with_proc_rows(
                &projected,
                false,
                false,
                Some((&mut self.proc_rows, now_ms)),
            );
            self.retention_bytes = self.retention_bytes - before + self.proc_rows_bytes();
            out
        } else {
            self.inner.update(&projected)
        };
        self.retain_canonical_distinct_nulls(&batch)?;
        self.account()?;
        Ok(Self::append_aggregates(&batch, &aggregates))
    }

    /// Proctime eager push on the persistent store: retention already ran (an expired key's
    /// deletes must land before hydration reads it back), then the shape's store fold hydrates
    /// exactly this batch's keys, folds in arrival order under fresh persisted sequences, and
    /// writes back — each push is one bundle.
    #[cfg(feature = "rocksdb-state")]
    fn push_proctime_store(&mut self, batch: RecordBatch) -> Result<RecordBatch, DataFusionError> {
        self.flush_tombstones()?;
        let output = if matches!(self.inner, OverInner::Bounded(_)) {
            // The ordering key is the arrival sequence itself; fold_bounded_on_store assigns each
            // appended row's persisted sequence, so the rt column here is a preview of the same
            // counter (distinct and increasing, which is all the fold reads).
            let n = batch.num_rows();
            let seq_start = self.store.as_ref().expect("over rocksdb store").next_seq();
            let seq: Int64Array = (0..n as u64).map(|i| (seq_start + i) as i64).collect();
            let (aggregates, touched) = self.fold_bounded_on_store(&batch, &seq)?;
            self.write_bounded_stamps(&touched)?;
            Self::append_aggregates(&batch, &aggregates)
        } else {
            let n = batch.num_rows();
            let seq_start = self
                .store
                .as_mut()
                .expect("over rocksdb store")
                .allocate_seqs(n);
            self.next_seq = self.store.as_ref().expect("over rocksdb store").next_seq() as i64;
            let seq: Int64Array = (0..n as u64).map(|i| (seq_start + i) as i64).collect();
            let aggregates = self.fold_unbounded_on_store(&batch, Arc::new(seq), None)?;
            Self::append_aggregates(&batch, &aggregates)
        };
        self.retain_canonical_distinct_nulls(&batch)?;
        self.inner.clear_resident();
        self.flush_tombstones()?;
        self.account()?;
        Ok(output)
    }

    /// Emits the rows the watermark has completed (input columns + running aggregates) and keeps the
    /// rest buffered. Returns an empty batch when nothing is complete. `now_ms` is the host's
    /// processing-time reading — the cleanup-deadline clock.
    fn flush_inner(&mut self, watermark: i64, now_ms: i64) -> Result<RecordBatch, DataFusionError> {
        let due = self.begin_polling(watermark)?;
        let output = self.flush_rows_inner(watermark, now_ms, due.as_ref())?;
        self.finish_polling(watermark, now_ms, due)?;
        Ok(output)
    }

    fn flush_rows_inner(
        &mut self,
        watermark: i64,
        now_ms: i64,
        due: Option<&ahash::HashSet<ByteKey>>,
    ) -> Result<RecordBatch, DataFusionError> {
        self.ensure_canonical_ready()?;
        self.watermark = self.watermark.max(watermark);
        if self.deadline_cleaning() {
            self.maybe_sweep(now_ms);
        }
        #[cfg(feature = "rocksdb-state")]
        if self.store.is_some() {
            return self.flush_store(watermark, now_ms, due);
        }
        let schema = match &self.input_schema {
            Some(schema) => schema.clone(),
            None => {
                self.expire_range(watermark);
                self.account()?;
                return Ok(RecordBatch::new_empty(Arc::new(Schema::empty())));
            }
        };
        let all = concat_batches(&schema, &self.buffered).expect("failed to concat over buffer");
        let rt_millis = rt_to_millis(all.column(self.rt_column));
        let complete_mask: BooleanArray = if let Some(due) = due {
            let key_arrays = self
                .key_columns
                .iter()
                .map(|&column| all.column(column))
                .collect::<Vec<_>>();
            let keys = encode_keys(&mut self.key_converter, &key_arrays, all.num_rows());
            rt_millis
                .iter()
                .enumerate()
                .map(|(row, time)| {
                    Some(time.unwrap() <= watermark && due.contains(keys.row(row).data()))
                })
                .collect()
        } else {
            rt_millis
                .iter()
                .map(|time| Some(time.unwrap() <= watermark))
                .collect()
        };
        let complete =
            filter_record_batch(&all, &complete_mask).expect("failed to filter complete");
        let pending_mask = arrow::compute::not(&complete_mask).expect("failed to negate mask");
        let pending = filter_record_batch(&all, &pending_mask).expect("failed to filter pending");
        self.buffered = if pending.num_rows() > 0 {
            vec![pending]
        } else {
            Vec::new()
        };
        if complete.num_rows() == 0 {
            self.expire_range(watermark);
            self.account()?;
            return Ok(RecordBatch::new_empty(Arc::new(Schema::empty())));
        }

        self.observe_heap_snapshot(&complete, false);
        self.observe_heap_snapshot(&complete, true);
        let rt = Arc::new(rt_to_millis(complete.column(self.rt_column)));
        // The inner fold grows here (completed rows enter the per-key state), so even a flush can
        // exceed the budget.
        let aggregates = self.inner.update(&self.keyed_subbatch(&complete, rt));
        if self.deadline_cleaning() || self.event_polling {
            self.settle_fired(&complete, now_ms);
        }
        self.expire_range(watermark);
        self.account()?;
        Ok(Self::append_aggregates(&complete, &aggregates))
    }

    /// The `[rt(i64), value0.., key0..]` batch the inner per-key fold reads, projected from `source`.
    /// `rt` is the ordering key — epoch millis for a rowtime OVER, the arrival sequence for proctime.
    /// One `value{a}` column per aggregate, in aggregate order.
    fn keyed_subbatch(&self, source: &RecordBatch, rt: ArrayRef) -> RecordBatch {
        let complete = source;
        let mut fields = vec![Field::new("rt", DataType::Int64, false)];
        let mut columns: Vec<ArrayRef> = vec![rt.clone()];
        for (a, &value_column) in self.value_columns.iter().enumerate() {
            fields.push(Field::new(
                format!("value{a}"),
                complete.column(value_column).data_type().clone(),
                true,
            ));
            columns.push(complete.column(value_column).clone());
        }
        if let OverInner::Aggregates(inner) = &self.inner {
            for (a, &kind) in inner.kinds.iter().enumerate() {
                let Some(arguments) = lag_arguments(kind) else {
                    continue;
                };
                if let Some(offset) = arguments.offset_column {
                    fields.push(Field::new(format!("lag_offset{a}"), DataType::Int32, true));
                    columns.push(complete.column(offset).clone());
                }
                if let Some(default) = arguments.default_column {
                    fields.push(Field::new(
                        format!("lag_default{a}"),
                        complete.column(default).data_type().clone(),
                        true,
                    ));
                    columns.push(complete.column(default).clone());
                    if let Some(cache) = string_cache_column(complete, default) {
                        fields.push(string_cache_field(
                            a + 1 + self.value_columns.len(),
                            cache.data_type().clone(),
                        ));
                        columns.push(cache.clone());
                    }
                }
            }
        }
        for (j, &key) in self.key_columns.iter().enumerate() {
            fields.push(Field::new(
                format!("key{j}"),
                complete.column(key).data_type().clone(),
                true,
            ));
            columns.push(complete.column(key).clone());
        }
        self.project_frame_input(source, &mut fields, &mut columns, &rt);
        for (a, &value_column) in self.value_columns.iter().enumerate() {
            if let Some(cache) = string_cache_column(complete, value_column) {
                fields.push(string_cache_field(a + 1, cache.data_type().clone()));
                columns.push(cache.clone());
            }
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .expect("failed to build over sub-batch")
    }

    #[cfg(test)]
    pub(crate) fn snapshot(&mut self) -> Vec<u8> {
        self.ensure_canonical_ready()
            .expect("incomplete DISTINCT restore");
        let accumulators = self.snapshot_accumulators();
        let buffer = self.snapshot_buffer();
        let range_order = self.snapshot_range_order();
        Self::snapshot_parts(
            self.next_seq,
            accumulators,
            buffer,
            range_order,
            self.snapshot_cleanup(),
        )
    }

    /// The per-key state batch, with a trailing cleanup stamp for bounded RANGE or enabled TTL.
    /// RANGE stamps are event-time deadlines, independent of the processing-time TTL setting.
    fn snapshot_accumulators(&mut self) -> Vec<u8> {
        if self.deadline_cleaning() || self.range_offset().is_some() {
            self.inner
                .snapshot(Some((CLEANUP_AT_COLUMN, &self.cleanup_state)))
        } else if self.value_ttl_on() {
            self.inner
                .snapshot(Some((TTL_TS_COLUMN, &self.last_write_ms)))
        } else {
            self.inner.snapshot(None)
        }
    }

    fn snapshot_buffer(&self) -> Vec<u8> {
        match (&self.input_schema, self.buffered.is_empty()) {
            (Some(schema), false) => write_ipc(&cold_string_caches(
                &concat_batches(schema, &self.buffered).expect("concat over buffer"),
            )),
            _ => Vec::new(),
        }
    }

    fn snapshot_range_order(&mut self) -> Vec<u8> {
        let OverInner::Bounded(inner) = &mut self.inner else {
            return Vec::new();
        };
        if inner.rows_frame || inner.arithmetic_slots.is_empty() {
            return Vec::new();
        }
        let mut records: Vec<(ByteKey, Vec<i64>)> = Vec::new();
        if let Some(maps) = &inner.range_order {
            records.extend(maps.iter().map(|(key, map)| (key.clone(), map.keys())));
        } else {
            // Canonical RocksDB export: the host MapState serializes positive Long keys in
            // byte order. The target heap backend rebuilds its table from that sequence.
            let mut times: HashMap<ByteKey, std::collections::BTreeSet<i64>> = HashMap::default();
            for (key, rows) in &inner.keys {
                times
                    .entry(key.clone())
                    .or_default()
                    .extend(rows.iter().map(|row| row.rt));
            }
            for batch in &self.buffered {
                let arrays: Vec<&ArrayRef> = self
                    .key_columns
                    .iter()
                    .map(|&col| batch.column(col))
                    .collect();
                inner.key_types = key_types(&arrays);
                let keys = encode_keys(&mut inner.key_converter, &arrays, batch.num_rows());
                let rt = rt_to_millis(batch.column(self.rt_column));
                for row in 0..batch.num_rows() {
                    times
                        .entry(ByteKey::from(keys.row(row).data()))
                        .or_default()
                        .insert(rt.value(row));
                }
            }
            records.extend(
                times
                    .into_iter()
                    .map(|(key, times)| (key, times.into_iter().collect())),
            );
        }
        if records.is_empty() {
            return Vec::new();
        }
        let keys: Vec<&[u8]> = records.iter().map(|(key, _)| &*key.0).collect();
        let mut fields = key_fields(&inner.key_types);
        let mut columns = decode_byte_keys(inner.key_converter.as_ref(), &keys, &inner.key_types);
        let mut values = arrow::array::ListBuilder::new(arrow::array::Int64Builder::new());
        for (_, times) in records {
            values.values().append_slice(&times);
            values.append(true);
        }
        let values = values.finish();
        fields.push(Field::new("range_order", values.data_type().clone(), false));
        columns.push(Arc::new(values));
        write_ipc(
            &RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
                .expect("RANGE order snapshot"),
        )
    }

    fn restore_range_order(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        self.restore_range_batches(read_ipc(bytes), false);
    }

    fn restore_range_batches(&mut self, batches: Vec<RecordBatch>, canonical: bool) {
        if batches.is_empty() {
            return;
        }
        let OverInner::Bounded(inner) = &mut self.inner else {
            panic!("RANGE metadata on another frame");
        };
        let maps = inner.range_order.as_mut().expect("heap RANGE metadata");
        maps.clear();
        for batch in batches {
            let arity = batch.num_columns() - 1;
            let arrays: Vec<&ArrayRef> = (0..arity).map(|col| batch.column(col)).collect();
            inner.key_types = key_types(&arrays);
            let keys = encode_keys(&mut inner.key_converter, &arrays, batch.num_rows());
            let values = batch
                .column(arity)
                .as_any()
                .downcast_ref::<arrow::array::ListArray>()
                .expect("RANGE timestamp list");
            for row in 0..batch.num_rows() {
                let value = values.value(row);
                let times = value
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("RANGE timestamps");
                maps.insert(
                    ByteKey::from(keys.row(row).data()),
                    if canonical {
                        HeapRangeOrder::canonical(times.values())
                    } else {
                        HeapRangeOrder::restored(times.values())
                    },
                );
            }
        }
    }

    fn restore_canonical_range_order(
        &mut self,
        snapshots: &[Vec<u8>],
    ) -> Result<(), DataFusionError> {
        let OverInner::Bounded(inner) = &mut self.inner else {
            return Ok(());
        };
        for rows in inner.keys.values_mut() {
            if let Some(views) = rows
                .last_mut()
                .and_then(|row| row.extra.as_mut())
                .and_then(|extra| extra.string_views.as_mut())
            {
                for view in views.iter_mut() {
                    view.restore_canonical_order();
                }
            }
        }
        if inner.range_order.is_some() {
            let batches = snapshots
                .iter()
                .flat_map(|bytes| {
                    let (_, range_order) = Self::split_range_order(bytes);
                    read_ipc_if_present(range_order)
                })
                .collect();
            self.restore_range_batches(batches, true);
        }
        if let OverInner::Bounded(inner) = &mut self.inner {
            if inner.track {
                inner.recompute_bytes();
            }
        }
        self.account()
    }

    fn split_range_order(bytes: &[u8]) -> (&[u8], &[u8]) {
        let (bytes, _) = Self::split_cleanup(bytes);
        const TAG: &[u8; 8] = b"SFOVR001";
        if !bytes.ends_with(TAG) {
            return (bytes, &[]);
        }
        assert!(bytes.len() >= 24, "truncated RANGE metadata footer");
        let tail = bytes.len() - 12;
        let len = u32::from_le_bytes(bytes[tail..tail + 4].try_into().unwrap()) as usize;
        let start = tail.checked_sub(len).expect("truncated RANGE metadata");
        assert!(start >= 12, "truncated RANGE metadata header");
        (&bytes[..start], &bytes[start..tail])
    }

    fn snapshot_parts(
        next_seq: i64,
        accumulators: Vec<u8>,
        buffer: Vec<u8>,
        range_order: Vec<u8>,
        cleanup: Vec<u8>,
    ) -> Vec<u8> {
        // Prefix the proctime arrival counter so the sequence continues across a checkpoint.
        let mut out = next_seq.to_le_bytes().to_vec();
        out.extend_from_slice(&(accumulators.len() as u32).to_le_bytes());
        out.extend_from_slice(&accumulators);
        out.extend_from_slice(&buffer);
        if !range_order.is_empty() {
            let len = u32::try_from(range_order.len()).expect("RANGE metadata size");
            out.extend_from_slice(&range_order);
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(b"SFOVR001");
        }
        if !cleanup.is_empty() {
            let len = u32::try_from(cleanup.len()).expect("cleanup metadata size");
            out.extend_from_slice(&cleanup);
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(b"SFOVC001");
        }
        out
    }

    pub(crate) fn snapshot_partitions(
        &mut self,
        max_parallelism: usize,
        timestamp_precisions: &[i32],
    ) -> BTreeMap<i32, Vec<u8>> {
        self.raw_snapshot_partitions(max_parallelism, timestamp_precisions)
    }

    /// Canonical savepoint from the persistent store: hydrates every committed fold (or frame
    /// buffer) and seen-set into the inner map and the pending rows into the buffer, reuses the
    /// memory path's raw keyed-snapshot encoding (so backend transitions stay byte-compatible —
    /// the resident retention stamps ride as the trailing column exactly as on memory state),
    /// then drops the resident copies.
    #[cfg(feature = "rocksdb-state")]
    pub(crate) fn canonical_partitions(
        &mut self,
        max_parallelism: usize,
        timestamp_precisions: &[i32],
    ) -> Result<BTreeMap<i32, Vec<u8>>, DataFusionError> {
        self.ensure_canonical_ready()?;
        let store = self.store.as_ref().expect("over rocksdb store");
        self.next_seq = store.next_seq() as i64;
        if matches!(self.inner, OverInner::Bounded(_)) {
            let frames = store.scan_frames()?;
            let pending = store.scan_pending(&store.payload_schema())?;
            let OverInner::Bounded(inner) = &mut self.inner else {
                unreachable!("bounded canonical on a non-bounded shape");
            };
            for (key, rows) in frames {
                let row_count = rows.len();
                let buffer: Vec<BufferedRow> = rows
                    .into_iter()
                    .enumerate()
                    .map(|(index, row)| {
                        let mut frame = BufferedRow::from_scalars(
                            row.rt,
                            &row.values[..inner.kinds.len()],
                            &inner.kinds,
                            (index + 1 == row_count && !inner.fold_types.is_empty())
                                .then(|| row.values[inner.kinds.len()..].to_vec()),
                        );
                        frame.set_input(row.input);
                        frame.set_processing_clock(row.clock);
                        frame.restore_string_views(
                            inner.arithmetic_width,
                            &inner
                                .string_view_slots
                                .iter()
                                .map(|&slot| inner.kinds[slot])
                                .collect::<Vec<_>>(),
                        );
                        frame
                    })
                    .collect();
                inner.keys.insert(ByteKey(key), buffer);
            }
            if let Some(pending) = pending {
                self.input_schema = Some(pending.schema());
                self.buffered = vec![pending];
            }
        } else {
            let folds = store.scan_folds()?;
            let pending = store.scan_pending(&store.payload_schema())?;
            for fold in &folds {
                self.inner.seed_key(&fold.key, &fold.state);
            }
            for slot in 0..self.distinct_slots.len() {
                let agg = self.distinct_slots[slot];
                if self.independent_distinct_ttl() {
                    let mut members = Vec::new();
                    self.store.as_ref().unwrap().visit_all_distinct(
                        slot,
                        &self.store_key_types,
                        1024,
                        |chunk| {
                            members.extend(chunk);
                            Ok(())
                        },
                    )?;
                    let OverInner::Aggregates(inner) = &mut self.inner else {
                        unreachable!()
                    };
                    for (key, element) in members {
                        inner.states(&key)[agg].remember_distinct(element);
                    }
                    continue;
                }
                for fold in &folds {
                    let key_group = self.store_fold_key_group(&fold.key);
                    let elements = self
                        .store
                        .as_ref()
                        .expect("over rocksdb store")
                        .scan_distinct(slot, key_group, &fold.key)?;
                    let OverInner::Aggregates(inner) = &mut self.inner else {
                        unreachable!("distinct slots imply the unbounded aggregate shape");
                    };
                    let state = &mut inner.states(&fold.key)[agg];
                    for element in elements {
                        state.remember_distinct(element);
                    }
                }
            }
            if let Some(pending) = pending {
                self.input_schema = Some(pending.schema());
                self.buffered = vec![pending];
            }
        }
        let partitions = self.raw_snapshot_partitions(max_parallelism, timestamp_precisions);
        self.inner.clear_resident();
        self.buffered.clear();
        Ok(partitions)
    }

    fn raw_snapshot_partitions(
        &mut self,
        max_parallelism: usize,
        timestamp_precisions: &[i32],
    ) -> BTreeMap<i32, Vec<u8>> {
        self.ensure_canonical_ready()
            .expect("incomplete DISTINCT restore");
        // The retention stamp is one more trailing state column; it partitions with its row.
        let state_columns = self.inner.snapshot_state_columns()
            + (self.deadline_cleaning() || self.range_offset().is_some() || self.value_ttl_on())
                as usize;
        let accumulators = self.snapshot_accumulators();
        let accumulators = Self::partition_snapshot(
            &accumulators,
            state_columns,
            max_parallelism,
            timestamp_precisions,
        );
        let buffer = Self::partition_buffer_snapshot(
            &self.snapshot_buffer(),
            &self.key_columns,
            max_parallelism,
            timestamp_precisions,
        );
        let range_order = Self::partition_snapshot(
            &self.snapshot_range_order(),
            1,
            max_parallelism,
            timestamp_precisions,
        );
        let cleanup = Self::partition_snapshot(
            &self.snapshot_cleanup(),
            if self.range_offset().is_some() || self.processing_rows() || self.event_polling {
                3
            } else if self.event_cleanup_external_timers || !self.event_cleanup_unarmed.is_empty() {
                2
            } else {
                1
            },
            max_parallelism,
            timestamp_precisions,
        );
        let mut groups: Vec<i32> = accumulators
            .keys()
            .chain(buffer.keys())
            .chain(range_order.keys())
            .chain(cleanup.keys())
            .copied()
            .collect();
        groups.sort_unstable();
        groups.dedup();
        let mut snapshots = BTreeMap::new();
        for key_group in groups {
            snapshots.insert(
                key_group,
                Self::snapshot_parts(
                    self.next_seq,
                    accumulators
                        .get(&key_group)
                        .map(Self::merge_snapshot_batches)
                        .unwrap_or_default(),
                    buffer
                        .get(&key_group)
                        .map(Self::merge_snapshot_batches)
                        .unwrap_or_default(),
                    range_order
                        .get(&key_group)
                        .map(Self::merge_snapshot_batches)
                        .unwrap_or_default(),
                    cleanup
                        .get(&key_group)
                        .map(Self::merge_snapshot_batches)
                        .unwrap_or_default(),
                ),
            );
        }
        snapshots
    }

    fn partition_snapshot(
        bytes: &[u8],
        state_columns: usize,
        max_parallelism: usize,
        timestamp_precisions: &[i32],
    ) -> BTreeMap<i32, Vec<RecordBatch>> {
        let mut partitions = BTreeMap::new();
        for batch in read_ipc_if_present(bytes) {
            let key_count = batch.num_columns() - state_columns;
            let key_columns: Vec<usize> = (0..key_count).collect();
            let mut rows_by_group: BTreeMap<i32, Vec<u32>> = BTreeMap::new();
            for row in 0..batch.num_rows() {
                let key_group = flink_key_group(
                    binary_row_hash(&batch, &key_columns, row, timestamp_precisions),
                    max_parallelism,
                ) as i32;
                rows_by_group.entry(key_group).or_default().push(row as u32);
            }
            for (key_group, rows) in rows_by_group {
                let indices = UInt32Array::from(rows);
                let columns = batch
                    .columns()
                    .iter()
                    .map(|column| take(column, &indices, None).expect("partition over snapshot"))
                    .collect();
                partitions.entry(key_group).or_insert_with(Vec::new).push(
                    RecordBatch::try_new(batch.schema(), columns)
                        .expect("partitioned over snapshot"),
                );
            }
        }
        partitions
    }

    fn partition_buffer_snapshot(
        bytes: &[u8],
        key_columns: &[usize],
        max_parallelism: usize,
        timestamp_precisions: &[i32],
    ) -> BTreeMap<i32, Vec<RecordBatch>> {
        let mut partitions = BTreeMap::new();
        for batch in read_ipc_if_present(bytes) {
            let mut rows_by_group: BTreeMap<i32, Vec<u32>> = BTreeMap::new();
            for row in 0..batch.num_rows() {
                let key_group = flink_key_group(
                    binary_row_hash(&batch, key_columns, row, timestamp_precisions),
                    max_parallelism,
                ) as i32;
                rows_by_group.entry(key_group).or_default().push(row as u32);
            }
            for (key_group, rows) in rows_by_group {
                let indices = UInt32Array::from(rows);
                let columns = batch
                    .columns()
                    .iter()
                    .map(|column| take(column, &indices, None).expect("partition over buffer"))
                    .collect();
                partitions.entry(key_group).or_insert_with(Vec::new).push(
                    RecordBatch::try_new(batch.schema(), columns).expect("partitioned over buffer"),
                );
            }
        }
        partitions
    }

    fn merge_snapshot_batches(batches: &Vec<RecordBatch>) -> Vec<u8> {
        let schema = Arc::new(
            Schema::try_merge(batches.iter().map(|batch| batch.schema().as_ref().clone()))
                .expect("compatible over raw partition schemas"),
        );
        write_ipc(&concat_batches(&schema, batches.iter()).expect("merge over raw partitions"))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn restore(
        value_types: Vec<i64>,
        kinds: Vec<i64>,
        rt_column: usize,
        value_columns: Vec<usize>,
        key_columns: Vec<usize>,
        frame_kind: i64,
        frame_offset: i64,
        proctime: bool,
        bytes: &[u8],
        min_retention_ms: i64,
        restored_at_ms: i64,
    ) -> Self {
        if bytes.is_empty() {
            return OverWindowAggregator::new(
                value_types,
                kinds,
                rt_column,
                value_columns,
                key_columns,
                frame_kind,
                frame_offset,
                proctime,
            )
            .with_state_retention(min_retention_ms);
        }
        let (bytes, cleanup) = Self::split_cleanup(bytes);
        let (bytes, range_order) = Self::split_range_order(bytes);
        let next_seq = i64::from_le_bytes(bytes[0..8].try_into().expect("next_seq"));
        let accumulators_len = u32::from_le_bytes(bytes[8..12].try_into().expect("len")) as usize;
        assert!(
            12 + accumulators_len <= bytes.len(),
            "truncated over snapshot"
        );
        let mut stamps: HashMap<ByteKey, i64> = HashMap::default();
        let has_ttl_column = accumulators_len > 0
            && arrow::ipc::reader::StreamReader::try_new(&bytes[12..12 + accumulators_len], None)
                .expect("over accumulator schema")
                .schema()
                .fields()
                .iter()
                .any(|field| field.name() == TTL_TS_COLUMN);
        let inner = if accumulators_len == 0 {
            OverInner::new(value_types.clone(), kinds.clone(), frame_kind, frame_offset)
        } else {
            OverInner::restore(
                value_types.clone(),
                kinds.clone(),
                frame_kind,
                frame_offset,
                &bytes[12..12 + accumulators_len],
                &mut stamps,
            )
        };
        let key_arity = key_columns.len();
        let mut aggregator = OverWindowAggregator {
            inner,
            heap_snapshot_probe: None,
            rt_column,
            value_columns,
            key_columns,
            buffered: Vec::new(),
            input_schema: None,
            proctime,
            next_seq,
            watermark: i64::MIN,
            late_drops: 0,
            min_retention_ms: 0,
            max_retention_ms: 0,
            cleanup_state: HashMap::default(),
            range_timers: HashMap::default(),
            proc_rows: HashMap::default(),
            processing_rows_external_timers: false,
            event_cleanup_external_timers: false,
            event_polling: false,
            polling_bound: false,
            event_cleanup_unarmed: ahash::HashSet::default(),
            last_write_ms: HashMap::default(),
            pending_rows: HashMap::default(),
            last_sweep_ms: 0,
            retention_bytes: 0,
            key_converter: None,
            memory: OperatorMemory::unaccounted(),
            #[cfg(feature = "rocksdb-state")]
            store: None,
            #[cfg(feature = "rocksdb-state")]
            metadata_updates: metadata_updates::MetadataUpdates::default(),
            #[cfg(feature = "rocksdb-state")]
            store_tombstones: Vec::new(),
            #[cfg(feature = "rocksdb-state")]
            store_range_deletes: Vec::new(),
            #[cfg(feature = "rocksdb-state")]
            store_state_types: Vec::new(),
            #[cfg(feature = "rocksdb-state")]
            store_key_types: Vec::new(),
            #[cfg(feature = "rocksdb-state")]
            distinct_slots: Vec::new(),
            key_timestamp_precisions: vec![-1; key_arity],
            canonical_distinct: ahash::HashSet::default(),
            canonical_distinct_loading: false,
            canonical_frame_import: None,
            canonical_callbacks_import: None,
            frame_clock: i64::MIN,
        }
        .with_state_retention(min_retention_ms);
        let buffer = &bytes[12 + accumulators_len..];
        if !buffer.is_empty() {
            let reader = arrow::ipc::reader::StreamReader::try_new(buffer, None)
                .expect("over buffer reader");
            for batch in reader {
                let batch = batch.expect("read over buffer");
                aggregator.input_schema = Some(batch.schema());
                aggregator.buffered.push(batch);
            }
        }
        aggregator.restore_cleanup(cleanup, &mut stamps);
        aggregator.adopt_restored_stamps(stamps, restored_at_ms, has_ttl_column);
        aggregator.restore_range_order(range_order);
        if let Some(schema) = &aggregator.input_schema {
            let types = aggregator
                .key_columns
                .iter()
                .map(|&column| schema.field(column).data_type().clone())
                .collect::<Vec<_>>();
            aggregator.inner.seed_key_codec(&types);
        }
        aggregator
    }

    /// Retention migration at restore. With retention on, restored stamps are adopted absolutely
    /// (expiry timing survives the restore) and a key from a pre-retention writer is stamped from
    /// the restore clock — a full max horizon for the deadline schemes (Flink's enable-TTL
    /// migration), a fresh last-write for the per-value TTL. With retention off any restored
    /// stamps are shed. Pending-row counts are never snapshotted; they re-derive from the
    /// restored buffer.
    fn adopt_restored_stamps(
        &mut self,
        stamps: HashMap<ByteKey, i64>,
        restored_at_ms: i64,
        has_ttl_column: bool,
    ) {
        if self.range_offset().is_some() {
            self.cleanup_state = stamps;
            self.retention_bytes = self
                .cleanup_state
                .keys()
                .map(|key| byte_key_bytes(&key.0))
                .sum();
            self.migrate_range_frames();
            self.migrate_range_timers();
            for batch in self.buffered.clone() {
                self.register_range_batch(&batch);
            }
            self.retention_bytes = self
                .cleanup_state
                .keys()
                .map(|key| byte_key_bytes(&key.0))
                .sum::<usize>()
                + self
                    .range_timers
                    .iter()
                    .map(|(key, timers)| byte_key_bytes(&key.0) + timers.bytes())
                    .sum::<usize>();
        } else if self.deadline_cleaning() {
            self.cleanup_state = stamps;
            let stamp = restored_at_ms.saturating_add(self.max_retention_ms);
            for key in self.inner.state_keys() {
                self.cleanup_state.entry(key).or_insert(stamp);
            }
            self.derive_pending_rows();
            self.retention_bytes = self
                .cleanup_state
                .keys()
                .chain(self.pending_rows.keys())
                .map(|key| byte_key_bytes(&key.0))
                .sum::<usize>()
                + self.proc_rows_bytes()
                + self
                    .event_cleanup_unarmed
                    .iter()
                    .map(|key| byte_key_bytes(&key.0))
                    .sum::<usize>();
        } else if self.value_ttl_on() {
            self.last_write_ms = stamps;
            if !(has_ttl_column && self.independent_distinct_ttl()) {
                for key in self.inner.state_keys() {
                    self.last_write_ms.entry(key).or_insert(restored_at_ms);
                }
            }
            self.retention_bytes = self
                .last_write_ms
                .keys()
                .map(|key| byte_key_bytes(&key.0))
                .sum();
        }
        if self.event_polling {
            self.retention_bytes = self
                .cleanup_state
                .keys()
                .chain(self.pending_rows.keys())
                .chain(self.event_cleanup_unarmed.iter())
                .map(|key| byte_key_bytes(&key.0))
                .sum::<usize>()
                + self
                    .range_timers
                    .iter()
                    .map(|(key, timers)| byte_key_bytes(&key.0) + timers.bytes())
                    .sum::<usize>();
        }
    }

    /// Rebuilds the per-key deferral counts from the restored (not yet folded) buffer.
    fn derive_pending_rows(&mut self) {
        for batch in &self.buffered {
            let key_arrays: Vec<&ArrayRef> =
                self.key_columns.iter().map(|&i| batch.column(i)).collect();
            let keys_encoded = encode_keys(&mut self.key_converter, &key_arrays, batch.num_rows());
            for row in 0..batch.num_rows() {
                match self.pending_rows.get_mut(keys_encoded.row(row).data()) {
                    Some(count) => *count += 1,
                    None => {
                        self.pending_rows
                            .insert(ByteKey::from(keys_encoded.row(row).data()), 1);
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn restore_partitions(
        value_types: Vec<i64>,
        kinds: Vec<i64>,
        rt_column: usize,
        value_columns: Vec<usize>,
        key_columns: Vec<usize>,
        frame_kind: i64,
        frame_offset: i64,
        proctime: bool,
        snapshots: &[Vec<u8>],
        min_retention_ms: i64,
        restored_at_ms: i64,
    ) -> Self {
        let mut next_seq = 0i64;
        let mut accumulator_batches = Vec::new();
        let mut buffer_batches = Vec::new();
        let mut range_batches = Vec::new();
        let mut cleanup_batches = Vec::new();
        for bytes in snapshots {
            let (bytes, cleanup) = Self::split_cleanup(bytes);
            cleanup_batches.extend(read_ipc_if_present(cleanup));
            let (bytes, range_order) = Self::split_range_order(bytes);
            range_batches.extend(read_ipc_if_present(range_order));
            if bytes.len() < 12 {
                continue;
            }
            next_seq = next_seq.max(i64::from_le_bytes(
                bytes[0..8].try_into().expect("next_seq"),
            ));
            let accumulator_len =
                u32::from_le_bytes(bytes[8..12].try_into().expect("accumulator len")) as usize;
            assert!(
                12 + accumulator_len <= bytes.len(),
                "truncated over raw key-group snapshot"
            );
            for batch in read_ipc_if_present(&bytes[12..12 + accumulator_len]) {
                let migrate_clock = proctime
                    && min_retention_ms > 0
                    && matches!(frame_kind, 0 | 3)
                    && kinds.iter().any(|&kind| kind >= 100)
                    && retention_stamps(&batch).is_none();
                if migrate_clock {
                    let mut fields = batch.schema().fields().to_vec();
                    fields.push(Arc::new(Field::new(TTL_TS_COLUMN, DataType::Int64, true)));
                    let mut columns = batch.columns().to_vec();
                    columns.push(Arc::new(Int64Array::from(vec![
                        restored_at_ms;
                        batch.num_rows()
                    ])));
                    accumulator_batches.push(
                        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
                            .expect("migrated OVER TTL clock"),
                    );
                } else {
                    accumulator_batches.push(batch);
                }
            }
            buffer_batches.extend(read_ipc_if_present(&bytes[12 + accumulator_len..]));
        }
        let accumulators = (!accumulator_batches.is_empty())
            .then(|| Self::merge_snapshot_batches(&accumulator_batches))
            .unwrap_or_default();
        let buffer = (!buffer_batches.is_empty())
            .then(|| Self::merge_snapshot_batches(&buffer_batches))
            .unwrap_or_default();
        let range_order = (!range_batches.is_empty())
            .then(|| Self::merge_snapshot_batches(&range_batches))
            .unwrap_or_default();
        let cleanup = (!cleanup_batches.is_empty())
            .then(|| Self::merge_snapshot_batches(&cleanup_batches))
            .unwrap_or_default();
        OverWindowAggregator::restore(
            value_types,
            kinds,
            rt_column,
            value_columns,
            key_columns,
            frame_kind,
            frame_offset,
            proctime,
            &Self::snapshot_parts(next_seq, accumulators, buffer, range_order, cleanup),
            min_retention_ms,
            restored_at_ms,
        )
    }
}

state_bytes_getter!(
    Java_tech_streamfusion_Native_overAggregatorStateBytes,
    OverWindowAggregator
);

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_overAggregatorLateDrops<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |_env| {
        let aggregator = unsafe { &*(handle as *const OverWindowAggregator) };
        aggregator.late_drops as jlong
    })
}

/// Creates a columnar OVER aggregator (event-time RANGE unbounded preceding); it buffers input
/// batches and flushes completed rows with the running aggregates appended. The rt/value/key column
/// indices locate those columns within the buffered input batch. `state_ttl_millis` is the
/// idle-state retention — the scheme it drives depends on the shape (see the operator docs).
#[allow(clippy::too_many_arguments)]
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_createOverAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    value_types: JIntArray<'local>,
    aggregate_kinds: JIntArray<'local>,
    rt_column: jint,
    value_columns: JIntArray<'local>,
    key_columns: JIntArray<'local>,
    frame_kind: jint,
    frame_offset: jlong,
    proctime: jboolean,
    state_ttl_millis: jlong,
    memory_budget_bytes: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let kinds = read_int_array(&env, &aggregate_kinds);
        let value_types = read_int_array(&env, &value_types);
        let values = read_columns(&env, &value_columns);
        let keys = read_columns(&env, &key_columns);
        let aggregator = OverWindowAggregator::new(
            value_types,
            kinds,
            rt_column as usize,
            values,
            keys,
            frame_kind as i64,
            frame_offset,
            proctime != 0,
        )
        .with_state_retention(state_ttl_millis)
        .with_memory_budget(memory_budget_bytes);
        boxed_or_throw(&mut env, aggregator)
    })
}

/// Buffers an input batch (no output); the rows are emitted later when a watermark completes them.
/// `now_millis` is the operator's processing-time reading — the cleanup-deadline clock.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_pushOverAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    in_schema_address: jlong,
    now_millis: jlong,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut OverWindowAggregator) };
        // The pushed batch is retained in the buffer (not dropped), so no JVM release upcall runs
        // between a failed account and the throw (see updateTumblingAggregator).
        let result = aggregator.push(
            import_record_batch(in_array_address, in_schema_address),
            now_millis,
        );
        if let Err(e) = result {
            throw_memory_limit(&mut env, &e.to_string());
        }
    })
}

/// Proctime OVER: folds a batch in arrival order and exports its rows immediately (no watermark),
/// each with the running aggregate / window-function column(s) appended. `now_millis` is the
/// operator's processing-time reading — the retention clock.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_pushProctimeOverAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    in_array_address: jlong,
    in_schema_address: jlong,
    now_millis: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut OverWindowAggregator) };
        // See updateTumblingAggregator: the batch's JVM release upcall must precede any throw.
        let result = {
            let batch = import_record_batch(in_array_address, in_schema_address);
            aggregator.push_proctime(batch, now_millis)
        };
        match result {
            Ok(out) => export_record_batch(out, out_array_address, out_schema_address),
            Err(e) => throw_memory_limit(&mut env, &e.to_string()),
        }
    })
}

/// Exports the rows the watermark has completed (input columns + running aggregates).
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_flushOverAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    watermark_millis: jlong,
    now_millis: jlong,
    out_array_address: jlong,
    out_schema_address: jlong,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut OverWindowAggregator) };
        // The inner per-key fold grows on flush, so even a flush can exceed the budget.
        match aggregator.flush(watermark_millis, now_millis) {
            Ok(result) => export_record_batch(result, out_array_address, out_schema_address),
            Err(e) => throw_memory_limit(&mut env, &e.to_string()),
        }
    })
}

/// Releases the OVER aggregator and its native state.
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_closeOverAggregator<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
) {
    crate::bridge::jni_guard(env, move |_env| unsafe {
        drop(from_handle::<OverWindowAggregator>(handle));
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_snapshotOverAggregatorPartitions<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    max_parallelism: jint,
    timestamp_precisions: JIntArray<'local>,
) -> jni::sys::jobjectArray {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut OverWindowAggregator) };
        let precisions = read_i32_array(&env, &timestamp_precisions);
        keyed_state_partition_array(
            &mut env,
            aggregator.snapshot_partitions(max_parallelism as usize, &precisions),
            "over",
        )
    })
}

#[allow(clippy::too_many_arguments)]
#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_restoreOverAggregatorPartitions<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    value_types: JIntArray<'local>,
    aggregate_kinds: JIntArray<'local>,
    rt_column: jint,
    value_columns: JIntArray<'local>,
    key_columns: JIntArray<'local>,
    frame_kind: jint,
    frame_offset: jlong,
    proctime: jboolean,
    state_ttl_millis: jlong,
    now_millis: jlong,
    snapshots: JObjectArray<'local>,
    memory_budget_bytes: jlong,
) -> jlong {
    crate::bridge::jni_guard(env, move |mut env| {
        let kinds = read_int_array(&env, &aggregate_kinds);
        let value_types = read_int_array(&env, &value_types);
        let values = read_columns(&env, &value_columns);
        let keys = read_columns(&env, &key_columns);
        let count = env
            .get_array_length(&snapshots)
            .expect("read over raw partition count");
        let mut restored = Vec::with_capacity(count as usize);
        for index in 0..count {
            let bytes = JByteArray::from(
                env.get_object_array_element(&snapshots, index)
                    .expect("read over raw partition"),
            );
            restored.push(
                env.convert_byte_array(&bytes)
                    .expect("read over raw partition bytes"),
            );
        }
        let aggregator = OverWindowAggregator::restore_partitions(
            value_types,
            kinds,
            rt_column as usize,
            values,
            keys,
            frame_kind as i64,
            frame_offset,
            proctime != 0,
            &restored,
            state_ttl_millis,
            now_millis,
        )
        .with_memory_budget(memory_budget_bytes);
        boxed_or_throw(&mut env, aggregator)
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_restoreOverAggregatorCanonicalRangeOrder<
    'local,
>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    snapshots: JObjectArray<'local>,
) {
    crate::bridge::jni_guard(env, move |mut env| {
        let aggregator = unsafe { &mut *(handle as *mut OverWindowAggregator) };
        if !matches!(&aggregator.inner, OverInner::Bounded(_)) {
            return;
        }
        let count = env
            .get_array_length(&snapshots)
            .expect("OVER canonical partition count");
        let mut restored = Vec::with_capacity(count as usize);
        for index in 0..count {
            let bytes = JByteArray::from(
                env.get_object_array_element(&snapshots, index)
                    .expect("OVER canonical partition"),
            );
            restored.push(
                env.convert_byte_array(&bytes)
                    .expect("OVER canonical partition bytes"),
            );
        }
        if let Err(error) = aggregator.restore_canonical_range_order(&restored) {
            throw_memory_limit(&mut env, &error.to_string());
        }
    })
}

#[no_mangle]
pub extern "system" fn Java_tech_streamfusion_Native_setOverAggregatorHeapSnapshotProbe<'local>(
    env: JNIEnv<'local>,
    _class: JClass<'local>,
    handle: jlong,
    probe: jni::objects::JObject<'local>,
    max_parallelism: jint,
) {
    crate::bridge::jni_guard(env, move |env| {
        let aggregator = unsafe { &mut *(handle as *mut OverWindowAggregator) };
        aggregator.with_heap_snapshot_probe(
            env.new_global_ref(probe)
                .expect("OVER heap copy probe reference"),
            max_parallelism as usize,
        );
    })
}
